package document

import (
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

func openTestStore(t *testing.T) (*storage.Store, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "documents.wal")
	store, err := storage.Open(path, testDocumentKey())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store, path
}

func testDocumentKey() []byte { return []byte("0123456789abcdef0123456789abcdef") }

func TestCollectionPersistsDocumentsAndAtomicIndexes(t *testing.T) {
	store, path := openTestStore(t)
	indexes := []Index{{Field: "username", Unique: true}, {Field: "color"}}
	users, err := Open(store, "users", indexes)
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range []struct{ id, json string }{
		{"u1", `{"username":"alice","color":"purple","score":7}`},
		{"u2", `{"username":"bob","color":"purple","score":9}`},
	} {
		if _, err := users.Put("put-"+item.id, item.id, json.RawMessage(item.json)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := users.Put("put-duplicate", "u3", json.RawMessage(`{"username":"alice","color":"gold"}`)); !errors.Is(err, ErrDuplicateValue) {
		t.Fatalf("duplicate unique value error=%v", err)
	}
	found, err := users.Find("color", "purple")
	if err != nil || len(found) != 2 || found[0].ID != "u1" || found[1].ID != "u2" {
		t.Fatalf("color query=%+v err=%v", found, err)
	}
	if _, err := users.Put("update-u1", "u1", json.RawMessage(`{"username":"alice","color":"rose"}`)); err != nil {
		t.Fatal(err)
	}
	found, err = users.Find("color", "purple")
	if err != nil || len(found) != 1 || found[0].ID != "u2" {
		t.Fatalf("updated old index query=%+v err=%v", found, err)
	}
	found, err = users.Find("color", "rose")
	if err != nil || len(found) != 1 || found[0].ID != "u1" {
		t.Fatalf("updated new index query=%+v err=%v", found, err)
	}
	if _, err := Open(store, "users", []Index{{Field: "username"}}); !errors.Is(err, ErrSchemaMismatch) {
		t.Fatalf("schema mismatch error=%v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := storage.Open(path, testDocumentKey())
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	users, err = Open(reopened, "users", indexes)
	if err != nil {
		t.Fatal(err)
	}
	found, err = users.Find("username", "alice")
	if err != nil || len(found) != 1 || found[0].ID != "u1" || string(found[0].Data) != `{"color":"rose","username":"alice"}` {
		t.Fatalf("reopened query=%+v err=%v", found, err)
	}
}

func TestRangeIndexOrdersSignedIntegersAndHonorsBounds(t *testing.T) {
	store, path := openTestStore(t)
	items, err := Open(store, "scores", []Index{{Field: "score", Range: true}})
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range []struct{ id, score string }{
		{"ten", "10"}, {"minus-four", "-4"}, {"zero", "0"}, {"two", "2"},
	} {
		if _, err := items.Put("put-"+item.id, item.id, json.RawMessage(`{"score":`+item.score+`}`)); err != nil {
			t.Fatal(err)
		}
	}
	all, err := items.FindRange("score", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"minus-four", "zero", "two", "ten"}
	if len(all) != len(want) {
		t.Fatalf("all range results=%+v", all)
	}
	for i := range want {
		if all[i].ID != want[i] {
			t.Fatalf("range order=%v want=%v", documentIDs(all), want)
		}
	}
	lower, upper := RangeBound{Value: json.Number("0"), Inclusive: false}, RangeBound{Value: json.Number("10"), Inclusive: true}
	bounded, err := items.FindRange("score", &lower, &upper)
	if err != nil || len(bounded) != 2 || bounded[0].ID != "two" || bounded[1].ID != "ten" {
		t.Fatalf("exclusive/inclusive range=%v err=%v", documentIDs(bounded), err)
	}
	if _, err := items.FindRange("score", &RangeBound{Value: json.Number("1.5")}, nil); !errors.Is(err, ErrInvalidCollection) {
		t.Fatalf("fractional integer-index bound error=%v", err)
	}
	if _, err := items.FindRange("score", &RangeBound{Value: json.Number("5")}, &RangeBound{Value: json.Number("2")}); !errors.Is(err, ErrInvalidCollection) {
		t.Fatalf("reversed bounds error=%v", err)
	}
	if _, err := items.Put("fractional", "fractional", json.RawMessage(`{"score":1.5}`)); !errors.Is(err, ErrInvalidCollection) {
		t.Fatalf("fractional range-index value error=%v", err)
	}
	if _, err := items.Put("update-ten", "ten", json.RawMessage(`{"score":-8}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := items.Delete("delete-zero", "zero"); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := storage.Open(path, testDocumentKey())
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	items, err = Open(reopened, "scores", []Index{{Field: "score", Range: true}})
	if err != nil {
		t.Fatal(err)
	}
	all, err = items.FindRange("score", nil, nil)
	if err != nil || len(all) != 3 || all[0].ID != "ten" || all[1].ID != "minus-four" || all[2].ID != "two" {
		t.Fatalf("reopened updated range=%v err=%v", documentIDs(all), err)
	}
}

func documentIDs(documents []Document) []string {
	ids := make([]string, len(documents))
	for i, document := range documents {
		ids[i] = document.ID
	}
	return ids
}

func TestRangeIndexOrdersStringsAndBooleans(t *testing.T) {
	store, _ := openTestStore(t)
	items, err := Open(store, "labels", []Index{{Field: "label", Range: true}, {Field: "enabled", Range: true}})
	if err != nil {
		t.Fatal(err)
	}
	for _, raw := range []struct{ id, value string }{
		{"b", `{"label":"apple","enabled":true}`},
		{"c", `{"label":"beta","enabled":false}`},
		{"a", `{"label":"ant","enabled":false}`},
	} {
		if _, err := items.Put("put-"+raw.id, raw.id, json.RawMessage(raw.value)); err != nil {
			t.Fatal(err)
		}
	}
	lower, upper := RangeBound{Value: "ant", Inclusive: true}, RangeBound{Value: "beta", Inclusive: false}
	labels, err := items.FindRange("label", &lower, &upper)
	if err != nil || fmt.Sprint(documentIDs(labels)) != "[a b]" {
		t.Fatalf("string range=%v err=%v", documentIDs(labels), err)
	}
	falseBound, trueBound := RangeBound{Value: false, Inclusive: true}, RangeBound{Value: true, Inclusive: true}
	enabled, err := items.FindRange("enabled", &falseBound, &trueBound)
	if err != nil || fmt.Sprint(documentIDs(enabled)) != "[a c b]" {
		t.Fatalf("boolean range=%v err=%v", documentIDs(enabled), err)
	}
	if _, err := items.FindRange("label", &RangeBound{Value: "beta"}, &RangeBound{Value: false}); !errors.Is(err, ErrInvalidCollection) {
		t.Fatalf("reversed cross-type bound error=%v", err)
	}
}

func TestConcurrentUniqueIndexClaimsHaveOneWinner(t *testing.T) {
	store, _ := openTestStore(t)
	users, err := Open(store, "users", []Index{{Field: "username", Unique: true}})
	if err != nil {
		t.Fatal(err)
	}
	const workers = 16
	var wg sync.WaitGroup
	var mu sync.Mutex
	winners := 0
	var unexpected []error
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, err := users.Put(fmt.Sprintf("claim-%d", i), fmt.Sprintf("u%d", i), json.RawMessage(`{"username":"same"}`))
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				winners++
			case errors.Is(err, ErrDuplicateValue):
			default:
				unexpected = append(unexpected, err)
			}
		}(i)
	}
	wg.Wait()
	if winners != 1 || len(unexpected) != 0 {
		t.Fatalf("winners=%d unexpected=%v", winners, unexpected)
	}
}

func TestDeleteRemovesDocumentAndIndexes(t *testing.T) {
	store, _ := openTestStore(t)
	items, err := Open(store, "items", []Index{{Field: "code", Unique: true}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := items.Put("create", "item-1", json.RawMessage(`{"code":"tea"}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := items.Delete("delete", "item-1"); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := items.Get("item-1"); err != nil || ok {
		t.Fatalf("deleted document ok=%v err=%v", ok, err)
	}
	if _, err := items.Put("reuse", "item-2", json.RawMessage(`{"code":"tea"}`)); err != nil {
		t.Fatalf("unique value was not released by delete: %v", err)
	}
	if _, err := items.Delete("delete-missing", "item-1"); !errors.Is(err, ErrDocumentNotFound) {
		t.Fatalf("missing delete error=%v", err)
	}
}

func TestCompareAndSwapVersionsAndDeleteRecreateAvoidsABA(t *testing.T) {
	store, path := openTestStore(t)
	items, err := Open(store, "items", []Index{{Field: "code", Unique: true}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := items.CompareAndSwap("create", "item", 0, json.RawMessage(`{"code":"tea","count":1}`)); err != nil {
		t.Fatal(err)
	}
	document, found, err := items.Get("item")
	if err != nil || !found || document.Version != 1 {
		t.Fatalf("created document=%+v found=%v err=%v", document, found, err)
	}
	if _, err := items.CompareAndSwap("stale", "item", 0, json.RawMessage(`{"code":"tea","count":2}`)); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("stale compare-and-swap error=%v", err)
	}
	if _, err := items.CompareAndSwap("update", "item", 1, json.RawMessage(`{"code":"tea","count":2}`)); err != nil {
		t.Fatal(err)
	}
	updated, found, err := items.Get("item")
	if err != nil || !found || updated.Version != 2 {
		t.Fatalf("updated document=%+v found=%v err=%v", updated, found, err)
	}
	expected := uint64(2)
	if _, err := items.Apply("delete", []Operation{{ID: "item", Delete: true, ExpectedVersion: &expected}}); err != nil {
		t.Fatal(err)
	}
	if _, err := items.CompareAndSwap("recreate", "item", 0, json.RawMessage(`{"code":"tea","count":3}`)); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("recreate with stale absent version error=%v", err)
	}
	if _, err := items.Put("recreate-unconditional", "item", json.RawMessage(`{"code":"tea","count":3}`)); err != nil {
		t.Fatal(err)
	}
	recreated, found, err := items.Get("item")
	if err != nil || !found || recreated.Version != 4 {
		t.Fatalf("recreated document=%+v found=%v err=%v", recreated, found, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := storage.Open(path, testDocumentKey())
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	items, err = Open(reopened, "items", []Index{{Field: "code", Unique: true}})
	if err != nil {
		t.Fatal(err)
	}
	reopenedDocument, found, err := items.Get("item")
	if err != nil || !found || reopenedDocument.Version != recreated.Version {
		t.Fatalf("reopened document=%+v found=%v err=%v", reopenedDocument, found, err)
	}
}

func TestConcurrentCompareAndSwapHasOneWinner(t *testing.T) {
	store, _ := openTestStore(t)
	items, err := Open(store, "items", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := items.CompareAndSwap("create", "one", 0, json.RawMessage(`{"value":0}`)); err != nil {
		t.Fatal(err)
	}
	const workers = 16
	var wg sync.WaitGroup
	var mu sync.Mutex
	winners := 0
	var unexpected []error
	for i := range workers {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, err := items.CompareAndSwap(fmt.Sprintf("cas-%d", i), "one", 1, json.RawMessage(fmt.Sprintf(`{"value":%d}`, i+1)))
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				winners++
			case errors.Is(err, ErrVersionConflict):
			default:
				unexpected = append(unexpected, err)
			}
		}(i)
	}
	wg.Wait()
	if winners != 1 || len(unexpected) != 0 {
		t.Fatalf("CAS winners=%d unexpected=%v", winners, unexpected)
	}
}

func TestApplySwapsUniqueValuesAtomicallyAndRejectsPartialBatch(t *testing.T) {
	store, _ := openTestStore(t)
	users, err := Open(store, "users", []Index{{Field: "username", Unique: true}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := users.Put("seed-a", "a", json.RawMessage(`{"username":"alice"}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := users.Put("seed-b", "b", json.RawMessage(`{"username":"bob"}`)); err != nil {
		t.Fatal(err)
	}
	before, err := store.Stats()
	if err != nil {
		t.Fatal(err)
	}
	ops := []Operation{
		{ID: "a", Data: json.RawMessage(`{"username":"bob"}`)},
		{ID: "b", Data: json.RawMessage(`{"username":"alice"}`)},
	}
	receipt, err := users.Apply("swap-accounts", ops)
	if err != nil {
		t.Fatal(err)
	}
	after, err := store.Stats()
	if err != nil || after.Sequence != before.Sequence+1 || receipt.Sequence != after.Sequence {
		t.Fatalf("batch stats before=%+v after=%+v receipt=%+v err=%v", before, after, receipt, err)
	}
	for _, expected := range []struct{ username, id string }{{"alice", "b"}, {"bob", "a"}} {
		found, err := users.Find("username", expected.username)
		if err != nil || len(found) != 1 || found[0].ID != expected.id {
			t.Fatalf("username %q query=%+v err=%v", expected.username, found, err)
		}
	}
	duplicate, err := users.Apply("swap-accounts", ops)
	if err != nil || !duplicate.Duplicate || duplicate.Sequence != receipt.Sequence {
		t.Fatalf("repeated batch receipt=%+v err=%v", duplicate, err)
	}
	before, _ = store.Stats()
	_, err = users.Apply("conflicting-batch", []Operation{
		{ID: "a", Data: json.RawMessage(`{"username":"same"}`)},
		{ID: "b", Data: json.RawMessage(`{"username":"same"}`)},
	})
	if !errors.Is(err, ErrDuplicateValue) {
		t.Fatalf("conflicting batch error=%v", err)
	}
	after, _ = store.Stats()
	if after.Sequence != before.Sequence {
		t.Fatalf("rejected batch partially committed: before=%d after=%d", before.Sequence, after.Sequence)
	}
}

func TestRejectsInvalidDocumentsAndIndexValues(t *testing.T) {
	store, _ := openTestStore(t)
	items, err := Open(store, "items", []Index{{Field: "name", Unique: true}})
	if err != nil {
		t.Fatal(err)
	}
	for _, raw := range []string{`[]`, `null`, `{"name":{}}`, `{"name":"too-long"} trailing`, `{"name":"first","name":"second"}`, `{"name":"ok","nested":{"x":1,"x":2}}`} {
		if _, err := items.Put("bad-"+fmt.Sprint(len(raw)), "item", json.RawMessage(raw)); err == nil {
			t.Fatalf("accepted invalid document %s", raw)
		}
	}
	if _, err := items.Find("not-indexed", "x"); !errors.Is(err, ErrInvalidCollection) {
		t.Fatalf("unknown index error=%v", err)
	}
}
