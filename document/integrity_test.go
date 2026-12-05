package document

import (
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

func TestVerifyIndexesChecksEveryIndexWithoutWriting(t *testing.T) {
	store, _ := openTestStore(t)
	collection, err := Open(store, "products", []Index{
		{Field: "color"},
		{Field: "score", Range: true},
		{Field: "sku", Unique: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range []struct{ id, document string }{
		{"item-a", `{"color":"rose","score":2,"sku":"tea"}`},
		{"item-b", `{"color":"gold","score":10,"sku":"cake"}`},
	} {
		if _, err := collection.Put("put-"+item.id, item.id, json.RawMessage(item.document)); err != nil {
			t.Fatal(err)
		}
	}
	before, err := store.Stats()
	if err != nil {
		t.Fatal(err)
	}
	stats, err := collection.VerifyIndexes()
	if err != nil || stats != (IndexStats{Documents: 2, SecondaryEntries: 6, UniqueEntries: 2, RangeEntries: 2}) {
		t.Fatalf("verified index stats=%+v err=%v", stats, err)
	}
	after, err := store.Stats()
	if err != nil || after.Sequence != before.Sequence {
		t.Fatalf("index verification wrote to the store: before=%+v after=%+v err=%v", before, after, err)
	}
}

func TestVerifyAllIndexesScansBeyondOnePage(t *testing.T) {
	store, _ := openTestStore(t)
	collection, err := Open(store, "records", []Index{{Field: "name", Unique: true}})
	if err != nil {
		t.Fatal(err)
	}
	const documentCount = 1_001
	for offset := 0; offset < documentCount; offset += 48 {
		end := min(offset+48, documentCount)
		operations := make([]Operation, 0, end-offset)
		for index := offset; index < end; index++ {
			id := fmt.Sprintf("record-%04d", index)
			operations = append(operations, Operation{ID: id, Data: json.RawMessage(fmt.Sprintf(`{"name":%q}`, id))})
		}
		if _, err := collection.Apply(fmt.Sprintf("seed-%04d", offset), operations); err != nil {
			t.Fatal(err)
		}
	}
	stats, err := VerifyAllIndexes(store)
	if err != nil || stats != (IndexCatalogStats{Collections: 1, Documents: documentCount, SecondaryEntries: documentCount, UniqueEntries: documentCount}) {
		t.Fatalf("multi-page integrity stats=%+v err=%v", stats, err)
	}
}

func TestVerifyAllIndexesChecksMultipleCollectionsInOneCatalog(t *testing.T) {
	store, _ := openTestStore(t)
	products, err := Open(store, "products", []Index{{Field: "sku", Unique: true}, {Field: "price", Range: true}})
	if err != nil {
		t.Fatal(err)
	}
	profiles, err := OpenWithConstraints(store, "profiles", []Index{{Field: "active"}},
		[]FieldConstraint{{Field: "active", Type: FieldBoolean, Required: true}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := products.Put("product-one", "one", json.RawMessage(`{"sku":"tea","price":12}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := profiles.Put("profile-one", "one", json.RawMessage(`{"active":true}`)); err != nil {
		t.Fatal(err)
	}
	want := IndexCatalogStats{Collections: 2, Documents: 2, SecondaryEntries: 3, UniqueEntries: 1, RangeEntries: 1}
	if stats, err := VerifyAllIndexes(store); err != nil || stats != want {
		t.Fatalf("multi-collection index verification stats=%+v err=%v, want %+v", stats, err, want)
	}
	active, err := scalarValue(true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit("damage-second-collection-index", []storage.Mutation{{
		Key: indexPrefix("profiles", "active", active) + "ghost", Value: []byte("ghost"),
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyAllIndexes(store); !errors.Is(err, ErrIndexCorrupt) {
		t.Fatalf("catalog verifier missed corruption in a later collection: %v", err)
	}
}

func TestVerifyAllIndexesRemainsConsistentDuringConcurrentWrites(t *testing.T) {
	store, _ := openTestStore(t)
	collection, err := Open(store, "events", []Index{
		{Field: "kind"},
		{Field: "sequence", Range: true},
		{Field: "event_id", Unique: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	const writes = 96
	start := make(chan struct{})
	writerDone := make(chan error, 1)
	go func() {
		<-start
		for i := 0; i < writes; i++ {
			id := fmt.Sprintf("event-%03d", i)
			payload := json.RawMessage(fmt.Sprintf(`{"kind":"test","sequence":%d,"event_id":%q}`, i, id))
			if _, err := collection.Put("write-"+id, id, payload); err != nil {
				writerDone <- err
				return
			}
		}
		writerDone <- nil
	}()
	close(start)
	for i := 0; i < writes; i++ {
		stats, err := VerifyAllIndexes(store)
		if err != nil {
			t.Fatalf("catalog verification %d during writes: %v", i, err)
		}
		if stats.SecondaryEntries != stats.Documents*3 ||
			stats.UniqueEntries != stats.Documents || stats.RangeEntries != stats.Documents {
			t.Fatalf("inconsistent catalog snapshot during writes: %+v", stats)
		}
	}
	if err := <-writerDone; err != nil {
		t.Fatalf("concurrent collection writer: %v", err)
	}
	stats, err := VerifyAllIndexes(store)
	if err != nil || stats.Documents != writes {
		t.Fatalf("final catalog verification stats=%+v err=%v", stats, err)
	}
}

func TestVerifyIndexesRejectsMissingAndStaleEntries(t *testing.T) {
	tests := []struct {
		name   string
		damage func(*testing.T, *storage.Store)
	}{
		{
			name: "missing secondary entry",
			damage: func(t *testing.T, store *storage.Store) {
				value, _ := scalarValue("rose")
				commitIntegrityDamage(t, store, "damage-secondary", storage.Mutation{
					Key: indexPrefix("products", "color", value) + "item-a", Delete: true,
				})
			},
		},
		{
			name: "stale secondary entry",
			damage: func(t *testing.T, store *storage.Store) {
				value, _ := scalarValue("hidden")
				commitIntegrityDamage(t, store, "damage-stale-secondary", storage.Mutation{
					Key: indexPrefix("products", "color", value) + "ghost", Value: []byte("ghost"),
				})
			},
		},
		{
			name: "incorrect unique owner",
			damage: func(t *testing.T, store *storage.Store) {
				value, _ := scalarValue("tea")
				commitIntegrityDamage(t, store, "damage-unique", storage.Mutation{
					Key: uniqueKey("products", "sku", value), Value: []byte("item-b"),
				})
			},
		},
		{
			name: "stale unique entry",
			damage: func(t *testing.T, store *storage.Store) {
				value, _ := scalarValue("ghost")
				commitIntegrityDamage(t, store, "damage-stale-unique", storage.Mutation{
					Key: uniqueKey("products", "sku", value), Value: []byte("ghost"),
				})
			},
		},
		{
			name: "stale range entry",
			damage: func(t *testing.T, store *storage.Store) {
				ordered, _ := orderedScalar(json.Number("7"))
				commitIntegrityDamage(t, store, "damage-range", storage.Mutation{
					Key: rangeIndexPrefix("products", "score") + ordered + "/ghost", Value: []byte("ghost"),
				})
			},
		},
		{
			name: "undeclared secondary index",
			damage: func(t *testing.T, store *storage.Store) {
				value, _ := scalarValue("hidden")
				commitIntegrityDamage(t, store, "damage-unknown", storage.Mutation{
					Key: indexPrefix("products", "unknown", value) + "item-a", Value: []byte("item-a"),
				})
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			store, err := storage.Open(filepath.Join(t.TempDir(), "integrity.wal"), testDocumentKey())
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			collection, err := Open(store, "products", []Index{
				{Field: "color"},
				{Field: "score", Range: true},
				{Field: "sku", Unique: true},
			})
			if err != nil {
				t.Fatal(err)
			}
			for _, item := range []struct{ id, document string }{
				{"item-a", `{"color":"rose","score":2,"sku":"tea"}`},
				{"item-b", `{"color":"gold","score":10,"sku":"cake"}`},
			} {
				if _, err := collection.Put("put-"+item.id, item.id, json.RawMessage(item.document)); err != nil {
					t.Fatal(err)
				}
			}
			test.damage(t, store)
			before, err := store.Stats()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := collection.VerifyIndexes(); !errors.Is(err, ErrIndexCorrupt) {
				t.Fatalf("corrupt index error=%v", err)
			}
			after, err := store.Stats()
			if err != nil || after.Sequence != before.Sequence {
				t.Fatalf("failed verification wrote to store: before=%+v after=%+v err=%v", before, after, err)
			}
		})
	}
}

func TestVerifyAllIndexesRejectsDataWithoutADeclaredCollection(t *testing.T) {
	store, _ := openTestStore(t)
	products, err := Open(store, "products", []Index{{Field: "sku", Unique: true}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := products.Put("product-1", "item-1", json.RawMessage(`{"sku":"tea"}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit("orphan-document", []storage.Mutation{{
		Key: "_doc/orphan/item-1", Value: []byte(`{"guild_id":"guild-1"}`),
	}}); err != nil {
		t.Fatal(err)
	}
	if stats, err := products.VerifyIndexes(); err != nil || stats.Documents != 1 || stats.UniqueEntries != 1 {
		t.Fatalf("collection-local verification stats=%+v err=%v", stats, err)
	}
	before, err := store.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyAllIndexes(store); !errors.Is(err, ErrSchemaMismatch) {
		t.Fatalf("orphan document verification error=%v", err)
	}
	after, err := store.Stats()
	if err != nil || after.Sequence != before.Sequence {
		t.Fatalf("read-only integrity verification changed store before=%+v after=%+v err=%v", before, after, err)
	}
}

func TestRebuildIndexesOfflineRepairsEveryIndexKindAndSurvivesReopen(t *testing.T) {
	store, path := openTestStore(t)
	collection, err := Open(store, "products", []Index{
		{Field: "color"}, {Field: "score", Range: true}, {Field: "sku", Unique: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range []struct{ id, document string }{
		{"item-a", `{"color":"rose","score":2,"sku":"tea"}`},
		{"item-b", `{"color":"gold","score":10,"sku":"cake"}`},
	} {
		if _, err := collection.Put("put-"+item.id, item.id, json.RawMessage(item.document)); err != nil {
			t.Fatal(err)
		}
	}
	rose, _ := scalarValue("rose")
	tea, _ := scalarValue("tea")
	seven, _ := orderedScalar(json.Number("7"))
	commitIntegrityDamage(t, store, "damage-rebuild", storage.Mutation{Key: indexPrefix("products", "color", rose) + "item-a", Delete: true})
	commitIntegrityDamage(t, store, "damage-rebuild-unique", storage.Mutation{Key: uniqueKey("products", "sku", tea), Value: []byte("item-b")})
	commitIntegrityDamage(t, store, "damage-rebuild-range", storage.Mutation{Key: rangeIndexPrefix("products", "score") + seven + "/ghost", Value: []byte("ghost")})
	commitIntegrityDamage(t, store, "damage-rebuild-unknown", storage.Mutation{Key: "_idx/products/unknown/value/ghost", Value: []byte("ghost")})
	if _, err := VerifyAllIndexes(store); !errors.Is(err, ErrIndexCorrupt) {
		t.Fatalf("damaged catalog verification error=%v", err)
	}

	rebuilt, err := RebuildIndexesOffline(store)
	if err != nil || rebuilt.Collections != 1 || rebuilt.Documents != 2 || rebuilt.ChangedEntries != 4 {
		t.Fatalf("rebuild stats=%+v err=%v", rebuilt, err)
	}
	verified, err := VerifyAllIndexes(store)
	if err != nil || verified != (IndexCatalogStats{Collections: 1, Documents: 2, SecondaryEntries: 6, UniqueEntries: 2, RangeEntries: 2}) {
		t.Fatalf("verified catalog=%+v err=%v", verified, err)
	}
	colorMatches, err := collection.Find("color", "rose")
	if err != nil || len(colorMatches) != 1 || colorMatches[0].ID != "item-a" {
		t.Fatalf("secondary lookup after rebuild=%+v err=%v", colorMatches, err)
	}
	rangeMatches, err := collection.FindRange("score", &RangeBound{Value: json.Number("2"), Inclusive: true}, nil)
	if err != nil || len(rangeMatches) != 2 || rangeMatches[0].ID != "item-a" {
		t.Fatalf("range lookup after rebuild=%+v err=%v", rangeMatches, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = storage.Open(path, testDocumentKey())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if verified, err := VerifyAllIndexes(store); err != nil || verified != (IndexCatalogStats{Collections: 1, Documents: 2, SecondaryEntries: 6, UniqueEntries: 2, RangeEntries: 2}) {
		t.Fatalf("reopened catalog=%+v err=%v", verified, err)
	}
}

func TestRebuildIndexesRejectsInvalidUniqueDocumentsBeforeWriting(t *testing.T) {
	store, _ := openTestStore(t)
	collection, err := Open(store, "products", []Index{{Field: "sku", Unique: true}})
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range []struct{ id, document string }{
		{"item-a", `{"sku":"tea"}`}, {"item-b", `{"sku":"cake"}`},
	} {
		if _, err := collection.Put("put-"+item.id, item.id, json.RawMessage(item.document)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.Commit("invalid-duplicate-documents", []storage.Mutation{
		{Key: documentKey("products", "item-b"), Value: []byte(`{"sku":"tea"}`)},
	}); err != nil {
		t.Fatal(err)
	}
	before, err := store.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := RebuildIndexesOffline(store); !errors.Is(err, ErrIndexCorrupt) {
		t.Fatalf("duplicate unique values rebuild error=%v", err)
	}
	after, err := store.Stats()
	if err != nil || after.Sequence != before.Sequence {
		t.Fatalf("invalid rebuild wrote before=%+v after=%+v err=%v", before, after, err)
	}
}

func TestRebuildIndexesRejectsOversizedCollectionBeforeWriting(t *testing.T) {
	store, _ := openTestStore(t)
	collection, err := Open(store, "products", []Index{{Field: "color"}, {Field: "kind"}})
	if err != nil {
		t.Fatal(err)
	}
	mutations := make([]storage.Mutation, 0, 260)
	for i := 0; i < 130; i++ {
		id := fmt.Sprintf("item-%03d", i)
		if _, err := collection.Put("put-"+id, id, json.RawMessage(`{"color":"blue","kind":"dress"}`)); err != nil {
			t.Fatal(err)
		}
		mutations = append(mutations,
			storage.Mutation{Key: "_idx/products/color/stale/" + id, Value: []byte(id)},
			storage.Mutation{Key: "_idx/products/kind/stale/" + id, Value: []byte(id)},
		)
	}
	if _, err := store.Commit("add-stale-indexes-a", mutations[:256]); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit("add-stale-indexes-b", mutations[256:]); err != nil {
		t.Fatal(err)
	}
	before, err := store.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := RebuildIndexesOffline(store); !errors.Is(err, ErrIndexRebuildTooLarge) {
		t.Fatalf("oversized rebuild error=%v", err)
	}
	after, err := store.Stats()
	if err != nil || after.Sequence != before.Sequence {
		t.Fatalf("oversized rebuild wrote before=%+v after=%+v err=%v", before, after, err)
	}
}

func commitIntegrityDamage(t *testing.T, store *storage.Store, id string, mutation storage.Mutation) {
	t.Helper()
	if _, err := store.Commit(id, []storage.Mutation{mutation}); err != nil {
		t.Fatal(err)
	}
}
