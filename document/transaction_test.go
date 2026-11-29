package document

import (
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

func TestApplyAcrossCollectionsIsAtomicAndIdempotent(t *testing.T) {
	store, _ := openTestStore(t)
	users, err := Open(store, "users", []Index{{Field: "handle", Unique: true}})
	if err != nil {
		t.Fatal(err)
	}
	orders, err := Open(store, "orders", []Index{{Field: "code", Unique: true}})
	if err != nil {
		t.Fatal(err)
	}
	writes := []CollectionOperation{
		{Collection: orders, Operation: Operation{ID: "order-1", Data: json.RawMessage(`{"code":"A-1","status":"new"}`)}},
		{Collection: users, Operation: Operation{ID: "user-1", Data: json.RawMessage(`{"handle":"alice"}`)}},
	}
	first, err := ApplyAcrossCollections("multi-create-1", writes)
	if err != nil || first.Duplicate || first.Sequence == 0 {
		t.Fatalf("first multi-collection commit=%+v err=%v", first, err)
	}
	user, found, err := users.Get("user-1")
	if err != nil || !found || user.Version != 1 {
		t.Fatalf("user after commit=%+v found=%v err=%v", user, found, err)
	}
	order, found, err := orders.Get("order-1")
	if err != nil || !found || order.Version != 1 {
		t.Fatalf("order after commit=%+v found=%v err=%v", order, found, err)
	}
	replay, err := ApplyAcrossCollections("multi-create-1", writes)
	if err != nil || !replay.Duplicate || replay.Sequence != first.Sequence {
		t.Fatalf("multi-collection replay=%+v err=%v", replay, err)
	}
	changed := append([]CollectionOperation(nil), writes...)
	changed[0].Operation.Data = json.RawMessage(`{"code":"A-2","status":"new"}`)
	if _, err := ApplyAcrossCollections("multi-create-1", changed); !errors.Is(err, storage.ErrIdempotencyConflict) {
		t.Fatalf("changed transaction replay error=%v", err)
	}
	order, found, err = orders.Get("order-1")
	if err != nil || !found || string(order.Data) != `{"code":"A-1","status":"new"}` {
		t.Fatalf("changed replay altered committed order=%+v found=%v err=%v", order, found, err)
	}
}

func TestApplyAcrossCollectionsAbortsEveryWriteOnConstraintFailure(t *testing.T) {
	store, _ := openTestStore(t)
	users, err := Open(store, "members", []Index{{Field: "handle", Unique: true}})
	if err != nil {
		t.Fatal(err)
	}
	orders, err := Open(store, "orders", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := users.Put("seed-alice", "alice", json.RawMessage(`{"handle":"alice"}`)); err != nil {
		t.Fatal(err)
	}
	_, err = ApplyAcrossCollections("multi-duplicate-handle", []CollectionOperation{
		{Collection: users, Operation: Operation{ID: "bob", Data: json.RawMessage(`{"handle":"alice"}`)}},
		{Collection: orders, Operation: Operation{ID: "order-1", Data: json.RawMessage(`{"total":10}`)}},
	})
	if !errors.Is(err, ErrDuplicateValue) {
		t.Fatalf("unique conflict error=%v", err)
	}
	if _, found, err := orders.Get("order-1"); err != nil || found {
		t.Fatalf("order escaped failed transaction: found=%v err=%v", found, err)
	}
	if _, found, err := users.Get("bob"); err != nil || found {
		t.Fatalf("user escaped failed transaction: found=%v err=%v", found, err)
	}
}

func TestApplyAcrossCollectionsRejectsDuplicateIDsAndDifferentStores(t *testing.T) {
	store, _ := openTestStore(t)
	users, err := Open(store, "users", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ApplyAcrossCollections("duplicate-id", []CollectionOperation{
		{Collection: users, Operation: Operation{ID: "same", Data: json.RawMessage(`{"v":1}`)}},
		{Collection: users, Operation: Operation{ID: "same", Data: json.RawMessage(`{"v":2}`)}},
	}); !errors.Is(err, ErrInvalidCollection) {
		t.Fatalf("duplicate collection/document ID error=%v", err)
	}
	otherPath := filepath.Join(t.TempDir(), "other.wal")
	otherStore, err := storage.Open(otherPath, testDocumentKey())
	if err != nil {
		t.Fatal(err)
	}
	defer otherStore.Close()
	other, err := Open(otherStore, "other", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ApplyAcrossCollections("different-store", []CollectionOperation{
		{Collection: users, Operation: Operation{ID: "one", Data: json.RawMessage(`{"v":1}`)}},
		{Collection: other, Operation: Operation{ID: "two", Data: json.RawMessage(`{"v":2}`)}},
	}); !errors.Is(err, ErrInvalidCollection) {
		t.Fatalf("different-store transaction error=%v", err)
	}
}
