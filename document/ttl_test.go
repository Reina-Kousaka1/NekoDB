package document

import (
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

func TestCollectionTTLVisibilityPersistenceAndCleanup(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "ttl.wal")
	store, err := storage.Open(path, testDocumentKey())
	if err != nil {
		t.Fatal(err)
	}
	items, err := Open(store, "sessions", []Index{{Field: "token", Unique: true}})
	if err != nil {
		t.Fatal(err)
	}
	expiresAt := time.Now().Add(time.Hour).UTC()
	if _, err := items.PutWithTTL("put-session", "session-1", json.RawMessage(`{"token":"abc","value":1}`), expiresAt); err != nil {
		t.Fatal(err)
	}
	current, found, err := items.Get("session-1")
	if err != nil || !found || current.ExpiresAt == nil || !current.ExpiresAt.Equal(expiresAt) {
		t.Fatalf("live TTL document=%+v found=%v err=%v", current, found, err)
	}
	if removed, err := items.deleteExpiredAt("too-early", time.Now(), 1); err != nil || removed != 0 {
		t.Fatalf("early expiration cleanup removed=%d err=%v", removed, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = storage.Open(path, testDocumentKey())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	items, err = Open(store, "sessions", []Index{{Field: "token", Unique: true}})
	if err != nil {
		t.Fatal(err)
	}
	expiredAt := expiresAt.Add(time.Millisecond)
	if _, found, err := items.getAt("session-1", expiredAt); err != nil || found {
		t.Fatalf("expired document visible=%v err=%v", found, err)
	}
	if _, err := store.Commit("expire-session-for-test", []storage.Mutation{{
		Key: expirationKey("sessions", "session-1"), Value: []byte(time.Now().Add(-time.Millisecond).UTC().Format(time.RFC3339Nano)),
	}}); err != nil {
		t.Fatal(err)
	}
	if found, err := items.Find("token", "abc"); err != nil || len(found) != 0 {
		t.Fatalf("expired indexed document results=%v err=%v", documentIDs(found), err)
	}
	if removed, err := items.DeleteExpired("cleanup-session", 1); err != nil || removed != 1 {
		t.Fatalf("cleanup removed=%d err=%v", removed, err)
	}
	if _, err := items.Put("reuse-id", "session-1", json.RawMessage(`{"token":"abc","value":2}`)); err != nil {
		t.Fatalf("deleted expired ID could not be recreated: %v", err)
	}
	if document, found, err := items.Get("session-1"); err != nil || !found || document.ExpiresAt != nil || document.Version != 3 {
		t.Fatalf("recreated document=%+v found=%v err=%v", document, found, err)
	}
}

func TestExpiredUniqueOwnerCanBeReclaimedAndCleanupPreservesNewOwner(t *testing.T) {
	store, _ := openTestStore(t)
	items, err := Open(store, "users", []Index{{Field: "handle", Unique: true}})
	if err != nil {
		t.Fatal(err)
	}
	expiresAt := time.Now().Add(time.Hour).UTC()
	if _, err := items.PutWithTTL("old-owner", "user-old", json.RawMessage(`{"handle":"mooncat"}`), expiresAt); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit("expire-old-owner-for-test", []storage.Mutation{{
		Key: expirationKey("users", "user-old"), Value: []byte(time.Now().Add(-time.Second).UTC().Format(time.RFC3339Nano)),
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := items.Put("new-owner", "user-new", json.RawMessage(`{"handle":"mooncat"}`)); err != nil {
		t.Fatalf("expired unique owner blocked claim: %v", err)
	}
	if removed, err := items.DeleteExpired("remove-old", 1); err != nil || removed != 1 {
		t.Fatalf("expired owner cleanup removed=%d err=%v", removed, err)
	}
	found, err := items.Find("handle", "mooncat")
	if err != nil || len(found) != 1 || found[0].ID != "user-new" {
		t.Fatalf("new unique owner lost after old cleanup: matches=%v err=%v", documentIDs(found), err)
	}
}

func TestTTLValidationAndCorruptMetadataFailClosed(t *testing.T) {
	store, _ := openTestStore(t)
	items, err := Open(store, "sessions", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := items.PutWithTTL("past", "session", json.RawMessage(`{"value":1}`), time.Now().Add(-time.Second)); !errors.Is(err, ErrInvalidCollection) {
		t.Fatalf("past TTL error=%v", err)
	}
	if _, err := items.Put("regular", "session", json.RawMessage(`{"value":1}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit("inject-invalid-expiration", []storage.Mutation{{Key: expirationKey("sessions", "session"), Value: []byte("not-a-time")}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := items.Get("session"); !errors.Is(err, storage.ErrCorrupt) {
		t.Fatalf("corrupt TTL metadata Get error=%v", err)
	}
}

func TestExpiredOrphanIndexAndTTLMetadataFailClosed(t *testing.T) {
	store, _ := openTestStore(t)
	items, err := Open(store, "sessions", []Index{{Field: "token"}})
	if err != nil {
		t.Fatal(err)
	}
	value, err := scalarValue("orphan-token")
	if err != nil {
		t.Fatal(err)
	}
	expired := time.Now().Add(-time.Second).UTC().Format(time.RFC3339Nano)
	_, err = store.Commit("inject-orphan-records", []storage.Mutation{
		{Key: indexPrefix("sessions", "token", value) + "missing-session", Value: []byte("missing-session")},
		{Key: expirationKey("sessions", "missing-session"), Value: []byte(expired)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := items.Find("token", "orphan-token"); !errors.Is(err, storage.ErrCorrupt) {
		t.Fatalf("Find error for expired orphan=%v", err)
	}
	if _, err := items.deleteExpiredAt("cleanup-orphan", time.Now().UTC(), 1); !errors.Is(err, storage.ErrCorrupt) {
		t.Fatalf("cleanup error for expired orphan=%v", err)
	}
}
