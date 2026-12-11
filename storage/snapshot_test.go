package storage

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
)

func TestPrefixSnapshotIsStableAndDoesNotExposeStoreBuffers(t *testing.T) {
	store, err := Open(filepath.Join(t.TempDir(), "snapshot.wal"), testKey())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if _, err := store.Commit("first", []Mutation{{Key: "prefix/key", Value: []byte("first")}}); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	var snapshot []ValueSnapshot
	if err := store.View(func(tx ReadTx) error {
		var err error
		snapshot, err = tx.SnapshotPrefix(ctx, "prefix/", 1)
		return err
	}); err != nil || len(snapshot) != 1 || snapshot[0].Key != "prefix/key" {
		t.Fatalf("snapshot: %d entries, %v", len(snapshot), err)
	}
	snapshot[0].CopyValue(nil)[0] = 'X'
	if value, found, err := store.Get("prefix/key"); err != nil || !found || string(value) != "first" {
		t.Fatalf("caller changed store value: %q, %t, %v", value, found, err)
	}
	if _, err := store.Commit("second", []Mutation{
		{Key: "prefix/key", Value: []byte("second")},
		{Key: "prefix/other", Value: []byte("other")},
	}); err != nil {
		t.Fatal(err)
	}
	if got := snapshot[0].CopyValue(nil); string(got) != "first" {
		t.Fatalf("snapshot changed after commit: %q", got)
	}
	if err := store.View(func(tx ReadTx) error {
		_, err := tx.SnapshotPrefix(ctx, "prefix/", 1)
		return err
	}); !errors.Is(err, ErrLimit) {
		t.Fatalf("over limit: %v", err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := store.View(func(tx ReadTx) error {
		_, err := tx.SnapshotPrefix(canceled, "prefix/", 3)
		return err
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled: %v", err)
	}
}
