package datatype

import (
	"errors"
	"path/filepath"
	"sync"
	"testing"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

func FuzzDecodeHash(f *testing.F) {
	f.Add([]byte(`{"color":"Ymx1ZQ=="}`))
	f.Add([]byte(`{"field":"b25l","field":"dHdv"}`))
	f.Add([]byte(`[]`))
	f.Fuzz(func(t *testing.T, encoded []byte) {
		if len(encoded) > maxHashBytes+1 {
			t.Skip()
		}
		_, _ = decodeHash(encoded)
	})
}

func TestHashSetDeleteReplayAndRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hash.wal")
	key := []byte("0123456789abcdef0123456789abcdef")
	store, err := storage.Open(path, key)
	if err != nil {
		t.Fatal(err)
	}
	hashes, err := NewHashes(store)
	if err != nil {
		t.Fatal(err)
	}
	input := []byte("soft blue")
	receipt, err := hashes.Set("set-blue", "app/nekotori/guild/123/profile", "favorite-color", input)
	if err != nil || receipt.Duplicate {
		t.Fatalf("set receipt=%+v err=%v", receipt, err)
	}
	input[0] = 'X'
	value, exists, err := hashes.Get("app/nekotori/guild/123/profile", "favorite-color")
	if err != nil || !exists || string(value) != "soft blue" {
		t.Fatalf("get value=%q exists=%v err=%v", value, exists, err)
	}
	copyOfEntries, err := hashes.Entries("app/nekotori/guild/123/profile")
	if err != nil {
		t.Fatal(err)
	}
	copyOfEntries["favorite-color"][0] = 'X'
	if value, _, err := hashes.Get("app/nekotori/guild/123/profile", "favorite-color"); err != nil || string(value) != "soft blue" {
		t.Fatalf("mutating returned entries changed stored data: value=%q err=%v", value, err)
	}
	deleted, receipt, err := hashes.Delete("delete-absent", "app/nekotori/guild/123/profile", "not-present")
	if err != nil || deleted || receipt.Duplicate {
		t.Fatalf("absent delete deleted=%v receipt=%+v err=%v", deleted, receipt, err)
	}
	if _, err := hashes.Set("set-later", "app/nekotori/guild/123/profile", "not-present", []byte("later")); err != nil {
		t.Fatal(err)
	}
	deleted, receipt, err = hashes.Delete("delete-absent", "app/nekotori/guild/123/profile", "not-present")
	if err != nil || deleted || !receipt.Duplicate {
		t.Fatalf("absent delete replay deleted=%v receipt=%+v err=%v", deleted, receipt, err)
	}
	deleted, receipt, err = hashes.Delete("delete-blue", "app/nekotori/guild/123/profile", "favorite-color")
	if err != nil || !deleted || receipt.Duplicate {
		t.Fatalf("delete deleted=%v receipt=%+v err=%v", deleted, receipt, err)
	}
	if _, err := hashes.Set("set-again", "app/nekotori/guild/123/profile", "favorite-color", []byte("lavender")); err != nil {
		t.Fatal(err)
	}
	deleted, receipt, err = hashes.Delete("delete-blue", "app/nekotori/guild/123/profile", "favorite-color")
	if err != nil || !deleted || !receipt.Duplicate {
		t.Fatalf("delete replay deleted=%v receipt=%+v err=%v", deleted, receipt, err)
	}
	if _, _, err := hashes.Delete("delete-blue", "app/nekotori/guild/123/profile", "other-field"); !errors.Is(err, storage.ErrIdempotencyConflict) {
		t.Fatalf("changed delete replay err=%v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = storage.Open(path, key)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	hashes, _ = NewHashes(store)
	entries, err := hashes.Entries("app/nekotori/guild/123/profile")
	if err != nil || len(entries) != 2 || string(entries["favorite-color"]) != "lavender" || string(entries["not-present"]) != "later" {
		t.Fatalf("reopened entries=%v err=%v", entries, err)
	}
	deleted, receipt, err = hashes.Delete("delete-blue", "app/nekotori/guild/123/profile", "favorite-color")
	if err != nil || !deleted || !receipt.Duplicate {
		t.Fatalf("reopened delete replay deleted=%v receipt=%+v err=%v", deleted, receipt, err)
	}
}

func TestHashConcurrentFieldUpdatesAreAtomic(t *testing.T) {
	store, err := storage.Open(filepath.Join(t.TempDir(), "hash.wal"), []byte("0123456789abcdef0123456789abcdef"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	hashes, _ := NewHashes(store)
	const workers = 12
	var wait sync.WaitGroup
	errorsFound := make(chan error, workers)
	for i := range workers {
		wait.Add(1)
		go func(i int) {
			defer wait.Done()
			_, setErr := hashes.Set("field-"+string(rune('a'+i)), "guild/123/concurrent", "field-"+string(rune('a'+i)), []byte{byte(i)})
			errorsFound <- setErr
		}(i)
	}
	wait.Wait()
	close(errorsFound)
	for err := range errorsFound {
		if err != nil {
			t.Fatalf("concurrent set error=%v", err)
		}
	}
	entries, err := hashes.Entries("guild/123/concurrent")
	if err != nil || len(entries) != workers {
		t.Fatalf("concurrent entries=%v err=%v", entries, err)
	}
}

func TestHashBoundsAndCorruptValuesFailClosed(t *testing.T) {
	store, err := storage.Open(filepath.Join(t.TempDir(), "hash.wal"), []byte("0123456789abcdef0123456789abcdef"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	hashes, _ := NewHashes(store)
	if _, err := hashes.Set("too-large", "guild/123/hash", "value", make([]byte, maxHashValue+1)); !errors.Is(err, ErrHashLimit) {
		t.Fatalf("oversized hash value err=%v", err)
	}
	if _, err := hashes.Set("bad-field", "guild/123/hash", "bad\nfield", []byte("x")); !errors.Is(err, ErrInvalidHashField) {
		t.Fatalf("invalid field err=%v", err)
	}
	if _, err := store.Commit("corrupt-hash", []storage.Mutation{{Key: hashKey("guild/123/corrupt"), Value: []byte("not-json")}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := hashes.Get("guild/123/corrupt", "field"); !errors.Is(err, ErrHashCorrupt) {
		t.Fatalf("corrupt hash err=%v", err)
	}
	if _, err := store.Commit("duplicate-field-hash", []storage.Mutation{{Key: hashKey("guild/123/duplicate"),
		Value: []byte(`{"field":"b25l","field":"dHdv"}`)}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := hashes.Get("guild/123/duplicate", "field"); !errors.Is(err, ErrHashCorrupt) {
		t.Fatalf("duplicate-field hash err=%v", err)
	}
}
