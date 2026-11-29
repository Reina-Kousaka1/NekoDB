package datatype

import (
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

func TestListEndsAndPopResultsSurviveReplayAndRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "list.wal")
	key := []byte("0123456789abcdef0123456789abcdef")
	store, err := storage.Open(path, key)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	lists, _ := NewLists(store)
	if _, err := lists.PushBack("push-a", "app/nekotori/guild/123/queue", []byte("A")); err != nil {
		t.Fatal(err)
	}
	if _, err := lists.PushBack("push-b", "app/nekotori/guild/123/queue", []byte("B")); err != nil {
		t.Fatal(err)
	}
	if _, err := lists.PushFront("push-z", "app/nekotori/guild/123/queue", []byte("Z")); err != nil {
		t.Fatal(err)
	}
	items, err := lists.Items("app/nekotori/guild/123/queue")
	if err != nil || len(items) != 3 || string(items[0]) != "Z" || string(items[1]) != "A" || string(items[2]) != "B" {
		t.Fatalf("list items=%q err=%v", items, err)
	}
	items[0][0] = 'X'
	current, err := lists.Items("app/nekotori/guild/123/queue")
	if err != nil || string(current[0]) != "Z" {
		t.Fatalf("mutating returned list changed stored data: %q err=%v", current, err)
	}
	value, present, receipt, err := lists.PopFront("pop-z", "app/nekotori/guild/123/queue")
	if err != nil || !present || string(value) != "Z" || receipt.Duplicate {
		t.Fatalf("pop front value=%q present=%v receipt=%+v err=%v", value, present, receipt, err)
	}
	if _, err := lists.PushFront("later-z", "app/nekotori/guild/123/queue", []byte("later")); err != nil {
		t.Fatal(err)
	}
	value, present, receipt, err = lists.PopFront("pop-z", "app/nekotori/guild/123/queue")
	if err != nil || !present || string(value) != "Z" || !receipt.Duplicate {
		t.Fatalf("pop replay value=%q present=%v receipt=%+v err=%v", value, present, receipt, err)
	}
	value, present, _, err = lists.PopBack("pop-b", "app/nekotori/guild/123/queue")
	if err != nil || !present || string(value) != "B" {
		t.Fatalf("pop back value=%q present=%v err=%v", value, present, err)
	}
	if _, _, _, err := lists.PopFront("pop-z", "app/nekotori/guild/123/other"); !errors.Is(err, storage.ErrIdempotencyConflict) {
		t.Fatalf("changed pop request error=%v", err)
	}
	value, present, receipt, err = lists.PopFront("pop-empty", "app/nekotori/guild/123/empty-queue")
	if err != nil || present || len(value) != 0 || receipt.Duplicate {
		t.Fatalf("empty pop value=%q present=%v receipt=%+v err=%v", value, present, receipt, err)
	}
	if _, err := lists.PushBack("push-later", "app/nekotori/guild/123/empty-queue", []byte("new")); err != nil {
		t.Fatal(err)
	}
	value, present, receipt, err = lists.PopFront("pop-empty", "app/nekotori/guild/123/empty-queue")
	if err != nil || present || len(value) != 0 || !receipt.Duplicate {
		t.Fatalf("empty pop replay value=%q present=%v receipt=%+v err=%v", value, present, receipt, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = storage.Open(path, key)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	defer store.Close()
	lists, _ = NewLists(store)
	value, present, receipt, err = lists.PopFront("pop-z", "app/nekotori/guild/123/queue")
	if err != nil || !present || string(value) != "Z" || !receipt.Duplicate {
		t.Fatalf("reopened pop replay value=%q present=%v receipt=%+v err=%v", value, present, receipt, err)
	}
}

func TestListConcurrentPushesPreserveEveryItem(t *testing.T) {
	store, err := storage.Open(filepath.Join(t.TempDir(), "list.wal"), []byte("0123456789abcdef0123456789abcdef"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	lists, _ := NewLists(store)
	const workers = 12
	var wait sync.WaitGroup
	errorsFound := make(chan error, workers)
	for i := range workers {
		wait.Add(1)
		go func(i int) {
			defer wait.Done()
			_, pushErr := lists.PushBack(fmt.Sprintf("parallel-%02d", i), "guild/123/parallel", []byte(fmt.Sprintf("item-%02d", i)))
			errorsFound <- pushErr
		}(i)
	}
	wait.Wait()
	close(errorsFound)
	for err := range errorsFound {
		if err != nil {
			t.Fatalf("concurrent push error=%v", err)
		}
	}
	items, err := lists.Items("guild/123/parallel")
	if err != nil || len(items) != workers {
		t.Fatalf("concurrent list items=%q err=%v", items, err)
	}
	seen := make(map[string]bool)
	for _, item := range items {
		seen[string(item)] = true
	}
	for i := range workers {
		if !seen[fmt.Sprintf("item-%02d", i)] {
			t.Errorf("concurrent push lost item-%02d", i)
		}
	}
}

func TestListBoundsAndCorruptionFailClosed(t *testing.T) {
	store, err := storage.Open(filepath.Join(t.TempDir(), "list.wal"), []byte("0123456789abcdef0123456789abcdef"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	lists, _ := NewLists(store)
	if _, err := lists.PushBack("large-item", "guild/123/list", make([]byte, maxListItemBytes+1)); !errors.Is(err, ErrListItemLimit) {
		t.Fatalf("large item error=%v", err)
	}
	full := make([][]byte, maxListItems)
	for i := range full {
		full[i] = []byte(fmt.Sprintf("item-%03d", i))
	}
	encoded, err := encodeList(full)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit("seed-full-list", []storage.Mutation{{Key: listKey("guild/123/full"), Value: encoded}}); err != nil {
		t.Fatal(err)
	}
	if _, err := lists.PushBack("full-list-push", "guild/123/full", []byte("extra")); !errors.Is(err, ErrListLimit) {
		t.Fatalf("full list error=%v", err)
	}
	if _, err := store.Commit("seed-corrupt-list", []storage.Mutation{{Key: listKey("guild/123/corrupt"), Value: []byte(`not-json`)}}); err != nil {
		t.Fatal(err)
	}
	if _, err := lists.Items("guild/123/corrupt"); !errors.Is(err, ErrListCorrupt) {
		t.Fatalf("corrupt list error=%v", err)
	}
}

func FuzzDecodeList(f *testing.F) {
	f.Add([]byte(`["YQ==","Yg=="]`))
	f.Add([]byte(`[]`))
	f.Add([]byte(`null`))
	f.Fuzz(func(t *testing.T, encoded []byte) {
		if len(encoded) > maxListBytes+1 {
			t.Skip()
		}
		_, _ = decodeList(encoded)
	})
}
