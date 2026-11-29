package datatype

import (
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"sync"
	"testing"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

func TestSortedSetOrderingRangeReplayAndRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sorted-set.wal")
	key := []byte("0123456789abcdef0123456789abcdef")
	store, err := storage.Open(path, key)
	if err != nil {
		t.Fatal(err)
	}
	sets, _ := NewSortedSets(store)
	for _, item := range []struct {
		id, member string
		score      int64
	}{
		{"add-b", "b", 5}, {"add-a", "a", 5}, {"add-c", "c", -2},
	} {
		if changed, _, err := sets.Add(item.id, "app/tori/guild/7/rank", item.member, item.score); err != nil || !changed {
			t.Fatalf("Add(%s) changed=%v err=%v", item.member, changed, err)
		}
	}
	want := []SortedSetEntry{{"c", -2}, {"a", 5}, {"b", 5}}
	got, err := sets.Members("app/tori/guild/7/rank")
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("members=%+v err=%v", got, err)
	}
	changed, _, err := sets.Add("update-a", "app/tori/guild/7/rank", "a", 9)
	if err != nil || !changed {
		t.Fatalf("update changed=%v err=%v", changed, err)
	}
	changed, receipt, err := sets.Add("update-a", "app/tori/guild/7/rank", "a", 9)
	if err != nil || !changed || !receipt.Duplicate {
		t.Fatalf("replay changed=%v receipt=%+v err=%v", changed, receipt, err)
	}
	if _, _, err := sets.Add("update-a", "app/tori/guild/7/rank", "a", 10); !errors.Is(err, storage.ErrIdempotencyConflict) {
		t.Fatalf("changed replay error=%v", err)
	}
	min, max := int64(5), int64(9)
	got, err = sets.Range("app/tori/guild/7/rank", &min, &max, 2)
	if err != nil || !reflect.DeepEqual(got, []SortedSetEntry{{"b", 5}, {"a", 9}}) {
		t.Fatalf("range=%+v err=%v", got, err)
	}
	if _, err := sets.Range("app/tori/guild/7/rank", nil, nil, 2); !errors.Is(err, ErrSortedSetLimit) {
		t.Fatalf("truncated range error=%v", err)
	}
	if score, exists, err := sets.Score("app/tori/guild/7/rank", "a"); err != nil || !exists || score != 9 {
		t.Fatalf("score=%d exists=%v err=%v", score, exists, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = storage.Open(path, key)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	sets, _ = NewSortedSets(store)
	got, err = sets.Members("app/tori/guild/7/rank")
	if err != nil || !reflect.DeepEqual(got, []SortedSetEntry{{"c", -2}, {"b", 5}, {"a", 9}}) {
		t.Fatalf("reopened members=%+v err=%v", got, err)
	}
	changed, receipt, err = sets.Add("update-a", "app/tori/guild/7/rank", "a", 9)
	if err != nil || !changed || !receipt.Duplicate {
		t.Fatalf("reopened replay changed=%v receipt=%+v err=%v", changed, receipt, err)
	}
}

func TestSortedSetGuildIsolationAndConcurrentUpdates(t *testing.T) {
	store, err := storage.Open(filepath.Join(t.TempDir(), "sorted-set.wal"), []byte("0123456789abcdef0123456789abcdef"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	sets, _ := NewSortedSets(store)
	const workers = 12
	var wait sync.WaitGroup
	errs := make(chan error, workers)
	for i := range workers {
		wait.Add(1)
		go func(i int) {
			defer wait.Done()
			_, _, addErr := sets.Add(fmt.Sprintf("add-%02d", i), "app/tori/guild/7/score", fmt.Sprintf("member-%02d", i), int64(i))
			errs <- addErr
		}(i)
	}
	wait.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	entries, err := sets.Members("app/tori/guild/7/score")
	if err != nil || len(entries) != workers {
		t.Fatalf("entries=%d err=%v", len(entries), err)
	}
	if other, err := sets.Members("app/tori/guild/8/score"); err != nil || len(other) != 0 {
		t.Fatalf("other guild entries=%v err=%v", other, err)
	}
}

func TestSortedSetBoundsAndCorruptRecordsFailClosed(t *testing.T) {
	store, err := storage.Open(filepath.Join(t.TempDir(), "sorted-set.wal"), []byte("0123456789abcdef0123456789abcdef"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	sets, _ := NewSortedSets(store)
	if _, _, err := sets.Add("bad-member", "guild/1/scores", string(make([]byte, maxSortedSetMember+1)), 1); !errors.Is(err, ErrInvalidSortedSetMember) {
		t.Fatalf("member bound error=%v", err)
	}
	entries := make([]SortedSetEntry, maxSortedSetMembers)
	for i := range entries {
		entries[i] = SortedSetEntry{Member: fmt.Sprintf("member-%03d", i), Score: int64(i)}
	}
	encoded, err := json.Marshal(entries)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit("seed-full-sorted-set", []storage.Mutation{{Key: sortedSetKey("guild/1/full"), Value: encoded}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := sets.Add("full-add", "guild/1/full", "extra", 1000); !errors.Is(err, ErrSortedSetLimit) {
		t.Fatalf("full set error=%v", err)
	}
	for name, record := range map[string]string{
		"unsorted":        `[{"member":"b","score":2},{"member":"a","score":1}]`,
		"duplicate":       `[{"member":"a","score":1},{"member":"a","score":2}]`,
		"duplicate-field": `[{"member":"a","member":"b","score":1}]`,
		"unknown":         `[{"member":"a","score":1,"extra":true}]`,
		"missing-score":   `[{"member":"a"}]`,
	} {
		if _, err := store.Commit("seed-"+name, []storage.Mutation{{Key: sortedSetKey("guild/1/" + name), Value: []byte(record)}}); err != nil {
			t.Fatal(err)
		}
		if _, err := sets.Members("guild/1/" + name); !errors.Is(err, ErrSortedSetCorrupt) {
			t.Errorf("%s record error=%v", name, err)
		}
	}
	min, max := int64(4), int64(3)
	if _, err := sets.Range("guild/1/full", &min, &max, 4); !errors.Is(err, ErrInvalidSortedSetRange) {
		t.Fatalf("invalid range error=%v", err)
	}
}

func FuzzDecodeSortedSet(f *testing.F) {
	f.Add([]byte(`[{"member":"bell","score":3}]`))
	f.Add([]byte(`[{"member":"a","member":"b","score":1}]`))
	f.Add([]byte(`[]`))
	f.Add([]byte(`null`))
	f.Fuzz(func(t *testing.T, encoded []byte) {
		if len(encoded) > maxSortedSetBytes+1 {
			t.Skip()
		}
		_, _ = decodeSortedSet(encoded)
	})
}
