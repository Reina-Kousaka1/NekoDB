package datatype

import (
	"errors"
	"math"
	"path/filepath"
	"sync"
	"testing"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

func TestCounterAddIsAtomicIdempotentAndPersistent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "counter.wal")
	key := []byte("0123456789abcdef0123456789abcdef")
	store, err := storage.Open(path, key)
	if err != nil {
		t.Fatal(err)
	}
	counters, err := NewCounters(store)
	if err != nil {
		t.Fatal(err)
	}
	value, receipt, err := counters.Add("request-first", "app/demo/guild/123/visits", 3)
	if err != nil || value != 3 || receipt.Duplicate {
		t.Fatalf("first add value=%d receipt=%+v err=%v", value, receipt, err)
	}
	if value, _, err := counters.Add("request-second", "app/demo/guild/123/visits", 4); err != nil || value != 7 {
		t.Fatalf("second add value=%d err=%v", value, err)
	}
	value, receipt, err = counters.Add("request-first", "app/demo/guild/123/visits", 3)
	if err != nil || value != 3 || !receipt.Duplicate {
		t.Fatalf("replay value=%d receipt=%+v err=%v", value, receipt, err)
	}
	if _, _, err := counters.Add("request-first", "app/demo/guild/123/visits", 5); !errors.Is(err, storage.ErrIdempotencyConflict) {
		t.Fatalf("changed replay error=%v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = storage.Open(path, key)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	counters, _ = NewCounters(store)
	if value, exists, err := counters.Get("app/demo/guild/123/visits"); err != nil || !exists || value != 7 {
		t.Fatalf("reopened counter value=%d exists=%v err=%v", value, exists, err)
	}
	value, receipt, err = counters.Add("request-first", "app/demo/guild/123/visits", 3)
	if err != nil || value != 3 || !receipt.Duplicate {
		t.Fatalf("reopened replay value=%d receipt=%+v err=%v", value, receipt, err)
	}
}

func TestCounterConcurrentAddsDoNotLoseUpdates(t *testing.T) {
	store, err := storage.Open(filepath.Join(t.TempDir(), "counter.wal"), []byte("0123456789abcdef0123456789abcdef"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	counters, _ := NewCounters(store)
	const workers = 12
	var wait sync.WaitGroup
	errorsFound := make(chan error, workers)
	for i := range workers {
		wait.Add(1)
		go func(i int) {
			defer wait.Done()
			_, _, addErr := counters.Add("concurrent-"+string(rune('a'+i)), "guild/123/parallel", 1)
			errorsFound <- addErr
		}(i)
	}
	wait.Wait()
	close(errorsFound)
	for err := range errorsFound {
		if err != nil {
			t.Fatalf("concurrent add error=%v", err)
		}
	}
	if value, exists, err := counters.Get("guild/123/parallel"); err != nil || !exists || value != workers {
		t.Fatalf("concurrent counter value=%d exists=%v err=%v", value, exists, err)
	}
}

func TestCounterRejectsOverflowAndCorruption(t *testing.T) {
	store, err := storage.Open(filepath.Join(t.TempDir(), "counter.wal"), []byte("0123456789abcdef0123456789abcdef"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	counters, _ := NewCounters(store)
	if _, _, err := counters.Add("maximum", "guild/123/max", math.MaxInt64); err != nil {
		t.Fatal(err)
	}
	if _, _, err := counters.Add("overflow", "guild/123/max", 1); !errors.Is(err, ErrCounterOverflow) {
		t.Fatalf("overflow error=%v", err)
	}
	if _, _, err := counters.Add("retry-after-failure", "guild/123/max", -1); err != nil {
		t.Fatalf("failed overflow consumed another request: %v", err)
	}
	if _, exists, err := counters.Get("guild/123/max"); err != nil || !exists {
		t.Fatalf("counter after overflow exists=%v err=%v", exists, err)
	}
	if _, err := store.Commit("corrupt-counter", []storage.Mutation{{Key: counterKey("guild/123/corrupt"), Value: []byte{1}}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := counters.Get("guild/123/corrupt"); !errors.Is(err, ErrCounterCorrupt) {
		t.Fatalf("corrupt counter error=%v", err)
	}
}

func TestCounterNameValidation(t *testing.T) {
	store, err := storage.Open(filepath.Join(t.TempDir(), "counter.wal"), []byte("0123456789abcdef0123456789abcdef"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	counters, _ := NewCounters(store)
	for _, name := range []string{"", " padded", "bad\nname", string(make([]byte, maxCounterName+1))} {
		if _, _, err := counters.Add("request-"+string(rune('a'+len(name)%26)), name, 1); !errors.Is(err, ErrInvalidName) {
			t.Errorf("name %q error=%v", name, err)
		}
	}
}
