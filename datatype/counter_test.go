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

func TestCounterCompareAndSwapIsAtomicIdempotentAndConflictDoesNotConsumeID(t *testing.T) {
	store, err := storage.Open(filepath.Join(t.TempDir(), "counter-cas.wal"), []byte("0123456789abcdef0123456789abcdef"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	counters, _ := NewCounters(store)
	if value, receipt, err := counters.CompareAndSwap("cas-1", "guild/123/count", 0, false, 1); err != nil || value != 1 || receipt.Duplicate {
		t.Fatalf("initial CAS value=%d receipt=%+v err=%v", value, receipt, err)
	}
	if _, _, err := counters.CompareAndSwap("cas-2", "guild/123/count", 0, false, 9); !errors.Is(err, ErrCounterConflict) {
		t.Fatalf("stale CAS error=%v", err)
	}
	if value, receipt, err := counters.CompareAndSwap("cas-2", "guild/123/count", 1, true, 2); err != nil || value != 2 || receipt.Duplicate {
		t.Fatalf("retry after non-consuming conflict value=%d receipt=%+v err=%v", value, receipt, err)
	}
	if value, receipt, err := counters.CompareAndSwap("cas-2", "guild/123/count", 1, true, 2); err != nil || value != 2 || !receipt.Duplicate {
		t.Fatalf("CAS replay value=%d receipt=%+v err=%v", value, receipt, err)
	}
	if _, _, err := counters.CompareAndSwap("cas-2", "guild/123/count", 1, true, 3); !errors.Is(err, storage.ErrIdempotencyConflict) {
		t.Fatalf("changed CAS replay error=%v", err)
	}
	if value, exists, err := counters.Get("guild/123/count"); err != nil || !exists || value != 2 {
		t.Fatalf("final counter value=%d exists=%v err=%v", value, exists, err)
	}
}

func TestCounterCompareAndSwapConcurrentContenders(t *testing.T) {
	store, err := storage.Open(filepath.Join(t.TempDir(), "counter-cas-concurrent.wal"), []byte("0123456789abcdef0123456789abcdef"))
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
			transactionID := "cas-concurrent-" + string(rune('a'+i))
			for {
				current, exists, err := counters.Get("guild/123/cas")
				if err != nil {
					errorsFound <- err
					return
				}
				_, _, err = counters.CompareAndSwap(transactionID, "guild/123/cas", current, exists, current+1)
				if errors.Is(err, ErrCounterConflict) {
					continue
				}
				if err != nil {
					errorsFound <- err
				}
				return
			}
		}(i)
	}
	wait.Wait()
	close(errorsFound)
	for err := range errorsFound {
		t.Fatalf("CAS worker error: %v", err)
	}
	if value, exists, err := counters.Get("guild/123/cas"); err != nil || !exists || value != workers {
		t.Fatalf("concurrent CAS value=%d exists=%v err=%v", value, exists, err)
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
