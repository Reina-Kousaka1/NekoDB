package economy

import (
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

func TestTransformationIsGuildScopedDurableTemporaryAndIdempotent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "looks.wal")
	now := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	open := func() (*storage.Store, *Engine) {
		s, err := storage.Open(path, []byte("0123456789abcdef0123456789abcdef"))
		if err != nil {
			t.Fatal(err)
		}
		e, err := New(s, DailyConfig{Reward: 1, Cooldown: time.Minute})
		if err != nil {
			t.Fatal(err)
		}
		e.now = func() time.Time { return now }
		return s, e
	}
	s, e := open()
	first, err := e.SetTransformation("guild-a", "user-a", "mooncat", "silver", "ribbon", "starlight", "request-1", time.Hour)
	if err != nil || first.Duplicate || !first.Transformation.ExpiresAt.Equal(now.Add(time.Hour)) {
		t.Fatalf("set=%+v err=%v", first, err)
	}
	replay, err := e.SetTransformation("guild-a", "user-a", "mooncat", "silver", "ribbon", "starlight", "request-1", time.Hour)
	if err != nil || !replay.Duplicate || replay.Transformation != first.Transformation {
		t.Fatalf("replay=%+v err=%v", replay, err)
	}
	if _, err := e.SetTransformation("guild-a", "user-a", "fox", "silver", "ribbon", "starlight", "request-1", time.Hour); !errors.Is(err, ErrIdempotency) {
		t.Fatalf("changed replay err=%v", err)
	}
	if _, active, err := e.GetTransformation("guild-b", "user-a"); err != nil || active {
		t.Fatalf("guild leak active=%t err=%v", active, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, e = open()
	state, active, err := e.GetTransformation("guild-a", "user-a")
	if err != nil || !active || state != first.Transformation {
		t.Fatalf("reopen state=%+v active=%t err=%v", state, active, err)
	}
	now = now.Add(time.Hour)
	if _, active, err = e.GetTransformation("guild-a", "user-a"); err != nil || active {
		t.Fatalf("expired active=%t err=%v", active, err)
	}
	cleared, err := e.ClearTransformation("guild-a", "user-a", "restore-1")
	if err != nil || !cleared {
		t.Fatalf("clear=%t err=%v", cleared, err)
	}
	if cleared, err = e.ClearTransformation("guild-a", "user-a", "restore-1"); err != nil || cleared {
		t.Fatalf("clear replay=%t err=%v", cleared, err)
	}
	if _, active, err = e.GetTransformation("guild-a", "user-a"); err != nil || active {
		t.Fatalf("restored active=%t err=%v", active, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestTransformationRejectsInvalidBounds(t *testing.T) {
	s, err := storage.Open(filepath.Join(t.TempDir(), "looks.wal"), []byte("0123456789abcdef0123456789abcdef"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	e, err := New(s, DailyConfig{Reward: 1, Cooldown: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	for _, ttl := range []time.Duration{0, MaxTransformationTTL + time.Nanosecond} {
		if _, err := e.SetTransformation("guild", "user", "variant", "ears", "tail", "outfit", "request", ttl); !errors.Is(err, ErrTransformationInvalid) {
			t.Errorf("ttl %s err=%v", ttl, err)
		}
	}
}

func TestConcurrentTransformationReplayCommitsOnce(t *testing.T) {
	store, err := storage.Open(filepath.Join(t.TempDir(), "concurrent-look.wal"), []byte("0123456789abcdef0123456789abcdef"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	engine, err := New(store, DailyConfig{Reward: 1, Cooldown: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	fresh, failed := 0, 0
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			result, callErr := engine.SetTransformation("guild", "user", "mooncat", "silver", "ribbon", "starlight", "same-request", time.Hour)
			mu.Lock()
			defer mu.Unlock()
			if callErr != nil {
				failed++
				return
			}
			if !result.Duplicate {
				fresh++
			}
		}()
	}
	wg.Wait()
	if fresh != 1 || failed != 0 {
		t.Fatalf("fresh=%d failed=%d", fresh, failed)
	}
}
