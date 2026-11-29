package moderation

import (
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

func openModerationStore(t *testing.T, path string) *storage.Store {
	t.Helper()
	store, err := storage.Open(path, make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func validRequest(key string) Request {
	return Request{GuildID: "guild-1", ActorID: "moderator-1", TargetID: "member-1", Action: ActionWarn,
		Reason: "Repeated spam", IdempotencyKey: key}
}

func TestRecordIsGuildScopedAtomicAndIdempotentAcrossRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "moderation.wal")
	store := openModerationStore(t, path)
	engine, err := NewScoped(store, "nekotori\x00guild-config")
	if err != nil {
		t.Fatal(err)
	}

	first, duplicate, err := engine.Record(validRequest("interaction-1"))
	if err != nil || duplicate || first.Number != 1 || first.Action != ActionWarn {
		t.Fatalf("first case=%+v duplicate=%v err=%v", first, duplicate, err)
	}
	replay, duplicate, err := engine.Record(validRequest("interaction-1"))
	if err != nil || !duplicate || replay != first {
		t.Fatalf("replay=%+v duplicate=%v err=%v", replay, duplicate, err)
	}
	changed := validRequest("interaction-1")
	changed.Reason = "Different request"
	if _, _, err := engine.Record(changed); !errors.Is(err, ErrIdempotency) {
		t.Fatalf("changed idempotency payload error=%v", err)
	}

	otherGuild := validRequest("interaction-1")
	otherGuild.GuildID = "guild-2"
	other, duplicate, err := engine.Record(otherGuild)
	if err != nil || duplicate || other.Number != 1 || other.GuildID != "guild-2" {
		t.Fatalf("other guild case=%+v duplicate=%v err=%v", other, duplicate, err)
	}
	got, err := engine.Get("guild-1", first.Number)
	if err != nil || got != first {
		t.Fatalf("get case=%+v err=%v", got, err)
	}
	if _, err := engine.Get("guild-1", 2); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing case error=%v", err)
	}

	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store = openModerationStore(t, path)
	engine, err = NewScoped(store, "nekotori\x00guild-config")
	if err != nil {
		t.Fatal(err)
	}
	replay, duplicate, err = engine.Record(validRequest("interaction-1"))
	if err != nil || !duplicate || replay != first {
		t.Fatalf("restart replay=%+v duplicate=%v err=%v", replay, duplicate, err)
	}
	third, duplicate, err := engine.Record(validRequest("interaction-2"))
	if err != nil || duplicate || third.Number != 2 {
		t.Fatalf("post-restart case=%+v duplicate=%v err=%v", third, duplicate, err)
	}
}

func TestConcurrentRecordsAllocateUniqueCaseNumbers(t *testing.T) {
	store := openModerationStore(t, filepath.Join(t.TempDir(), "moderation.wal"))
	engine, err := NewScoped(store, "nekotori")
	if err != nil {
		t.Fatal(err)
	}
	const count = 32
	var wg sync.WaitGroup
	results := make(chan Case, count)
	errs := make(chan error, count)
	for i := 0; i < count; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			result, duplicate, err := engine.Record(validRequest(fmt.Sprintf("interaction-%d", i)))
			if err == nil && duplicate {
				err = errors.New("unexpected duplicate")
			}
			if err != nil {
				errs <- err
				return
			}
			results <- result
		}(i)
	}
	wg.Wait()
	close(results)
	close(errs)
	for err := range errs {
		t.Errorf("record concurrent case: %v", err)
	}
	seen := make(map[uint64]bool, count)
	for result := range results {
		if seen[result.Number] {
			t.Errorf("duplicate case number %d", result.Number)
		}
		seen[result.Number] = true
	}
	if len(seen) != count {
		t.Fatalf("unique cases=%d, want %d", len(seen), count)
	}
}

func TestRecordValidatesTimeoutAndReasonBounds(t *testing.T) {
	store := openModerationStore(t, filepath.Join(t.TempDir(), "moderation.wal"))
	engine, err := NewScoped(store, "nekotori")
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name string
		edit func(*Request)
	}{
		{name: "timeout without duration", edit: func(r *Request) { r.Action = ActionTimeout }},
		{name: "timeout too long", edit: func(r *Request) { r.Action, r.Duration = ActionTimeout, maxTimeout+time.Millisecond }},
		{name: "duration on warning", edit: func(r *Request) { r.Duration = time.Minute }},
		{name: "oversized reason", edit: func(r *Request) { r.Reason = string(make([]byte, maxReasonBytes+1)) }},
		{name: "unsupported action", edit: func(r *Request) { r.Action = "purge" }},
	}
	for i, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			request := validRequest(fmt.Sprintf("validation-%d", i))
			test.edit(&request)
			if _, _, err := engine.Record(request); !errors.Is(err, ErrInvalidRequest) {
				t.Fatalf("invalid request error=%v", err)
			}
		})
	}
}
