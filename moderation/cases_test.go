package moderation

import (
	"errors"
	"fmt"
	"path/filepath"
	"strings"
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

func TestRecentReturnsBoundedNewestCasesFromOneGuild(t *testing.T) {
	store := openModerationStore(t, filepath.Join(t.TempDir(), "moderation-history.wal"))
	engine, err := NewScoped(store, "nekotori")
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 4; i++ {
		request := validRequest(fmt.Sprintf("history-%d", i))
		if _, _, err := engine.Record(request); err != nil {
			t.Fatal(err)
		}
	}
	other := validRequest("history-other-guild")
	other.GuildID = "guild-2"
	if _, _, err := engine.Record(other); err != nil {
		t.Fatal(err)
	}

	got, err := engine.Recent("guild-1", 3)
	if err != nil || len(got) != 3 {
		t.Fatalf("Recent() returned %d cases, err=%v", len(got), err)
	}
	for i, wantNumber := range []uint64{4, 3, 2} {
		if got[i].Number != wantNumber || got[i].GuildID != "guild-1" || got[i].Status != StatusSucceeded {
			t.Fatalf("recent[%d]=%+v, want guild-1 case #%d", i, got[i], wantNumber)
		}
	}
	if _, err := engine.Recent("guild-1", 0); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("zero limit error=%v", err)
	}
	if _, err := engine.Recent("guild-1", maxRecentCases+1); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("oversized limit error=%v", err)
	}
}

func TestRecentFailsClosedWhenNumberedCaseIsMissing(t *testing.T) {
	store := openModerationStore(t, filepath.Join(t.TempDir(), "moderation-history-corrupt.wal"))
	engine, err := NewScoped(store, "nekotori")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := engine.Record(validRequest("history-corrupt-1")); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Transact("test-delete", strings.Repeat("0", 64), func(storage.ReadTx) ([]storage.Mutation, error) {
		return []storage.Mutation{{Key: engine.caseKey("guild-1", 1), Delete: true}}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Recent("guild-1", 1); !errors.Is(err, storage.ErrCorrupt) {
		t.Fatalf("missing case was not reported as corruption: %v", err)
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
		{name: "purge without limit", edit: func(r *Request) { r.Action = ActionPurge }},
		{name: "purge over limit", edit: func(r *Request) { r.Action, r.PurgeLimit = ActionPurge, 101 }},
		{name: "limit on non-purge", edit: func(r *Request) { r.PurgeLimit = 10 }},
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

func TestPurgeCasePersistsLimitAndIdempotency(t *testing.T) {
	store := openModerationStore(t, filepath.Join(t.TempDir(), "moderation-purge.wal"))
	engine, err := NewScoped(store, "nekotori")
	if err != nil {
		t.Fatal(err)
	}
	request := validRequest("purge-1")
	request.TargetID, request.Action, request.PurgeLimit = "channel-1", ActionPurge, 37
	started, duplicate, err := engine.Begin(request)
	if err != nil || duplicate || started.Status != StatusPending || started.PurgeLimit != 37 || started.TargetID != "channel-1" {
		t.Fatalf("purge intent=%+v duplicate=%v err=%v", started, duplicate, err)
	}
	replay, duplicate, err := engine.Begin(request)
	if err != nil || !duplicate || replay != started {
		t.Fatalf("purge replay=%+v duplicate=%v err=%v", replay, duplicate, err)
	}
	completed, _, err := engine.Complete(request.GuildID, request.ActorID, request.IdempotencyKey, StatusSucceeded)
	if err != nil || completed.PurgeLimit != 37 || completed.Status != StatusSucceeded {
		t.Fatalf("purge completion=%+v err=%v", completed, err)
	}
	history, err := engine.Recent(request.GuildID, 1)
	if err != nil || len(history) != 1 || history[0] != completed {
		t.Fatalf("purge history=%+v err=%v", history, err)
	}
}

func TestBeginCompleteAndOutcomeResolutionAreDurable(t *testing.T) {
	path := filepath.Join(t.TempDir(), "moderation-outcome.wal")
	store := openModerationStore(t, path)
	engine, err := NewScoped(store, "nekotori")
	if err != nil {
		t.Fatal(err)
	}
	request := validRequest("intent-1")
	started, duplicate, err := engine.Begin(request)
	if err != nil || duplicate || started.Number != 1 || started.Status != StatusPending || !started.CompletedAt.IsZero() {
		t.Fatalf("begin=%+v duplicate=%v err=%v", started, duplicate, err)
	}
	replay, duplicate, err := engine.Begin(request)
	if err != nil || !duplicate || replay != started {
		t.Fatalf("pending replay=%+v duplicate=%v err=%v", replay, duplicate, err)
	}

	completed, duplicate, err := engine.Complete(request.GuildID, request.ActorID, request.IdempotencyKey, StatusSucceeded)
	if err != nil || duplicate || completed.Status != StatusSucceeded || completed.CompletedAt.IsZero() {
		t.Fatalf("complete=%+v duplicate=%v err=%v", completed, duplicate, err)
	}
	replayed, duplicate, err := engine.Complete(request.GuildID, request.ActorID, request.IdempotencyKey, StatusSucceeded)
	if err != nil || !duplicate || replayed != completed {
		t.Fatalf("completion replay=%+v duplicate=%v err=%v", replayed, duplicate, err)
	}
	if _, _, err := engine.Complete(request.GuildID, request.ActorID, request.IdempotencyKey, StatusFailed); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("changed final outcome error=%v", err)
	}
	loaded, err := engine.Get(request.GuildID, started.Number)
	if err != nil || loaded != completed {
		t.Fatalf("loaded completed case=%+v err=%v", loaded, err)
	}

	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store = openModerationStore(t, path)
	engine, err = NewScoped(store, "nekotori")
	if err != nil {
		t.Fatal(err)
	}
	replayed, duplicate, err = engine.Begin(request)
	if err != nil || !duplicate || replayed != completed {
		t.Fatalf("completed begin replay after restart=%+v duplicate=%v err=%v", replayed, duplicate, err)
	}
}

func TestUnknownOutcomeRemainsFinalAndCannotBeRebooked(t *testing.T) {
	store := openModerationStore(t, filepath.Join(t.TempDir(), "moderation-unknown.wal"))
	engine, err := NewScoped(store, "nekotori")
	if err != nil {
		t.Fatal(err)
	}
	request := validRequest("intent-unknown")
	if _, _, err := engine.Begin(request); err != nil {
		t.Fatal(err)
	}
	unknown, duplicate, err := engine.Complete(request.GuildID, request.ActorID, request.IdempotencyKey, StatusUnknown)
	if err != nil || duplicate || unknown.Status != StatusUnknown {
		t.Fatalf("unknown outcome=%+v duplicate=%v err=%v", unknown, duplicate, err)
	}
	if _, _, err := engine.Complete(request.GuildID, request.ActorID, request.IdempotencyKey, StatusSucceeded); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("unknown outcome was silently changed: %v", err)
	}
	if _, duplicate, err := engine.Begin(request); err != nil || !duplicate {
		t.Fatalf("replayed unknown intent duplicate=%v err=%v", duplicate, err)
	}
}

func TestUnknownCaseCanReceiveOneAuditedResolutionWithoutChangingOriginalOutcome(t *testing.T) {
	path := filepath.Join(t.TempDir(), "moderation-resolution.wal")
	store := openModerationStore(t, path)
	engine, err := NewScoped(store, "nekotori")
	if err != nil {
		t.Fatal(err)
	}
	request := validRequest("resolve-original")
	started, duplicate, err := engine.Begin(request)
	if err != nil || duplicate || started.Status != StatusPending {
		t.Fatalf("begin=%+v duplicate=%v err=%v", started, duplicate, err)
	}
	unknown, _, err := engine.Complete(request.GuildID, request.ActorID, request.IdempotencyKey, StatusUnknown)
	if err != nil || unknown.Status != StatusUnknown {
		t.Fatalf("unknown=%+v err=%v", unknown, err)
	}
	resolved, duplicate, err := engine.Resolve(request.GuildID, unknown.Number, "reviewer-1", StatusSucceeded,
		"Discord audit log confirms the timeout was applied", "resolution-1")
	if err != nil || duplicate || resolved.Status != StatusUnknown || resolved.ResolutionOutcome != StatusSucceeded ||
		resolved.ResolvedBy != "reviewer-1" || resolved.ResolutionNote == "" || resolved.ResolvedAt.IsZero() {
		t.Fatalf("resolved=%+v duplicate=%v err=%v", resolved, duplicate, err)
	}
	replay, duplicate, err := engine.Resolve(request.GuildID, unknown.Number, "reviewer-1", StatusSucceeded,
		"Discord audit log confirms the timeout was applied", "resolution-1")
	if err != nil || !duplicate || replay != resolved {
		t.Fatalf("resolution replay=%+v duplicate=%v err=%v", replay, duplicate, err)
	}
	if _, _, err := engine.Resolve(request.GuildID, unknown.Number, "reviewer-2", StatusFailed,
		"Different review", "resolution-2"); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("second resolution was accepted: %v", err)
	}
	if _, _, err := engine.Complete(request.GuildID, request.ActorID, request.IdempotencyKey, StatusSucceeded); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("resolution changed original execution outcome: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := storage.Open(path, make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	reopenedEngine, err := NewScoped(reopened, "nekotori")
	if err != nil {
		t.Fatal(err)
	}
	restored, err := reopenedEngine.Get(request.GuildID, unknown.Number)
	if err != nil || restored != resolved {
		t.Fatalf("restored=%+v err=%v", restored, err)
	}
	beginReplay, duplicate, err := reopenedEngine.Begin(request)
	if err != nil || !duplicate || beginReplay != resolved {
		t.Fatalf("begin replay after review=%+v duplicate=%v err=%v", beginReplay, duplicate, err)
	}
}

func TestPendingOutcomeSurvivesRestartAndChangedIntentIsRejected(t *testing.T) {
	path := filepath.Join(t.TempDir(), "moderation-pending.wal")
	store := openModerationStore(t, path)
	engine, err := NewScoped(store, "nekotori")
	if err != nil {
		t.Fatal(err)
	}
	request := validRequest("intent-pending")
	started, _, err := engine.Begin(request)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store = openModerationStore(t, path)
	engine, err = NewScoped(store, "nekotori")
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := engine.Get(request.GuildID, started.Number)
	if err != nil || loaded.Status != StatusPending {
		t.Fatalf("restored pending case=%+v err=%v", loaded, err)
	}
	if _, _, err := engine.Complete(request.GuildID, "different-moderator", request.IdempotencyKey, StatusSucceeded); !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("different actor completed moderation intent: %v", err)
	}
	changed := request
	changed.Reason = "different payload"
	if _, _, err := engine.Begin(changed); !errors.Is(err, ErrIdempotency) {
		t.Fatalf("changed pending payload error=%v", err)
	}
}

func TestConcurrentDifferentOutcomesCannotBothFinalize(t *testing.T) {
	store := openModerationStore(t, filepath.Join(t.TempDir(), "moderation-race.wal"))
	engine, err := NewScoped(store, "nekotori")
	if err != nil {
		t.Fatal(err)
	}
	request := validRequest("intent-race")
	if _, _, err := engine.Begin(request); err != nil {
		t.Fatal(err)
	}
	type result struct {
		status Status
		err    error
	}
	results := make(chan result, 2)
	var wg sync.WaitGroup
	for _, status := range []Status{StatusSucceeded, StatusFailed} {
		wg.Add(1)
		go func(status Status) {
			defer wg.Done()
			_, _, err := engine.Complete(request.GuildID, request.ActorID, request.IdempotencyKey, status)
			results <- result{status: status, err: err}
		}(status)
	}
	wg.Wait()
	close(results)
	var accepted, rejected int
	for result := range results {
		switch {
		case result.err == nil:
			accepted++
		case errors.Is(result.err, ErrInvalidTransition):
			rejected++
		default:
			t.Errorf("unexpected outcome transition error: %v", result.err)
		}
	}
	if accepted != 1 || rejected != 1 {
		t.Fatalf("accepted final outcomes=%d, rejected conflicting outcomes=%d; want 1 and 1", accepted, rejected)
	}
	stored, err := engine.Get(request.GuildID, 1)
	if err != nil || (stored.Status != StatusSucceeded && stored.Status != StatusFailed) {
		t.Fatalf("stored final case=%+v err=%v", stored, err)
	}
}
