package social

import (
	"encoding/json"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

func openSocialTest(t *testing.T, path string, now *time.Time) (*storage.Store, *Engine) {
	t.Helper()
	store, err := storage.Open(path, make([]byte, 32))
	if err != nil {
		t.Fatal("open synthetic store")
	}
	engine, err := New(store, "nekotori", "social", 10*time.Second)
	if err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	engine.now = func() time.Time { return *now }
	return store, engine
}

func TestConsentIsGuildScopedAndIdempotentAcrossRestart(t *testing.T) {
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	path := filepath.Join(t.TempDir(), "social.wal")
	store, engine := openSocialTest(t, path, &now)
	first, err := engine.SetConsent("guild-1", "user-1", true, "consent-1")
	if err != nil || !first.Changed || first.Duplicate {
		t.Fatalf("first consent=%+v err=%v", first, err)
	}
	replay, err := engine.SetConsent("guild-1", "user-1", true, "consent-1")
	if err != nil || !replay.Duplicate || replay.Enabled != first.Enabled || replay.Changed || !replay.UpdatedAt.Equal(first.UpdatedAt) {
		t.Fatalf("consent replay=%+v err=%v", replay, err)
	}
	if _, err := engine.Apply("guild-2", "user-1", "user-2", "hug", "action-1"); !errors.Is(err, ErrConsentRequired) {
		t.Fatalf("consent leaked across guilds: %v", err)
	}
	optOut, err := engine.SetConsent("guild-1", "user-1", false, "consent-off")
	if err != nil || !optOut.Changed || optOut.Enabled {
		t.Fatalf("opt-out before restart=%+v err=%v", optOut, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, engine = openSocialTest(t, path, &now)
	defer store.Close()
	reopenedReplay, err := engine.SetConsent("guild-1", "user-1", true, "consent-1")
	if err != nil || !reopenedReplay.Duplicate || reopenedReplay.Enabled || reopenedReplay.Changed ||
		!reopenedReplay.UpdatedAt.Equal(optOut.UpdatedAt) {
		t.Fatalf("reopened consent replay=%+v err=%v", reopenedReplay, err)
	}
}

func TestOldConsentReplayReportsCurrentOptOutWithoutReapplying(t *testing.T) {
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	store, engine := openSocialTest(t, filepath.Join(t.TempDir(), "social.wal"), &now)
	defer store.Close()
	if _, err := engine.SetConsent("guild-1", "user-1", true, "old-opt-in"); err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Minute)
	optOut, err := engine.SetConsent("guild-1", "user-1", false, "current-opt-out")
	if err != nil || !optOut.Changed || optOut.Enabled {
		t.Fatalf("opt-out=%+v err=%v", optOut, err)
	}
	replay, err := engine.SetConsent("guild-1", "user-1", true, "old-opt-in")
	if err != nil || !replay.Duplicate || replay.Enabled || replay.Changed || !replay.UpdatedAt.Equal(optOut.UpdatedAt) {
		t.Fatalf("old opt-in replay=%+v err=%v", replay, err)
	}
	stateData, exists, err := store.Get(engine.key("consent:guild-1:user-1"))
	var state consentState
	if err != nil || !exists || json.Unmarshal(stateData, &state) != nil || state.Enabled {
		t.Fatalf("stored consent after old replay=%+v exists=%v err=%v", state, exists, err)
	}
}

func TestActionRequiresBothConsentsAndPersistsCooldownAndReplay(t *testing.T) {
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	path := filepath.Join(t.TempDir(), "social.wal")
	store, engine := openSocialTest(t, path, &now)
	if _, err := engine.Apply("guild-1", "actor", "recipient", "hug", "action-1"); !errors.Is(err, ErrConsentRequired) {
		t.Fatalf("action without opt-in error=%v", err)
	}
	if _, err := engine.SetConsent("guild-1", "actor", true, "consent-a"); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Apply("guild-1", "actor", "recipient", "hug", "action-1"); !errors.Is(err, ErrConsentRequired) {
		t.Fatalf("action without recipient consent error=%v", err)
	}
	if _, err := engine.SetConsent("guild-1", "recipient", true, "consent-r"); err != nil {
		t.Fatal(err)
	}
	first, err := engine.Apply("guild-1", "actor", "recipient", "hug", "action-1")
	if err != nil || first.Duplicate || first.Action != "hug" {
		t.Fatalf("first action=%+v err=%v", first, err)
	}
	replay, err := engine.Apply("guild-1", "actor", "recipient", "hug", "action-1")
	if err != nil || !replay.Duplicate || !replay.OccurredAt.Equal(first.OccurredAt) {
		t.Fatalf("action replay=%+v err=%v", replay, err)
	}
	if _, err := engine.Apply("guild-1", "actor", "recipient", "boop", "action-2"); !errors.Is(err, ErrCooldown) {
		t.Fatalf("action cooldown error=%v", err)
	}
	now = now.Add(10 * time.Second)
	if _, err := engine.SetConsent("guild-1", "recipient", false, "consent-r-off"); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Apply("guild-1", "actor", "recipient", "boop", "action-3"); !errors.Is(err, ErrConsentRequired) {
		t.Fatalf("opt-out did not take effect: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, engine = openSocialTest(t, path, &now)
	defer store.Close()
	reopenedReplay, err := engine.Apply("guild-1", "actor", "recipient", "hug", "action-1")
	if err != nil || !reopenedReplay.Duplicate || reopenedReplay.OccurredAt != first.OccurredAt {
		t.Fatalf("action after reopen=%+v err=%v", reopenedReplay, err)
	}
}

func TestConcurrentSameSocialActionCommitsOnce(t *testing.T) {
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	store, engine := openSocialTest(t, filepath.Join(t.TempDir(), "social.wal"), &now)
	defer store.Close()
	if _, err := engine.SetConsent("guild-1", "actor", true, "consent-a"); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.SetConsent("guild-1", "recipient", true, "consent-r"); err != nil {
		t.Fatal(err)
	}
	const workers = 12
	var wait sync.WaitGroup
	var failures atomic.Int64
	for range workers {
		wait.Add(1)
		go func() {
			defer wait.Done()
			result, err := engine.Apply("guild-1", "actor", "recipient", "compliment", "one-discord-interaction")
			if err != nil || result.Action != "compliment" {
				failures.Add(1)
			}
		}()
	}
	wait.Wait()
	if failures.Load() != 0 {
		t.Fatalf("concurrent same interaction failures=%d", failures.Load())
	}
	if _, err := engine.Apply("guild-1", "actor", "recipient", "compliment", "different-interaction"); !errors.Is(err, ErrCooldown) {
		t.Fatalf("concurrent retries advanced the cooldown incorrectly: %v", err)
	}
}

func TestSocialValidationAndPolicyBounds(t *testing.T) {
	if ValidatePolicy(time.Second-1) || !ValidatePolicy(time.Second) || !ValidatePolicy(24*time.Hour) || ValidatePolicy(24*time.Hour+1) {
		t.Fatal("social cooldown bounds are incorrect")
	}
	if !SupportedAction("hug") || !SupportedAction("highfive") || SupportedAction("marry") || SupportedAction(" HUG ") {
		t.Fatal("social action allowlist is incorrect")
	}
}
