package economy

import (
	"errors"
	"path/filepath"
	"testing"
	"time"
)

func TestRobAttemptIsAtomicGuildScopedAndIdempotent(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	path := filepath.Join(t.TempDir(), "rob.wal")
	store, engine := openTestEngine(t, path, &now)
	if _, err := engine.ClaimDaily("guild-a", "target", "seed-target"); err != nil {
		t.Fatal(err)
	}
	config := RobConfig{Cooldown: time.Hour, SuccessChanceBPS: 10_000, MaxAmount: 30, DefinitionVersion: 1}
	first, err := engine.RobAttempt("guild-a", "actor", "target", "rob-1", config)
	if err != nil || !first.Succeeded || first.Amount != 30 || first.ActorBalance != 30 || first.TargetBalance != 70 || first.Duplicate {
		t.Fatalf("first attempt=%+v err=%v", first, err)
	}
	replay, err := engine.RobAttempt("guild-a", "actor", "target", "rob-1", config)
	if err != nil || !replay.Duplicate || replay.Amount != first.Amount || replay.ActorBalance != first.ActorBalance ||
		replay.TargetBalance != first.TargetBalance || !replay.AttemptedAt.Equal(first.AttemptedAt) {
		t.Fatalf("replay=%+v err=%v", replay, err)
	}
	if _, err := engine.RobAttempt("guild-a", "actor", "other", "rob-1", config); !errors.Is(err, ErrIdempotency) {
		t.Fatalf("same key with changed target error=%v", err)
	}
	if _, err := engine.RobAttempt("guild-a", "actor", "target", "rob-2", config); !errors.Is(err, ErrCooldown) {
		t.Fatalf("cooldown error=%v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, engine = openTestEngine(t, path, &now)
	defer store.Close()
	reopened, err := engine.RobAttempt("guild-a", "actor", "target", "rob-1", config)
	if err != nil || !reopened.Duplicate || reopened.Amount != first.Amount || reopened.TargetBalance != first.TargetBalance {
		t.Fatalf("reopened replay=%+v err=%v", reopened, err)
	}
	for guild, want := range map[string]int64{"guild-a": 30, "guild-b": 0} {
		balance, err := engine.Balance(guild, "actor")
		if err != nil || balance != want {
			t.Fatalf("actor balance in %s=%d want=%d err=%v", guild, balance, want, err)
		}
	}
}

func TestRobAttemptFailureConsumesCooldownWithoutChangingWallets(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "rob-failure.wal"), &now)
	defer store.Close()
	if _, err := engine.RobAttempt("guild", "actor", "empty-target", "attempt-1", RobConfig{
		Cooldown: time.Hour, SuccessChanceBPS: 10_000, MaxAmount: 30, DefinitionVersion: 1,
	}); err != nil {
		t.Fatal(err)
	}
	result, err := engine.RobAttempt("guild", "actor", "empty-target", "attempt-1", RobConfig{
		Cooldown: time.Hour, SuccessChanceBPS: 10_000, MaxAmount: 30, DefinitionVersion: 1,
	})
	if err != nil || !result.Duplicate || result.Succeeded || result.Amount != 0 || result.ActorBalance != 0 || result.TargetBalance != 0 {
		t.Fatalf("empty-target replay=%+v err=%v", result, err)
	}
	if _, err := engine.RobAttempt("guild", "actor", "empty-target", "attempt-2", RobConfig{
		Cooldown: time.Hour, SuccessChanceBPS: 10_000, MaxAmount: 30, DefinitionVersion: 1,
	}); !errors.Is(err, ErrCooldown) {
		t.Fatalf("failed-attempt cooldown error=%v", err)
	}
}
