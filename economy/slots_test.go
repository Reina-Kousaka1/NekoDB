package economy

import (
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestSlotsCommitPayoutLedgerCooldownAndReplay(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	path := filepath.Join(t.TempDir(), "slots.wal")
	store, engine := openTestEngine(t, path, &now)
	defer store.Close()
	if _, err := engine.ClaimDaily("guild-1", "user-1", "seed-wallet"); err != nil {
		t.Fatal(err)
	}
	selected := [3]string{"crown", "crown", "crown"}
	selectCalls := 0
	config := SlotsConfig{MaxBet: 50, Cooldown: time.Minute, DefinitionVersion: 3,
		Symbols: []SlotSymbol{{ID: "crown", Name: "Golden Crown", Weight: 1, PayoutMultiplier: 20_000},
			{ID: "moon", Name: "Moon", Weight: 2}, {ID: "bell", Name: "Silver Bell", Weight: 3}},
		SelectSymbols: func() ([3]string, error) { selectCalls++; return selected, nil }}
	first, err := engine.PlaySlots("guild-1", "user-1", "spin-1", 10, config)
	if err != nil || first.Bet != 10 || first.Payout != 20 || first.Net != 10 || first.Balance != 110 || first.DefinitionVersion != 3 || first.Duplicate {
		t.Fatalf("winning spin=%+v err=%v", first, err)
	}
	replay, err := engine.PlaySlots("guild-1", "user-1", "spin-1", 10, config)
	if err != nil || !replay.Duplicate || replay.Symbols != first.Symbols || replay.Payout != first.Payout || replay.Balance != first.Balance || selectCalls != 1 {
		t.Fatalf("replayed spin=%+v calls=%d err=%v", replay, selectCalls, err)
	}
	if _, err := engine.PlaySlots("guild-1", "user-1", "spin-1", 11, config); !errors.Is(err, ErrIdempotency) {
		t.Fatalf("same key with changed bet error=%v", err)
	}
	if _, err := engine.PlaySlots("guild-1", "user-1", "spin-2", 10, config); !errors.Is(err, ErrCooldown) {
		t.Fatalf("expected cooldown, got %v", err)
	}
	now = now.Add(time.Minute)
	selected = [3]string{"crown", "moon", "crown"}
	loss, err := engine.PlaySlots("guild-1", "user-1", "spin-3", 10, config)
	if err != nil || loss.Payout != 0 || loss.Net != -10 || loss.Balance != 100 {
		t.Fatalf("non-matching spin=%+v err=%v", loss, err)
	}
	entries, _, more, err := engine.LedgerPage("guild-1", "user-1", "", 10)
	if err != nil || more || len(entries) != 3 || entries[0].Kind != "slots" || entries[0].WalletDelta != -10 ||
		entries[1].Kind != "slots" || entries[1].WalletDelta != 10 {
		t.Fatalf("slot ledger=%+v more=%v err=%v", entries, more, err)
	}
	if balance, err := engine.Balance("guild-1", "user-1"); err != nil || balance != 100 {
		t.Fatalf("final balance=%d err=%v", balance, err)
	}
	if balance, err := engine.Balance("guild-2", "user-1"); err != nil || balance != 0 {
		t.Fatalf("other-guild balance=%d err=%v", balance, err)
	}
}

func TestConcurrentSlotsReplayOnlyOneLedgerMutation(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "concurrent-slots.wal"), &now)
	defer store.Close()
	if _, err := engine.ClaimDaily("guild", "user", "seed"); err != nil {
		t.Fatal(err)
	}
	config := SlotsConfig{MaxBet: 10, Cooldown: time.Second, DefinitionVersion: 1,
		Symbols: []SlotSymbol{{ID: "one", Name: "One", Weight: 1, PayoutMultiplier: 10_000},
			{ID: "two", Name: "Two", Weight: 1}, {ID: "three", Name: "Three", Weight: 1}},
		SelectSymbols: func() ([3]string, error) { return [3]string{"one", "one", "one"}, nil }}
	var wait sync.WaitGroup
	var mu sync.Mutex
	duplicates := 0
	for range 12 {
		wait.Add(1)
		go func() {
			defer wait.Done()
			result, err := engine.PlaySlots("guild", "user", "one-request", 5, config)
			if err != nil {
				t.Errorf("concurrent spin: %v", err)
				return
			}
			mu.Lock()
			if result.Duplicate {
				duplicates++
			}
			mu.Unlock()
		}()
	}
	wait.Wait()
	if duplicates != 11 {
		t.Fatalf("duplicate results=%d, want 11", duplicates)
	}
	entries, _, more, err := engine.LedgerPage("guild", "user", "", 10)
	if err != nil || more || len(entries) != 2 || entries[0].Kind != "slots" {
		t.Fatalf("ledger after concurrent replay=%+v more=%v err=%v", entries, more, err)
	}
}

func TestSlotsRejectInvalidBetsAndInsufficientFundsBeforeRandomness(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "invalid-slots.wal"), &now)
	defer store.Close()
	calls := 0
	config := SlotsConfig{MaxBet: 10, Cooldown: time.Second, DefinitionVersion: 1,
		Symbols: []SlotSymbol{{ID: "one", Name: "One", Weight: 1, PayoutMultiplier: 10_000},
			{ID: "two", Name: "Two", Weight: 1}, {ID: "three", Name: "Three", Weight: 1}},
		SelectSymbols: func() ([3]string, error) { calls++; return [3]string{"one", "one", "one"}, nil }}
	if _, err := engine.PlaySlots("guild", "user", "too-large", 11, config); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("over-limit bet error=%v", err)
	}
	if _, err := engine.PlaySlots("guild", "user", "no-wallet", 1, config); !errors.Is(err, ErrInsufficient) {
		t.Fatalf("unfunded bet error=%v", err)
	}
	if calls != 0 {
		t.Fatalf("random outcome selected before funds validation: calls=%d", calls)
	}
}
