package economy

import (
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestOpenCratesAtomicallyConsumesGrantsAndReplays(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "crates.wal"), &now)
	defer store.Close()
	if _, err := engine.ClaimDaily("guild", "user", "seed"); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Purchase("guild", "user", "crate-buy", PurchaseConfig{ItemID: "mystery-crate", Name: "Mystery Crate",
		Price: 10, DefinitionVersion: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Purchase("guild", "user", "crate-buy-2", PurchaseConfig{ItemID: "mystery-crate", Name: "Mystery Crate",
		Price: 10, DefinitionVersion: 1}); err != nil {
		t.Fatal(err)
	}
	calls := 0
	config := CratesConfig{CrateID: "mystery-crate", CrateName: "Mystery Crate", Cooldown: time.Second,
		DefinitionVersion: 7, Outcomes: []CrateOutcome{{ID: "moon-gem", Name: "Moon Gem", Count: 2, Weight: 1}},
		SelectOutcome: func() (CrateOutcome, error) {
			calls++
			return CrateOutcome{ID: "moon-gem", Name: "Moon Gem", Count: 2, Weight: 1}, nil
		}}
	first, err := engine.OpenCrates("guild", "user", "open-1", 1, config)
	if err != nil || first.Duplicate || first.Opened != 1 || first.DefinitionVersion != 7 || len(first.Rewards) != 1 || first.Rewards[0].Count != 2 {
		t.Fatalf("open result=%+v err=%v", first, err)
	}
	replay, err := engine.OpenCrates("guild", "user", "open-1", 1, config)
	if err != nil || !replay.Duplicate || replay.Rewards[0].Count != 2 || calls != 1 {
		t.Fatalf("replay=%+v calls=%d err=%v", replay, calls, err)
	}
	if _, err := engine.OpenCrates("guild", "user", "open-1", 2, config); !errors.Is(err, ErrIdempotency) {
		t.Fatalf("changed payload with same key error=%v", err)
	}
	if _, err := engine.OpenCrates("guild", "user", "open-2", 1, config); !errors.Is(err, ErrCooldown) {
		t.Fatalf("expected cooldown error, got %v", err)
	}
	items, err := engine.Inventory("guild", "user")
	if err != nil || len(items) != 2 || items[0] != (InventoryEntry{ItemID: "moon-gem", Quantity: 2}) ||
		items[1] != (InventoryEntry{ItemID: "mystery-crate", Quantity: 1}) {
		t.Fatalf("inventory=%+v err=%v", items, err)
	}
	otherGuild, err := engine.Inventory("other-guild", "user")
	if err != nil || len(otherGuild) != 0 {
		t.Fatalf("guild leaked inventory=%+v err=%v", otherGuild, err)
	}
}

func TestConcurrentCrateOpenReplayConsumesOnce(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "concurrent-crates.wal"), &now)
	defer store.Close()
	if _, err := engine.ClaimDaily("guild", "user", "seed"); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Purchase("guild", "user", "crate-buy", PurchaseConfig{ItemID: "mystery-crate", Name: "Mystery Crate",
		Price: 10, DefinitionVersion: 1}); err != nil {
		t.Fatal(err)
	}
	config := CratesConfig{CrateID: "mystery-crate", CrateName: "Mystery Crate", Cooldown: time.Second,
		DefinitionVersion: 1, Outcomes: []CrateOutcome{{ID: "star", Name: "Star", Count: 1, Weight: 1}},
		SelectOutcome: func() (CrateOutcome, error) { return CrateOutcome{ID: "star", Name: "Star", Count: 1, Weight: 1}, nil }}
	var wg sync.WaitGroup
	var mu sync.Mutex
	duplicates := 0
	for range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			result, err := engine.OpenCrates("guild", "user", "one-open", 1, config)
			if err != nil {
				t.Errorf("open crate: %v", err)
				return
			}
			if result.Duplicate {
				mu.Lock()
				duplicates++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if duplicates != 11 {
		t.Fatalf("duplicate results=%d, want 11", duplicates)
	}
	items, err := engine.Inventory("guild", "user")
	if err != nil || len(items) != 1 || items[0] != (InventoryEntry{ItemID: "star", Quantity: 1}) {
		t.Fatalf("inventory after retries=%+v err=%v", items, err)
	}
}

func TestOpenCratesFailsClosedForInvalidOutcomeAndInsufficientCrates(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "invalid-crates.wal"), &now)
	defer store.Close()
	config := CratesConfig{CrateID: "crate", CrateName: "Mystery Crate", Cooldown: time.Second, DefinitionVersion: 1,
		Outcomes: []CrateOutcome{{ID: "gem", Name: "Gem", Count: 1, Weight: 1}},
		SelectOutcome: func() (CrateOutcome, error) {
			return CrateOutcome{ID: "not-configured", Name: "Invalid", Count: 1, Weight: 1}, nil
		}}
	if _, err := engine.OpenCrates("guild", "user", "empty", 1, config); !errors.Is(err, ErrItemNotOwned) {
		t.Fatalf("missing crate error=%v", err)
	}
	if _, err := engine.ClaimDaily("guild", "user", "seed"); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Purchase("guild", "user", "crate-buy", PurchaseConfig{ItemID: "crate", Name: "Mystery Crate",
		Price: 1, DefinitionVersion: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.OpenCrates("guild", "user", "invalid-outcome", 1, config); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("unexpected reward error=%v", err)
	}
	items, err := engine.Inventory("guild", "user")
	if err != nil || len(items) != 1 || items[0] != (InventoryEntry{ItemID: "crate", Quantity: 1}) {
		t.Fatalf("failed operation changed inventory=%+v err=%v", items, err)
	}
}
