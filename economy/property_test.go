package economy

import (
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestPropertyPurchaseIncomeIdempotencyAndRestore(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	path := filepath.Join(t.TempDir(), "property.wal")
	store, engine := openTestEngine(t, path, &now)
	config := PropertyConfig{PurchaseCost: 200, DailyIncome: 25, DefinitionVersion: 1}
	if _, err := engine.AdjustWallet("guild-a", "owner", "operator", 500, "synthetic property test funds", "property-fund"); err != nil {
		t.Fatal(err)
	}
	bought, err := engine.Property("buy", "guild-a", "owner", "property-buy-1", config)
	if err != nil || bought.PurchaseCost != 200 || bought.Balance != 300 || bought.NextCollectionAt.After(now) {
		t.Fatalf("property buy=%+v err=%v", bought, err)
	}
	replay, err := engine.Property("buy", "guild-a", "owner", "property-buy-1", config)
	if err != nil || !replay.Duplicate || replay.Balance != 300 {
		t.Fatalf("property buy replay=%+v err=%v", replay, err)
	}
	if _, err := engine.Property("buy", "guild-a", "owner", "property-buy-2", config); !errors.Is(err, ErrPropertyOwned) {
		t.Fatalf("duplicate property buy err=%v", err)
	}
	status, err := engine.Property("status", "guild-a", "owner", "", config)
	if err != nil || status.Balance != 300 || status.NextCollectionAt.After(now) {
		t.Fatalf("property status=%+v err=%v", status, err)
	}
	income, err := engine.Property("collect", "guild-a", "owner", "property-income-1", config)
	if err != nil || income.Income != 25 || income.Balance != 325 || !income.LastCollectedAt.Equal(now) {
		t.Fatalf("property income=%+v err=%v", income, err)
	}
	replay, err = engine.Property("collect", "guild-a", "owner", "property-income-1", config)
	if err != nil || !replay.Duplicate || replay.Balance != 325 {
		t.Fatalf("property income replay=%+v err=%v", replay, err)
	}
	if _, err := engine.Property("collect", "guild-a", "owner", "property-income-2", config); !errors.Is(err, ErrPropertyCooldown) {
		t.Fatalf("property cooldown err=%v", err)
	}
	if _, err := engine.Property("status", "guild-b", "owner", "", config); !errors.Is(err, ErrPropertyMissing) {
		t.Fatalf("cross-guild property status err=%v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	now = now.Add(propertyCollectionInterval)
	store, engine = openTestEngine(t, path, &now)
	defer store.Close()
	income, err = engine.Property("collect", "guild-a", "owner", "property-income-2", config)
	if err != nil || income.Income != 25 || income.Balance != 350 {
		t.Fatalf("property after restart=%+v err=%v", income, err)
	}
	replay, err = engine.Property("buy", "guild-a", "owner", "property-buy-1", config)
	if err != nil || !replay.Duplicate || replay.Balance != 300 {
		t.Fatalf("durable property replay=%+v err=%v", replay, err)
	}
	if audit, err := engine.ReconcileWallet("guild-a", "owner"); err != nil || !audit.Consistent || audit.WalletBalance != 350 {
		t.Fatalf("property ledger audit=%+v err=%v", audit, err)
	}
}

func TestConcurrentPropertyIncomeWithSameKeyCreditsOnce(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "property-race.wal"), &now)
	defer store.Close()
	config := PropertyConfig{PurchaseCost: 10, DailyIncome: 3, DefinitionVersion: 1}
	if _, err := engine.AdjustWallet("guild", "owner", "operator", 10, "synthetic property race funding", "property-race-fund"); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Property("buy", "guild", "owner", "property-race-buy", config); err != nil {
		t.Fatal(err)
	}
	const workers = 20
	var wg sync.WaitGroup
	duplicates := 0
	var mu sync.Mutex
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			result, err := engine.Property("collect", "guild", "owner", "same-property-income", config)
			if err != nil || result.Balance != 3 {
				t.Errorf("concurrent property income=%+v err=%v", result, err)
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
	status, err := engine.Property("status", "guild", "owner", "", config)
	if err != nil || status.Balance != 3 || status.LastCollectedAt.IsZero() {
		t.Fatalf("property after concurrent collect=%+v err=%v", status, err)
	}
	if duplicates != workers-1 {
		t.Fatalf("duplicate results=%d, want %d", duplicates, workers-1)
	}
}
