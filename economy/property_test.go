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

func TestPropertyPortfolioAtomicGuildScopedAndDurable(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	path := filepath.Join(t.TempDir(), "property-portfolio.wal")
	store, engine := openTestEngine(t, path, &now)
	config := PropertyPortfolioConfig{DefinitionVersion: 2, Assets: []PropertyAssetDefinition{
		{ID: "cottage", Name: "Moon Cottage", PurchaseCost: 100, DailyIncome: 15},
		{ID: "manor", Name: "Rose Manor", PurchaseCost: 250, DailyIncome: 40},
	}}
	if err := ValidatePropertyPortfolioConfig(config); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.AdjustWallet("guild-a", "owner", "operator", 500, "synthetic property portfolio funds", "property-portfolio-fund"); err != nil {
		t.Fatal(err)
	}
	status, err := engine.PropertyPortfolio("status", "guild-a", "owner", "", "", config)
	if err != nil || len(status.Assets) != 2 || status.Assets[0].ID != "cottage" || status.Assets[0].Owned {
		t.Fatalf("initial portfolio=%+v err=%v", status, err)
	}
	bought, err := engine.PropertyPortfolio("buy", "guild-a", "owner", "cottage", "property-v2-buy-cottage", config)
	if err != nil || bought.PurchaseCost != 100 || bought.Balance != 400 || len(bought.Assets) != 1 ||
		!bought.Assets[0].Owned || bought.Assets[0].PurchasedAt.IsZero() {
		t.Fatalf("portfolio buy=%+v err=%v", bought, err)
	}
	replay, err := engine.PropertyPortfolio("buy", "guild-a", "owner", "cottage", "property-v2-buy-cottage", config)
	if err != nil || !replay.Duplicate || replay.Balance != 400 || !replay.Assets[0].Owned {
		t.Fatalf("portfolio replay=%+v err=%v", replay, err)
	}
	if _, err := engine.PropertyPortfolio("buy", "guild-a", "owner", "manor", "property-v2-buy-cottage", config); !errors.Is(err, ErrIdempotency) {
		t.Fatalf("property portfolio reused request ID with another payload: %v", err)
	}
	if _, err := engine.PropertyPortfolio("buy", "guild-a", "owner", "cottage", "property-v2-buy-cottage-again", config); !errors.Is(err, ErrPropertyOwned) {
		t.Fatalf("second purchase err=%v", err)
	}
	manor, err := engine.PropertyPortfolio("buy", "guild-a", "owner", "manor", "property-v2-buy-manor", config)
	if err != nil || manor.Balance != 150 || len(manor.Assets) != 1 || manor.Assets[0].ID != "manor" || !manor.Assets[0].Owned {
		t.Fatalf("second asset purchase=%+v err=%v", manor, err)
	}
	if _, err := engine.PropertyPortfolio("status", "guild-b", "owner", "", "", config); err != nil {
		t.Fatalf("empty other-guild portfolio err=%v", err)
	}
	if _, err := engine.PropertyPortfolio("collect", "guild-b", "owner", "cottage", "cross-guild-collect", config); !errors.Is(err, ErrPropertyMissing) {
		t.Fatalf("cross-guild collect err=%v", err)
	}
	collected, err := engine.PropertyPortfolio("collect", "guild-a", "owner", "cottage", "property-v2-collect-cottage", config)
	if err != nil || collected.Income != 15 || collected.Balance != 165 || collected.Assets[0].LastCollectedAt.IsZero() {
		t.Fatalf("portfolio collect=%+v err=%v", collected, err)
	}
	if _, err := engine.PropertyPortfolio("collect", "guild-a", "owner", "cottage", "property-v2-collect-too-soon", config); !errors.Is(err, ErrPropertyCooldown) {
		t.Fatalf("portfolio cooldown err=%v", err)
	}
	if audit, err := engine.ReconcileWallet("guild-a", "owner"); err != nil || !audit.Consistent || audit.WalletBalance != 165 {
		t.Fatalf("portfolio ledger audit=%+v err=%v", audit, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	now = now.Add(propertyCollectionInterval)
	store, engine = openTestEngine(t, path, &now)
	defer store.Close()
	collected, err = engine.PropertyPortfolio("collect", "guild-a", "owner", "manor", "property-v2-collect-manor", config)
	if err != nil || collected.Income != 40 || collected.Balance != 205 {
		t.Fatalf("post-restart collect=%+v err=%v", collected, err)
	}
	replay, err = engine.PropertyPortfolio("collect", "guild-a", "owner", "cottage", "property-v2-collect-cottage", config)
	if err != nil || !replay.Duplicate || replay.Balance != 165 {
		t.Fatalf("post-restart idempotency=%+v err=%v", replay, err)
	}
	if audit, err := engine.ReconcileWallet("guild-a", "owner"); err != nil || !audit.Consistent || audit.WalletBalance != 205 {
		t.Fatalf("post-restart ledger audit=%+v err=%v", audit, err)
	}
}

func TestConcurrentPropertyPortfolioCollectionCreditsOnce(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "property-portfolio-race.wal"), &now)
	defer store.Close()
	config := PropertyPortfolioConfig{DefinitionVersion: 1, Assets: []PropertyAssetDefinition{{
		ID: "cottage", Name: "Moon Cottage", PurchaseCost: 5, DailyIncome: 3}}}
	if _, err := engine.AdjustWallet("guild", "owner", "operator", 5, "synthetic portfolio race funds", "property-portfolio-race-fund"); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.PropertyPortfolio("buy", "guild", "owner", "cottage", "portfolio-race-buy", config); err != nil {
		t.Fatal(err)
	}
	const workers = 16
	var wg sync.WaitGroup
	var mu sync.Mutex
	duplicates := 0
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			result, err := engine.PropertyPortfolio("collect", "guild", "owner", "cottage", "portfolio-race-collect", config)
			if err != nil || result.Balance != 3 || result.Income != 3 {
				t.Errorf("concurrent portfolio result=%+v err=%v", result, err)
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
	if duplicates != workers-1 {
		t.Fatalf("duplicate results=%d, want %d", duplicates, workers-1)
	}
	if audit, err := engine.ReconcileWallet("guild", "owner"); err != nil || !audit.Consistent || audit.WalletBalance != 3 {
		t.Fatalf("concurrent portfolio ledger=%+v err=%v", audit, err)
	}
}

func TestPropertyPortfolioKeepsPurchasedTermsAcrossCatalogUpdates(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "property-portfolio-config-update.wal"), &now)
	defer store.Close()
	initial := PropertyPortfolioConfig{DefinitionVersion: 1, Assets: []PropertyAssetDefinition{{
		ID: "cottage", Name: "Moon Cottage", PurchaseCost: 100, DailyIncome: 15}}}
	updated := PropertyPortfolioConfig{DefinitionVersion: 2, Assets: []PropertyAssetDefinition{{
		ID: "cottage", Name: "Moon Cottage", PurchaseCost: 500, DailyIncome: 99}}}
	if _, err := engine.AdjustWallet("guild", "owner", "operator", 100, "synthetic property configuration funds", "property-config-fund"); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.PropertyPortfolio("buy", "guild", "owner", "cottage", "property-config-buy", initial); err != nil {
		t.Fatal(err)
	}
	status, err := engine.PropertyPortfolio("status", "guild", "owner", "", "", updated)
	if err != nil || len(status.Assets) != 1 || status.Assets[0].PurchaseCost != 100 || status.Assets[0].DailyIncome != 15 {
		t.Fatalf("updated catalog changed purchased terms: %+v err=%v", status, err)
	}
	collected, err := engine.PropertyPortfolio("collect", "guild", "owner", "cottage", "property-config-collect", updated)
	if err != nil || collected.Income != 15 || collected.Balance != 15 || collected.Assets[0].DailyIncome != 15 {
		t.Fatalf("updated catalog changed purchased income: %+v err=%v", collected, err)
	}
}

func TestPropertyPortfolioConfigIsBoundedAndUnique(t *testing.T) {
	valid := PropertyAssetDefinition{ID: "cottage", Name: "Moon Cottage", PurchaseCost: 100, DailyIncome: 15}
	for name, config := range map[string]PropertyPortfolioConfig{
		"zero version":     {Assets: []PropertyAssetDefinition{valid}},
		"empty catalog":    {DefinitionVersion: 1},
		"duplicate ID":     {DefinitionVersion: 1, Assets: []PropertyAssetDefinition{valid, valid}},
		"invalid ID":       {DefinitionVersion: 1, Assets: []PropertyAssetDefinition{{ID: "Cottage", Name: "Moon Cottage", PurchaseCost: 1, DailyIncome: 1}}},
		"zero price":       {DefinitionVersion: 1, Assets: []PropertyAssetDefinition{{ID: "cottage", Name: "Moon Cottage", DailyIncome: 1}}},
		"negative income":  {DefinitionVersion: 1, Assets: []PropertyAssetDefinition{{ID: "cottage", Name: "Moon Cottage", PurchaseCost: 1, DailyIncome: -1}}},
		"excessive amount": {DefinitionVersion: 1, Assets: []PropertyAssetDefinition{{ID: "cottage", Name: "Moon Cottage", PurchaseCost: maxPropertyAmount + 1, DailyIncome: 1}}},
		"too many assets":  {DefinitionVersion: 1, Assets: make([]PropertyAssetDefinition, maxPropertyAssets+1)},
	} {
		t.Run(name, func(t *testing.T) {
			if err := ValidatePropertyPortfolioConfig(config); !errors.Is(err, ErrInvalidRequest) {
				t.Fatalf("invalid property catalog error=%v", err)
			}
		})
	}
}
