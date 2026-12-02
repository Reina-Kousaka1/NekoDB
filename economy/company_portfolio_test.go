package economy

import (
	"encoding/json"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

func TestCompanyPortfolioIsGuildScopedAtomicAndDurable(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	path := filepath.Join(t.TempDir(), "company-portfolio.wal")
	store, engine := openTestEngine(t, path, &now)
	config := CompanyPortfolioConfig{DefinitionVersion: 4, Assets: []CompanyAssetDefinition{
		{ID: "tea-shop", Name: "Tea Shop", FoundingCost: 100, DailyRevenue: 20,
			UpgradeBaseCost: 30, UpgradeCostStep: 10, RevenuePerLevel: 5, MaxLevel: 2},
		{ID: "bakery", Name: "Bakery", FoundingCost: 150, DailyRevenue: 25},
	}}
	if _, err := engine.AdjustWallet("guild-a", "owner", "operator", 1_000, "synthetic company portfolio funding", "portfolio-fund"); err != nil {
		t.Fatal(err)
	}
	catalog, err := engine.CompanyPortfolio("catalog", "guild-a", "owner", "", "", "", config)
	if err != nil || len(catalog.Assets) != 2 || catalog.Assets[0].ID != "bakery" || catalog.Assets[0].Owned {
		t.Fatalf("catalog=%+v err=%v", catalog, err)
	}
	founded, err := engine.CompanyPortfolio("found", "guild-a", "owner", "tea-shop", "Moonlight Tea", "company-found-1", config)
	if err != nil || founded.Balance != 900 || founded.FoundingCost != 100 || len(founded.Assets) != 1 || !founded.Assets[0].Owned {
		t.Fatalf("found=%+v err=%v", founded, err)
	}
	replay, err := engine.CompanyPortfolio("found", "guild-a", "owner", "tea-shop", "Moonlight Tea", "company-found-1", config)
	if err != nil || !replay.Duplicate || replay.Balance != 900 {
		t.Fatalf("found replay=%+v err=%v", replay, err)
	}
	if _, err := engine.CompanyPortfolio("found", "guild-a", "owner", "bakery", "Wonder Bakery", "company-found-1", config); !errors.Is(err, ErrIdempotency) {
		t.Fatalf("company portfolio reused request ID with another payload: %v", err)
	}
	if _, err := engine.CompanyPortfolio("found", "guild-a", "owner", "tea-shop", "Another Name", "company-found-2", config); !errors.Is(err, ErrCompanyExists) {
		t.Fatalf("duplicate company found err=%v", err)
	}
	if _, err := engine.CompanyPortfolio("found", "guild-a", "owner", "bakery", "Wonder Bakery", "company-found-3", config); err != nil {
		t.Fatalf("found second asset: %v", err)
	}
	status, err := engine.CompanyPortfolio("status", "guild-a", "owner", "", "", "", config)
	if err != nil || len(status.Assets) != 2 || !status.Assets[1].Owned || status.Assets[1].CompanyName != "Moonlight Tea" || status.Balance != 750 {
		t.Fatalf("portfolio status=%+v err=%v", status, err)
	}
	changed := CompanyPortfolioConfig{DefinitionVersion: 5, Assets: []CompanyAssetDefinition{
		{ID: "tea-shop", Name: "Tea Shop", FoundingCost: 999, DailyRevenue: 999,
			UpgradeBaseCost: 999, UpgradeCostStep: 1, RevenuePerLevel: 99, MaxLevel: 1},
		config.Assets[1],
	}}
	status, err = engine.CompanyPortfolio("status", "guild-a", "owner", "tea-shop", "", "", changed)
	if err != nil || len(status.Assets) != 1 || status.Assets[0].FoundingCost != 100 || status.Assets[0].DailyRevenue != 20 {
		t.Fatalf("existing company repriced by definition update: %+v err=%v", status, err)
	}
	if _, err := engine.CompanyPortfolio("catalog", "guild-a", "owner", "", "", "", CompanyPortfolioConfig{
		DefinitionVersion: 6, Assets: []CompanyAssetDefinition{config.Assets[1]},
	}); !errors.Is(err, storage.ErrCorrupt) {
		t.Fatalf("owned company disappeared from catalog err=%v", err)
	}
	if _, err := engine.CompanyPortfolio("status", "guild-b", "owner", "", "", "", config); err != nil {
		t.Fatalf("empty other-guild portfolio: %v", err)
	} else {
		other, _ := engine.CompanyPortfolio("status", "guild-b", "owner", "", "", "", config)
		if other.Assets[0].Owned || other.Assets[1].Owned {
			t.Fatalf("company leaked across guilds: %+v", other)
		}
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, engine = openTestEngine(t, path, &now)
	defer store.Close()
	status, err = engine.CompanyPortfolio("status", "guild-a", "owner", "", "", "", config)
	if err != nil || len(status.Assets) != 2 || !status.Assets[0].Owned || !status.Assets[1].Owned || status.Balance != 750 {
		t.Fatalf("reopened portfolio=%+v err=%v", status, err)
	}
	if _, err := engine.AdjustWallet("guild-a", "owner", "operator", 1, "synthetic company clock test", "company-clock-fund"); err != nil {
		t.Fatal(err)
	}
	now = now.Add(companyCollectionInterval)
	collected, err := engine.CompanyPortfolio("collect", "guild-a", "owner", "tea-shop", "", "company-collect-1", changed)
	if err != nil || collected.Revenue != 20 || collected.Balance != 771 {
		t.Fatalf("collect after restart=%+v err=%v", collected, err)
	}
	upgraded, err := engine.CompanyPortfolio("upgrade", "guild-a", "owner", "tea-shop", "", "company-upgrade-1", changed)
	if err != nil || upgraded.UpgradeCost != 30 || upgraded.Balance != 741 || upgraded.Assets[0].Level != 1 || upgraded.Assets[0].DailyRevenue != 25 {
		t.Fatalf("upgrade kept founding terms=%+v err=%v", upgraded, err)
	}
	if audit, err := engine.ReconcileWallet("guild-a", "owner"); err != nil || !audit.Consistent || audit.WalletBalance != 741 {
		t.Fatalf("wallet reconciliation=%+v err=%v", audit, err)
	}
}

func TestConcurrentCompanyPortfolioCollectionCreditsOnce(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "company-portfolio-race.wal"), &now)
	defer store.Close()
	config := CompanyPortfolioConfig{DefinitionVersion: 1, Assets: []CompanyAssetDefinition{{
		ID: "tea-shop", Name: "Tea Shop", FoundingCost: 10, DailyRevenue: 3,
	}}}
	if _, err := engine.AdjustWallet("guild", "owner", "operator", 10, "synthetic concurrent company funding", "portfolio-race-fund"); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.CompanyPortfolio("found", "guild", "owner", "tea-shop", "Night Owls", "portfolio-race-found", config); err != nil {
		t.Fatal(err)
	}
	const workers = 24
	var wg sync.WaitGroup
	var mu sync.Mutex
	duplicates := 0
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			result, err := engine.CompanyPortfolio("collect", "guild", "owner", "tea-shop", "", "portfolio-same-collect", config)
			if err != nil || result.Revenue != 3 || result.Balance != 3 {
				t.Errorf("concurrent collect=%+v err=%v", result, err)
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
	status, err := engine.CompanyPortfolio("status", "guild", "owner", "", "", "", config)
	if err != nil || status.Balance != 3 || !status.Assets[0].Owned || status.Assets[0].LastCollectedAt.IsZero() {
		t.Fatalf("status after concurrent collection=%+v err=%v", status, err)
	}
	if duplicates != workers-1 {
		t.Fatalf("duplicate results=%d, want %d", duplicates, workers-1)
	}
}

func TestCompanyPortfolioFailsClosedForLegacyCompany(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	path := filepath.Join(t.TempDir(), "company-portfolio-legacy.wal")
	store, engine := openTestEngine(t, path, &now)
	defer store.Close()
	legacyConfig := CompanyConfig{FoundingCost: 10, DailyRevenue: 2, DefinitionVersion: 1}
	if _, err := engine.AdjustWallet("guild", "owner", "operator", 20, "synthetic legacy company funding", "legacy-company-fund"); err != nil {
		t.Fatal(err)
	}
	legacy, err := engine.Company("found", "guild", "owner", "Old Company", "legacy-company-found", legacyConfig)
	if err != nil || legacy.Name != "Old Company" {
		t.Fatalf("legacy company=%+v err=%v", legacy, err)
	}
	portfolioConfig := CompanyPortfolioConfig{DefinitionVersion: 1, Assets: []CompanyAssetDefinition{{
		ID: "tea-shop", Name: "Tea Shop", FoundingCost: 10, DailyRevenue: 3,
	}}}
	for _, action := range []string{"catalog", "status", "found"} {
		companyID, name, requestID := "tea-shop", "", ""
		if action == "catalog" {
			companyID = ""
		}
		if action == "found" {
			name, requestID = "New Company", "portfolio-legacy-"+action
		}
		_, err := engine.CompanyPortfolio(action, "guild", "owner", companyID, name, requestID, portfolioConfig)
		if !errors.Is(err, ErrCompanyLegacyConflict) {
			t.Fatalf("action %s error=%v, want explicit legacy conflict", action, err)
		}
	}
	unchanged, err := engine.Company("status", "guild", "owner", "", "", legacyConfig)
	if err != nil || unchanged.Name != "Old Company" || unchanged.Balance != 10 {
		t.Fatalf("legacy company changed after blocked portfolio access: %+v err=%v", unchanged, err)
	}
}

func TestCompanyPortfolioIndexFallsBackForExistingRecordsAndRejectsCorruption(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "company-portfolio-index.wal"), &now)
	defer store.Close()
	config := CompanyPortfolioConfig{DefinitionVersion: 1, Assets: []CompanyAssetDefinition{{
		ID: "tea-shop", Name: "Tea Shop", FoundingCost: 10, DailyRevenue: 2,
	}}}
	if _, err := engine.AdjustWallet("guild", "owner", "operator", 20, "synthetic company index funding", "company-index-fund"); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.CompanyPortfolio("found", "guild", "owner", "tea-shop", "Night Owls", "company-index-found", config); err != nil {
		t.Fatal(err)
	}
	indexKey := engine.key("company-v2-index:guild:owner")
	if _, err := store.Commit("company-index-legacy-shape", []storage.Mutation{{Key: indexKey, Delete: true}}); err != nil {
		t.Fatal(err)
	}
	status, err := engine.CompanyPortfolio("status", "guild", "owner", "", "", "", config)
	if err != nil || len(status.Assets) != 1 || !status.Assets[0].Owned {
		t.Fatalf("existing portfolio without index=%+v err=%v", status, err)
	}
	if _, err := engine.CompanyPortfolio("rename", "guild", "owner", "tea-shop", "Night Owls II", "company-index-rename", config); err != nil {
		t.Fatal(err)
	}
	if encoded, exists, err := store.Get(indexKey); err != nil || !exists {
		t.Fatalf("portfolio index was not recreated: exists=%t err=%v", exists, err)
	} else {
		var index companyPortfolioIndex
		if json.Unmarshal(encoded, &index) != nil || index.Version != companyPortfolioIndexVersion ||
			len(index.IDs) != 1 || index.IDs[0] != "tea-shop" {
			t.Fatalf("rebuilt index=%+v", index)
		}
	}
	if _, err := store.Commit("company-index-corrupt", []storage.Mutation{{Key: indexKey, Value: []byte("not-json")}}); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.CompanyPortfolio("status", "guild", "owner", "", "", "", config); !errors.Is(err, storage.ErrCorrupt) {
		t.Fatalf("corrupt owner index status error=%v", err)
	}
}

func TestCompanyPortfolioConfigIsBoundedAndUnique(t *testing.T) {
	valid := CompanyAssetDefinition{ID: "tea-shop", Name: "Tea Shop", FoundingCost: 10, DailyRevenue: 2}
	for name, config := range map[string]CompanyPortfolioConfig{
		"zero version":  {Assets: []CompanyAssetDefinition{valid}},
		"empty catalog": {DefinitionVersion: 1},
		"duplicate ID":  {DefinitionVersion: 1, Assets: []CompanyAssetDefinition{valid, valid}},
		"invalid ID": {DefinitionVersion: 1, Assets: []CompanyAssetDefinition{{
			ID: "TeaShop", Name: "Tea Shop", FoundingCost: 10, DailyRevenue: 2,
		}}},
		"negative cost": {DefinitionVersion: 1, Assets: []CompanyAssetDefinition{{
			ID: "tea-shop", Name: "Tea Shop", FoundingCost: -1, DailyRevenue: 2,
		}}},
		"too many assets": {DefinitionVersion: 1, Assets: make([]CompanyAssetDefinition, maxCompanyAssets+1)},
	} {
		t.Run(name, func(t *testing.T) {
			if err := ValidateCompanyPortfolioConfig(config); !errors.Is(err, ErrInvalidRequest) {
				t.Fatalf("invalid company catalog error=%v", err)
			}
		})
	}
}
