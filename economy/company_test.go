package economy

import (
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestCompanyFoundCollectIsAtomicGuildScopedAndDurable(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	path := filepath.Join(t.TempDir(), "company.wal")
	store, engine := openTestEngine(t, path, &now)
	if _, err := engine.AdjustWallet("guild-a", "owner", "operator", 1_000, "synthetic company test funding", "fund-company"); err != nil {
		t.Fatal(err)
	}
	config := CompanyConfig{FoundingCost: 250, DailyRevenue: 40, DefinitionVersion: 3}
	founded, err := engine.Company("found", "guild-a", "owner", "Moonlight Tea", "found-1", config)
	if err != nil || founded.Name != "Moonlight Tea" || founded.Balance != 750 || founded.FoundingCost != 250 || founded.NextCollectionAt.After(now) {
		t.Fatalf("found=%+v err=%v", founded, err)
	}
	replay, err := engine.Company("found", "guild-a", "owner", "Moonlight Tea", "found-1", config)
	if err != nil || !replay.Duplicate || replay.Balance != 750 {
		t.Fatalf("found replay=%+v err=%v", replay, err)
	}
	if _, err := engine.Company("found", "guild-a", "owner", "Other Name", "found-2", config); !errors.Is(err, ErrCompanyExists) {
		t.Fatalf("second company err=%v", err)
	}
	status, err := engine.Company("status", "guild-a", "owner", "", "", config)
	if err != nil || status.Name != "Moonlight Tea" || status.Balance != 750 || !status.NextCollectionAt.Equal(now) {
		t.Fatalf("status=%+v err=%v", status, err)
	}
	collected, err := engine.Company("collect", "guild-a", "owner", "", "collect-1", config)
	if err != nil || collected.Revenue != 40 || collected.Balance != 790 || !collected.LastCollectedAt.Equal(now) {
		t.Fatalf("collect=%+v err=%v", collected, err)
	}
	replay, err = engine.Company("collect", "guild-a", "owner", "", "collect-1", config)
	if err != nil || !replay.Duplicate || replay.Balance != 790 {
		t.Fatalf("collect replay=%+v err=%v", replay, err)
	}
	if _, err := engine.Company("collect", "guild-a", "owner", "", "collect-2", config); !errors.Is(err, ErrCompanyCooldown) {
		t.Fatalf("early collection err=%v", err)
	}
	if _, err := engine.Company("status", "guild-b", "owner", "", "", config); !errors.Is(err, ErrCompanyNotFound) {
		t.Fatalf("other guild company status err=%v", err)
	}
	if audit, err := engine.ReconcileWallet("guild-a", "owner"); err != nil || !audit.Consistent || audit.WalletBalance != 790 {
		t.Fatalf("wallet audit=%+v err=%v", audit, err)
	}
	entries, _, _, err := engine.LedgerPage("guild-a", "owner", "", 10)
	if err != nil || len(entries) != 3 || entries[0].Kind != "company-revenue" || entries[1].Kind != "company-found" {
		t.Fatalf("company ledger=%+v err=%v", entries, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	now = now.Add(companyCollectionInterval)
	store, engine = openTestEngine(t, path, &now)
	defer store.Close()
	collected, err = engine.Company("collect", "guild-a", "owner", "", "collect-2", config)
	if err != nil || collected.Balance != 830 || collected.Revenue != 40 {
		t.Fatalf("collection after restart=%+v err=%v", collected, err)
	}
	replay, err = engine.Company("found", "guild-a", "owner", "Moonlight Tea", "found-1", config)
	if err != nil || !replay.Duplicate || replay.Balance != 750 {
		t.Fatalf("durable founding replay=%+v err=%v", replay, err)
	}
	status, err = engine.Company("status", "guild-a", "owner", "", "", config)
	if err != nil || status.Balance != 830 || status.LastCollectedAt.IsZero() {
		t.Fatalf("reopened status=%+v err=%v", status, err)
	}
}

func TestConcurrentCompanyCollectionCreditsOnce(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "company-race.wal"), &now)
	defer store.Close()
	config := CompanyConfig{FoundingCost: 10, DailyRevenue: 3, DefinitionVersion: 1}
	if _, err := engine.AdjustWallet("guild", "owner", "operator", 10, "synthetic company race funding", "race-fund"); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Company("found", "guild", "owner", "Night Owls", "found", config); err != nil {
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
			result, err := engine.Company("collect", "guild", "owner", "", "same-collect", config)
			if err != nil || result.Balance != 3 {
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
	status, err := engine.Company("status", "guild", "owner", "", "", config)
	if err != nil || status.Balance != 3 || status.LastCollectedAt.IsZero() {
		t.Fatalf("status after concurrent collection=%+v err=%v", status, err)
	}
	entries, _, _, err := engine.LedgerPage("guild", "owner", "", 10)
	if err != nil || len(entries) != 3 || entries[0].Kind != "company-revenue" || entries[1].Kind != "company-found" {
		t.Fatalf("concurrent company ledger=%+v err=%v", entries, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if duplicates != workers-1 {
		t.Fatalf("duplicate results=%d, want %d", duplicates, workers-1)
	}
}

func TestCompanyRenameIsAtomicIdempotentAndDurable(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	path := filepath.Join(t.TempDir(), "company-rename.wal")
	store, engine := openTestEngine(t, path, &now)
	config := CompanyConfig{FoundingCost: 10, DailyRevenue: 3, DefinitionVersion: 1}
	if _, err := engine.AdjustWallet("guild", "owner", "operator", 10, "synthetic company rename funds", "rename-fund"); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Company("found", "guild", "owner", "Moonlight Tea", "rename-found", config); err != nil {
		t.Fatal(err)
	}
	renamed, err := engine.Company("rename", "guild", "owner", "Midnight Tea Room", "rename-1", config)
	if err != nil || renamed.Action != "rename" || renamed.Name != "Midnight Tea Room" || renamed.Balance != 0 {
		t.Fatalf("rename=%+v err=%v", renamed, err)
	}
	replay, err := engine.Company("rename", "guild", "owner", "Midnight Tea Room", "rename-1", config)
	if err != nil || !replay.Duplicate || replay.Name != renamed.Name || replay.Balance != renamed.Balance {
		t.Fatalf("rename replay=%+v err=%v", replay, err)
	}
	if _, err := engine.Company("rename", "guild", "owner", "Different Name", "rename-1", config); !errors.Is(err, ErrIdempotency) {
		t.Fatalf("changed payload with same rename key err=%v", err)
	}
	if _, err := engine.Company("rename", "guild", "owner", "Midnight Tea Room", "rename-2", config); !errors.Is(err, ErrCompanyName) {
		t.Fatalf("unchanged rename err=%v", err)
	}
	entries, _, _, err := engine.LedgerPage("guild", "owner", "", 10)
	if err != nil || len(entries) != 2 || entries[0].Kind != "company-found" {
		t.Fatalf("non-financial rename unexpectedly changed wallet ledger: entries=%+v err=%v", entries, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, engine = openTestEngine(t, path, &now)
	defer store.Close()
	status, err := engine.Company("status", "guild", "owner", "", "", config)
	if err != nil || status.Name != "Midnight Tea Room" || status.Balance != 0 {
		t.Fatalf("reopened renamed company=%+v err=%v", status, err)
	}
	replay, err = engine.Company("rename", "guild", "owner", "Midnight Tea Room", "rename-1", config)
	if err != nil || !replay.Duplicate || replay.Name != "Midnight Tea Room" {
		t.Fatalf("durable rename replay=%+v err=%v", replay, err)
	}
}

func TestCompanyRejectsInvalidConfigurationAndNames(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "company-invalid.wal"), &now)
	defer store.Close()
	config := CompanyConfig{FoundingCost: 10, DailyRevenue: 2, DefinitionVersion: 1}
	if _, err := engine.Company("found", "guild", "owner", "\n", "bad-name", config); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("invalid company name err=%v", err)
	}
	if _, err := engine.Company("found", "guild", "owner", "Name", "low-version", CompanyConfig{FoundingCost: 10, DailyRevenue: 2}); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("missing definition version err=%v", err)
	}
	if _, err := engine.Company("found", "guild", "owner", "A Name Longer Than the Configured Limit Could Ever Permit Here", "long-name", config); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("overlong name err=%v", err)
	}
	if _, err := engine.Company("status", "guild", "owner", "", "", config); !errors.Is(err, ErrCompanyNotFound) {
		t.Fatalf("missing company status err=%v", err)
	}
}

func TestCompanyUpgradePersistsRatesAndIsIdempotent(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	path := filepath.Join(t.TempDir(), "company-upgrade.wal")
	store, engine := openTestEngine(t, path, &now)
	config := CompanyConfig{FoundingCost: 10, DailyRevenue: 5, UpgradeBaseCost: 20,
		UpgradeCostStep: 10, RevenuePerLevel: 3, MaxLevel: 3, DefinitionVersion: 4}
	if _, err := engine.AdjustWallet("guild", "owner", "operator", 100, "synthetic company upgrade funding", "upgrade-fund"); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Company("found", "guild", "owner", "Night Owls", "found-company", config); err != nil {
		t.Fatal(err)
	}
	status, err := engine.Company("status", "guild", "owner", "", "", config)
	if err != nil || status.Level != 0 || status.DailyRevenue != 5 || status.NextUpgradeCost != 20 {
		t.Fatalf("initial company status=%+v err=%v", status, err)
	}
	upgraded, err := engine.Company("upgrade", "guild", "owner", "", "upgrade-1", config)
	if err != nil || upgraded.Level != 1 || upgraded.DailyRevenue != 8 || upgraded.UpgradeCost != 20 || upgraded.Balance != 70 || upgraded.NextUpgradeCost != 30 {
		t.Fatalf("company upgrade=%+v err=%v", upgraded, err)
	}
	replay, err := engine.Company("upgrade", "guild", "owner", "", "upgrade-1", config)
	if err != nil || !replay.Duplicate || replay.Balance != upgraded.Balance || replay.Level != 1 {
		t.Fatalf("company upgrade replay=%+v err=%v", replay, err)
	}
	if _, err := engine.Company("upgrade", "guild", "owner", "", "upgrade-2", config); err != nil {
		t.Fatal(err)
	}
	status, err = engine.Company("status", "guild", "owner", "", "", config)
	if err != nil || status.Level != 2 || status.DailyRevenue != 11 || status.NextUpgradeCost != 40 {
		t.Fatalf("second company status=%+v err=%v", status, err)
	}
	thirdUpgrade, err := engine.Company("upgrade", "guild", "owner", "", "upgrade-3", config)
	if err != nil || thirdUpgrade.Level != 3 || thirdUpgrade.Balance != 0 || thirdUpgrade.DailyRevenue != 14 || thirdUpgrade.NextUpgradeCost != 0 {
		t.Fatalf("third company upgrade=%+v err=%v", thirdUpgrade, err)
	}
	if _, err := engine.Company("upgrade", "guild", "owner", "", "upgrade-4", config); !errors.Is(err, ErrCompanyMaxLevel) {
		t.Fatalf("upgrade beyond maximum err=%v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, engine = openTestEngine(t, path, &now)
	defer store.Close()
	status, err = engine.Company("status", "guild", "owner", "", "", config)
	if err != nil || status.Level != 3 || status.DailyRevenue != 14 || status.Balance != 0 {
		t.Fatalf("company status after restart=%+v err=%v", status, err)
	}
	entries, _, _, err := engine.LedgerPage("guild", "owner", "", 10)
	if err != nil || len(entries) != 5 || entries[0].Kind != "company-upgrade" || entries[1].Kind != "company-upgrade" {
		t.Fatalf("company upgrade ledger=%+v err=%v", entries, err)
	}
}

func TestConcurrentCompanyUpgradeWithSameKeyChargesOnce(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "company-upgrade-race.wal"), &now)
	defer store.Close()
	config := CompanyConfig{FoundingCost: 10, DailyRevenue: 5, UpgradeBaseCost: 20,
		UpgradeCostStep: 10, RevenuePerLevel: 3, MaxLevel: 3, DefinitionVersion: 1}
	if _, err := engine.AdjustWallet("guild", "owner", "operator", 100, "synthetic race funding", "upgrade-race-fund"); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Company("found", "guild", "owner", "Night Owls", "upgrade-race-found", config); err != nil {
		t.Fatal(err)
	}
	const workers = 16
	var wg sync.WaitGroup
	duplicates := 0
	var mu sync.Mutex
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			result, err := engine.Company("upgrade", "guild", "owner", "", "same-upgrade", config)
			if err != nil || result.Level != 1 || result.Balance != 70 {
				t.Errorf("concurrent upgrade=%+v err=%v", result, err)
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
	status, err := engine.Company("status", "guild", "owner", "", "", config)
	if err != nil || status.Level != 1 || status.Balance != 70 || status.DailyRevenue != 8 {
		t.Fatalf("status after concurrent upgrade=%+v err=%v", status, err)
	}
	if duplicates != workers-1 {
		t.Fatalf("duplicate results=%d, want %d", duplicates, workers-1)
	}
}
