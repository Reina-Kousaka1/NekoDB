package economy

import (
	"errors"
	"math"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

func openUpgradeTestEngine(t *testing.T, path string, now *time.Time) (*storage.Store, *Engine) {
	t.Helper()
	store, err := storage.Open(path, make([]byte, 32))
	if err != nil {
		t.Fatal("open synthetic store")
	}
	engine, err := New(store, DailyConfig{Reward: 100, Cooldown: 24 * time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	engine.now = func() time.Time { return *now }
	return store, engine
}

func TestWorkUpgradeIsAtomicGuildScopedAndPersistsAcrossRestart(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	path := filepath.Join(t.TempDir(), "upgrades.wal")
	store, engine := openUpgradeTestEngine(t, path, &now)
	config := WorkUpgradeConfig{BaseCost: 100, CostStep: 50, MaxLevel: 3, BonusPerLevelBPS: 1_000, DefinitionVersion: 4}
	if _, err := engine.AdjustWallet("guild-a", "member", "admin", 500, "synthetic test funding", "fund-upgrade"); err != nil {
		t.Fatal(err)
	}
	status, err := engine.WorkUpgrade("status", "guild-a", "member", "", config)
	if err != nil || status.Level != 0 || status.NextCost != 100 || status.Balance != 500 {
		t.Fatalf("initial upgrade status=%+v err=%v", status, err)
	}
	purchased, err := engine.WorkUpgrade("buy", "guild-a", "member", "buy-level-one", config)
	if err != nil || purchased.Level != 1 || purchased.Cost != 100 || purchased.NextCost != 150 || purchased.Balance != 400 {
		t.Fatalf("first purchase=%+v err=%v", purchased, err)
	}
	replay, err := engine.WorkUpgrade("buy", "guild-a", "member", "buy-level-one", config)
	if err != nil || !replay.Duplicate || replay.Level != 1 || replay.Balance != 400 {
		t.Fatalf("purchase replay=%+v err=%v", replay, err)
	}
	work, err := engine.ClaimReward("work", "guild-a", "member", "work-after-upgrade", RewardConfig{
		Amount: 100, Cooldown: time.Hour, DefinitionVersion: 2, WorkUpgradeMaxLevel: config.MaxLevel,
		WorkUpgradeBonusBPS: config.BonusPerLevelBPS,
	})
	if err != nil || work.Amount != 110 || work.BaseAmount != 100 || work.UpgradeLevel != 1 || work.Balance != 510 {
		t.Fatalf("upgraded work reward=%+v err=%v", work, err)
	}
	otherGuild, err := engine.WorkUpgrade("status", "guild-b", "member", "", config)
	if err != nil || otherGuild.Level != 0 || otherGuild.Balance != 0 {
		t.Fatalf("other guild status=%+v err=%v", otherGuild, err)
	}
	entries, _, _, err := engine.LedgerPage("guild-a", "member", "", 10)
	if err != nil || len(entries) != 3 || entries[0].Kind != "reward" || entries[1].Kind != "work-upgrade" || entries[1].WalletDelta != -100 {
		t.Fatalf("ledger=%+v err=%v", entries, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	store, engine = openUpgradeTestEngine(t, path, &now)
	defer store.Close()
	restored, err := engine.WorkUpgrade("status", "guild-a", "member", "", config)
	if err != nil || restored.Level != 1 || restored.NextCost != 150 || restored.Balance != 510 {
		t.Fatalf("restored status=%+v err=%v", restored, err)
	}
	workReplay, err := engine.ClaimReward("work", "guild-a", "member", "work-after-upgrade", RewardConfig{
		Amount: 100, Cooldown: time.Hour, DefinitionVersion: 2, WorkUpgradeMaxLevel: config.MaxLevel,
		WorkUpgradeBonusBPS: config.BonusPerLevelBPS,
	})
	if err != nil || !workReplay.Duplicate || workReplay.Amount != 110 || workReplay.Balance != 510 {
		t.Fatalf("work replay=%+v err=%v", workReplay, err)
	}
}

func TestConcurrentWorkUpgradeRequestsCannotDoubleSpendOrLoseLevels(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	store, engine := openUpgradeTestEngine(t, filepath.Join(t.TempDir(), "upgrade-race.wal"), &now)
	defer store.Close()
	config := WorkUpgradeConfig{BaseCost: 100, CostStep: 50, MaxLevel: 3, BonusPerLevelBPS: 1_000, DefinitionVersion: 1}
	if _, err := engine.AdjustWallet("guild", "member", "admin", 1_000, "synthetic test funding", "fund-race"); err != nil {
		t.Fatal(err)
	}
	const workers = 12
	var wait sync.WaitGroup
	var mu sync.Mutex
	var successes, duplicates int
	errs := make([]error, workers)
	for i := 0; i < workers; i++ {
		wait.Add(1)
		go func(index int) {
			defer wait.Done()
			requestID := "same-purchase"
			if index%2 != 0 {
				requestID = "distinct-" + string(rune('a'+index))
			}
			result, err := engine.WorkUpgrade("buy", "guild", "member", requestID, config)
			mu.Lock()
			defer mu.Unlock()
			errs[index] = err
			if err == nil {
				if result.Duplicate {
					duplicates++
				} else {
					successes++
				}
			}
		}(i)
	}
	wait.Wait()
	for _, err := range errs {
		if err != nil && !errors.Is(err, ErrUpgradeMaxLevel) {
			t.Fatalf("concurrent upgrade error=%v", err)
		}
	}
	status, err := engine.WorkUpgrade("status", "guild", "member", "", config)
	if err != nil || status.Level != 3 || status.Balance != 1_000-100-150-200 || successes != 3 ||
		(duplicates != 0 && duplicates != workers/2-1) {
		t.Fatalf("concurrent outcome level=%d balance=%d successes=%d duplicates=%d err=%v",
			status.Level, status.Balance, successes, duplicates, err)
	}
}

func TestWorkUpgradeRejectsInvalidConfigInsufficientFundsAndOverflow(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	store, engine := openUpgradeTestEngine(t, filepath.Join(t.TempDir(), "upgrade-invalid.wal"), &now)
	defer store.Close()
	valid := WorkUpgradeConfig{BaseCost: 100, CostStep: 50, MaxLevel: 2, BonusPerLevelBPS: 1_000, DefinitionVersion: 1}
	if _, err := engine.WorkUpgrade("buy", "guild", "member", "poor-purchase", valid); !errors.Is(err, ErrInsufficient) {
		t.Fatalf("insufficient purchase error=%v", err)
	}
	if _, err := engine.WorkUpgrade("buy", "guild", "member", "bad-config", WorkUpgradeConfig{
		BaseCost: 1, MaxLevel: maxWorkUpgradeLevel + 1, BonusPerLevelBPS: 100, DefinitionVersion: 1,
	}); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("invalid config error=%v", err)
	}
	if _, err := engine.AdjustWallet("guild", "overflow-member", "admin", 1, "synthetic test funding", "overflow-fund"); err != nil {
		t.Fatal(err)
	}
	overflowUpgrade := WorkUpgradeConfig{BaseCost: 1, MaxLevel: 1, BonusPerLevelBPS: 1_000, DefinitionVersion: 1}
	if _, err := engine.WorkUpgrade("buy", "guild", "overflow-member", "overflow-level", overflowUpgrade); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.ClaimReward("work", "guild", "overflow-member", "overflow-work", RewardConfig{
		Amount: math.MaxInt64, Cooldown: time.Hour, DefinitionVersion: 1, WorkUpgradeMaxLevel: 1,
		WorkUpgradeBonusBPS: overflowUpgrade.BonusPerLevelBPS,
	}); !errors.Is(err, ErrOverflow) {
		t.Fatalf("work bonus overflow error=%v", err)
	}
}
