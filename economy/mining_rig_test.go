package economy

import (
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestMiningRigKeepsVirtualAssetsSeparateAndDurable(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	path := filepath.Join(t.TempDir(), "mining-rig.wal")
	store, engine := openTestEngine(t, path, &now)
	defer func() {
		if store != nil {
			_ = store.Close()
		}
	}()
	config := MiningRigConfig{PurchaseCost: 200, ElectricityCost: 20, AssetID: "moonstone", UnitsPerCycle: 5, DefinitionVersion: 1}
	if !validMiningRigConfig(config) || !safeID.MatchString("guild-a") || !safeID.MatchString("owner") || !safeID.MatchString("build-1") {
		t.Fatal("test fixtures rejected by mining rig validation")
	}
	if engine == nil || engine.store == nil || engine.now().UnixMilli() <= 0 {
		t.Fatalf("engine validation: engine=%v now=%v", engine, engine.now())
	}
	if _, err := engine.AdjustWallet("guild-a", "owner", "operator", 1_000, "synthetic rig test funding", "rig-fund"); err != nil {
		t.Fatal(err)
	}
	built, err := engine.MiningRig("build", "guild-a", "owner", "build-1", config)
	if err != nil || built.WalletBalance != 800 || built.AssetBalance != 0 || built.Cost != 200 {
		t.Fatalf("build=%+v err=%v", built, err)
	}
	replay, err := engine.MiningRig("build", "guild-a", "owner", "build-1", config)
	if err != nil || !replay.Duplicate || replay.WalletBalance != 800 {
		t.Fatalf("build replay=%+v err=%v", replay, err)
	}
	if _, err := engine.MiningRig("power", "guild-a", "owner", "power-1", config); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.MiningRig("power", "guild-a", "owner", "power-2", config); !errors.Is(err, ErrRigPowerActive) {
		t.Fatalf("second power payment err=%v", err)
	}
	if _, err := engine.MiningRig("collect", "guild-a", "owner", "collect-early", config); !errors.Is(err, ErrRigNotReady) {
		t.Fatalf("early collection err=%v", err)
	}
	now = now.Add(miningCycle)
	const workers = 20
	var wg sync.WaitGroup
	var mu sync.Mutex
	duplicates := 0
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got, callErr := engine.MiningRig("collect", "guild-a", "owner", "collect-once", config)
			if callErr != nil {
				t.Errorf("collect: %v", callErr)
				return
			}
			if got.Duplicate {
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
	status, err := engine.MiningRig("status", "guild-a", "owner", "", config)
	if err != nil || status.AssetBalance != 5 || status.WalletBalance != 780 || status.PowerPaid {
		t.Fatalf("status=%+v err=%v", status, err)
	}
	if _, err := engine.MiningRig("status", "guild-b", "owner", "", config); !errors.Is(err, ErrRigMissing) {
		t.Fatalf("cross-guild status err=%v", err)
	}
	if _, err := engine.MiningRig("status", "guild-a", "owner", "", MiningRigConfig{AssetID: "other", PurchaseCost: 200, ElectricityCost: 20, UnitsPerCycle: 5, DefinitionVersion: 1}); !errors.Is(err, ErrRigDefinitionChanged) {
		t.Fatalf("changed asset id err=%v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store = nil
	store, engine = openTestEngine(t, path, &now)
	defer store.Close()
	status, err = engine.MiningRig("status", "guild-a", "owner", "", config)
	if err != nil || status.AssetBalance != 5 || status.WalletBalance != 780 {
		t.Fatalf("reopened status=%+v err=%v", status, err)
	}
	replay, err = engine.MiningRig("collect", "guild-a", "owner", "collect-once", config)
	if err != nil || !replay.Duplicate || replay.AssetBalance != 5 {
		t.Fatalf("durable collect replay=%+v err=%v", replay, err)
	}
	if audit, err := engine.ReconcileWallet("guild-a", "owner"); err != nil || !audit.Consistent || audit.WalletBalance != 780 {
		t.Fatalf("wallet audit=%+v err=%v", audit, err)
	}
}
