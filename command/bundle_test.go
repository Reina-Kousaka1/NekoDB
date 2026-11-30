package command

import (
	"errors"
	"testing"
)

func TestPutDefinitionsIsAtomicAndIdempotent(t *testing.T) {
	store := openCommandStore(t, t.TempDir()+"/commands.wal")
	defer store.Close()
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := engine.PutDefinition("nekotori", "economy", Definition{
		Name: "daily", Version: 1, Kind: KindDaily, Enabled: true, DailyReward: 100, CooldownMS: 86_400_000,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.PutDefinition("nekotori", "economy", Definition{
		Name: "weekly", Version: 2, Kind: KindWeekly, Enabled: true, RewardAmount: 500, CooldownMS: 604_800_000,
	}); err != nil {
		t.Fatal(err)
	}
	before, err := store.Stats()
	if err != nil {
		t.Fatal(err)
	}

	conflicting := []Definition{
		{Name: "daily", Version: 2, Kind: KindDaily, Enabled: true, DailyReward: 125, CooldownMS: 86_400_000},
		{Name: "weekly", Version: 1, Kind: KindWeekly, Enabled: true, RewardAmount: 450, CooldownMS: 604_800_000},
	}
	if _, err := engine.PutDefinitions("nekotori", "economy", conflicting); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("conflicting bundle error=%v, want version conflict", err)
	}
	unchangedDaily, found, err := engine.Definition("nekotori", "economy", "daily")
	if err != nil || !found || unchangedDaily.Version != 1 || unchangedDaily.DailyReward != 100 {
		t.Fatalf("partial bundle write occurred: definition=%+v found=%v err=%v", unchangedDaily, found, err)
	}
	afterConflict, err := store.Stats()
	if err != nil || afterConflict.Sequence != before.Sequence {
		t.Fatalf("conflicting bundle changed store sequence: before=%d after=%d err=%v", before.Sequence, afterConflict.Sequence, err)
	}

	valid := []Definition{
		{Name: "daily", Version: 2, Kind: KindDaily, Enabled: true, DailyReward: 125, CooldownMS: 86_400_000},
		{Name: "weekly", Version: 3, Kind: KindWeekly, Enabled: true, RewardAmount: 550, CooldownMS: 604_800_000},
	}
	duplicate, err := engine.PutDefinitions("nekotori", "economy", valid)
	if err != nil || duplicate {
		t.Fatalf("first valid bundle duplicate=%v err=%v", duplicate, err)
	}
	committed, err := store.Stats()
	if err != nil || committed.Sequence != before.Sequence+1 {
		t.Fatalf("bundle did not use one atomic commit: before=%d committed=%d err=%v", before.Sequence, committed.Sequence, err)
	}
	duplicate, err = engine.PutDefinitions("nekotori", "economy", valid)
	if err != nil || !duplicate {
		t.Fatalf("bundle replay duplicate=%v err=%v", duplicate, err)
	}
	afterReplay, err := store.Stats()
	if err != nil || afterReplay.Sequence != committed.Sequence {
		t.Fatalf("bundle replay changed store sequence: committed=%d after=%d err=%v", committed.Sequence, afterReplay.Sequence, err)
	}
}

func TestPutDefinitionsRejectsDuplicateAndOversizedBundles(t *testing.T) {
	store := openCommandStore(t, t.TempDir()+"/commands.wal")
	defer store.Close()
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	daily := Definition{Name: "daily", Version: 1, Kind: KindDaily, Enabled: true, DailyReward: 100, CooldownMS: 86_400_000}
	if _, err := engine.PutDefinitions("nekotori", "economy", []Definition{daily, daily}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("duplicate names error=%v, want invalid", err)
	}
	tooMany := make([]Definition, MaxDefinitionBundleCount+1)
	for index := range tooMany {
		tooMany[index] = Definition{Name: "daily", Version: 1, Kind: KindDaily, Enabled: true, DailyReward: 100, CooldownMS: 86_400_000}
	}
	if _, err := engine.PutDefinitions("nekotori", "economy", tooMany); !errors.Is(err, ErrInvalid) {
		t.Fatalf("oversized bundle error=%v, want invalid", err)
	}
	if stats, err := store.Stats(); err != nil || stats.Sequence != 0 {
		t.Fatalf("invalid bundle mutated store: stats=%+v err=%v", stats, err)
	}
}
