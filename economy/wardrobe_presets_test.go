package economy

import (
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

func TestWardrobePresetsGuildIsolationReplayAndRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wardrobe-presets.wal")
	now := time.Date(2026, 11, 29, 14, 0, 0, 0, time.UTC)
	open := func() (*storage.Store, *Engine) {
		store, err := storage.Open(path, []byte("0123456789abcdef0123456789abcdef"))
		if err != nil {
			t.Fatal(err)
		}
		engine, err := New(store, DailyConfig{Reward: 10, Cooldown: time.Minute})
		if err != nil {
			t.Fatal(err)
		}
		engine.now = func() time.Time { return now }
		return store, engine
	}
	store, engine := open()
	defer func() { _ = store.Close() }()
	if _, err := engine.ClaimDaily("guild-1", "user-1", "daily"); err != nil {
		t.Fatal(err)
	}
	for _, item := range []struct{ id, slot, name string }{{"moon-bow", "head", "Moon Bow"}, {"pearl-bell", "neck", "Pearl Bell"}} {
		if _, err := engine.Purchase("guild-1", "user-1", "buy-"+item.id, PurchaseConfig{ItemID: item.id, Name: item.name, Price: 1, DefinitionVersion: 1}); err != nil {
			t.Fatal(err)
		}
		if _, err := engine.SetWardrobeSlot("guild-1", "user-1", item.slot, item.id, item.name, "equip-"+item.id, 1); err != nil {
			t.Fatal(err)
		}
	}
	saved, err := engine.SaveWardrobePreset("guild-1", "user-1", "evening", "save-evening")
	if err != nil || len(saved.Items) != 2 || saved.Items[0].Slot != "head" || saved.Items[1].Slot != "neck" {
		t.Fatalf("saved preset=%+v err=%v", saved, err)
	}
	replay, err := engine.SaveWardrobePreset("guild-1", "user-1", "evening", "save-evening")
	if err != nil || !replay.Duplicate || len(replay.Items) != 2 {
		t.Fatalf("save replay=%+v err=%v", replay, err)
	}
	if _, err := engine.SaveWardrobePreset("guild-1", "user-1", "casual", "save-evening"); !errors.Is(err, ErrIdempotency) {
		t.Fatalf("changed save replay error=%v", err)
	}
	if _, err := engine.SetWardrobeSlot("guild-1", "user-1", "neck", "", "", "clear-neck", 1); err != nil {
		t.Fatal(err)
	}
	allowed := []WardrobeEntry{{Slot: "head", ItemID: "moon-bow", Name: "Moon Bow"}, {Slot: "neck", ItemID: "pearl-bell", Name: "Pearl Bell"}}
	const workers = 12
	results := make(chan WardrobePresetResult, workers)
	errs := make(chan error, workers)
	var wait sync.WaitGroup
	for i := 0; i < workers; i++ {
		wait.Add(1)
		go func() {
			defer wait.Done()
			result, err := engine.ApplyWardrobePreset("guild-1", "user-1", "evening", "apply-evening", allowed, 2)
			results <- result
			errs <- err
		}()
	}
	wait.Wait()
	close(results)
	close(errs)
	first, replayCount := false, 0
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent apply error=%v", err)
		}
	}
	for result := range results {
		if !result.Duplicate {
			if first {
				t.Fatal("concurrent apply returned multiple first results")
			}
			first = true
		} else {
			replayCount++
		}
		if len(result.Items) != 2 {
			t.Fatalf("apply result=%+v", result)
		}
	}
	if !first || replayCount != workers-1 {
		t.Fatalf("first=%v replay count=%d", first, replayCount)
	}
	got, err := engine.Wardrobe("guild-1", "user-1")
	if err != nil || len(got) != 2 || got[0].ItemID != "moon-bow" || got[1].ItemID != "pearl-bell" || got[0].DefinitionVersion != 2 {
		t.Fatalf("applied wardrobe=%+v err=%v", got, err)
	}
	otherGuild, err := engine.ListWardrobePresets("guild-2", "user-1")
	if err != nil || len(otherGuild) != 0 {
		t.Fatalf("other guild presets=%+v err=%v", otherGuild, err)
	}
	if _, err := engine.ApplyWardrobePreset("guild-1", "user-2", "evening", "other-user", allowed, 2); !errors.Is(err, ErrWardrobePresetNotFound) {
		t.Fatalf("other user apply error=%v", err)
	}
	if _, err := engine.DeleteWardrobePreset("guild-1", "user-1", "evening", "delete-evening"); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, engine = open()
	if presets, err := engine.ListWardrobePresets("guild-1", "user-1"); err != nil || len(presets) != 0 {
		t.Fatalf("restored presets=%+v err=%v", presets, err)
	}
	got, err = engine.Wardrobe("guild-1", "user-1")
	if err != nil || len(got) != 2 || got[1].ItemID != "pearl-bell" {
		t.Fatalf("restored wardrobe=%+v err=%v", got, err)
	}
}
