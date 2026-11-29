package economy

import (
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

func TestWardrobeOwnershipGuildIsolationReplayAndRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wardrobe.wal")
	now := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	open := func() (*storage.Store, *Engine) {
		store, err := storage.Open(path, []byte("0123456789abcdef0123456789abcdef"))
		if err != nil {
			t.Fatal(err)
		}
		engine, err := New(store, DailyConfig{Reward: 1, Cooldown: time.Minute})
		if err != nil {
			t.Fatal(err)
		}
		engine.now = func() time.Time { return now }
		return store, engine
	}
	store, engine := open()
	if _, err := engine.ClaimDaily("guild-1", "user-1", "daily-1"); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Purchase("guild-1", "user-1", "buy-1", PurchaseConfig{ItemID: "moon-bow", Name: "Moon Bow", Price: 1, DefinitionVersion: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.SetWardrobeSlot("guild-2", "user-1", "ears", "moon-bow", "Moon Bow", "equip-other-guild", 1); !errors.Is(err, ErrItemNotOwned) {
		t.Fatalf("other guild equip error = %v", err)
	}
	equipped, err := engine.SetWardrobeSlot("guild-1", "user-1", "head", "moon-bow", "Moon Bow", "equip-1", 3)
	if err != nil || equipped.Duplicate || equipped.ItemID != "moon-bow" {
		t.Fatalf("equip result = %+v, err=%v", equipped, err)
	}
	replay, err := engine.SetWardrobeSlot("guild-1", "user-1", "head", "moon-bow", "Moon Bow", "equip-1", 3)
	if err != nil || !replay.Duplicate || replay.EquippedAt != equipped.EquippedAt {
		t.Fatalf("replay = %+v, err=%v", replay, err)
	}
	if _, err := engine.SetWardrobeSlot("guild-1", "user-1", "head", "other-item", "Other Item", "equip-1", 3); !errors.Is(err, ErrIdempotency) {
		t.Fatalf("changed payload replay error = %v", err)
	}
	if _, err := engine.SetWardrobeSlot("guild-1", "user-1", "head", "", "", "clear-1", 3); err != nil {
		t.Fatal(err)
	}
	if got, err := engine.Wardrobe("guild-1", "user-1"); err != nil || len(got) != 0 {
		t.Fatalf("cleared wardrobe = %+v, err=%v", got, err)
	}
	if _, err := engine.SetWardrobeSlot("guild-1", "user-1", "head", "moon-bow", "Moon Bow", "equip-2", 4); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Refund("guild-1", "user-1", "buy-1", "refund-equipped"); !errors.Is(err, ErrItemEquipped) {
		t.Fatalf("refund of equipped last copy error = %v", err)
	}
	if result, err := engine.Refund("guild-1", "user-1", "buy-1", "refund-after-clear"); !errors.Is(err, ErrItemEquipped) || result.Duplicate {
		t.Fatalf("replayed equipped refund result=%+v err=%v", result, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, engine = open()
	got, err := engine.Wardrobe("guild-1", "user-1")
	if err != nil || len(got) != 1 || got[0].Slot != "head" || got[0].ItemID != "moon-bow" || got[0].DefinitionVersion != 4 {
		t.Fatalf("restored wardrobe = %+v, err=%v", got, err)
	}
	if _, err := engine.SetWardrobeSlot("guild-1", "user-1", "head", "", "", "clear-before-refund", 4); err != nil {
		t.Fatal(err)
	}
	if result, err := engine.Refund("guild-1", "user-1", "buy-1", "refund-after-clear"); err != nil || result.Duplicate {
		t.Fatalf("refund after clearing wardrobe duplicate=%v err=%v", result.Duplicate, err)
	}
	defer store.Close()
	if otherGuild, err := engine.Wardrobe("guild-2", "user-1"); err != nil || len(otherGuild) != 0 {
		t.Fatalf("other guild wardrobe = %+v, err=%v", otherGuild, err)
	}
}
