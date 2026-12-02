package command

import (
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/economy"
)

func TestOpenCratesCommandUsesTypedAtomicInventoryOperation(t *testing.T) {
	store := openCommandStore(t, filepath.Join(t.TempDir(), "crate-command.wal"))
	defer store.Close()
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	engine.now = func() time.Time { return now }
	daily := Definition{Name: "daily", Version: 1, Kind: KindDaily, Enabled: true, DailyReward: 100, CooldownMS: 86_400_000}
	if _, err := engine.PutDefinition("nekotori", "economy", daily); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "economy", Name: "daily",
		GuildID: "guild", UserID: "user", IdempotencyKey: "daily-seed"}); err != nil {
		t.Fatal(err)
	}
	buy := Definition{Name: "buy", Version: 1, Kind: KindPurchase, Enabled: true,
		Products: []Product{{ID: "mystery-crate", Name: "Mystery Crate", Price: 10}}}
	if _, err := engine.PutDefinition("nekotori", "economy", buy); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "economy", Name: "buy",
		GuildID: "guild", UserID: "user", ItemID: "mystery-crate", IdempotencyKey: "buy-crate"}); err != nil {
		t.Fatal(err)
	}
	definition := Definition{Name: "opencrates", Version: 1, Kind: KindOpenCrates, Enabled: true, CooldownMS: 60_000,
		CrateID: "mystery-crate", CrateName: "Mystery Crate", CrateOutcomes: []economy.CrateOutcome{
			{ID: "star", Name: "Star Charm", Count: 2, Weight: 1}, {ID: "bell", Name: "Silver Bell", Count: 1, Weight: 1}}}
	if _, err := engine.PutDefinition("nekotori", "economy", definition); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.PutDefinition("nekotori", "economy", Definition{Name: "inventory", Version: 1, Kind: KindInventory, Enabled: true}); err != nil {
		t.Fatal(err)
	}
	engine.randomBelow = func(limit uint32) (uint32, error) {
		if limit != 2 {
			return 0, errors.New("unexpected total weight")
		}
		return 0, nil
	}
	invocation := Invocation{ApplicationID: "nekotori", Namespace: "economy", Name: "opencrates", GuildID: "guild", UserID: "user",
		Quantity: 1, IdempotencyKey: "open-request"}
	opened, err := engine.Execute(invocation)
	if err != nil || opened.CrateOpen == nil || opened.CrateOpen.CrateID != "mystery-crate" || opened.CrateOpen.Opened != 1 ||
		len(opened.CrateOpen.Rewards) != 1 || opened.CrateOpen.Rewards[0].ID != "star" || opened.CrateOpen.Rewards[0].Count != 2 {
		t.Fatalf("open command=%+v err=%v", opened, err)
	}
	replay, err := engine.Execute(invocation)
	if err != nil || replay.CrateOpen == nil || !replay.Duplicate || replay.CrateOpen.Rewards[0].Count != 2 {
		t.Fatalf("open replay=%+v err=%v", replay, err)
	}
	inventory, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "economy", Name: "inventory", GuildID: "guild", UserID: "user"})
	if err != nil || len(inventory.Inventory) != 1 || inventory.Inventory[0] != (economy.InventoryEntry{ItemID: "star", Quantity: 2}) {
		t.Fatalf("inventory=%+v err=%v", inventory, err)
	}
}

func TestOpenCratesDefinitionRejectsUnboundedOrInvalidRewards(t *testing.T) {
	base := Definition{Name: "opencrates", Version: 1, Kind: KindOpenCrates, Enabled: true, CooldownMS: 1000,
		CrateID: "crate", CrateName: "Mystery Crate", CrateOutcomes: []economy.CrateOutcome{{ID: "gem", Name: "Gem", Count: 1, Weight: 1}}}
	if err := ValidateDefinition(base); err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}
	for name, mutate := range map[string]func(*Definition){
		"zero cooldown":           func(d *Definition) { d.CooldownMS = 0 },
		"crate can reward itself": func(d *Definition) { d.CrateOutcomes[0].ID = "crate" },
		"zero reward":             func(d *Definition) { d.CrateOutcomes[0].Count = 0 },
		"too many outcomes": func(d *Definition) {
			d.CrateOutcomes = make([]economy.CrateOutcome, 33)
			for i := range d.CrateOutcomes {
				d.CrateOutcomes[i] = economy.CrateOutcome{ID: fmt.Sprintf("gem-%02d", i), Name: "Gem", Count: 1, Weight: 1}
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			definition := base
			definition.CrateOutcomes = append([]economy.CrateOutcome(nil), base.CrateOutcomes...)
			mutate(&definition)
			if err := ValidateDefinition(definition); !errors.Is(err, ErrInvalid) {
				t.Fatalf("invalid definition error=%v", err)
			}
		})
	}
}
