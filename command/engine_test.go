package command

import (
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/economy"
	"github.com/Reina-Kousaka1/NekoDB/moderation"
	"github.com/Reina-Kousaka1/NekoDB/modmail"
	"github.com/Reina-Kousaka1/NekoDB/protocol/v1"
	"github.com/Reina-Kousaka1/NekoDB/social"
	"github.com/Reina-Kousaka1/NekoDB/storage"
)

func openCommandStore(t *testing.T, path string) *storage.Store {
	t.Helper()
	store, err := storage.Open(path, []byte("0123456789abcdef0123456789abcdef"))
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func TestValidateDefinitionAllowsOnlyTypedDataRules(t *testing.T) {
	valid := []Definition{
		{Name: "daily", Version: 1, Kind: KindDaily, Enabled: true, DailyReward: 100, CooldownMS: int64(24 * time.Hour / time.Millisecond)},
		{Name: "weekly", Version: 1, Kind: KindWeekly, Enabled: true, RewardAmount: 500, CooldownMS: int64(7 * 24 * time.Hour / time.Millisecond)},
		{Name: "work", Version: 1, Kind: KindWork, Enabled: true, RewardAmount: 25, CooldownMS: int64(time.Hour / time.Millisecond)},
		{Name: "fishing", Version: 1, Kind: KindFishing, Enabled: true, CooldownMS: 60000,
			RewardOutcomes: []RewardOutcome{{ID: "common-catch", Name: "Silver Minnow", Amount: 3, Weight: 8}, {ID: "rare-catch", Name: "Moon Carp", Amount: 20, Weight: 1}}},
		{Name: "mining", Version: 1, Kind: KindMining, Enabled: true, CooldownMS: 60000,
			RewardOutcomes: []RewardOutcome{{ID: "copper", Name: "Copper Ore", Amount: 5, Weight: 1}}},
		{Name: "slots", Version: 1, Kind: KindSlots, Enabled: true, CooldownMS: 60000, MaxBet: 100,
			SlotSymbols: []economy.SlotSymbol{{ID: "crown", Name: "Golden Crown", Weight: 2, PayoutMultiplier: 20000},
				{ID: "moon", Name: "Moon", Weight: 3}, {ID: "bell", Name: "Silver Bell", Weight: 4}}},
		{Name: "coinflip", Version: 1, Kind: KindCoinflip, Enabled: true, CooldownMS: 60000, MaxBet: 100},
		{Name: "rockpaperscissors", Version: 1, Kind: KindRockPaperScissors, Enabled: true, CooldownMS: 60000, MaxBet: 100},
		{Name: "balance", Version: 1, Kind: KindBalance, Enabled: true},
		{Name: "profile", Version: 1, Kind: KindProfile, Enabled: true},
		{Name: "buy", Version: 1, Kind: KindPurchase, Enabled: true, Products: []Product{{ID: "tea-cup", Name: "Tea Cup", Price: 25}}},
		{Name: "buy-dynamic", Version: 1, Kind: KindPurchase, Enabled: true, Products: []Product{{ID: "tea-cup", Name: "Tea Cup", Price: 25,
			StockLimit: 10, Pricing: &economy.PriceRule{Step: 2, Floor: 15, Ceiling: 45}}}},
		{Name: "nails", Version: 1, Kind: KindPurchase, Enabled: true, Products: []Product{{ID: "moonlit", Name: "Moonlit Nails", Price: 35,
			Category: "nails", NailDesign: &v1.NailDesign{Colors: []string{"#AABBCC"}, Shape: "almond", Length: "short",
				Design: "Moonlit shimmer", Finish: "chrome", Rarity: "rare", Season: "winter"}}}},
		{Name: "rotating-shop", Version: 1, Kind: KindPurchase, Enabled: true,
			Rotation: &CatalogRotation{IntervalMS: int64(24 * time.Hour / time.Millisecond), Count: 1},
			Products: []Product{{ID: "moon-bow", Name: "Moon Bow", Price: 35, RotationWeight: 3}, {ID: "tea-cup", Name: "Tea Cup", Price: 20}}},
		{Name: "inventory", Version: 1, Kind: KindInventory, Enabled: true},
		{Name: "wardrobe", Version: 1, Kind: KindWardrobe, Enabled: true,
			Products: []Product{{ID: "moon-bow", Name: "Moon Bow", Slot: "head"}}},
		{Name: "refund", Version: 1, Kind: KindRefund, Enabled: true},
		{Name: "experience", Version: 1, Kind: KindExperience, Enabled: true, RewardAmount: 10, CooldownMS: 60000},
		{Name: "career", Version: 1, Kind: KindCareer, Enabled: true, CareerSwitchCooldownMS: 86400000,
			Careers: []CareerTrack{{Code: "ballet", Name: "Ballet", Actions: []CareerAction{{Code: "class", Name: "Ballet class",
				Experience: 10, Reward: 20, CooldownMS: 3600000}}}}},
		{Name: "pay", Version: 1, Kind: KindTransfer, Enabled: true},
		{Name: "bank", Version: 1, Kind: KindBank, Enabled: true},
		{Name: "loan", Version: 1, Kind: KindLoan, Enabled: true, LoanLimit: 10_000, LoanInterestBPS: 250},
		{Name: "bounty", Version: 1, Kind: KindBounty, Enabled: true, BountyMaxReward: 1_000},
		{Name: "giveaway", Version: 1, Kind: KindGiveaway, Enabled: true, GiveawayMaxReward: 1_000},
		{Name: "crypto", Version: 1, Kind: KindCrypto, Enabled: true,
			CryptoAssets: []economy.CryptoDefinition{{ID: "moonstone", Name: "Moonstone", PriceNekoCoins: 25}}},
		{Name: "upgrade", Version: 1, Kind: KindUpgrade, Enabled: true, UpgradeBaseCost: 250,
			UpgradeCostStep: 100, UpgradeMaxLevel: 5, UpgradeBonusBPS: 500},
		{Name: "moderation-case", Version: 1, Kind: KindModerationCase, Enabled: true},
		{Name: "modmail", Version: 1, Kind: KindModmailSession, Enabled: true},
		{Name: "social", Version: 1, Kind: KindSocial, Enabled: true, SocialCooldownMS: 10000},
		{Name: "relationship", Version: 1, Kind: KindRelationship, Enabled: true},
	}
	for _, definition := range valid {
		if err := ValidateDefinition(definition); err != nil {
			t.Errorf("valid definition %+v rejected: %v", definition, err)
		}
	}
	invalid := []Definition{
		{Name: "../daily", Version: 1, Kind: KindDaily, Enabled: true, DailyReward: 1, CooldownMS: 1},
		{Name: "daily", Version: 0, Kind: KindDaily, Enabled: true, DailyReward: 1, CooldownMS: 1},
		{Name: "daily", Version: 1, Kind: "shell", Enabled: true},
		{Name: "daily", Version: 1, Kind: KindDaily, Enabled: true, DailyReward: 0, CooldownMS: 1},
		{Name: "daily", Version: 1, Kind: KindDaily, Enabled: true, DailyReward: 1, CooldownMS: 0},
		{Name: "balance", Version: 1, Kind: KindBalance, Enabled: true, DailyReward: 1},
		{Name: "profile", Version: 1, Kind: KindProfile, Enabled: true, RewardAmount: 1},
		{Name: "loan", Version: 1, Kind: KindLoan, Enabled: true},
		{Name: "loan", Version: 1, Kind: KindLoan, Enabled: true, LoanLimit: 10, LoanInterestBPS: 10_001},
		{Name: "bounty", Version: 1, Kind: KindBounty, Enabled: true},
		{Name: "bounty", Version: 1, Kind: KindBounty, Enabled: true, BountyMaxReward: 1_000_000_001},
		{Name: "giveaway", Version: 1, Kind: KindGiveaway, Enabled: true, GiveawayMaxReward: 0},
		{Name: "giveaway", Version: 1, Kind: KindGiveaway, Enabled: true, GiveawayMaxReward: 1_000_000_001},
		{Name: "buy", Version: 1, Kind: KindPurchase, Enabled: true, Products: []Product{
			{ID: "duplicate", Name: "First", Price: 1}, {ID: "duplicate", Name: "Second", Price: 2},
		}},
		{Name: "buy", Version: 1, Kind: KindPurchase, Enabled: true, Products: []Product{{ID: "tea-cup", Name: "@everyone", Price: 1}}},
		{Name: "weekly", Version: 1, Kind: KindWeekly, Enabled: true, RewardAmount: 0, CooldownMS: 1000},
		{Name: "fishing", Version: 1, Kind: KindFishing, Enabled: true, CooldownMS: 1000,
			RewardOutcomes: []RewardOutcome{{ID: "duplicate", Name: "Minnow", Amount: 1, Weight: 1}, {ID: "duplicate", Name: "Carp", Amount: 2, Weight: 1}}},
		{Name: "fishing", Version: 1, Kind: KindFishing, Enabled: true, CooldownMS: 1000,
			RewardOutcomes: []RewardOutcome{{ID: "bad-name", Name: "@everyone", Amount: 1, Weight: 1}}},
		{Name: "mining", Version: 1, Kind: KindMining, Enabled: true, CooldownMS: 1000,
			RewardOutcomes: []RewardOutcome{{ID: "zero-weight", Name: "Copper", Amount: 1, Weight: 0}}},
		{Name: "mining", Version: 1, Kind: KindMining, Enabled: true, CooldownMS: 1000,
			RewardOutcomes: []RewardOutcome{{ID: "too-heavy-a", Name: "Silver", Amount: 1, Weight: 65_535}, {ID: "too-heavy-b", Name: "Gold", Amount: 2, Weight: 1}}},
		{Name: "slots", Version: 1, Kind: KindSlots, Enabled: true, CooldownMS: 60000,
			SlotSymbols: []economy.SlotSymbol{{ID: "crown", Name: "Crown", Weight: 1, PayoutMultiplier: 10000}}},
		{Name: "slots", Version: 1, Kind: KindSlots, Enabled: true, CooldownMS: 60000, MaxBet: 100,
			SlotSymbols: []economy.SlotSymbol{{ID: "crown", Name: "@everyone", Weight: 1, PayoutMultiplier: 10000},
				{ID: "moon", Name: "Moon", Weight: 1}, {ID: "bell", Name: "Bell", Weight: 1}}},
		{Name: "slots", Version: 1, Kind: KindSlots, Enabled: true, CooldownMS: 60000, MaxBet: 100,
			SlotSymbols: []economy.SlotSymbol{{ID: "crown", Name: "Crown", Weight: 65_535, PayoutMultiplier: 10000},
				{ID: "moon", Name: "Moon", Weight: 1}, {ID: "bell", Name: "Bell", Weight: 1}}},
		{Name: "balance", Version: 1, Kind: KindBalance, Enabled: true,
			RewardOutcomes: []RewardOutcome{{ID: "unexpected", Name: "Unexpected", Amount: 1, Weight: 1}}},
		{Name: "experience", Version: 1, Kind: KindExperience, Enabled: true, RewardAmount: 0, CooldownMS: 60000},
		{Name: "experience", Version: 1, Kind: KindExperience, Enabled: true, RewardAmount: 10, CooldownMS: 59999},
		{Name: "career", Version: 1, Kind: KindCareer, Enabled: true, CareerSwitchCooldownMS: 60000,
			Careers: []CareerTrack{{Code: "ballet", Name: "@everyone", Actions: []CareerAction{{Code: "class", Name: "Class", Experience: 10, Reward: 1, CooldownMS: 60000}}}}},
		{Name: "social", Version: 1, Kind: KindSocial, Enabled: true},
		{Name: "social", Version: 1, Kind: KindSocial, Enabled: true, SocialCooldownMS: int64(25 * time.Hour / time.Millisecond)},
		{Name: "relationship", Version: 1, Kind: KindRelationship, Enabled: true, SocialCooldownMS: 1000},
		{Name: "buy", Version: 1, Kind: KindPurchase, Enabled: true, Products: []Product{{ID: "limited", Name: "Limited Item", Price: 1, StockLimit: -1}}},
		{Name: "buy", Version: 1, Kind: KindPurchase, Enabled: true,
			Products: []Product{{ID: "limited", Name: "Limited Item", Price: 1, StockLimit: economy.MaxCatalogStockLimit + 1}}},
		{Name: "buy", Version: 1, Kind: KindPurchase, Enabled: true,
			Products: []Product{{ID: "unbounded-dynamic", Name: "Limited Item", Price: 10, Pricing: &economy.PriceRule{Step: 1, Floor: 5, Ceiling: 20}}}},
		{Name: "buy", Version: 1, Kind: KindPurchase, Enabled: true,
			Products: []Product{{ID: "invalid-bounds", Name: "Limited Item", Price: 10, StockLimit: 10, Pricing: &economy.PriceRule{Step: 1, Floor: 11, Ceiling: 20}}}},
		{Name: "buy", Version: 1, Kind: KindPurchase, Enabled: true,
			Products: []Product{{ID: "invalid-step", Name: "Limited Item", Price: 10, StockLimit: 10, Pricing: &economy.PriceRule{Step: 0, Floor: 5, Ceiling: 20}}}},
		{Name: "buy", Version: 1, Kind: KindPurchase, Enabled: true,
			Products: []Product{{ID: "orphaned-collection", Name: "Limited Item", Price: 10, CollectionID: "winter-capsule"}}},
		{Name: "buy", Version: 1, Kind: KindPurchase, Enabled: true,
			Products: []Product{{ID: "unsafe-preview", Name: "Limited Item", Price: 10, PreviewURL: "http://example.test/item"}}},
		{Name: "buy", Version: 1, Kind: KindPurchase, Enabled: true, Rotation: &CatalogRotation{IntervalMS: 1000, Count: 1},
			Products: []Product{{ID: "moon-bow", Name: "Moon Bow", Price: 10}}},
		{Name: "buy", Version: 1, Kind: KindPurchase, Enabled: true, Rotation: &CatalogRotation{IntervalMS: int64(time.Hour / time.Millisecond), Count: 2},
			Products: []Product{{ID: "moon-bow", Name: "Moon Bow", Price: 10}}},
		{Name: "buy", Version: 1, Kind: KindPurchase, Enabled: true,
			Products: []Product{{ID: "weighted", Name: "Weighted", Price: 10, RotationWeight: 3}}},
		{Name: "balance", Version: 1, Kind: KindBalance, Enabled: true, CalendarCommand: "collection"},
		{Name: "buy", Version: 1, Kind: KindPurchase, Enabled: true, Products: []Product{{ID: "nail", Name: "Nail", Price: 1, Category: "nails"}}},
		{Name: "buy", Version: 1, Kind: KindPurchase, Enabled: true, Products: []Product{{ID: "nail", Name: "Nail", Price: 1,
			Category: "nails", NailDesign: &v1.NailDesign{Colors: []string{"red"}, Shape: "almond", Length: "short", Design: "Bright", Finish: "glossy", Rarity: "common"}}}},
		{Name: "buy", Version: 1, Kind: KindPurchase, Enabled: true, Products: []Product{{ID: "nail", Name: "Nail", Price: 1,
			Category: "nails", NailDesign: &v1.NailDesign{Colors: []string{"#AABBCC"}, Shape: "unknown", Length: "short", Design: "Bright", Finish: "glossy", Rarity: "common"}}}},
		{Name: "buy", Version: 1, Kind: KindPurchase, Enabled: true, Products: []Product{{ID: "nail", Name: "Nail", Price: 1,
			Category: "nails", NailDesign: &v1.NailDesign{Colors: []string{"#AABBCC"}, Shape: "almond", Length: "short", Design: "Bright", Finish: "glossy", Rarity: "common", Season: "monsoon"}}}},
	}
	for _, definition := range invalid {
		if err := ValidateDefinition(definition); !errors.Is(err, ErrInvalid) {
			t.Errorf("invalid definition %+v error=%v", definition, err)
		}
	}
}

func TestCryptoCommandKeepsVirtualAssetsSeparateAndIdempotent(t *testing.T) {
	store := openCommandStore(t, filepath.Join(t.TempDir(), "crypto-command.wal"))
	defer store.Close()
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	scope := "nekotori\x00nekotori"
	economyEngine, err := economy.NewScoped(store, economy.DailyConfig{Reward: 100, Cooldown: 24 * time.Hour}, scope)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := economyEngine.AdjustWallet("guild", "member", "admin", 500, "synthetic test funding", "fund-crypto-command"); err != nil {
		t.Fatal(err)
	}
	definition := Definition{Name: "crypto", Version: 1, Kind: KindCrypto, Enabled: true,
		CryptoAssets: []economy.CryptoDefinition{{ID: "moonstone", Name: "Moonstone", PriceNekoCoins: 25}}}
	if _, err := engine.PutDefinition("nekotori", "nekotori", definition); err != nil {
		t.Fatal(err)
	}
	request := Invocation{ApplicationID: "nekotori", Namespace: "nekotori", Name: "crypto", GuildID: "guild", UserID: "member",
		CryptoAction: "buy", ItemID: "moonstone", Quantity: 4, IdempotencyKey: "crypto-buy-1"}
	first, err := engine.Execute(request)
	if err != nil || first.CryptoMarket == nil || first.CryptoMarket.NekoCoinBalance != 400 || first.CryptoMarket.Holding != 4 {
		t.Fatalf("crypto buy=%+v err=%v", first, err)
	}
	replay, err := engine.Execute(request)
	if err != nil || !replay.Duplicate || replay.CryptoMarket == nil || replay.CryptoMarket.Holding != 4 {
		t.Fatalf("crypto replay=%+v err=%v", replay, err)
	}
	request.CryptoAction, request.ItemID, request.Quantity, request.IdempotencyKey = "wallet", "", 0, ""
	wallet, err := engine.Execute(request)
	if err != nil || wallet.CryptoMarket == nil || len(wallet.CryptoMarket.Holdings) != 1 ||
		wallet.CryptoMarket.Holdings[0].Units != 4 || wallet.CryptoMarket.NekoCoinBalance != 400 {
		t.Fatalf("virtual wallet=%+v err=%v", wallet, err)
	}
	request.GuildID = "other-guild"
	other, err := engine.Execute(request)
	if err != nil || other.CryptoMarket == nil || len(other.CryptoMarket.Holdings) != 0 {
		t.Fatalf("cross-guild crypto wallet=%+v err=%v", other, err)
	}
}

func TestGiveawayCommandExecutesTypedAtomicDomainOperation(t *testing.T) {
	store := openCommandStore(t, filepath.Join(t.TempDir(), "giveaway.wal"))
	defer store.Close()
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := engine.PutDefinition("nekotori", "economy", Definition{Name: "giveaway", Version: 1,
		Kind: KindGiveaway, Enabled: true, GiveawayMaxReward: 500}); err != nil {
		t.Fatal(err)
	}
	wallet, err := economy.NewScoped(store, economy.DailyConfig{Reward: 1, Cooldown: time.Second}, "nekotori\x00economy")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wallet.AdjustWallet("guild", "host", "operator", 500, "synthetic command test funding", "seed-giveaway-command"); err != nil {
		t.Fatal(err)
	}
	create, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "economy", Name: "giveaway",
		GuildID: "guild", UserID: "host", GiveawayAction: "create", GiveawayTitle: "A small community prize",
		Amount: 200, IdempotencyKey: "create-giveaway-command"})
	if err != nil || create.Giveaway == nil || create.Giveaway.State != "open" {
		t.Fatalf("create=%+v err=%v", create, err)
	}
	entry, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "economy", Name: "giveaway",
		GuildID: "guild", UserID: "member", GiveawayAction: "enter", GiveawayID: create.Giveaway.GiveawayID,
		IdempotencyKey: "enter-giveaway-command"})
	if err != nil || entry.Giveaway == nil || entry.Giveaway.Participants != 1 {
		t.Fatalf("entry=%+v err=%v", entry, err)
	}
}

func TestCatalogRotationIsStableAcrossRequestsAndRestarts(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rotation.wal")
	store := openCommandStore(t, path)
	defer store.Close()
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	engine.now = func() time.Time { return base }
	definition := Definition{Name: "buy", Version: 2, Kind: KindPurchase, Enabled: true,
		Rotation: &CatalogRotation{IntervalMS: int64(time.Hour / time.Millisecond), Count: 2},
		Products: []Product{{ID: "amber-bow", Name: "Amber Bow", Price: 20, StockLimit: 2, RotationWeight: 1},
			{ID: "blue-cup", Name: "Blue Cup", Price: 25, StockLimit: 2, RotationWeight: 3},
			{ID: "moon-pin", Name: "Moon Pin", Price: 30, StockLimit: 2}, {ID: "rose-book", Name: "Rose Book", Price: 35, StockLimit: 2}}}
	if _, err := engine.PutDefinition("nekotori", "test", definition); err != nil {
		t.Fatal(err)
	}
	read := func(guild string) []CatalogEntry {
		t.Helper()
		result, executeErr := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "test", Name: "buy",
			GuildID: guild, UserID: "member"})
		if executeErr != nil || len(result.Catalog) != 2 {
			t.Fatalf("rotating catalog=%+v err=%v", result.Catalog, executeErr)
		}
		return result.Catalog
	}
	first := read("guild-a")
	second := read("guild-a")
	if first[0].ID != second[0].ID || first[1].ID != second[1].ID {
		t.Fatalf("rotation changed within one period: first=%+v second=%+v", first, second)
	}
	base = base.Add(time.Hour)
	rotated := read("guild-a")
	if rotated[0].ID == first[0].ID && rotated[1].ID == first[1].ID {
		t.Fatal("rotation did not change at the next UTC period")
	}
	beforeReopen := append([]CatalogEntry(nil), rotated...)
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := openCommandStore(t, path)
	defer reopened.Close()
	// The selection is recomputed from durable definition data and the UTC
	// period, so reopening does not need a process-local rotation cache.
	reopenedEngine, err := New(reopened)
	if err != nil {
		t.Fatal(err)
	}
	reopenedEngine.now = func() time.Time { return base }
	if _, err := reopenedEngine.PutDefinition("nekotori", "test", definition); err != nil {
		t.Fatal(err)
	}
	got, err := reopenedEngine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "test", Name: "buy",
		GuildID: "guild-a", UserID: "member"})
	if err != nil || len(got.Catalog) != 2 || got.Catalog[0].ID != beforeReopen[0].ID || got.Catalog[1].ID != beforeReopen[1].ID {
		t.Fatalf("catalog after reopen=%+v err=%v", got.Catalog, err)
	}
}

func TestCareerDefinitionValidatesCrossCareerPrerequisiteGraph(t *testing.T) {
	definition := Definition{Name: "career", Version: 1, Kind: KindCareer, Enabled: true,
		CareerSwitchCooldownMS: 60_000,
		Careers: []CareerTrack{
			{Code: "ballet", Name: "Ballet", Actions: []CareerAction{{Code: "class", Name: "Ballet class", Experience: 10,
				CooldownMS: 60_000}, {Code: "showcase", Name: "Royal showcase", Experience: 20, CooldownMS: 60_000,
				Prerequisites: []CareerPrerequisite{{CareerCode: "cheer", ActionCode: "practice"}}}}},
			{Code: "cheer", Name: "Cheer", Actions: []CareerAction{{Code: "practice", Name: "Squad practice", Experience: 10, CooldownMS: 60_000}}},
		}}
	if err := ValidateDefinition(definition); err != nil {
		t.Fatalf("valid cross-career prerequisites rejected: %v", err)
	}
	definition.Careers[1].Actions[0].Prerequisites = []CareerPrerequisite{{CareerCode: "ballet", ActionCode: "showcase"}}
	if err := ValidateDefinition(definition); !errors.Is(err, ErrInvalid) {
		t.Fatalf("cyclic career prerequisites accepted: %v", err)
	}
}

func TestWeightedEconomyGamesPersistOutcomeAndEnforceGuildScopedCooldowns(t *testing.T) {
	path := filepath.Join(t.TempDir(), "weighted-games.wal")
	store := openCommandStore(t, path)
	defer store.Close()
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	engine.now = func() time.Time { return now }
	draws := []uint32{8, 0, 0, 0, 0}
	engine.randomBelow = func(limit uint32) (uint32, error) {
		if len(draws) == 0 || draws[0] >= limit {
			return 0, ErrInvalid
		}
		draw := draws[0]
		draws = draws[1:]
		return draw, nil
	}
	fishing := Definition{Name: "fishing", Version: 1, Kind: KindFishing, Enabled: true, CooldownMS: 60_000,
		RewardOutcomes: []RewardOutcome{{ID: "common-catch", Name: "Silver Minnow", Amount: 3, Weight: 8},
			{ID: "rare-catch", Name: "Moon Carp", Amount: 20, Weight: 1}}}
	if _, err := engine.PutDefinition("nekotori", "economy", fishing); err != nil {
		t.Fatal(err)
	}
	base := Invocation{ApplicationID: "nekotori", Namespace: "economy", Name: "fishing", GuildID: "guild-1", UserID: "member-1"}
	base.IdempotencyKey = "fish-1"
	first, err := engine.Execute(base)
	if err != nil || first.Reward == nil || first.Reward.Amount != 20 || first.Reward.OutcomeID != "rare-catch" || first.Reward.OutcomeName != "Moon Carp" || first.Duplicate {
		t.Fatalf("first fishing result=%+v err=%v", first, err)
	}
	updatedFishing := fishing
	updatedFishing.Version = 2
	updatedFishing.RewardOutcomes = []RewardOutcome{{ID: "new-catch", Name: "Glass Koi", Amount: 1, Weight: 1}}
	if _, err := engine.PutDefinition("nekotori", "economy", updatedFishing); err != nil {
		t.Fatal(err)
	}
	engine.randomBelow = func(uint32) (uint32, error) { return 0, errors.New("synthetic entropy failure") }
	replay, err := engine.Execute(base)
	if err != nil || replay.Reward == nil || !replay.Duplicate || replay.DefinitionVersion != 1 || replay.Reward.Amount != 20 || replay.Reward.OutcomeID != "rare-catch" || replay.Reward.OutcomeName != "Moon Carp" {
		t.Fatalf("fishing replay=%+v err=%v", replay, err)
	}
	engine.randomBelow = func(limit uint32) (uint32, error) {
		if limit == 0 {
			return 0, ErrInvalid
		}
		return 0, nil
	}
	blocked := base
	blocked.IdempotencyKey = "fish-cooldown"
	if _, err := engine.Execute(blocked); !errors.Is(err, economy.ErrCooldown) {
		t.Fatalf("same-guild cooldown error=%v", err)
	}
	otherGuild := base
	otherGuild.GuildID, otherGuild.IdempotencyKey = "guild-2", "fish-guild-2"
	other, err := engine.Execute(otherGuild)
	if err != nil || other.Reward == nil || other.Reward.Amount != 1 || other.Reward.OutcomeID != "new-catch" || other.Reward.Balance != 1 {
		t.Fatalf("other-guild fishing result=%+v err=%v", other, err)
	}
	engine.randomBelow = func(uint32) (uint32, error) { return 0, errors.New("synthetic entropy failure") }
	entropyRequest := Invocation{ApplicationID: "nekotori", Namespace: "economy", Name: "fishing", GuildID: "guild-3",
		UserID: "member-1", IdempotencyKey: "fish-entropy-failure"}
	if _, err := engine.Execute(entropyRequest); err == nil {
		t.Fatal("an entropy failure was accepted as a reward claim")
	}
	engine.randomBelow = func(uint32) (uint32, error) { return 0, nil }
	if retried, err := engine.Execute(entropyRequest); err != nil || retried.Reward == nil || retried.Duplicate || retried.Reward.Amount != 1 {
		t.Fatalf("claim after entropy recovery=%+v err=%v", retried, err)
	}
	mining := Definition{Name: "mining", Version: 1, Kind: KindMining, Enabled: true, CooldownMS: 60_000,
		RewardOutcomes: []RewardOutcome{{ID: "copper", Name: "Copper Ore", Amount: 5, Weight: 1}}}
	if _, err := engine.PutDefinition("nekotori", "economy", mining); err != nil {
		t.Fatal(err)
	}
	fishClaim := base
	base.Name, base.IdempotencyKey = "mining", "mine-1"
	mined, err := engine.Execute(base)
	if err != nil || mined.Reward == nil || mined.Reward.Kind != "mining" || mined.Reward.Amount != 5 || mined.Reward.OutcomeName != "Copper Ore" {
		t.Fatalf("mining result=%+v err=%v", mined, err)
	}
	if _, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "economy", Name: "fishing",
		GuildID: "guild-1", UserID: "member-1"}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("missing idempotency key error=%v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := openCommandStore(t, path)
	defer reopened.Close()
	recoveredEngine, err := New(reopened)
	if err != nil {
		t.Fatal(err)
	}
	recoveredEngine.randomBelow = func(limit uint32) (uint32, error) { return limit - 1, nil }
	recovered, err := recoveredEngine.Execute(fishClaim)
	if err != nil || recovered.Reward == nil || !recovered.Duplicate || recovered.Reward.OutcomeID != "rare-catch" || recovered.Reward.Amount != 20 {
		t.Fatalf("recovered replay=%+v err=%v", recovered, err)
	}
	crime := Definition{Name: "crime", Version: 1, Kind: KindCrime, Enabled: true, CooldownMS: 60_000,
		RewardOutcomes: []RewardOutcome{{ID: "clean-getaway", Name: "Clean Getaway", Amount: 35, Weight: 3},
			{ID: "small-score", Name: "Small Score", Amount: 10, Weight: 2}}}
	if _, err := recoveredEngine.PutDefinition("nekotori", "economy", crime); err != nil {
		t.Fatal(err)
	}
	crimeInvocation := Invocation{ApplicationID: "nekotori", Namespace: "economy", Name: "crime", GuildID: "crime-guild",
		UserID: "member-1", IdempotencyKey: "crime-1"}
	recoveredEngine.randomBelow = func(limit uint32) (uint32, error) {
		if limit != 5 {
			return 0, ErrInvalid
		}
		return 0, nil
	}
	crimeResult, err := recoveredEngine.Execute(crimeInvocation)
	if err != nil || crimeResult.Reward == nil || crimeResult.Reward.Kind != "crime" || crimeResult.Reward.Amount != 35 ||
		crimeResult.Reward.Balance != 35 || crimeResult.Reward.OutcomeID != "clean-getaway" {
		t.Fatalf("crime result=%+v err=%v", crimeResult, err)
	}
	crimeReplay, err := recoveredEngine.Execute(crimeInvocation)
	if err != nil || !crimeReplay.Duplicate || crimeReplay.Reward == nil || crimeReplay.Reward.Amount != 35 {
		t.Fatalf("crime replay=%+v err=%v", crimeReplay, err)
	}
	crimeInvocation.IdempotencyKey = "crime-cooldown"
	if _, err := recoveredEngine.Execute(crimeInvocation); !errors.Is(err, economy.ErrCooldown) {
		t.Fatalf("crime cooldown error=%v", err)
	}
}

func TestSlotsCommandCommitsWagerOutcomeAndReplaysAcrossDefinitionChanges(t *testing.T) {
	store := openCommandStore(t, filepath.Join(t.TempDir(), "slots-command.wal"))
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
	slots := Definition{Name: "slots", Version: 1, Kind: KindSlots, Enabled: true, CooldownMS: 60_000, MaxBet: 50,
		SlotSymbols: []economy.SlotSymbol{{ID: "crown", Name: "Golden Crown", Weight: 1, PayoutMultiplier: 20_000},
			{ID: "moon", Name: "Moon", Weight: 2}, {ID: "bell", Name: "Silver Bell", Weight: 3}}}
	if _, err := engine.PutDefinition("nekotori", "economy", slots); err != nil {
		t.Fatal(err)
	}
	draws := 0
	engine.randomBelow = func(limit uint32) (uint32, error) {
		draws++
		if limit == 0 {
			return 0, ErrInvalid
		}
		return 0, nil
	}
	invocation := Invocation{ApplicationID: "nekotori", Namespace: "economy", Name: "slots", GuildID: "guild", UserID: "user",
		Amount: 10, IdempotencyKey: "spin-1"}
	first, err := engine.Execute(invocation)
	if err != nil || first.Slots == nil || first.Slots.Bet != 10 || first.Slots.Payout != 20 || first.Slots.Net != 10 ||
		first.Slots.Balance != 110 || first.Slots.Symbols != [3]string{"crown", "crown", "crown"} || first.Duplicate {
		t.Fatalf("initial slots result=%+v err=%v", first, err)
	}
	updated := slots
	updated.Version = 2
	updated.SlotSymbols = []economy.SlotSymbol{{ID: "star", Name: "Star", Weight: 1, PayoutMultiplier: 10_000},
		{ID: "moon", Name: "Moon", Weight: 1}, {ID: "bell", Name: "Bell", Weight: 1}}
	if _, err := engine.PutDefinition("nekotori", "economy", updated); err != nil {
		t.Fatal(err)
	}
	engine.randomBelow = func(uint32) (uint32, error) { return 0, errors.New("synthetic entropy failure") }
	replay, err := engine.Execute(invocation)
	if err != nil || replay.Slots == nil || !replay.Duplicate || replay.DefinitionVersion != 1 ||
		replay.Slots.Payout != first.Slots.Payout || replay.Slots.Balance != first.Slots.Balance || draws != 3 {
		t.Fatalf("slots replay=%+v draws=%d err=%v", replay, draws, err)
	}
	blocked := invocation
	blocked.IdempotencyKey = "spin-cooldown"
	if _, err := engine.Execute(blocked); !errors.Is(err, economy.ErrCooldown) {
		t.Fatalf("slot cooldown error=%v", err)
	}
	tooLarge := invocation
	tooLarge.IdempotencyKey, tooLarge.Amount = "spin-too-large", 51
	if _, err := engine.Execute(tooLarge); !errors.Is(err, ErrInvalid) {
		t.Fatalf("over-limit wager error=%v", err)
	}
}

func TestCoinflipCommandCommitsWagerAndReplaysWithoutDuplicateCredit(t *testing.T) {
	store := openCommandStore(t, filepath.Join(t.TempDir(), "coinflip-command.wal"))
	defer store.Close()
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	engine.now = func() time.Time { return time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC) }
	if _, err := engine.PutDefinition("nekotori", "economy", Definition{Name: "daily", Version: 1, Kind: KindDaily,
		Enabled: true, DailyReward: 100, CooldownMS: 86_400_000}); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "economy", Name: "daily",
		GuildID: "guild", UserID: "user", IdempotencyKey: "daily-seed"}); err != nil {
		t.Fatal(err)
	}
	definition := Definition{Name: "coinflip", Version: 1, Kind: KindCoinflip, Enabled: true, CooldownMS: 60_000, MaxBet: 50}
	if _, err := engine.PutDefinition("nekotori", "economy", definition); err != nil {
		t.Fatal(err)
	}
	draws := 0
	engine.randomBelow = func(limit uint32) (uint32, error) {
		draws++
		if limit != 2 {
			return 0, ErrInvalid
		}
		return 0, nil
	}
	invocation := Invocation{ApplicationID: "nekotori", Namespace: "economy", Name: "coinflip", GuildID: "guild", UserID: "user",
		ItemID: "heads", Amount: 25, IdempotencyKey: "flip-1"}
	first, err := engine.Execute(invocation)
	if err != nil || first.Coinflip == nil || first.Coinflip.Outcome != "heads" || !first.Coinflip.Won ||
		first.Coinflip.Payout != 50 || first.Coinflip.Net != 25 || first.Coinflip.Balance != 125 || first.Duplicate {
		t.Fatalf("initial coinflip=%+v err=%v", first, err)
	}
	updated := definition
	updated.Version = 2
	if _, err := engine.PutDefinition("nekotori", "economy", updated); err != nil {
		t.Fatal(err)
	}
	engine.randomBelow = func(uint32) (uint32, error) { return 0, errors.New("synthetic entropy failure") }
	replay, err := engine.Execute(invocation)
	if err != nil || replay.Coinflip == nil || !replay.Duplicate || replay.DefinitionVersion != 1 ||
		replay.Coinflip.Balance != first.Coinflip.Balance || draws != 1 {
		t.Fatalf("coinflip replay=%+v draws=%d err=%v", replay, draws, err)
	}
	changed := invocation
	changed.ItemID, changed.IdempotencyKey = "tails", "flip-1"
	if _, err := engine.Execute(changed); !errors.Is(err, economy.ErrIdempotency) {
		t.Fatalf("changed payload with same key error=%v", err)
	}
	cooldown := invocation
	cooldown.IdempotencyKey = "flip-cooldown"
	if _, err := engine.Execute(cooldown); !errors.Is(err, economy.ErrCooldown) {
		t.Fatalf("coinflip cooldown error=%v", err)
	}
}

func TestRPSCommandCommitsConfiguredWagerAndReplaysWithoutDuplicateCredit(t *testing.T) {
	store := openCommandStore(t, filepath.Join(t.TempDir(), "rps-command.wal"))
	defer store.Close()
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	engine.now = func() time.Time { return time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC) }
	if _, err := engine.PutDefinition("nekotori", "economy", Definition{Name: "daily", Version: 1, Kind: KindDaily,
		Enabled: true, DailyReward: 100, CooldownMS: 86_400_000}); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "economy", Name: "daily",
		GuildID: "guild", UserID: "user", IdempotencyKey: "daily-seed-rps"}); err != nil {
		t.Fatal(err)
	}
	definition := Definition{Name: "rockpaperscissors", Version: 1, Kind: KindRockPaperScissors,
		Enabled: true, CooldownMS: 60_000, MaxBet: 50}
	if _, err := engine.PutDefinition("nekotori", "economy", definition); err != nil {
		t.Fatal(err)
	}
	draws := 0
	engine.randomBelow = func(limit uint32) (uint32, error) {
		draws++
		if limit != 3 {
			return 0, ErrInvalid
		}
		return 2, nil // scissors
	}
	invocation := Invocation{ApplicationID: "nekotori", Namespace: "economy", Name: "rockpaperscissors", GuildID: "guild", UserID: "user",
		ItemID: "rock", Amount: 25, IdempotencyKey: "rps-1"}
	first, err := engine.Execute(invocation)
	if err != nil || first.RockPaperScissors == nil || first.RockPaperScissors.Outcome != "scissors" ||
		!first.RockPaperScissors.Won || first.RockPaperScissors.Payout != 50 || first.RockPaperScissors.Net != 25 ||
		first.RockPaperScissors.Balance != 125 || first.Duplicate {
		t.Fatalf("initial RPS=%+v err=%v", first, err)
	}
	updated := definition
	updated.Version = 2
	if _, err := engine.PutDefinition("nekotori", "economy", updated); err != nil {
		t.Fatal(err)
	}
	engine.randomBelow = func(uint32) (uint32, error) { return 0, errors.New("synthetic entropy failure") }
	replay, err := engine.Execute(invocation)
	if err != nil || replay.RockPaperScissors == nil || !replay.Duplicate || replay.DefinitionVersion != 1 ||
		replay.RockPaperScissors.Balance != first.RockPaperScissors.Balance || draws != 1 {
		t.Fatalf("RPS replay=%+v draws=%d err=%v", replay, draws, err)
	}
	changed := invocation
	changed.ItemID, changed.IdempotencyKey = "paper", "rps-1"
	if _, err := engine.Execute(changed); !errors.Is(err, economy.ErrIdempotency) {
		t.Fatalf("changed payload with same key error=%v", err)
	}
	cooldown := invocation
	cooldown.IdempotencyKey = "rps-cooldown"
	if _, err := engine.Execute(cooldown); !errors.Is(err, economy.ErrCooldown) {
		t.Fatalf("RPS cooldown error=%v", err)
	}
}

func TestConcurrentFishingClaimsCreditOncePerGuildCooldown(t *testing.T) {
	store := openCommandStore(t, filepath.Join(t.TempDir(), "concurrent-fishing.wal"))
	defer store.Close()
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	engine.now = func() time.Time { return time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC) }
	engine.randomBelow = func(limit uint32) (uint32, error) {
		if limit != 3 {
			return 0, ErrInvalid
		}
		return 0, nil
	}
	definitions := []Definition{
		{Name: "fishing", Version: 1, Kind: KindFishing, Enabled: true, CooldownMS: 60_000,
			RewardOutcomes: []RewardOutcome{{ID: "minnow", Name: "Silver Minnow", Amount: 2, Weight: 2},
				{ID: "carp", Name: "Moon Carp", Amount: 20, Weight: 1}}},
		{Name: "balance", Version: 1, Kind: KindBalance, Enabled: true},
	}
	for _, definition := range definitions {
		if _, err := engine.PutDefinition("nekotori", "economy", definition); err != nil {
			t.Fatal(err)
		}
	}
	const claims = 24
	var wait sync.WaitGroup
	results := make(chan error, claims)
	for i := range claims {
		wait.Add(1)
		go func(i int) {
			defer wait.Done()
			_, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "economy", Name: "fishing",
				GuildID: "guild-1", UserID: "member-1", IdempotencyKey: fmt.Sprintf("fish-race-%d", i)})
			results <- err
		}(i)
	}
	wait.Wait()
	close(results)
	credited, cooledDown := 0, 0
	for err := range results {
		switch {
		case err == nil:
			credited++
		case errors.Is(err, economy.ErrCooldown):
			cooledDown++
		default:
			t.Fatalf("unexpected concurrent fishing result: %v", err)
		}
	}
	if credited != 1 || cooledDown != claims-1 {
		t.Fatalf("concurrent claims credited=%d cooldown=%d; want 1 and %d", credited, cooledDown, claims-1)
	}
	profile, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "economy", Name: "balance",
		GuildID: "guild-1", UserID: "member-1"})
	if err != nil || profile.Balance == nil || *profile.Balance != 2 {
		t.Fatalf("wallet after concurrent claims=%+v err=%v", profile, err)
	}
}

func TestSocialCommandRequiresBothOptInsAndPersistsIdempotentActions(t *testing.T) {
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	store := openCommandStore(t, filepath.Join(t.TempDir(), "social-command.wal"))
	defer store.Close()
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	engine.now = func() time.Time { return now }
	if _, err := engine.PutDefinition("nekotori", "social", Definition{Name: "social", Version: 1, Kind: KindSocial,
		Enabled: true, SocialCooldownMS: int64(10 * time.Second / time.Millisecond)}); err != nil {
		t.Fatal(err)
	}
	consent := func(user, action, key string) Result {
		result, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "social", Name: "social",
			GuildID: "guild-a", UserID: user, SocialAction: action, IdempotencyKey: key})
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	if _, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "social", Name: "social",
		GuildID: "guild-a", UserID: "actor", RecipientID: "recipient", SocialAction: "hug", IdempotencyKey: "action-1"}); !errors.Is(err, social.ErrConsentRequired) {
		t.Fatalf("action before consent error=%v", err)
	}
	if result := consent("actor", "opt-in", "consent-actor"); result.SocialConsent == nil || !result.SocialConsent.Enabled {
		t.Fatalf("actor consent result=%+v", result)
	}
	if _, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "social", Name: "social",
		GuildID: "guild-a", UserID: "actor", RecipientID: "recipient", SocialAction: "hug", IdempotencyKey: "action-1"}); !errors.Is(err, social.ErrConsentRequired) {
		t.Fatalf("action without recipient consent error=%v", err)
	}
	consent("recipient", "opt-in", "consent-recipient")
	invocation := Invocation{ApplicationID: "nekotori", Namespace: "social", Name: "social", GuildID: "guild-a",
		UserID: "actor", RecipientID: "recipient", SocialAction: "hug", IdempotencyKey: "action-1"}
	first, err := engine.Execute(invocation)
	if err != nil || first.SocialAction == nil || first.Duplicate || first.SocialAction.RecipientID != "recipient" {
		t.Fatalf("first social action=%+v err=%v", first, err)
	}
	replay, err := engine.Execute(invocation)
	if err != nil || replay.SocialAction == nil || !replay.Duplicate || replay.SocialAction.OccurredAt != first.SocialAction.OccurredAt {
		t.Fatalf("social replay=%+v err=%v", replay, err)
	}
	if _, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "social", Name: "social", GuildID: "guild-a",
		UserID: "actor", RecipientID: "recipient", SocialAction: "boop", IdempotencyKey: "action-2"}); !errors.Is(err, social.ErrCooldown) {
		t.Fatalf("social action cooldown error=%v", err)
	}
	consent("recipient", "opt-out", "consent-recipient-off")
	now = now.Add(10 * time.Second)
	if _, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "social", Name: "social", GuildID: "guild-a",
		UserID: "actor", RecipientID: "recipient", SocialAction: "boop", IdempotencyKey: "action-3"}); !errors.Is(err, social.ErrConsentRequired) {
		t.Fatalf("recipient opt-out was ignored: %v", err)
	}
	if _, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "social", Name: "social", GuildID: "guild-b",
		UserID: "actor", SocialAction: "opt-in", IdempotencyKey: "other-guild-consent"}); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "social", Name: "social", GuildID: "guild-b",
		UserID: "actor", RecipientID: "recipient", SocialAction: "hug", IdempotencyKey: "other-guild-action"}); !errors.Is(err, social.ErrConsentRequired) {
		t.Fatalf("consent leaked between guilds: %v", err)
	}
}

func TestRelationshipCommandRequiresRecipientConsentAndPersistsLifecycle(t *testing.T) {
	path := filepath.Join(t.TempDir(), "relationship-command.wal")
	store := openCommandStore(t, path)
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := engine.PutDefinition("nekotori", "social", Definition{Name: "relationship", Version: 1,
		Kind: KindRelationship, Enabled: true}); err != nil {
		t.Fatal("register relationship command:", err)
	}
	proposalRequest := Invocation{ApplicationID: "nekotori", Namespace: "social", Name: "relationship",
		GuildID: "guild-a", UserID: "proposer", RecipientID: "recipient", RelationshipAction: "propose", IdempotencyKey: "proposal-1"}
	proposal, err := engine.Execute(proposalRequest)
	if err != nil || proposal.Relationship == nil || !proposal.Relationship.Found || proposal.Relationship.Relationship.Status != "pending" {
		t.Fatalf("proposal=%+v err=%v", proposal, err)
	}
	replay, err := engine.Execute(proposalRequest)
	if err != nil || replay.Relationship == nil || !replay.Relationship.Duplicate ||
		replay.Relationship.Relationship.ID != proposal.Relationship.Relationship.ID {
		t.Fatalf("proposal replay=%+v err=%v", replay, err)
	}
	status, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "social", Name: "relationship",
		GuildID: "guild-a", UserID: "recipient", RelationshipAction: "get"})
	if err != nil || status.Relationship == nil || !status.Relationship.Found || status.Relationship.Relationship.Status != "pending" {
		t.Fatalf("recipient status=%+v err=%v", status, err)
	}
	accepted, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "social", Name: "relationship",
		GuildID: "guild-a", UserID: "recipient", RelationshipAction: "accept", IdempotencyKey: "accept-1"})
	if err != nil || accepted.Relationship == nil || accepted.Relationship.Relationship.Status != "married" {
		t.Fatalf("acceptance=%+v err=%v", accepted, err)
	}
	if _, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "social", Name: "relationship",
		GuildID: "guild-b", UserID: "proposer", RelationshipAction: "get"}); err != nil {
		t.Fatal("guild-isolated status read:", err)
	}
	if state, _ := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "social", Name: "relationship",
		GuildID: "guild-b", UserID: "proposer", RelationshipAction: "get"}); state.Relationship == nil || state.Relationship.Found {
		t.Fatalf("relationship leaked between guilds: %+v", state)
	}
	if err := store.Close(); err != nil {
		t.Fatal("close store:", err)
	}
	store, err = storage.Open(path, []byte("0123456789abcdef0123456789abcdef"))
	if err != nil {
		t.Fatal("reopen store:", err)
	}
	defer store.Close()
	engine, err = New(store)
	if err != nil {
		t.Fatal(err)
	}
	status, err = engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "social", Name: "relationship",
		GuildID: "guild-a", UserID: "proposer", RelationshipAction: "get"})
	if err != nil || status.Relationship == nil || status.Relationship.Relationship.Status != "married" {
		t.Fatalf("reopened relationship=%+v err=%v", status, err)
	}
}

func TestModmailCommandLifecycleIsDurableAndScoped(t *testing.T) {
	path := filepath.Join(t.TempDir(), "modmail-command.wal")
	store := openCommandStore(t, path)
	defer func() {
		if store != nil {
			_ = store.Close()
		}
	}()
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	definition := Definition{Name: "modmail", Version: 1, Kind: KindModmailSession, Enabled: true}
	if _, err := engine.PutDefinition("nekotori", "nekotori", definition); err != nil {
		t.Fatal(err)
	}
	request := Invocation{ApplicationID: "nekotori", Namespace: "nekotori", Name: "modmail", GuildID: "100", UserID: "300",
		RecipientID: "300", ModmailAction: "receive", IdempotencyKey: "500"}
	opened, err := engine.Execute(request)
	if err != nil || opened.ModmailSession == nil || opened.ModmailSession.Generation != 1 || opened.ModmailSession.State != "open" {
		t.Fatalf("open=%+v err=%v", opened, err)
	}
	changedAction := request
	changedAction.UserID, changedAction.ModmailAction = "900", "close"
	if _, err := engine.Execute(changedAction); !errors.Is(err, modmail.ErrIdempotency) {
		t.Fatalf("reused Modmail idempotency key with a different action: %v", err)
	}
	replay, err := engine.Execute(request)
	if err != nil || !replay.Duplicate || replay.ModmailSession == nil || replay.ModmailSession.Generation != 1 {
		t.Fatalf("replay=%+v err=%v", replay, err)
	}
	assign := Invocation{ApplicationID: "nekotori", Namespace: "nekotori", Name: "modmail", GuildID: "100", UserID: "900",
		RecipientID: "300", ModmailAction: "assign", IdempotencyKey: "501"}
	assigned, err := engine.Execute(assign)
	if err != nil || assigned.ModmailSession == nil || assigned.ModmailSession.AssignedTo != "900" {
		t.Fatalf("assigned=%+v err=%v", assigned, err)
	}
	assign.UserID, assign.IdempotencyKey = "901", "502"
	if _, err := engine.Execute(assign); !errors.Is(err, modmail.ErrAssigned) {
		t.Fatalf("second moderator assignment error=%v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store = nil
	store = openCommandStore(t, path)
	engine, err = New(store)
	if err != nil {
		t.Fatal(err)
	}
	query := Invocation{ApplicationID: "nekotori", Namespace: "nekotori", Name: "modmail", GuildID: "100", UserID: "900",
		RecipientID: "300", ModmailAction: "get"}
	recovered, err := engine.Execute(query)
	if err != nil || recovered.ModmailSession == nil || recovered.ModmailSession.AssignedTo != "900" || len(recovered.ModmailSession.RecentEvents) != 2 {
		t.Fatalf("recovered=%+v err=%v", recovered, err)
	}
	query.GuildID = "101"
	if _, err := engine.Execute(query); !errors.Is(err, modmail.ErrNotFound) {
		t.Fatalf("cross-guild read error=%v", err)
	}
}

func TestVoluntaryTransformationCommandIsScopedExpiresAndRestores(t *testing.T) {
	store := openCommandStore(t, filepath.Join(t.TempDir(), "transform.wal"))
	defer store.Close()
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	engine.now = func() time.Time { return now }
	definition := Definition{Name: "transform", Version: 1, Kind: KindTransformation, Enabled: true, Transformations: []TransformationVariant{
		{ID: "mooncat", Name: "Moonlit Neko", Ears: "silver", Tail: "ribbon", Outfit: "starlight"},
	}}
	if _, err := engine.PutDefinition("nekotori", "persona", definition); err != nil {
		t.Fatal(err)
	}
	set := Invocation{ApplicationID: "nekotori", Namespace: "persona", Name: "transform", GuildID: "guild-a", UserID: "user-a", TransformationAction: "set", PresetName: "mooncat", IdempotencyKey: "set-1"}
	result, err := engine.Execute(set)
	if err != nil || !result.TransformationActive || result.Transformation == nil || result.Transformation.Ears != "silver" {
		t.Fatalf("transform=%+v err=%v", result, err)
	}
	replay, err := engine.Execute(set)
	if err != nil || !replay.Duplicate || replay.Transformation == nil {
		t.Fatalf("replay=%+v err=%v", replay, err)
	}
	profile, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "persona", Name: "transform", GuildID: "guild-b", UserID: "user-a", TransformationAction: "profile"})
	if err != nil || profile.TransformationActive {
		t.Fatalf("cross guild profile=%+v err=%v", profile, err)
	}
	now = now.Add(time.Hour)
	expiredReplay, err := engine.Execute(set)
	if err != nil || !expiredReplay.Duplicate || expiredReplay.TransformationActive || expiredReplay.Transformation != nil {
		t.Fatalf("expired replay=%+v err=%v", expiredReplay, err)
	}
	newLook := set
	newLook.IdempotencyKey = "set-2"
	newLook.PresetName = "mooncat"
	newLookResult, err := engine.Execute(newLook)
	if err != nil || newLookResult.Duplicate || !newLookResult.TransformationActive {
		t.Fatalf("fresh post-expiry look=%+v err=%v", newLookResult, err)
	}
	restore := Invocation{ApplicationID: "nekotori", Namespace: "persona", Name: "transform", GuildID: "guild-a", UserID: "user-a", TransformationAction: "restore", IdempotencyKey: "restore-1"}
	if _, err := engine.Execute(restore); err != nil {
		t.Fatal(err)
	}
	profile, err = engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "persona", Name: "transform", GuildID: "guild-a", UserID: "user-a", TransformationAction: "profile"})
	if err != nil || profile.TransformationActive {
		t.Fatalf("restored profile=%+v err=%v", profile, err)
	}
	if _, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "persona", Name: "transform", GuildID: "guild-a", UserID: "user-a", TransformationAction: "set", PresetName: "unknown", IdempotencyKey: "set-2"}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("unknown variant err=%v", err)
	}
}

func TestNailCatalogReturnsValidatedMetadataWithoutChangingPurchaseState(t *testing.T) {
	store := openCommandStore(t, filepath.Join(t.TempDir(), "nail-catalog.wal"))
	defer store.Close()
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	design := &v1.NailDesign{Colors: []string{"#B7D6F2", "#F3E8FF"}, Shape: "almond", Length: "short",
		Design: "Ribbon shimmer", Finish: "pearl", Rarity: "rare", Season: "winter"}
	definition := Definition{Name: "buy", Version: 3, Kind: KindPurchase, Enabled: true,
		Products: []Product{{ID: "ribbon-nails", Name: "Ribbon Nails", Price: 40, Category: "nails", NailDesign: design}}}
	if _, err := engine.PutDefinition("nekotori", "shop", definition); err != nil {
		t.Fatal(err)
	}
	result, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "shop", Name: "buy", GuildID: "guild-1", UserID: "user-1"})
	if err != nil || len(result.Catalog) != 1 || result.Catalog[0].Category != "nails" || result.Catalog[0].NailDesign == nil ||
		result.Catalog[0].NailDesign.Design != design.Design || len(result.Catalog[0].NailDesign.Colors) != 2 {
		t.Fatalf("nail catalog=%+v err=%v", result.Catalog, err)
	}
	result.Catalog[0].NailDesign.Colors[0] = "#000000"
	if design.Colors[0] != "#B7D6F2" {
		t.Fatal("catalog result shares mutable color storage with the registered definition")
	}
}

func TestLimitedStockPricingIsDisplayedChargedAndIdempotent(t *testing.T) {
	store := openCommandStore(t, filepath.Join(t.TempDir(), "dynamic-pricing.wal"))
	defer store.Close()
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	rule := &economy.PriceRule{Step: 3, Floor: 5, Ceiling: 20}
	definitions := []Definition{
		{Name: "daily", Version: 1, Kind: KindDaily, Enabled: true, DailyReward: 100, CooldownMS: int64(24 * time.Hour / time.Millisecond)},
		{Name: "buy", Version: 1, Kind: KindPurchase, Enabled: true, Products: []Product{{ID: "tea-cup", Name: "Tea Cup", Price: 10,
			StockLimit: 3, Pricing: rule}}},
	}
	for _, definition := range definitions {
		if _, err := engine.PutDefinition("nekotori", "boutique", definition); err != nil {
			t.Fatal(err)
		}
	}
	for _, user := range []string{"alice", "bob", "carol"} {
		if _, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "boutique", Name: "daily",
			GuildID: "guild-1", UserID: user, IdempotencyKey: "daily-" + user}); err != nil {
			t.Fatal(err)
		}
	}
	catalog := func(guild, user string) CatalogEntry {
		t.Helper()
		result, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "boutique", Name: "buy", GuildID: guild, UserID: user})
		if err != nil || len(result.Catalog) != 1 {
			t.Fatalf("catalog=%+v err=%v", result.Catalog, err)
		}
		return result.Catalog[0]
	}
	if got := catalog("guild-1", "alice").Price; got != 10 {
		t.Fatalf("initial price=%d, want 10", got)
	}
	purchase := func(user, key string) economy.PurchaseResult {
		t.Helper()
		result, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "boutique", Name: "buy", GuildID: "guild-1",
			UserID: user, ItemID: "tea-cup", IdempotencyKey: key})
		if err != nil || result.Purchase == nil {
			t.Fatalf("purchase=%+v err=%v", result.Purchase, err)
		}
		return *result.Purchase
	}
	first := purchase("alice", "purchase-alice")
	if first.Price != 10 || first.Balance != 90 {
		t.Fatalf("first purchase=%+v", first)
	}
	if got := catalog("guild-1", "bob").Price; got != 13 {
		t.Fatalf("price after first sale=%d, want 13", got)
	}
	replay := purchase("alice", "purchase-alice")
	if replay.Price != 10 || !replay.Duplicate || replay.Balance != 90 {
		t.Fatalf("replayed purchase=%+v", replay)
	}
	second := purchase("bob", "purchase-bob")
	if second.Price != 13 || second.Balance != 87 {
		t.Fatalf("second purchase=%+v", second)
	}
	if got := catalog("guild-2", "alice").Price; got != 10 {
		t.Fatalf("pricing leaked between guilds: price=%d", got)
	}
}

func TestFashionCalendarGatesExclusiveCatalogItemsWithoutBreakingReplays(t *testing.T) {
	store := openCommandStore(t, filepath.Join(t.TempDir(), "collection-gating.wal"))
	defer store.Close()
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, time.January, 15, 12, 0, 0, 0, time.UTC)
	engine.now = func() time.Time { return now }
	definitions := []Definition{
		{Name: "daily", Version: 1, Kind: KindDaily, Enabled: true, DailyReward: 100, CooldownMS: int64(24 * time.Hour / time.Millisecond)},
		{Name: "collection", Version: 1, Kind: KindFashionCalendar, Enabled: true,
			Calendar: &FashionCalendar{TimeZone: "UTC", DefaultCollection: "everyday",
				Seasons: []SeasonRange{{Name: "winter", StartDate: "10-01", EndDate: "03-31"}},
				Segments: []DaySegment{{Name: "day", StartTime: "06:00", EndTime: "18:00"},
					{Name: "evening", StartTime: "18:00", EndTime: "22:00"}, {Name: "night", StartTime: "22:00", EndTime: "06:00"}},
				Rules: []CollectionRule{{CollectionID: "winter-capsule", Name: "Winter Capsule", Priority: 10, Season: "winter"}}}},
		{Name: "buy", Version: 1, Kind: KindPurchase, Enabled: true, CalendarCommand: "collection",
			Products: []Product{{ID: "everyday-bow", Name: "Everyday Bow", Price: 5},
				{ID: "winter-scarf", Name: "Winter Scarf", Price: 15, StockLimit: 2, CollectionID: "winter-capsule"}}},
	}
	for _, definition := range definitions {
		if _, err := engine.PutDefinition("nekotori", "boutique", definition); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "boutique", Name: "daily",
		GuildID: "guild-1", UserID: "member-1", IdempotencyKey: "daily-member"}); err != nil {
		t.Fatal(err)
	}
	catalog, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "boutique", Name: "buy",
		GuildID: "guild-1", UserID: "member-1"})
	if err != nil || len(catalog.Catalog) != 2 || catalog.Catalog[1].ID != "winter-scarf" || catalog.Catalog[1].CollectionID != "winter-capsule" {
		t.Fatalf("winter catalog=%+v err=%v", catalog.Catalog, err)
	}
	purchase, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "boutique", Name: "buy",
		GuildID: "guild-1", UserID: "member-1", ItemID: "winter-scarf", IdempotencyKey: "winter-purchase"})
	if err != nil || purchase.Purchase == nil || purchase.Purchase.Price != 15 {
		t.Fatalf("winter purchase=%+v err=%v", purchase.Purchase, err)
	}
	now = time.Date(2026, time.July, 15, 12, 0, 0, 0, time.UTC)
	catalog, err = engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "boutique", Name: "buy",
		GuildID: "guild-1", UserID: "member-1"})
	if err != nil || len(catalog.Catalog) != 1 || catalog.Catalog[0].ID != "everyday-bow" {
		t.Fatalf("summer catalog=%+v err=%v", catalog.Catalog, err)
	}
	if _, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "boutique", Name: "buy",
		GuildID: "guild-1", UserID: "member-1", ItemID: "winter-scarf", IdempotencyKey: "new-summer-purchase"}); !errors.Is(err, economy.ErrItemNotFound) {
		t.Fatalf("inactive collection purchase error=%v", err)
	}
	replay, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "boutique", Name: "buy",
		GuildID: "guild-1", UserID: "member-1", ItemID: "winter-scarf", IdempotencyKey: "winter-purchase"})
	if err != nil || replay.Purchase == nil || !replay.Purchase.Duplicate || replay.Purchase.Price != 15 {
		t.Fatalf("winter purchase replay after rotation=%+v err=%v", replay.Purchase, err)
	}
}

func TestWardrobeCommandRequiresGuildOwnershipAndPersistsEquipment(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wardrobe-command.wal")
	store := openCommandStore(t, path)
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	definitions := []Definition{
		{Name: "daily", Version: 1, Kind: KindDaily, Enabled: true, DailyReward: 100, CooldownMS: 86400000},
		{Name: "buy", Version: 1, Kind: KindPurchase, Enabled: true,
			Products: []Product{{ID: "moon-bow", Name: "Moon Bow", Price: 10}}},
		{Name: "wardrobe", Version: 2, Kind: KindWardrobe, Enabled: true,
			Products: []Product{{ID: "moon-bow", Name: "Moon Bow", Slot: "head"}}},
	}
	for _, definition := range definitions {
		if _, err := engine.PutDefinition("nekotori", "boutique", definition); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "boutique", Name: "wardrobe",
		GuildID: "guild-1", UserID: "user-1", Slot: "head", ItemID: "moon-bow", IdempotencyKey: "equip-not-owned"}); !errors.Is(err, economy.ErrItemNotOwned) {
		t.Fatalf("unowned equip error = %v", err)
	}
	if _, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "boutique", Name: "daily",
		GuildID: "guild-1", UserID: "user-1", IdempotencyKey: "daily-1"}); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "boutique", Name: "buy",
		GuildID: "guild-1", UserID: "user-1", ItemID: "moon-bow", IdempotencyKey: "purchase-1"}); err != nil {
		t.Fatal(err)
	}
	invocation := Invocation{ApplicationID: "nekotori", Namespace: "boutique", Name: "wardrobe", GuildID: "guild-1",
		UserID: "user-1", Slot: "head", ItemID: "moon-bow", IdempotencyKey: "equip-1"}
	result, err := engine.Execute(invocation)
	if err != nil || result.WardrobeChange == nil || result.WardrobeChange.ItemID != "moon-bow" || result.Kind != KindWardrobe {
		t.Fatalf("equip result = %+v, err=%v", result, err)
	}
	replay, err := engine.Execute(invocation)
	if err != nil || !replay.Duplicate || replay.WardrobeChange == nil || replay.WardrobeChange.ItemID != "moon-bow" {
		t.Fatalf("equip replay = %+v, err=%v", replay, err)
	}
	view, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "boutique", Name: "wardrobe", GuildID: "guild-1", UserID: "user-1"})
	if err != nil || len(view.Wardrobe) != 1 || view.Wardrobe[0].Slot != "head" {
		t.Fatalf("wardrobe view = %+v, err=%v", view, err)
	}
	save := Invocation{ApplicationID: "nekotori", Namespace: "boutique", Name: "wardrobe", GuildID: "guild-1", UserID: "user-1",
		PresetAction: "save", PresetName: "evening", IdempotencyKey: "save-evening"}
	saved, err := engine.Execute(save)
	if err != nil || saved.WardrobePreset == nil || len(saved.WardrobePreset.Items) != 1 {
		t.Fatalf("saved outfit = %+v, err=%v", saved, err)
	}
	if _, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "boutique", Name: "wardrobe", GuildID: "guild-1",
		UserID: "user-1", Slot: "head", IdempotencyKey: "clear-before-apply"}); err != nil {
		t.Fatal(err)
	}
	apply := Invocation{ApplicationID: "nekotori", Namespace: "boutique", Name: "wardrobe", GuildID: "guild-1", UserID: "user-1",
		PresetAction: "apply", PresetName: "evening", IdempotencyKey: "apply-evening"}
	applied, err := engine.Execute(apply)
	if err != nil || applied.WardrobePreset == nil || len(applied.WardrobePreset.Items) != 1 || applied.WardrobePreset.Items[0].ItemID != "moon-bow" {
		t.Fatalf("applied outfit = %+v, err=%v", applied, err)
	}
	applyReplay, err := engine.Execute(apply)
	if err != nil || !applyReplay.Duplicate || applyReplay.WardrobePreset == nil {
		t.Fatalf("applied outfit replay = %+v, err=%v", applyReplay, err)
	}
	listed, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "boutique", Name: "wardrobe", GuildID: "guild-1",
		UserID: "user-1", PresetAction: "list"})
	if err != nil || len(listed.WardrobePresets) != 1 || listed.WardrobePresets[0].Name != "evening" {
		t.Fatalf("outfit list = %+v, err=%v", listed, err)
	}
	if _, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "boutique", Name: "wardrobe", GuildID: "guild-2",
		UserID: "user-1", Slot: "head", ItemID: "moon-bow", IdempotencyKey: "equip-other-guild"}); !errors.Is(err, economy.ErrItemNotOwned) {
		t.Fatalf("cross-guild equip error = %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestCommandCatalogReportsGuildStockAndPurchaseEnforcesIt(t *testing.T) {
	store := openCommandStore(t, filepath.Join(t.TempDir(), "boutique-stock.wal"))
	defer store.Close()
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	shop := Definition{Name: "buy", Version: 1, Kind: KindPurchase, Enabled: true,
		Products: []Product{{ID: "moon-bow", Name: "Moon Bow", Price: 20, StockLimit: 1,
			PreviewURL: "https://cdn.example.test/items/moon-bow.png"}}}
	for _, definition := range []Definition{
		shop,
		{Name: "daily", Version: 1, Kind: KindDaily, Enabled: true, DailyReward: 100, CooldownMS: 86_400_000},
		{Name: "refund", Version: 1, Kind: KindRefund, Enabled: true},
	} {
		if _, err := engine.PutDefinition("nekotori", "boutique", definition); err != nil {
			t.Fatal(err)
		}
	}
	for _, entry := range []struct{ guild, user string }{{"guild-1", "alice"}, {"guild-1", "bob"}, {"guild-2", "alice"}} {
		if _, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "boutique", Name: "daily",
			GuildID: entry.guild, UserID: entry.user, IdempotencyKey: "seed"}); err != nil {
			t.Fatal(err)
		}
	}
	read := func(guild, user string) CatalogEntry {
		t.Helper()
		result, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "boutique", Name: "buy", GuildID: guild, UserID: user})
		if err != nil || len(result.Catalog) != 1 {
			t.Fatalf("catalog result=%+v err=%v", result, err)
		}
		return result.Catalog[0]
	}
	if available := read("guild-1", "alice"); available.StockLimit != 1 || available.RemainingStock != 1 ||
		available.PreviewURL != "https://cdn.example.test/items/moon-bow.png" {
		t.Fatalf("initial catalog stock=%+v", available)
	}
	if available := read("guild-2", "alice"); available.RemainingStock != 1 {
		t.Fatalf("catalog stock leaked between guilds: %+v", available)
	}
	purchase, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "boutique", Name: "buy",
		GuildID: "guild-1", UserID: "alice", ItemID: "moon-bow", IdempotencyKey: "purchase-alice"})
	if err != nil || purchase.Purchase == nil || purchase.Purchase.RemainingStock != 0 {
		t.Fatalf("limited purchase=%+v err=%v", purchase, err)
	}
	if available := read("guild-1", "bob"); available.RemainingStock != 0 {
		t.Fatalf("catalog did not report sold out: %+v", available)
	}
	if _, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "boutique", Name: "buy",
		GuildID: "guild-1", UserID: "bob", ItemID: "moon-bow", IdempotencyKey: "purchase-bob"}); !errors.Is(err, economy.ErrSoldOut) {
		t.Fatalf("sold-out command error=%v", err)
	}
	if _, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "boutique", Name: "refund",
		GuildID: "guild-1", UserID: "alice", PurchaseReference: purchase.Purchase.Reference, IdempotencyKey: "refund-alice"}); err != nil {
		t.Fatal(err)
	}
	if available := read("guild-1", "bob"); available.RemainingStock != 1 {
		t.Fatalf("refund did not restock the item: %+v", available)
	}
}

func TestBankCommandMovesWalletAtomicallyAndReplays(t *testing.T) {
	store := openCommandStore(t, filepath.Join(t.TempDir(), "bank-command.wal"))
	defer store.Close()
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	definitions := []Definition{
		{Name: "daily", Version: 1, Kind: KindDaily, Enabled: true, DailyReward: 100, CooldownMS: int64(time.Hour / time.Millisecond)},
		{Name: "bank", Version: 1, Kind: KindBank, Enabled: true},
	}
	for _, definition := range definitions {
		if _, err := engine.PutDefinition("nekotori", "economy", definition); err != nil {
			t.Fatal(err)
		}
	}
	base := Invocation{ApplicationID: "nekotori", Namespace: "economy", GuildID: "guild", UserID: "user"}
	base.Name, base.IdempotencyKey = "daily", "seed"
	if _, err := engine.Execute(base); err != nil {
		t.Fatal(err)
	}
	base.Name, base.BankAction, base.Amount, base.IdempotencyKey = "bank", "deposit", 35, "deposit-1"
	first, err := engine.Execute(base)
	if err != nil || first.Bank == nil || first.Bank.WalletBalance != 65 || first.Bank.BankBalance != 35 || first.Duplicate {
		t.Fatalf("deposit result=%+v err=%v", first, err)
	}
	if _, err := engine.PutDefinition("nekotori", "economy", Definition{Name: "bank", Version: 2, Kind: KindBank, Enabled: true}); err != nil {
		t.Fatal(err)
	}
	replay, err := engine.Execute(base)
	if err != nil || replay.Bank == nil || !replay.Duplicate || replay.Bank.WalletBalance != 65 || replay.Bank.BankBalance != 35 || replay.DefinitionVersion != 1 {
		t.Fatalf("deposit replay=%+v err=%v", replay, err)
	}
	base.BankAction, base.Amount, base.IdempotencyKey = "withdraw", 10, "withdraw-1"
	withdraw, err := engine.Execute(base)
	if err != nil || withdraw.Bank == nil || withdraw.Bank.WalletBalance != 75 || withdraw.Bank.BankBalance != 25 {
		t.Fatalf("withdraw result=%+v err=%v", withdraw, err)
	}
	base.BankAction, base.Amount = "withdraw", 26
	base.IdempotencyKey = "overdraw"
	if _, err := engine.Execute(base); !errors.Is(err, economy.ErrInsufficient) {
		t.Fatalf("bank overdraft error=%v", err)
	}
}

func TestLoanCommandUsesConfiguredTermsAndDurableIdempotency(t *testing.T) {
	store := openCommandStore(t, filepath.Join(t.TempDir(), "loan-command.wal"))
	defer store.Close()
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	for _, definition := range []Definition{
		{Name: "daily", Version: 1, Kind: KindDaily, Enabled: true, DailyReward: 100, CooldownMS: int64(time.Hour / time.Millisecond)},
		{Name: "loan", Version: 2, Kind: KindLoan, Enabled: true, LoanLimit: 1_000, LoanInterestBPS: 500},
	} {
		if _, err := engine.PutDefinition("nekotori", "economy", definition); err != nil {
			t.Fatal(err)
		}
	}
	base := Invocation{ApplicationID: "nekotori", Namespace: "economy", GuildID: "guild", UserID: "user"}
	base.Name, base.IdempotencyKey = "daily", "seed"
	if _, err := engine.Execute(base); err != nil {
		t.Fatal(err)
	}
	base.Name, base.LoanAction, base.Amount, base.IdempotencyKey = "loan", "borrow", 100, "borrow-1"
	borrow, err := engine.Execute(base)
	if err != nil || borrow.Loan == nil || borrow.Loan.DebtBalance != 105 || borrow.Loan.WalletBalance != 200 {
		t.Fatalf("borrow command=%+v err=%v", borrow, err)
	}
	replay, err := engine.Execute(base)
	if err != nil || !replay.Duplicate || replay.Loan == nil || replay.Loan.DebtBalance != 105 {
		t.Fatalf("borrow replay=%+v err=%v", replay, err)
	}
	base.LoanAction, base.Amount, base.IdempotencyKey = "status", 0, "status-request"
	status, err := engine.Execute(base)
	if err != nil || status.Loan == nil || status.Loan.DebtBalance != 105 || status.Loan.WalletBalance != 200 {
		t.Fatalf("loan status=%+v err=%v", status, err)
	}
	base.LoanAction, base.Amount, base.IdempotencyKey = "repay", 105, "repay-1"
	repayment, err := engine.Execute(base)
	if err != nil || repayment.Loan == nil || repayment.Loan.DebtBalance != 0 || repayment.Loan.WalletBalance != 95 {
		t.Fatalf("repayment=%+v err=%v", repayment, err)
	}
}

func TestBountyCommandEscrowsAndReleasesThroughConfiguredEngine(t *testing.T) {
	store := openCommandStore(t, filepath.Join(t.TempDir(), "bounty-command.wal"))
	defer store.Close()
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	for _, definition := range []Definition{
		{Name: "daily", Version: 1, Kind: KindDaily, Enabled: true, DailyReward: 100, CooldownMS: int64(time.Hour / time.Millisecond)},
		{Name: "bounty", Version: 2, Kind: KindBounty, Enabled: true, BountyMaxReward: 1_000},
	} {
		if _, err := engine.PutDefinition("nekotori", "economy", definition); err != nil {
			t.Fatal(err)
		}
	}
	base := Invocation{ApplicationID: "nekotori", Namespace: "economy", GuildID: "guild", UserID: "creator"}
	base.Name, base.IdempotencyKey = "daily", "seed"
	if _, err := engine.Execute(base); err != nil {
		t.Fatal(err)
	}
	base.Name, base.BountyAction, base.BountyDescription, base.Amount, base.IdempotencyKey = "bounty", "create", "Find the silver moonstone.", 60, "create-1"
	created, err := engine.Execute(base)
	if err != nil || created.Bounty == nil || created.Bounty.WalletBalance != 40 {
		t.Fatalf("bounty create=%+v err=%v", created, err)
	}
	base.UserID, base.BountyAction, base.BountyID, base.BountyDescription, base.Amount, base.IdempotencyKey = "helper", "claim", created.Bounty.BountyID, "", 0, "claim-1"
	if _, err := engine.Execute(base); err != nil {
		t.Fatal(err)
	}
	base.UserID, base.BountyAction, base.IdempotencyKey = "creator", "approve", "approve-1"
	paid, err := engine.Execute(base)
	if err != nil || paid.Bounty == nil || paid.Bounty.State != "approved" || paid.Bounty.WalletBalance != 60 {
		t.Fatalf("bounty approve=%+v err=%v", paid, err)
	}
	replay, err := engine.Execute(base)
	if err != nil || !replay.Duplicate || replay.Bounty == nil || replay.Bounty.State != "approved" {
		t.Fatalf("bounty replay=%+v err=%v", replay, err)
	}
}

func TestModerationCaseCommandRecordsIdempotentlyPerGuild(t *testing.T) {
	store := openCommandStore(t, filepath.Join(t.TempDir(), "moderation-command.wal"))
	defer store.Close()
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	definition := Definition{Name: "moderation-case", Version: 1, Kind: KindModerationCase, Enabled: true}
	if _, err := engine.PutDefinition("nekotori", "moderation", definition); err != nil {
		t.Fatal(err)
	}
	invocation := Invocation{ApplicationID: "nekotori", Namespace: "moderation", Name: definition.Name,
		GuildID: "guild-1", UserID: "moderator-1", TargetID: "member-1", ModerationAction: string(moderation.ActionTimeout),
		Reason: "Repeated spam", DurationMS: 60000, IdempotencyKey: "interaction-123"}
	first, err := engine.Execute(invocation)
	if err != nil || first.ModerationCase == nil || first.Duplicate || first.ModerationCase.Number != 1 || first.ModerationCase.Duration != 60000 {
		t.Fatalf("first result=%+v err=%v", first, err)
	}
	retry, err := engine.Execute(invocation)
	if err != nil || retry.ModerationCase == nil || !retry.Duplicate || *retry.ModerationCase != *first.ModerationCase {
		t.Fatalf("retry result=%+v err=%v", retry, err)
	}
	changed := invocation
	changed.Reason = "different reason"
	if _, err := engine.Execute(changed); err == nil {
		t.Fatal("changed moderation request reused an idempotency key")
	}
	otherGuild := invocation
	otherGuild.GuildID, otherGuild.IdempotencyKey = "guild-2", "interaction-123"
	other, err := engine.Execute(otherGuild)
	if err != nil || other.ModerationCase == nil || other.ModerationCase.Number != 1 || other.ModerationCase.GuildID != "guild-2" {
		t.Fatalf("other guild result=%+v err=%v", other, err)
	}
	purge := Invocation{ApplicationID: "nekotori", Namespace: "moderation", Name: definition.Name,
		GuildID: "guild-1", UserID: "moderator-1", TargetID: "channel-1", ModerationAction: string(moderation.ActionPurge),
		Reason: "requested 37 messages", PurgeLimit: 37, ModerationPhase: "begin", IdempotencyKey: "purge-interaction"}
	purgeResult, err := engine.Execute(purge)
	if err != nil || purgeResult.ModerationCase == nil || purgeResult.ModerationCase.PurgeLimit != 37 ||
		purgeResult.ModerationCase.TargetID != "channel-1" || purgeResult.ModerationCase.Status != moderation.StatusPending {
		t.Fatalf("purge case result=%+v err=%v", purgeResult, err)
	}
	unknownIntent, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "moderation", Name: definition.Name,
		GuildID: "guild-1", UserID: "moderator-1", TargetID: "member-2", ModerationAction: string(moderation.ActionKick),
		ModerationPhase: "begin", IdempotencyKey: "unknown-intent"})
	if err != nil || unknownIntent.ModerationCase == nil {
		t.Fatalf("unknown intent=%+v err=%v", unknownIntent, err)
	}
	_, err = engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "moderation", Name: definition.Name,
		GuildID: "guild-1", UserID: "moderator-1", ModerationPhase: "complete", ModerationOutcome: "unknown",
		IdempotencyKey: "unknown-intent"})
	if err != nil {
		t.Fatalf("mark unknown intent: %v", err)
	}
	resolution := Invocation{ApplicationID: "nekotori", Namespace: "moderation", Name: definition.Name,
		GuildID: "guild-1", UserID: "reviewer-1", ModerationPhase: "reconcile", ModerationOutcome: "succeeded",
		ModerationCaseNumber: unknownIntent.ModerationCase.Number, Reason: "Verified Discord audit entry", IdempotencyKey: "review-case-1"}
	resolved, err := engine.Execute(resolution)
	if err != nil || resolved.ModerationCase == nil || resolved.ModerationCase.Status != moderation.StatusUnknown ||
		resolved.ModerationCase.ResolutionOutcome != moderation.StatusSucceeded {
		t.Fatalf("reconciled result=%+v err=%v", resolved, err)
	}
	replayedResolution, err := engine.Execute(resolution)
	if err != nil || !replayedResolution.Duplicate || replayedResolution.ModerationCase == nil ||
		*replayedResolution.ModerationCase != *resolved.ModerationCase {
		t.Fatalf("reconciliation replay=%+v err=%v", replayedResolution, err)
	}
	invalid := invocation
	invalid.Name = "daily"
	if _, err := engine.Execute(invalid); err == nil {
		t.Fatal("moderation payload was accepted by an economy command")
	}
}

func TestConfiguredExperienceCommandAwardsIdempotentlyAndReportsProfile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "experience-command.wal")
	store, err := storage.Open(path, []byte("0123456789abcdef0123456789abcdef"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := engine.PutDefinition("nekotori", "economy", Definition{Name: "experience", Version: 1,
		Kind: KindExperience, Enabled: true, RewardAmount: 10, CooldownMS: 60000}); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.PutDefinition("nekotori", "economy", Definition{Name: "profile", Version: 1,
		Kind: KindProfile, Enabled: true}); err != nil {
		t.Fatal(err)
	}
	invocation := Invocation{ApplicationID: "nekotori", Namespace: "economy", Name: "experience", GuildID: "guild",
		UserID: "member", IdempotencyKey: "message-1"}
	first, err := engine.Execute(invocation)
	if err != nil || first.Experience == nil || first.Experience.Total != 10 || first.Experience.Level != 1 {
		t.Fatalf("experience command=%+v err=%v", first, err)
	}
	replay, err := engine.Execute(invocation)
	if err != nil || !replay.Duplicate || replay.Experience == nil || replay.Experience.Total != 10 {
		t.Fatalf("experience replay=%+v err=%v", replay, err)
	}
	invocation.IdempotencyKey = "message-2"
	if _, err := engine.Execute(invocation); !errors.Is(err, economy.ErrCooldown) {
		t.Fatalf("experience cooldown=%v", err)
	}
	profile, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "economy", Name: "profile",
		GuildID: "guild", UserID: "member"})
	if err != nil || profile.Profile == nil || profile.Profile.Experience != 10 || profile.Profile.Level != 1 {
		t.Fatalf("XP profile command=%+v err=%v", profile, err)
	}
}

func TestPrestigeCommandResetsGuildXPOnceWithoutChangingCareerOrWallet(t *testing.T) {
	store := openCommandStore(t, filepath.Join(t.TempDir(), "prestige-command.wal"))
	defer store.Close()
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := engine.PutDefinition("nekotori", "economy", Definition{Name: "prestige", Version: 1,
		Kind: KindPrestige, Enabled: true, PrestigeRequiredLevel: 2}); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.PutDefinition("nekotori", "economy", Definition{Name: "experience", Version: 1,
		Kind: KindExperience, Enabled: true, RewardAmount: 100, CooldownMS: 60_000}); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.PutDefinition("nekotori", "economy", Definition{Name: "profile", Version: 1,
		Kind: KindProfile, Enabled: true}); err != nil {
		t.Fatal(err)
	}
	base := Invocation{ApplicationID: "nekotori", Namespace: "economy", GuildID: "guild", UserID: "member"}
	if _, err := engine.Execute(Invocation{ApplicationID: base.ApplicationID, Namespace: base.Namespace,
		Name: "experience", GuildID: base.GuildID, UserID: base.UserID, IdempotencyKey: "xp"}); err != nil {
		t.Fatal(err)
	}
	base.Name, base.PrestigeAction, base.IdempotencyKey = "prestige", "claim", "claim-1"
	first, err := engine.Execute(base)
	if err != nil || first.Prestige == nil || first.Prestige.Prestige != 1 || first.Prestige.PreviousLevel != 2 {
		t.Fatalf("prestige result=%+v err=%v", first, err)
	}
	replay, err := engine.Execute(base)
	if err != nil || !replay.Duplicate || replay.Prestige == nil || replay.Prestige.Prestige != 1 {
		t.Fatalf("prestige replay=%+v err=%v", replay, err)
	}
	profile, err := engine.Execute(Invocation{ApplicationID: base.ApplicationID, Namespace: base.Namespace,
		Name: "profile", GuildID: base.GuildID, UserID: base.UserID})
	if err != nil || profile.Profile == nil || profile.Profile.Experience != 0 || profile.Profile.Prestige != 1 || profile.Profile.Balance != 0 {
		t.Fatalf("post-prestige profile=%+v err=%v", profile, err)
	}
	wrongGuild, err := engine.Execute(Invocation{ApplicationID: base.ApplicationID, Namespace: base.Namespace,
		Name: "prestige", GuildID: "guild-2", UserID: base.UserID, PrestigeAction: "claim", IdempotencyKey: "claim-2"})
	if !errors.Is(err, economy.ErrPrestigeLevel) || wrongGuild.Prestige != nil {
		t.Fatalf("wrong-guild prestige=%+v err=%v", wrongGuild, err)
	}
}

func TestAchievementsCommandListsAndClaimsDurableGuildScopedRewards(t *testing.T) {
	store := openCommandStore(t, filepath.Join(t.TempDir(), "achievements-command.wal"))
	defer store.Close()
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	definitions := []economy.AchievementDefinition{{ID: "first-steps", Name: "First Steps", RequiredExperience: 10, RewardNekoCoins: 40}}
	if _, err := engine.PutDefinition("nekotori", "economy", Definition{Name: "achievements", Version: 2,
		Kind: KindAchievements, Enabled: true, Achievements: definitions}); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.PutDefinition("nekotori", "economy", Definition{Name: "experience", Version: 1,
		Kind: KindExperience, Enabled: true, RewardAmount: 10, CooldownMS: 60_000}); err != nil {
		t.Fatal(err)
	}
	base := Invocation{ApplicationID: "nekotori", Namespace: "economy", Name: "experience", GuildID: "guild-a",
		UserID: "member", IdempotencyKey: "xp-achievement"}
	if _, err := engine.Execute(base); err != nil {
		t.Fatal(err)
	}
	base.Name, base.IdempotencyKey = "achievements", ""
	base.AchievementAction = "list"
	listed, err := engine.Execute(base)
	if err != nil || listed.Achievements == nil || len(listed.Achievements.Items) != 1 || !listed.Achievements.Items[0].Unlocked {
		t.Fatalf("achievement list=%+v err=%v", listed, err)
	}
	base.AchievementAction, base.AchievementID, base.IdempotencyKey = "claim", "first-steps", "discord-request-1"
	claimed, err := engine.Execute(base)
	if err != nil || claimed.Achievements == nil || claimed.Achievements.RewardNekoCoins != 40 || claimed.Achievements.Balance != 40 {
		t.Fatalf("achievement claim=%+v err=%v", claimed, err)
	}
	replay, err := engine.Execute(base)
	if err != nil || !replay.Duplicate || replay.Achievements == nil || replay.Achievements.Balance != 40 {
		t.Fatalf("achievement replay=%+v err=%v", replay, err)
	}
	base.GuildID, base.IdempotencyKey = "guild-b", "guild-b-request"
	if _, err := engine.Execute(base); !errors.Is(err, economy.ErrAchievementLocked) {
		t.Fatalf("other guild claim unexpectedly succeeded: %v", err)
	}
}

func TestConfiguredCareerCommandIsGuildScopedAtomicAndIdempotent(t *testing.T) {
	store := openCommandStore(t, filepath.Join(t.TempDir(), "career-command.wal"))
	defer store.Close()
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	engine.now = func() time.Time { return now }
	definition := Definition{Name: "career", Version: 1, Kind: KindCareer, Enabled: true,
		CareerSwitchCooldownMS: int64(24 * time.Hour / time.Millisecond),
		Careers: []CareerTrack{
			{Code: "ballet", Name: "Ballet", Actions: []CareerAction{{Code: "class", Name: "Ballet class",
				Experience: 10, Reward: 20, CooldownMS: int64(time.Hour / time.Millisecond)}}},
			{Code: "volleyball", Name: "Volleyball", Actions: []CareerAction{{Code: "practice", Name: "Court practice",
				Experience: 12, Reward: 15, CooldownMS: int64(time.Hour / time.Millisecond)}}},
			{Code: "cheer", Name: "Cheer", Actions: []CareerAction{{Code: "practice", Name: "Squad practice",
				Experience: 8, Reward: 10, CooldownMS: int64(time.Hour / time.Millisecond)}}},
		}}
	if _, err := engine.PutDefinition("nekotori", "economy", definition); err != nil {
		t.Fatal(err)
	}
	base := Invocation{ApplicationID: "nekotori", Namespace: "economy", Name: "career", GuildID: "guild-1", UserID: "member-1"}
	profileInvocation := base
	profileInvocation.CareerAction = "profile"
	profile, err := engine.Execute(profileInvocation)
	if err != nil || profile.CareerProfile == nil || len(profile.CareerProfile.Careers) != 3 || profile.CareerProfile.SelectedCode != "" {
		t.Fatalf("initial career profile=%+v err=%v", profile, err)
	}
	selectInvocation := base
	selectInvocation.CareerAction, selectInvocation.CareerCode, selectInvocation.IdempotencyKey = "select", "ballet", "career-select-1"
	selected, err := engine.Execute(selectInvocation)
	if err != nil || selected.Career == nil || selected.Career.CareerCode != "ballet" {
		t.Fatalf("career selection=%+v err=%v", selected, err)
	}
	selectedAgain, err := engine.Execute(selectInvocation)
	if err != nil || !selectedAgain.Duplicate || selectedAgain.Career == nil {
		t.Fatalf("career selection replay=%+v err=%v", selectedAgain, err)
	}
	practiceInvocation := base
	practiceInvocation.CareerAction, practiceInvocation.CareerActivity, practiceInvocation.IdempotencyKey = "practice", "class", "career-practice-1"
	practice, err := engine.Execute(practiceInvocation)
	if err != nil || practice.Career == nil || practice.Career.ExperienceTotal != 10 || practice.Career.Balance != 20 {
		t.Fatalf("career practice=%+v err=%v", practice, err)
	}
	practiceReplay, err := engine.Execute(practiceInvocation)
	if err != nil || !practiceReplay.Duplicate || practiceReplay.Career == nil || practiceReplay.Career.Balance != 20 {
		t.Fatalf("career practice replay=%+v err=%v", practiceReplay, err)
	}
	practiceInvocation.IdempotencyKey = "career-practice-2"
	if _, err := engine.Execute(practiceInvocation); !errors.Is(err, economy.ErrCooldown) {
		t.Fatalf("career practice cooldown=%v", err)
	}
	otherGuild := base
	otherGuild.GuildID, otherGuild.CareerAction = "guild-2", "profile"
	otherProfile, err := engine.Execute(otherGuild)
	if err != nil || otherProfile.CareerProfile == nil || otherProfile.CareerProfile.SelectedCode != "" ||
		otherProfile.CareerProfile.Careers[0].Experience != 0 {
		t.Fatalf("cross-guild career profile=%+v err=%v", otherProfile, err)
	}
	if _, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "economy", Name: "career", GuildID: "guild-1",
		UserID: "member-2", CareerAction: "practice", CareerActivity: "class", IdempotencyKey: "wrong-track"}); !errors.Is(err, economy.ErrCareerNotSelected) {
		t.Fatalf("practice without selected career=%v", err)
	}
}

func TestCatalogPurchaseAndInventoryCommandsAreVersionedAndGuildScoped(t *testing.T) {
	store := openCommandStore(t, filepath.Join(t.TempDir(), "shop.wal"))
	defer store.Close()
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	daily := Definition{Name: "daily", Version: 1, Kind: KindDaily, Enabled: true, DailyReward: 100, CooldownMS: 86400000}
	balanceDefinition := Definition{Name: "balance", Version: 1, Kind: KindBalance, Enabled: true}
	shop := Definition{Name: "buy", Version: 1, Kind: KindPurchase, Enabled: true,
		Products: []Product{{ID: "tea-cup", Name: "Wonderland Tea Cup", Price: 30}, {ID: "storybook", Name: "Story Book", Price: 50}}}
	inventoryDefinition := Definition{Name: "inventory", Version: 1, Kind: KindInventory, Enabled: true}
	refundDefinition := Definition{Name: "refund", Version: 1, Kind: KindRefund, Enabled: true}
	for _, definition := range []Definition{daily, balanceDefinition, shop, inventoryDefinition, refundDefinition} {
		if _, err := engine.PutDefinition("nekotori", "economy", definition); err != nil {
			t.Fatal(err)
		}
	}
	catalog, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "economy", Name: "buy",
		GuildID: "guild-1", UserID: "user-1"})
	if err != nil || len(catalog.Catalog) != 2 || catalog.Catalog[0].ID != "storybook" || catalog.Catalog[1].ID != "tea-cup" {
		t.Fatalf("catalog=%+v err=%v", catalog.Catalog, err)
	}
	if balance, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "economy", Name: "balance",
		GuildID: "guild-1", UserID: "user-1"}); err != nil || balance.Balance == nil || *balance.Balance != 0 {
		t.Fatalf("catalog read changed wallet balance: result=%+v err=%v", balance, err)
	}
	if _, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "economy", Name: "buy",
		GuildID: "guild-1", UserID: "user-1", IdempotencyKey: "unexpected-read-key"}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("catalog read with mutation key error=%v", err)
	}
	if _, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "economy", Name: "daily",
		GuildID: "guild-1", UserID: "user-1", IdempotencyKey: "daily-seed"}); err != nil {
		t.Fatal(err)
	}
	invocation := Invocation{ApplicationID: "nekotori", Namespace: "economy", Name: "buy", GuildID: "guild-1",
		UserID: "user-1", ItemID: "tea-cup", IdempotencyKey: "buy-1"}
	purchased, err := engine.Execute(invocation)
	if err != nil || purchased.Purchase == nil || purchased.Purchase.Price != 30 || purchased.Purchase.Balance != 70 ||
		purchased.Purchase.Reference != "buy-1" ||
		purchased.Purchase.Quantity != 1 || purchased.DefinitionVersion != 1 {
		t.Fatalf("purchase=%+v err=%v", purchased, err)
	}
	replayed, err := engine.Execute(invocation)
	if err != nil || !replayed.Duplicate || replayed.Purchase == nil || replayed.Purchase.Balance != 70 || replayed.Purchase.Quantity != 1 {
		t.Fatalf("purchase replay=%+v err=%v", replayed, err)
	}
	refundInvocation := Invocation{ApplicationID: "nekotori", Namespace: "economy", Name: "refund", GuildID: "guild-1",
		UserID: "user-1", PurchaseReference: purchased.Purchase.Reference, IdempotencyKey: "refund-1"}
	refunded, err := engine.Execute(refundInvocation)
	if err != nil || refunded.Refund == nil || refunded.Refund.Amount != 30 || refunded.Refund.Balance != 100 ||
		refunded.Refund.Quantity != 0 || refunded.DefinitionVersion != 1 {
		t.Fatalf("refund=%+v err=%v", refunded, err)
	}
	refundReplay, err := engine.Execute(refundInvocation)
	if err != nil || !refundReplay.Duplicate || refundReplay.Refund == nil || refundReplay.Refund.Balance != 100 {
		t.Fatalf("refund replay=%+v err=%v", refundReplay, err)
	}
	if _, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "economy", Name: "refund", GuildID: "guild-1",
		UserID: "user-1", PurchaseReference: purchased.Purchase.Reference, IdempotencyKey: "refund-2"}); !errors.Is(err, economy.ErrAlreadyRefunded) {
		t.Fatalf("second refund error=%v", err)
	}
	if _, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "economy", Name: "buy", GuildID: "guild-1",
		UserID: "user-1", ItemID: "unknown", IdempotencyKey: "buy-unknown"}); !errors.Is(err, economy.ErrItemNotFound) {
		t.Fatalf("unconfigured catalog item error=%v", err)
	}
	items, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "economy", Name: "inventory",
		GuildID: "guild-1", UserID: "user-1"})
	if err != nil || len(items.Inventory) != 0 {
		t.Fatalf("inventory result=%+v err=%v", items, err)
	}
	otherGuild, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "economy", Name: "inventory",
		GuildID: "guild-2", UserID: "user-1"})
	if err != nil || len(otherGuild.Inventory) != 0 {
		t.Fatalf("other guild inventory=%+v err=%v", otherGuild, err)
	}
}

func TestVersionedDailyCommandPersistsAndReplaysAcrossRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "commands.wal")
	store := openCommandStore(t, path)
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	first := Definition{Name: "daily", Version: 1, Kind: KindDaily, Enabled: true, DailyReward: 100, CooldownMS: int64(24 * time.Hour / time.Millisecond)}
	if duplicate, err := engine.PutDefinition("nekotori", "economy", first); err != nil || duplicate {
		t.Fatalf("first definition duplicate=%v err=%v", duplicate, err)
	}
	if duplicate, err := engine.PutDefinition("nekotori", "economy", first); err != nil || !duplicate {
		t.Fatalf("definition replay duplicate=%v err=%v", duplicate, err)
	}
	changedSameVersion := first
	changedSameVersion.DailyReward = 200
	if _, err := engine.PutDefinition("nekotori", "economy", changedSameVersion); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("same-version mutation error=%v", err)
	}
	second := first
	second.Version = 2
	second.DailyReward = 175
	if duplicate, err := engine.PutDefinition("nekotori", "economy", second); err != nil || duplicate {
		t.Fatalf("new definition version duplicate=%v err=%v", duplicate, err)
	}
	invocation := Invocation{ApplicationID: "nekotori", Namespace: "economy", Name: "daily",
		GuildID: "123456789012345678", UserID: "223456789012345678", IdempotencyKey: "discord-interaction-1"}
	result, err := engine.Execute(invocation)
	if err != nil || result.DefinitionVersion != 2 || result.Daily == nil || result.Daily.DefinitionVersion != 2 ||
		result.Daily.Reward != 175 || result.Daily.Balance != 175 || result.Duplicate {
		t.Fatalf("command result=%+v err=%v", result, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	store = openCommandStore(t, path)
	defer store.Close()
	engine, err = New(store)
	if err != nil {
		t.Fatal(err)
	}
	replayed, err := engine.Execute(invocation)
	if err != nil || replayed.DefinitionVersion != 2 || replayed.Daily == nil || replayed.Daily.DefinitionVersion != 2 ||
		!replayed.Duplicate || replayed.Daily.Balance != 175 {
		t.Fatalf("replayed command=%+v err=%v", replayed, err)
	}
	if balance, err := economy.NewScoped(store, economy.DailyConfig{Reward: 1, Cooldown: time.Millisecond}, "nekotori\x00economy"); err != nil {
		t.Fatal(err)
	} else if got, err := balance.Balance(invocation.GuildID, invocation.UserID); err != nil || got != 175 {
		t.Fatalf("persisted balance=%d err=%v", got, err)
	}
}

func TestCommandDefinitionsAndBalancesAreApplicationNamespaceScoped(t *testing.T) {
	store := openCommandStore(t, filepath.Join(t.TempDir(), "scoped.wal"))
	defer store.Close()
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	daily := Definition{Name: "daily", Version: 1, Kind: KindDaily, Enabled: true, DailyReward: 100, CooldownMS: int64(time.Hour / time.Millisecond)}
	if _, err := engine.PutDefinition("nekotori", "primary", daily); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.PutDefinition("nekotori", "secondary", daily); err != nil {
		t.Fatal(err)
	}
	if _, found, err := engine.Definition("other-app", "primary", "daily"); err != nil || found {
		t.Fatalf("definition crossed application boundary: found=%v err=%v", found, err)
	}
	base := Invocation{ApplicationID: "nekotori", Namespace: "primary", Name: "daily", GuildID: "guild", UserID: "user", IdempotencyKey: "same-request"}
	first, err := engine.Execute(base)
	if err != nil || first.Daily == nil || first.Daily.Balance != 100 || first.Duplicate {
		t.Fatalf("primary result=%+v err=%v", first, err)
	}
	other := base
	other.Namespace = "secondary"
	second, err := engine.Execute(other)
	if err != nil || second.Daily == nil || second.Daily.Balance != 100 || second.Duplicate {
		t.Fatalf("secondary result=%+v err=%v", second, err)
	}
	other.ApplicationID = "other-app"
	if _, err := engine.Execute(other); !errors.Is(err, ErrNotFound) {
		t.Fatalf("other application inherited command definition: %v", err)
	}
}

func TestDisabledAndMissingCommandsFailClosed(t *testing.T) {
	store := openCommandStore(t, filepath.Join(t.TempDir(), "disabled.wal"))
	defer store.Close()
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	invocation := Invocation{ApplicationID: "nekotori", Namespace: "economy", Name: "daily", GuildID: "guild", UserID: "user", IdempotencyKey: "request"}
	if _, err := engine.Execute(invocation); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing command error=%v", err)
	}
	definition := Definition{Name: "daily", Version: 1, Kind: KindDaily, Enabled: false, DailyReward: 100, CooldownMS: int64(time.Hour / time.Millisecond)}
	if _, err := engine.PutDefinition("nekotori", "economy", definition); err != nil {
		t.Fatal(err)
	}
	invocation.Namespace = "economy"
	if _, err := engine.Execute(invocation); !errors.Is(err, ErrDisabled) {
		t.Fatalf("disabled command error=%v", err)
	}
}

func TestConcurrentCommandTransferWithOneIdempotencyKeyCreditsOnce(t *testing.T) {
	store := openCommandStore(t, filepath.Join(t.TempDir(), "concurrent.wal"))
	defer store.Close()
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	daily := Definition{Name: "daily", Version: 1, Kind: KindDaily, Enabled: true,
		DailyReward: 100, CooldownMS: int64(time.Hour / time.Millisecond)}
	transfer := Definition{Name: "pay", Version: 1, Kind: KindTransfer, Enabled: true}
	for _, definition := range []Definition{daily, transfer} {
		if _, err := engine.PutDefinition("nekotori", "economy", definition); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "economy", Name: "daily",
		GuildID: "guild", UserID: "sender", IdempotencyKey: "daily-seed"}); err != nil {
		t.Fatal(err)
	}
	const workers = 20
	var wg sync.WaitGroup
	var mu sync.Mutex
	duplicates, failures := 0, 0
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			result, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "economy", Name: "pay",
				GuildID: "guild", UserID: "sender", RecipientID: "recipient", Amount: 40,
				IdempotencyKey: "shared-transfer"})
			mu.Lock()
			defer mu.Unlock()
			if err != nil || result.Transfer == nil {
				failures++
				return
			}
			if result.Duplicate {
				duplicates++
			}
		}()
	}
	wg.Wait()
	if failures != 0 || duplicates != workers-1 {
		t.Fatalf("concurrent transfer failures=%d duplicates=%d", failures, duplicates)
	}
	balanceEngine, err := economy.NewScoped(store, economy.DailyConfig{Reward: 1, Cooldown: time.Millisecond}, "nekotori\x00economy")
	if err != nil {
		t.Fatal(err)
	}
	for user, expected := range map[string]int64{"sender": 60, "recipient": 40} {
		if balance, err := balanceEngine.Balance("guild", user); err != nil || balance != expected {
			t.Fatalf("balance for %s=%d expected=%d err=%v", user, balance, expected, err)
		}
	}
}

func TestConcurrentCommandRobberyWithOneIdempotencyKeyTransfersOnce(t *testing.T) {
	store := openCommandStore(t, filepath.Join(t.TempDir(), "rob-command.wal"))
	defer store.Close()
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	for _, definition := range []Definition{
		{Name: "daily", Version: 1, Kind: KindDaily, Enabled: true, DailyReward: 100, CooldownMS: int64(time.Hour / time.Millisecond)},
		{Name: "rob", Version: 1, Kind: KindRob, Enabled: true, CooldownMS: int64(time.Hour / time.Millisecond), RobSuccessBPS: 10_000, RobMaxAmount: 25},
	} {
		if _, err := engine.PutDefinition("nekotori", "economy", definition); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "economy", Name: "daily", GuildID: "guild", UserID: "target", IdempotencyKey: "seed-target"}); err != nil {
		t.Fatal(err)
	}
	const workers = 12
	results := make(chan Result, workers)
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		go func() {
			result, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "economy", Name: "rob",
				GuildID: "guild", UserID: "actor", RecipientID: "target", IdempotencyKey: "same-rob-request"})
			if err != nil {
				errs <- err
				return
			}
			results <- result
		}()
	}
	duplicates := 0
	for i := 0; i < workers; i++ {
		select {
		case err := <-errs:
			t.Fatalf("concurrent robbery: %v", err)
		case result := <-results:
			if result.Rob == nil || !result.Rob.Succeeded || result.Rob.Amount != 25 {
				t.Fatalf("rob result=%+v", result.Rob)
			}
			if result.Duplicate {
				duplicates++
			}
		}
	}
	if duplicates != workers-1 {
		t.Fatalf("duplicate results=%d, want %d", duplicates, workers-1)
	}
	economyEngine, err := economy.NewScoped(store, economy.DailyConfig{Reward: 1, Cooldown: time.Millisecond}, "nekotori\x00economy")
	if err != nil {
		t.Fatal(err)
	}
	for user, want := range map[string]int64{"actor": 25, "target": 75} {
		got, err := economyEngine.Balance("guild", user)
		if err != nil || got != want {
			t.Fatalf("%s balance=%d want=%d err=%v", user, got, want, err)
		}
	}
}

func TestVersionedWeeklyAndWorkCommandsKeepSeparateCooldowns(t *testing.T) {
	store := openCommandStore(t, filepath.Join(t.TempDir(), "reward-commands.wal"))
	defer store.Close()
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	definitions := []Definition{
		{Name: "weekly", Version: 1, Kind: KindWeekly, Enabled: true, RewardAmount: 500, CooldownMS: int64(7 * 24 * time.Hour / time.Millisecond)},
		{Name: "work", Version: 1, Kind: KindWork, Enabled: true, RewardAmount: 25, CooldownMS: int64(time.Hour / time.Millisecond)},
		{Name: "profile", Version: 1, Kind: KindProfile, Enabled: true},
	}
	for _, definition := range definitions {
		if _, err := engine.PutDefinition("nekotori", "economy", definition); err != nil {
			t.Fatal(err)
		}
	}
	weekly, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "economy", Name: "weekly",
		GuildID: "guild", UserID: "member", IdempotencyKey: "weekly-claim-1"})
	if err != nil || weekly.Reward == nil || weekly.Reward.Amount != 500 || weekly.Reward.Balance != 500 || weekly.DefinitionVersion != 1 {
		t.Fatalf("weekly result=%+v err=%v", weekly, err)
	}
	if _, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "economy", Name: "weekly",
		GuildID: "guild", UserID: "member", IdempotencyKey: "weekly-claim-2"}); !errors.Is(err, economy.ErrCooldown) {
		t.Fatalf("weekly cooldown error=%v", err)
	}
	work, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "economy", Name: "work",
		GuildID: "guild", UserID: "member", IdempotencyKey: "work-claim-1"})
	if err != nil || work.Reward == nil || work.Reward.Amount != 25 || work.Reward.Balance != 525 {
		t.Fatalf("independent work result=%+v err=%v", work, err)
	}
	updated := definitions[0]
	updated.Version, updated.RewardAmount = 2, 700
	if _, err := engine.PutDefinition("nekotori", "economy", updated); err != nil {
		t.Fatal(err)
	}
	replay, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "economy", Name: "weekly",
		GuildID: "guild", UserID: "member", IdempotencyKey: "weekly-claim-1"})
	if err != nil || !replay.Duplicate || replay.Reward == nil || replay.Reward.Amount != 500 || replay.DefinitionVersion != 1 {
		t.Fatalf("weekly replay after update=%+v err=%v", replay, err)
	}
	profile, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "economy", Name: "profile",
		GuildID: "guild", UserID: "member"})
	if err != nil || profile.Profile == nil || profile.Profile.Balance != 525 || profile.Profile.DailyStreak != 0 {
		t.Fatalf("profile command=%+v err=%v", profile, err)
	}
}

func TestWorkUpgradeCommandAndRewardBonusAreAtomicAndGuildScoped(t *testing.T) {
	store := openCommandStore(t, filepath.Join(t.TempDir(), "work-upgrade-command.wal"))
	defer store.Close()
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	for _, definition := range []Definition{
		{Name: "work", Version: 1, Kind: KindWork, Enabled: true, RewardAmount: 25, CooldownMS: int64(time.Hour / time.Millisecond)},
		{Name: "upgrade", Version: 1, Kind: KindUpgrade, Enabled: true, UpgradeBaseCost: 100,
			UpgradeCostStep: 50, UpgradeMaxLevel: 2, UpgradeBonusBPS: 1_000},
	} {
		if _, err := engine.PutDefinition("nekotori", "nekotori", definition); err != nil {
			t.Fatal(err)
		}
	}
	wallet, err := economy.NewScoped(store, economy.DailyConfig{Reward: 1, Cooldown: time.Hour}, "nekotori\x00nekotori")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wallet.AdjustWallet("guild-a", "member", "admin", 500, "synthetic test funds", "upgrade-seed"); err != nil {
		t.Fatal(err)
	}
	invoke := func(name, action, key string) (Result, error) {
		return engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "nekotori", Name: name,
			GuildID: "guild-a", UserID: "member", UpgradeAction: action, IdempotencyKey: key})
	}
	bought, err := invoke("upgrade", "buy", "upgrade-buy-1")
	if err != nil || bought.Upgrade == nil || bought.Upgrade.Level != 1 || bought.Upgrade.Cost != 100 || bought.Upgrade.Balance != 400 {
		t.Fatalf("upgrade buy=%+v err=%v", bought.Upgrade, err)
	}
	replay, err := invoke("upgrade", "buy", "upgrade-buy-1")
	if err != nil || !replay.Duplicate || replay.Upgrade == nil || replay.Upgrade.Balance != 400 {
		t.Fatalf("upgrade replay=%+v err=%v", replay.Upgrade, err)
	}
	status, err := invoke("upgrade", "status", "")
	if err != nil || status.Upgrade == nil || status.Upgrade.Level != 1 || status.Upgrade.NextCost != 150 {
		t.Fatalf("upgrade status=%+v err=%v", status.Upgrade, err)
	}
	work, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "nekotori", Name: "work",
		GuildID: "guild-a", UserID: "member", IdempotencyKey: "work-after-upgrade"})
	if err != nil || work.Reward == nil || work.Reward.Amount != 27 || work.Reward.BaseAmount != 25 || work.Reward.UpgradeLevel != 1 {
		t.Fatalf("upgraded work=%+v err=%v", work.Reward, err)
	}
	otherGuild, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "nekotori", Name: "upgrade",
		GuildID: "guild-b", UserID: "member", UpgradeAction: "status"})
	if err != nil || otherGuild.Upgrade == nil || otherGuild.Upgrade.Level != 0 || otherGuild.Upgrade.Balance != 0 {
		t.Fatalf("cross-guild upgrade=%+v err=%v", otherGuild.Upgrade, err)
	}
}

func TestCompanyCommandUsesAtomicGuildScopedLedger(t *testing.T) {
	store := openCommandStore(t, filepath.Join(t.TempDir(), "company-command.wal"))
	defer store.Close()
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := engine.PutDefinition("nekotori", "nekotori", Definition{Name: "firma", Version: 1,
		Kind: KindCompany, Enabled: true, CompanyFoundingCost: 100, CompanyDailyRevenue: 25,
		CompanyUpgradeBaseCost: 20, CompanyUpgradeCostStep: 10, CompanyRevenuePerLevel: 5, CompanyMaxLevel: 2}); err != nil {
		t.Fatal(err)
	}
	wallet, err := economy.NewScoped(store, economy.DailyConfig{Reward: 1, Cooldown: time.Hour}, "nekotori\x00nekotori")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wallet.AdjustWallet("guild-a", "member", "admin", 150, "synthetic company test funds", "company-seed"); err != nil {
		t.Fatal(err)
	}
	invoke := func(action, name, key string) (Result, error) {
		return engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "nekotori", Name: "firma",
			GuildID: "guild-a", UserID: "member", CompanyAction: action, CompanyName: name, IdempotencyKey: key})
	}
	founded, err := invoke("found", "Moonlight Tea", "company-found-1")
	if err != nil || founded.Company == nil || founded.Company.Balance != 50 || founded.Company.FoundingCost != 100 {
		t.Fatalf("company founding=%+v err=%v", founded.Company, err)
	}
	replay, err := invoke("found", "Moonlight Tea", "company-found-1")
	if err != nil || !replay.Duplicate || replay.Company == nil || replay.Company.Balance != 50 {
		t.Fatalf("company founding replay=%+v err=%v", replay.Company, err)
	}
	status, err := invoke("status", "", "")
	if err != nil || status.Company == nil || status.Company.Name != "Moonlight Tea" || status.Company.NextCollectionAt.IsZero() || status.Company.NextUpgradeCost != 20 {
		t.Fatalf("company status=%+v err=%v", status.Company, err)
	}
	upgraded, err := invoke("upgrade", "", "company-upgrade-1")
	if err != nil || upgraded.Company == nil || upgraded.Company.Level != 1 || upgraded.Company.DailyRevenue != 30 ||
		upgraded.Company.UpgradeCost != 20 || upgraded.Company.Balance != 30 {
		t.Fatalf("company upgrade=%+v err=%v", upgraded.Company, err)
	}
	upgradeReplay, err := invoke("upgrade", "", "company-upgrade-1")
	if err != nil || !upgradeReplay.Duplicate || upgradeReplay.Company == nil || upgradeReplay.Company.Balance != 30 {
		t.Fatalf("company upgrade replay=%+v err=%v", upgradeReplay.Company, err)
	}
	collected, err := invoke("collect", "", "company-collect-1")
	if err != nil || collected.Company == nil || collected.Company.Revenue != 30 || collected.Company.Balance != 60 {
		t.Fatalf("company collection=%+v err=%v", collected.Company, err)
	}
	renamed, err := invoke("rename", "Moonlight Tea House", "company-rename-1")
	if err != nil || renamed.Company == nil || renamed.Company.Name != "Moonlight Tea House" || renamed.Company.Balance != 60 {
		t.Fatalf("company rename=%+v err=%v", renamed.Company, err)
	}
	renameReplay, err := invoke("rename", "Moonlight Tea House", "company-rename-1")
	if err != nil || !renameReplay.Duplicate || renameReplay.Company == nil || renameReplay.Company.Name != "Moonlight Tea House" {
		t.Fatalf("company rename replay=%+v err=%v", renameReplay.Company, err)
	}
	otherGuild, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "nekotori", Name: "firma",
		GuildID: "guild-b", UserID: "member", CompanyAction: "status"})
	if !errors.Is(err, economy.ErrCompanyNotFound) || otherGuild.Company != nil {
		t.Fatalf("cross-guild company status=%+v err=%v", otherGuild.Company, err)
	}
}

func TestCompanyPortfolioCommandRegistersAndIsolatesMultipleBusinesses(t *testing.T) {
	store := openCommandStore(t, filepath.Join(t.TempDir(), "company-portfolio-command.wal"))
	defer store.Close()
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	assets := []economy.CompanyAssetDefinition{
		{ID: "tea-shop", Name: "Tea Shop", FoundingCost: 10, DailyRevenue: 4, UpgradeBaseCost: 3,
			UpgradeCostStep: 2, RevenuePerLevel: 1, MaxLevel: 2},
		{ID: "bakery", Name: "Bakery", FoundingCost: 15, DailyRevenue: 5},
	}
	if _, err := engine.PutDefinition("nekotori", "nekotori", Definition{Name: "firma", Version: 1,
		Kind: KindCompany, Enabled: true, CompanyAssets: assets}); err != nil {
		t.Fatal(err)
	}
	wallet, err := economy.NewScoped(store, economy.DailyConfig{Reward: 1, Cooldown: time.Hour}, "nekotori\x00nekotori")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wallet.AdjustWallet("guild-a", "member", "admin", 100, "synthetic company portfolio funds", "company-portfolio-seed"); err != nil {
		t.Fatal(err)
	}
	invoke := func(guild, action, id, name, key string) (Result, error) {
		return engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "nekotori", Name: "firma",
			GuildID: guild, UserID: "member", CompanyAction: action, CompanyID: id, CompanyName: name, IdempotencyKey: key})
	}
	catalog, err := invoke("guild-a", "catalog", "", "", "")
	if err != nil || catalog.CompanyPortfolio == nil || len(catalog.CompanyPortfolio.Assets) != 2 {
		t.Fatalf("company catalog=%+v err=%v", catalog.CompanyPortfolio, err)
	}
	founded, err := invoke("guild-a", "found", "tea-shop", "Moonlight Tea", "company-portfolio-found")
	if err != nil || founded.CompanyPortfolio == nil || founded.CompanyPortfolio.Balance != 90 ||
		len(founded.CompanyPortfolio.Assets) != 1 || !founded.CompanyPortfolio.Assets[0].Owned {
		t.Fatalf("company found=%+v err=%v", founded.CompanyPortfolio, err)
	}
	replay, err := invoke("guild-a", "found", "tea-shop", "Moonlight Tea", "company-portfolio-found")
	if err != nil || !replay.Duplicate || replay.CompanyPortfolio == nil || replay.CompanyPortfolio.Balance != 90 {
		t.Fatalf("company found replay=%+v err=%v", replay.CompanyPortfolio, err)
	}
	if _, err := invoke("guild-a", "found", "bakery", "Wonder Bakery", "company-portfolio-bakery"); err != nil {
		t.Fatalf("second company=%v", err)
	}
	other, err := invoke("guild-b", "status", "", "", "")
	if err != nil || other.CompanyPortfolio == nil || other.CompanyPortfolio.Assets[0].Owned || other.CompanyPortfolio.Assets[1].Owned {
		t.Fatalf("guild-scoped company portfolio=%+v err=%v", other.CompanyPortfolio, err)
	}
	if _, err := invoke("guild-a", "found", "", "Invalid", "company-portfolio-invalid"); !errors.Is(err, ErrInvalid) {
		t.Fatalf("missing company ID err=%v", err)
	}
}

func TestPropertyCommandUsesAtomicGuildScopedLedger(t *testing.T) {
	store := openCommandStore(t, filepath.Join(t.TempDir(), "property-command.wal"))
	defer store.Close()
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := engine.PutDefinition("nekotori", "nekotori", Definition{Name: "immobilie", Version: 1,
		Kind: KindProperty, Enabled: true, PropertyPurchaseCost: 100, PropertyDailyIncome: 15}); err != nil {
		t.Fatal(err)
	}
	wallet, err := economy.NewScoped(store, economy.DailyConfig{Reward: 1, Cooldown: time.Hour}, "nekotori\x00nekotori")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wallet.AdjustWallet("guild-a", "member", "admin", 150, "synthetic property command funds", "property-command-fund"); err != nil {
		t.Fatal(err)
	}
	invoke := func(action, key string) (Result, error) {
		return engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "nekotori", Name: "immobilie",
			GuildID: "guild-a", UserID: "member", PropertyAction: action, IdempotencyKey: key})
	}
	bought, err := invoke("buy", "property-buy-1")
	if err != nil || bought.Property == nil || bought.Property.PurchaseCost != 100 || bought.Property.Balance != 50 {
		t.Fatalf("property buy=%+v err=%v", bought.Property, err)
	}
	status, err := invoke("status", "")
	if err != nil || status.Property == nil || status.Property.Balance != 50 || status.Property.NextCollectionAt.IsZero() {
		t.Fatalf("property status=%+v err=%v", status.Property, err)
	}
	income, err := invoke("collect", "property-income-1")
	if err != nil || income.Property == nil || income.Property.Income != 15 || income.Property.Balance != 65 {
		t.Fatalf("property income=%+v err=%v", income.Property, err)
	}
	replay, err := invoke("collect", "property-income-1")
	if err != nil || !replay.Duplicate || replay.Property == nil || replay.Property.Balance != 65 {
		t.Fatalf("property replay=%+v err=%v", replay.Property, err)
	}
	if _, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "nekotori", Name: "immobilie",
		GuildID: "guild-b", UserID: "member", PropertyAction: "status"}); !errors.Is(err, economy.ErrPropertyMissing) {
		t.Fatalf("cross-guild property status err=%v", err)
	}
}

func TestPropertyPortfolioCommandUsesConfiguredAssetsAndAtomicLedger(t *testing.T) {
	store := openCommandStore(t, filepath.Join(t.TempDir(), "property-portfolio-command.wal"))
	defer store.Close()
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	definition := Definition{Name: "immobilie", Version: 2, Kind: KindProperty, Enabled: true,
		PropertyPurchaseCost: 100, PropertyDailyIncome: 15,
		PropertyAssets: []economy.PropertyAssetDefinition{
			{ID: "cottage", Name: "Moon Cottage", PurchaseCost: 100, DailyIncome: 15},
			{ID: "manor", Name: "Rose Manor", PurchaseCost: 250, DailyIncome: 40},
		}}
	if _, err := engine.PutDefinition("nekotori", "nekotori", definition); err != nil {
		t.Fatal(err)
	}
	wallet, err := economy.NewScoped(store, economy.DailyConfig{Reward: 1, Cooldown: time.Hour}, "nekotori\x00nekotori")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wallet.AdjustWallet("guild-a", "member", "admin", 500, "synthetic property portfolio funds", "property-portfolio-command-fund"); err != nil {
		t.Fatal(err)
	}
	invoke := func(action, assetID, key string) (Result, error) {
		return engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "nekotori", Name: "immobilie",
			GuildID: "guild-a", UserID: "member", PropertyAction: action, PropertyID: assetID, IdempotencyKey: key})
	}
	catalog, err := invoke("catalog", "", "")
	if err != nil || catalog.PropertyPortfolio == nil || len(catalog.PropertyPortfolio.Assets) != 2 {
		t.Fatalf("portfolio catalog=%+v err=%v", catalog.PropertyPortfolio, err)
	}
	legacyBuy, err := invoke("buy", "", "legacy-property-buy")
	if err != nil || legacyBuy.Property == nil || legacyBuy.Property.Balance != 400 {
		t.Fatalf("legacy property buy after portfolio upgrade=%+v err=%v", legacyBuy.Property, err)
	}
	status, err := invoke("status", "", "")
	if err != nil || status.Property == nil || status.Property.PurchasedAt.IsZero() {
		t.Fatalf("legacy property status after portfolio upgrade=%+v err=%v", status.Property, err)
	}
	bought, err := invoke("buy", "cottage", "portfolio-buy-cottage")
	if err != nil || bought.PropertyPortfolio == nil || bought.PropertyPortfolio.Balance != 300 ||
		!bought.PropertyPortfolio.Assets[0].Owned || bought.PropertyPortfolio.PurchaseCost != 100 {
		t.Fatalf("portfolio buy=%+v err=%v", bought.PropertyPortfolio, err)
	}
	replay, err := invoke("buy", "cottage", "portfolio-buy-cottage")
	if err != nil || !replay.Duplicate || replay.PropertyPortfolio == nil || replay.PropertyPortfolio.Balance != 300 {
		t.Fatalf("portfolio replay=%+v err=%v", replay.PropertyPortfolio, err)
	}
	legacyIncome, err := invoke("collect", "", "legacy-property-collect")
	if err != nil || legacyIncome.Property == nil || legacyIncome.Property.Income != 15 || legacyIncome.Property.Balance != 315 {
		t.Fatalf("legacy property collect after portfolio upgrade=%+v err=%v", legacyIncome.Property, err)
	}
	if audit, err := wallet.ReconcileWallet("guild-a", "member"); err != nil || !audit.Consistent || audit.WalletBalance != 315 {
		t.Fatalf("portfolio command ledger=%+v err=%v", audit, err)
	}
}

func TestMiningRigCommandSeparatesVirtualAssetFromWallet(t *testing.T) {
	store := openCommandStore(t, filepath.Join(t.TempDir(), "rig-command.wal"))
	defer store.Close()
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	definition := Definition{Name: "rig", Version: 1, Kind: KindMiningRig, Enabled: true,
		MiningRigPurchaseCost: 100, MiningRigPowerCost: 100, MiningRigAssetID: "moonstone", MiningRigUnits: 3}
	if _, err := engine.PutDefinition("nekotori", "nekotori", definition); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.PutDefinition("nekotori", "nekotori", Definition{Name: "immobilie", Version: 1,
		Kind: KindProperty, Enabled: true, PropertyPurchaseCost: 1, PropertyDailyIncome: 1}); err != nil {
		t.Fatal(err)
	}
	wallet, err := economy.NewScoped(store, economy.DailyConfig{Reward: 1, Cooldown: time.Hour}, "nekotori\x00nekotori")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wallet.AdjustWallet("guild-a", "member", "admin", 150, "synthetic mining rig test funds", "rig-command-fund"); err != nil {
		t.Fatal(err)
	}
	invoke := func(action, key string) (Result, error) {
		return engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "nekotori", Name: "rig",
			GuildID: "guild-a", UserID: "member", MiningRigAction: action, IdempotencyKey: key})
	}
	built, err := invoke("build", "rig-build")
	if err != nil || built.MiningRig == nil || built.MiningRig.WalletBalance != 50 || built.MiningRig.AssetBalance != 0 {
		t.Fatalf("build=%+v err=%v", built.MiningRig, err)
	}
	status, err := invoke("status", "")
	if err != nil || status.MiningRig == nil || status.MiningRig.AssetID != "moonstone" || status.MiningRig.WalletBalance != 50 {
		t.Fatalf("status=%+v err=%v", status.MiningRig, err)
	}
	if _, err := invoke("power", "rig-power"); !errors.Is(err, economy.ErrInsufficient) {
		t.Fatalf("power with insufficient NekoCoins err=%v", err)
	}
	if _, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "nekotori", Name: "immobilie",
		GuildID: "guild-a", UserID: "member", MiningRigAction: "status"}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("wrong command mining action err=%v", err)
	}
}
