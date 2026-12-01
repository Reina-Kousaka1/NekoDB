package command

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/economy"
	"github.com/Reina-Kousaka1/NekoDB/storage"
)

func TestMarketplaceCommandUsesConfiguredItemAndAtomicEconomy(t *testing.T) {
	store, err := storage.Open(filepath.Join(t.TempDir(), "marketplace-command.wal"), []byte("0123456789abcdef0123456789abcdef"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	definitions := []Definition{
		{Name: "daily", Version: 1, Kind: KindDaily, Enabled: true, DailyReward: 100,
			CooldownMS: int64(24 * time.Hour / time.Millisecond)},
		{Name: "buy", Version: 1, Kind: KindPurchase, Enabled: true,
			Products: []Product{{ID: "silver-bell", Name: "Silver Bell", Price: 1}}},
		{Name: "market", Version: 1, Kind: KindMarketplace, Enabled: true,
			Products: []Product{{ID: "silver-bell", Name: "Silver Bell"}}},
	}
	for _, definition := range definitions {
		if _, err := engine.PutDefinition("nekotori", "nekotori", definition); err != nil {
			t.Fatal(err)
		}
	}
	invoke := func(name, user string, invocation Invocation) (Result, error) {
		invocation.ApplicationID, invocation.Namespace, invocation.Name = "nekotori", "nekotori", name
		invocation.GuildID, invocation.UserID = "guild-1", user
		return engine.Execute(invocation)
	}
	for _, user := range []string{"seller", "buyer"} {
		if _, err := invoke("daily", user, Invocation{IdempotencyKey: "daily-" + user}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := invoke("buy", "seller", Invocation{ItemID: "silver-bell", IdempotencyKey: "purchase-seller"}); err != nil {
		t.Fatal(err)
	}
	listing, err := invoke("market", "seller", Invocation{MarketplaceAction: "list", ItemID: "silver-bell",
		Quantity: 1, Amount: 25, IdempotencyKey: "list-seller"})
	if err != nil || listing.MarketListing == nil || listing.MarketListing.Listing.Name != "Silver Bell" {
		t.Fatalf("configured listing=%+v err=%v", listing, err)
	}
	page, err := invoke("market", "buyer", Invocation{MarketplaceAction: "browse"})
	if err != nil || len(page.MarketListings) != 1 || page.MarketListings[0].ID != listing.MarketListing.Listing.ID {
		t.Fatalf("market page=%+v err=%v", page, err)
	}
	purchased, err := invoke("market", "buyer", Invocation{MarketplaceAction: "buy", ListingID: page.MarketListings[0].ID,
		Quantity: 1, IdempotencyKey: "buy-market"})
	if err != nil || purchased.MarketPurchase == nil || purchased.MarketPurchase.Total != 25 ||
		purchased.MarketPurchase.BuyerBalance != 75 || purchased.MarketPurchase.SellerBalance != 124 {
		t.Fatalf("market purchase=%+v err=%v", purchased, err)
	}
	replay, err := invoke("market", "buyer", Invocation{MarketplaceAction: "buy", ListingID: page.MarketListings[0].ID,
		Quantity: 1, IdempotencyKey: "buy-market"})
	if err != nil || !replay.Duplicate || replay.MarketPurchase == nil || replay.MarketPurchase.BuyerBalance != 75 {
		t.Fatalf("market replay=%+v err=%v", replay, err)
	}
	wallet, err := economy.NewScoped(store, economy.DailyConfig{Reward: 1, Cooldown: time.Millisecond}, "nekotori\x00nekotori")
	if err != nil {
		t.Fatal(err)
	}
	for _, check := range []struct {
		user string
		want int64
	}{{"seller", 124}, {"buyer", 75}} {
		result, err := wallet.GetProfile("guild-1", check.user)
		if err != nil || result.Balance != check.want {
			t.Fatalf("wallet %s=%+v want=%d err=%v", check.user, result, check.want, err)
		}
	}
}

func TestMarketplaceDefinitionRequiresCanonicalSafeProducts(t *testing.T) {
	valid := Definition{Name: "market", Version: 1, Kind: KindMarketplace, Enabled: true,
		Products: []Product{{ID: "silver-bell", Name: "Silver Bell"}}}
	if err := ValidateDefinition(valid); err != nil {
		t.Fatal("valid marketplace definition rejected:", err)
	}
	for _, invalid := range []Definition{
		{Name: "market", Version: 1, Kind: KindMarketplace, Enabled: true},
		{Name: "market", Version: 1, Kind: KindMarketplace, Enabled: true,
			Products: []Product{{ID: "silver-bell", Name: "@everyone"}}},
		{Name: "market", Version: 1, Kind: KindMarketplace, Enabled: true,
			Products: []Product{{ID: "silver-bell", Name: "Silver Bell", Price: 1}}},
	} {
		if err := ValidateDefinition(invalid); err == nil {
			t.Errorf("invalid marketplace definition accepted: %+v", invalid)
		}
	}
}
