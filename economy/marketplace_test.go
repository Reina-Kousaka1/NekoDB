package economy

import (
	"errors"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"
)

func TestMarketplaceEscrowPurchaseIdempotencyLedgerAndRestart(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	path := filepath.Join(t.TempDir(), "marketplace.wal")
	store, engine := openTestEngine(t, path, &now)
	for _, user := range []string{"seller", "buyer"} {
		if _, err := engine.ClaimDaily("guild-1", user, "daily-"+user); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := engine.Purchase("guild-1", "seller", "buy-item", PurchaseConfig{
		ItemID: "ribbon", Name: "Blue Ribbon", Price: 1, DefinitionVersion: 1,
	}); err != nil {
		t.Fatal(err)
	}
	listing, err := engine.CreateMarketListing("guild-1", "seller", "ribbon", "Blue Ribbon", 1, 30, "list-1")
	if err != nil || listing.Duplicate || listing.Listing.ID == "" || listing.Listing.Quantity != 1 {
		t.Fatalf("listing=%+v err=%v", listing, err)
	}
	replayListing, err := engine.CreateMarketListing("guild-1", "seller", "ribbon", "Blue Ribbon", 1, 30, "list-1")
	if err != nil || !replayListing.Duplicate || replayListing.Listing.ID != listing.Listing.ID {
		t.Fatalf("listing replay=%+v err=%v", replayListing, err)
	}
	if _, err := engine.CreateMarketListing("guild-1", "seller", "ribbon", "Blue Ribbon", 1, 31, "list-1"); !errors.Is(err, ErrIdempotency) {
		t.Fatalf("same listing request with changed payload error=%v", err)
	}
	owned, err := engine.Inventory("guild-1", "seller")
	if err != nil || len(owned) != 0 {
		t.Fatalf("seller inventory after escrow=%+v err=%v", owned, err)
	}
	page, cursor, more, err := engine.ListMarketListings("guild-1", "", 10)
	if err != nil || len(page) != 1 || page[0].ID != listing.Listing.ID || cursor != "" || more {
		t.Fatalf("market page=%+v cursor=%q more=%v err=%v", page, cursor, more, err)
	}
	purchase, err := engine.BuyMarketListing("guild-1", "buyer", listing.Listing.ID, 1, "buy-1")
	if err != nil || purchase.Duplicate || purchase.Total != 30 || purchase.BuyerBalance != 70 || purchase.SellerBalance != 129 {
		t.Fatalf("market purchase=%+v err=%v", purchase, err)
	}
	replayPurchase, err := engine.BuyMarketListing("guild-1", "buyer", listing.Listing.ID, 1, "buy-1")
	if err != nil || !replayPurchase.Duplicate || replayPurchase.Total != 30 {
		t.Fatalf("market purchase replay=%+v err=%v", replayPurchase, err)
	}
	if _, _, _, err := engine.ListMarketListings("guild-1", "", 10); err != nil {
		t.Fatal(err)
	} else if remaining, _, _, pageErr := engine.ListMarketListings("guild-1", "", 10); pageErr != nil || len(remaining) != 0 {
		t.Fatalf("consumed listing remains: %+v err=%v", remaining, pageErr)
	}
	owned, err = engine.Inventory("guild-1", "buyer")
	if err != nil || len(owned) != 1 || owned[0].ItemID != "ribbon" || owned[0].Quantity != 1 {
		t.Fatalf("buyer inventory=%+v err=%v", owned, err)
	}
	for _, user := range []string{"seller", "buyer"} {
		report, err := engine.ReconcileWallet("guild-1", user)
		if err != nil || !report.Consistent {
			t.Fatalf("wallet reconciliation for %s=%+v err=%v", user, report, err)
		}
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, engine = openTestEngine(t, path, &now)
	defer store.Close()
	replayPurchase, err = engine.BuyMarketListing("guild-1", "buyer", listing.Listing.ID, 1, "buy-1")
	if err != nil || !replayPurchase.Duplicate || replayPurchase.BuyerBalance != 70 || replayPurchase.SellerBalance != 129 {
		t.Fatalf("purchase replay after restart=%+v err=%v", replayPurchase, err)
	}
	report, err := engine.ReconcileWallet("guild-1", "seller")
	if err != nil || !report.Consistent || report.WalletBalance != 129 {
		t.Fatalf("seller after restart reconciliation=%+v err=%v", report, err)
	}
}

func TestMarketplaceCancelReturnsEscrowAndGuildsAreIsolated(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "market-cancel.wal"), &now)
	defer store.Close()
	for _, guild := range []string{"guild-a", "guild-b"} {
		if _, err := engine.ClaimDaily(guild, "seller", "daily-"+guild); err != nil {
			t.Fatal(err)
		}
		if _, err := engine.Purchase(guild, "seller", "purchase-"+guild, PurchaseConfig{
			ItemID: "bell", Name: "Silver Bell", Price: 1, DefinitionVersion: 1,
		}); err != nil {
			t.Fatal(err)
		}
	}
	listing, err := engine.CreateMarketListing("guild-a", "seller", "bell", "Silver Bell", 1, 10, "list-a")
	if err != nil {
		t.Fatal(err)
	}
	other, _, more, err := engine.ListMarketListings("guild-b", "", 10)
	if err != nil || len(other) != 0 || more {
		t.Fatalf("market listings leaked between guilds: %+v more=%v err=%v", other, more, err)
	}
	if _, err := engine.BuyMarketListing("guild-b", "buyer", listing.Listing.ID, 1, "cross-guild"); !errors.Is(err, ErrMarketListingNotFound) {
		t.Fatalf("cross-guild purchase error=%v", err)
	}
	cancelled, err := engine.CancelMarketListing("guild-a", "seller", listing.Listing.ID, "cancel-a")
	if err != nil || !cancelled.Cancelled || cancelled.Listing.Quantity != 1 {
		t.Fatalf("cancel result=%+v err=%v", cancelled, err)
	}
	replay, err := engine.CancelMarketListing("guild-a", "seller", listing.Listing.ID, "cancel-a")
	if err != nil || !replay.Duplicate || !replay.Cancelled {
		t.Fatalf("cancel replay=%+v err=%v", replay, err)
	}
	owned, err := engine.Inventory("guild-a", "seller")
	if err != nil || len(owned) != 1 || owned[0].Quantity != 1 {
		t.Fatalf("cancel did not return escrowed item: %+v err=%v", owned, err)
	}
	if report, err := engine.ReconcileWallet("guild-a", "seller"); err != nil || !report.Consistent {
		t.Fatalf("cancel ledger reconciliation=%+v err=%v", report, err)
	}
}

func TestMarketplaceCursorSurvivesListingRemovalBetweenPages(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "market-cursor.wal"), &now)
	defer store.Close()
	if _, err := engine.ClaimDaily("guild-1", "seller", "daily-seller"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if _, err := engine.Purchase("guild-1", "seller", "buy-"+strconv.Itoa(i), PurchaseConfig{
			ItemID: "bell", Name: "Silver Bell", Price: 1, DefinitionVersion: 1,
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := engine.CreateMarketListing("guild-1", "seller", "bell", "Silver Bell", 1,
			int64(10+i), "list-"+strconv.Itoa(i)); err != nil {
			t.Fatal(err)
		}
	}
	first, cursor, more, err := engine.ListMarketListings("guild-1", "", 1)
	if err != nil || len(first) != 1 || !more || cursor == "" {
		t.Fatalf("first marketplace page=%+v cursor=%q more=%v err=%v", first, cursor, more, err)
	}
	if _, err := engine.CancelMarketListing("guild-1", "seller", first[0].ID, "cancel-first"); err != nil {
		t.Fatal(err)
	}
	remaining, next, hasMore, err := engine.ListMarketListings("guild-1", cursor, 2)
	if err != nil || len(remaining) != 2 || next != "" || hasMore {
		t.Fatalf("continuation after cursor listing removal=%+v cursor=%q more=%v err=%v", remaining, next, hasMore, err)
	}
}

func TestMarketplaceConcurrentBuyersCannotDoubleSpendOneListing(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "market-race.wal"), &now)
	defer store.Close()
	for _, user := range []string{"seller", "buyer-a", "buyer-b"} {
		if _, err := engine.ClaimDaily("guild-1", user, "daily-"+user); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := engine.Purchase("guild-1", "seller", "market-item", PurchaseConfig{
		ItemID: "charm", Name: "Moon Charm", Price: 1, DefinitionVersion: 1,
	}); err != nil {
		t.Fatal(err)
	}
	listing, err := engine.CreateMarketListing("guild-1", "seller", "charm", "Moon Charm", 1, 40, "market-list")
	if err != nil {
		t.Fatal(err)
	}
	var wait sync.WaitGroup
	results := make(chan error, 2)
	for _, buyer := range []string{"buyer-a", "buyer-b"} {
		wait.Add(1)
		go func(user string) {
			defer wait.Done()
			_, buyErr := engine.BuyMarketListing("guild-1", user, listing.Listing.ID, 1, "buy-"+user)
			results <- buyErr
		}(buyer)
	}
	wait.Wait()
	close(results)
	succeeded, failed := 0, 0
	for err := range results {
		if err == nil {
			succeeded++
		} else if errors.Is(err, ErrMarketListingNotFound) {
			failed++
		} else {
			t.Fatalf("unexpected concurrent purchase error: %v", err)
		}
	}
	if succeeded != 1 || failed != 1 {
		t.Fatalf("concurrent purchases success=%d unavailable=%d", succeeded, failed)
	}
	for _, user := range []string{"seller", "buyer-a", "buyer-b"} {
		report, err := engine.ReconcileWallet("guild-1", user)
		if err != nil || !report.Consistent {
			t.Fatalf("wallet reconciliation for %s=%+v err=%v", user, report, err)
		}
	}
}
