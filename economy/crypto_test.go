package economy

import (
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

func openCryptoTestEngine(t *testing.T, path string, now time.Time) (*storage.Store, *Engine) {
	t.Helper()
	store, err := storage.Open(path, make([]byte, 32))
	if err != nil {
		t.Fatal("open synthetic crypto store")
	}
	engine, err := New(store, DailyConfig{Reward: 100, Cooldown: 24 * time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	engine.now = func() time.Time { return now }
	return store, engine
}

func TestCryptoMarketTradesRemainSeparateFromNekoCoinsAndRecover(t *testing.T) {
	path := filepath.Join(t.TempDir(), "crypto.wal")
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	store, engine := openCryptoTestEngine(t, path, now)
	assets := []CryptoDefinition{{ID: "moonstone", Name: "Moonstone", PriceNekoCoins: 25},
		{ID: "star-dust", Name: "Star Dust", PriceNekoCoins: 7}}
	if _, err := engine.AdjustWallet("guild-a", "member", "admin", 1_000, "synthetic test funding", "fund-crypto"); err != nil {
		t.Fatal(err)
	}
	market, err := engine.CryptoMarket("guild-a", "member", "market", "", 0, assets, "market-crypto", 1)
	if err != nil || len(market.Quotes) != 2 || market.Quotes[0].PriceNekoCoins != 25 {
		t.Fatalf("market=%+v err=%v", market, err)
	}
	bought, err := engine.CryptoMarket("guild-a", "member", "buy", "moonstone", 12, assets, "buy-crypto", 1)
	if err != nil || bought.Total != 300 || bought.NekoCoinBalance != 700 || bought.Holding != 12 {
		t.Fatalf("buy=%+v err=%v", bought, err)
	}
	replay, err := engine.CryptoMarket("guild-a", "member", "buy", "moonstone", 12, assets, "buy-crypto", 1)
	if err != nil || !replay.Duplicate || replay.NekoCoinBalance != 700 || replay.Holding != 12 {
		t.Fatalf("replay=%+v err=%v", replay, err)
	}
	if _, err := engine.CryptoMarket("guild-a", "member", "buy", "moonstone", 13, assets, "buy-crypto", 1); !errors.Is(err, ErrIdempotency) {
		t.Fatalf("reused key with altered payload err=%v", err)
	}
	if audit, err := engine.ReconcileWallet("guild-a", "member"); err != nil || !audit.Consistent || audit.WalletBalance != 700 {
		t.Fatalf("NekoCoin ledger=%+v err=%v", audit, err)
	}
	if otherGuild, err := engine.CryptoMarket("guild-b", "member", "wallet", "", 0, assets, "wallet-other-guild", 1); err != nil || len(otherGuild.Holdings) != 0 {
		t.Fatalf("guild isolation=%+v err=%v", otherGuild, err)
	}
	if _, err := engine.CryptoMarket("guild-a", "member", "sell", "moonstone", 13, assets, "oversell-crypto", 1); !errors.Is(err, ErrCryptoInsufficientUnits) {
		t.Fatalf("oversell error=%v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, engine = openCryptoTestEngine(t, path, now)
	defer store.Close()
	wallet, err := engine.CryptoMarket("guild-a", "member", "wallet", "", 0, assets, "wallet-crypto", 1)
	if err != nil || len(wallet.Holdings) != 1 || wallet.Holdings[0].Units != 12 || wallet.NekoCoinBalance != 700 {
		t.Fatalf("reopened wallet=%+v err=%v", wallet, err)
	}
	sold, err := engine.CryptoMarket("guild-a", "member", "sell", "moonstone", 5, assets, "sell-crypto", 1)
	if err != nil || sold.Holding != 7 || sold.NekoCoinBalance != 825 {
		t.Fatalf("sell=%+v err=%v", sold, err)
	}
	ledger, _, _, err := engine.LedgerPage("guild-a", "member", "", 10)
	if err != nil || len(ledger) != 3 || ledger[0].Kind != "crypto-sell" || ledger[1].Kind != "crypto-buy" {
		t.Fatalf("crypto ledger=%+v err=%v", ledger, err)
	}
}

func TestCryptoMarketConcurrentSameTradeCommitsOnce(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	store, engine := openCryptoTestEngine(t, filepath.Join(t.TempDir(), "crypto-race.wal"), now)
	defer store.Close()
	assets := []CryptoDefinition{{ID: "moonstone", Name: "Moonstone", PriceNekoCoins: 10}}
	if _, err := engine.AdjustWallet("guild", "member", "admin", 500, "synthetic test funding", "fund-crypto-race"); err != nil {
		t.Fatal(err)
	}
	const attempts = 20
	var wait sync.WaitGroup
	errs := make(chan error, attempts)
	duplicates := 0
	var duplicateMu sync.Mutex
	wait.Add(attempts)
	for i := 0; i < attempts; i++ {
		go func() {
			defer wait.Done()
			result, err := engine.CryptoMarket("guild", "member", "buy", "moonstone", 3, assets, "same-crypto-buy", 1)
			if err != nil {
				errs <- err
				return
			}
			if !result.Duplicate {
				duplicateMu.Lock()
				duplicates++
				duplicateMu.Unlock()
			}
		}()
	}
	wait.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	if duplicates != 1 {
		t.Fatalf("fresh committed trades=%d, want 1", duplicates)
	}
	wallet, err := engine.CryptoMarket("guild", "member", "wallet", "", 0, assets, "wallet-after-race", 1)
	if err != nil || len(wallet.Holdings) != 1 || wallet.Holdings[0].Units != 3 || wallet.NekoCoinBalance != 470 {
		t.Fatalf("post-race wallet=%+v err=%v", wallet, err)
	}
}

func TestValidateCryptoDefinitionsRejectsUnsafeMarket(t *testing.T) {
	valid := []CryptoDefinition{{ID: "moonstone", Name: "Moonstone", PriceNekoCoins: 1}}
	if !ValidateCryptoDefinitions(valid) {
		t.Fatal("valid virtual token definition was rejected")
	}
	for _, defs := range [][]CryptoDefinition{
		{{ID: "Moonstone", Name: "Moonstone", PriceNekoCoins: 1}},
		{{ID: "moonstone", Name: "@everyone", PriceNekoCoins: 1}},
		{{ID: "moonstone", Name: "Moonstone", PriceNekoCoins: 0}},
		{{ID: "moonstone", Name: "Moonstone", PriceNekoCoins: 1}, {ID: "moonstone", Name: "Duplicate", PriceNekoCoins: 2}},
	} {
		if ValidateCryptoDefinitions(defs) {
			t.Errorf("unsafe token definition accepted: %+v", defs)
		}
	}
}
