package economy

import (
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

func openStockTestEngine(t *testing.T, path string, now *time.Time) (*storage.Store, *Engine) {
	t.Helper()
	store, err := storage.Open(path, make([]byte, 32))
	if err != nil {
		t.Fatal("open synthetic stock store")
	}
	engine, err := New(store, DailyConfig{Reward: 100, Cooldown: 24 * time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	engine.now = func() time.Time { return *now }
	engine.marketDraw = func(max int64) (int64, error) { return max, nil }
	return store, engine
}

func TestStockMarketTradeIsAtomicGuildScopedAndIdempotent(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	path := filepath.Join(t.TempDir(), "market.wal")
	store, engine := openStockTestEngine(t, path, &now)
	assets := []StockDefinition{{ID: "moon", Name: "Moonlight Co.", InitialPrice: 100, MinimumPrice: 10,
		MaximumPrice: 1_000, MaxDailyMoveBPS: 1_000}}
	if _, err := engine.AdjustWallet("guild-a", "member-a", "admin-a", 1_000, "synthetic test funding", "fund-1"); err != nil {
		t.Fatal(err)
	}
	quote, err := engine.StockMarket("guild-a", "member-a", "quote", "", 0, assets, "quote-1", 1)
	if err != nil || len(quote.Quotes) != 1 || quote.Quotes[0].Price != 100 || quote.Quotes[0].Change != 0 {
		t.Fatalf("initial quote=%+v err=%v", quote, err)
	}
	trade, err := engine.StockMarket("guild-a", "member-a", "buy", "moon", 2, assets, "buy-1", 1)
	if err != nil || trade.UnitPrice != 100 || trade.Total != 200 || trade.Balance != 800 || trade.Position != 2 {
		t.Fatalf("buy result=%+v err=%v", trade, err)
	}
	replay, err := engine.StockMarket("guild-a", "member-a", "buy", "moon", 2, assets, "buy-1", 1)
	if err != nil || !replay.Duplicate || replay.Balance != 800 || replay.Position != 2 {
		t.Fatalf("buy replay=%+v err=%v", replay, err)
	}
	if _, err := engine.StockMarket("guild-a", "member-a", "buy", "moon", 3, assets, "buy-1", 1); !errors.Is(err, ErrIdempotency) {
		t.Fatalf("changed payload with same key error=%v", err)
	}
	if audit, err := engine.ReconcileWallet("guild-a", "member-a"); err != nil || !audit.Consistent || audit.WalletBalance != 800 {
		t.Fatalf("wallet audit=%+v err=%v", audit, err)
	}
	portfolio, err := engine.StockMarket("guild-a", "member-a", "portfolio", "", 0, assets, "portfolio-1", 1)
	if err != nil || len(portfolio.Portfolio) != 1 || portfolio.Portfolio[0].Shares != 2 {
		t.Fatalf("portfolio=%+v err=%v", portfolio, err)
	}

	now = now.Add(24 * time.Hour)
	sold, err := engine.StockMarket("guild-a", "member-a", "sell", "moon", 1, assets, "sell-1", 1)
	if err != nil || sold.UnitPrice != 110 || sold.Total != 110 || sold.Balance != 910 || sold.Position != 1 {
		t.Fatalf("sell result=%+v err=%v", sold, err)
	}
	otherGuild, err := engine.StockMarket("guild-b", "member-a", "quote", "", 0, assets, "quote-1", 1)
	if err != nil || len(otherGuild.Quotes) != 1 || otherGuild.Quotes[0].Price != 100 {
		t.Fatalf("other-guild quote=%+v err=%v", otherGuild, err)
	}
	if audit, err := engine.ReconcileWallet("guild-a", "member-a"); err != nil || !audit.Consistent || audit.WalletBalance != 910 {
		t.Fatalf("wallet audit after sale=%+v err=%v", audit, err)
	}
	ledger, _, more, err := engine.LedgerPage("guild-a", "member-a", "", 10)
	if err != nil || more || len(ledger) != 3 || ledger[0].Kind != "stock-sell" || ledger[0].AssetID != "moon" || ledger[0].Shares != 1 ||
		ledger[1].Kind != "stock-buy" || ledger[1].AssetID != "moon" || ledger[1].Shares != 2 {
		t.Fatalf("stock trade ledger=%+v more=%v err=%v", ledger, more, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, engine = openStockTestEngine(t, path, &now)
	defer store.Close()
	restored, err := engine.StockMarket("guild-a", "member-a", "buy", "moon", 2, assets, "buy-1", 1)
	if err != nil || !restored.Duplicate || restored.Balance != 800 || restored.Position != 2 {
		t.Fatalf("post-reopen replay=%+v err=%v", restored, err)
	}
	portfolio, err = engine.StockMarket("guild-a", "member-a", "portfolio", "", 0, assets, "portfolio-2", 1)
	if err != nil || len(portfolio.Portfolio) != 1 || portfolio.Portfolio[0].Shares != 1 {
		t.Fatalf("restored portfolio=%+v err=%v", portfolio, err)
	}
}

func TestStockMarketConcurrentDuplicateCannotDoubleBuy(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	store, engine := openStockTestEngine(t, filepath.Join(t.TempDir(), "market-race.wal"), &now)
	defer store.Close()
	assets := []StockDefinition{{ID: "moon", Name: "Moonlight Co.", InitialPrice: 100, MinimumPrice: 10,
		MaximumPrice: 1_000, MaxDailyMoveBPS: 0}}
	if _, err := engine.AdjustWallet("guild", "member", "admin", 1_000, "synthetic test funding", "fund-race"); err != nil {
		t.Fatal(err)
	}
	const attempts = 24
	var wait sync.WaitGroup
	errs := make(chan error, attempts)
	wait.Add(attempts)
	for i := 0; i < attempts; i++ {
		go func() {
			defer wait.Done()
			result, err := engine.StockMarket("guild", "member", "buy", "moon", 3, assets, "same-buy", 1)
			if err != nil {
				errs <- err
				return
			}
			if result.Balance != 700 || result.Position != 3 {
				errs <- errors.New("concurrent repeated stock purchase changed its committed result")
			}
		}()
	}
	wait.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	portfolio, err := engine.StockMarket("guild", "member", "portfolio", "", 0, assets, "read-after-race", 1)
	if err != nil || len(portfolio.Portfolio) != 1 || portfolio.Portfolio[0].Shares != 3 {
		t.Fatalf("concurrent stock position=%+v err=%v", portfolio, err)
	}
	audit, err := engine.ReconcileWallet("guild", "member")
	if err != nil || !audit.Consistent || audit.WalletBalance != 700 || audit.LedgerEntries != 2 {
		t.Fatalf("concurrent wallet audit=%+v err=%v", audit, err)
	}
}

func TestStockMarketDividendIsGuildScopedDailyAndIdempotent(t *testing.T) {
	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	store, engine := openStockTestEngine(t, filepath.Join(t.TempDir(), "market-dividend.wal"), &now)
	defer store.Close()
	assets := []StockDefinition{{ID: "moon", Name: "Moonlight Co.", InitialPrice: 100, MinimumPrice: 10,
		MaximumPrice: 1_000, MaxDailyMoveBPS: 0, DividendBPS: 500}}
	if _, err := engine.AdjustWallet("guild", "member", "admin", 500, "synthetic test funding", "fund-dividend"); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.StockMarket("guild", "member", "buy", "moon", 2, assets, "buy-dividend", 1); err != nil {
		t.Fatal(err)
	}
	paid, err := engine.StockMarket("guild", "member", "dividend", "", 0, assets, "dividend-1", 1)
	if err != nil || paid.Dividend != 10 || paid.Balance != 310 || paid.DividendDay != "2026-12-04" {
		t.Fatalf("dividend result=%+v err=%v", paid, err)
	}
	replay, err := engine.StockMarket("guild", "member", "dividend", "", 0, assets, "dividend-1", 1)
	if err != nil || !replay.Duplicate || replay.Dividend != 10 || replay.Balance != 310 {
		t.Fatalf("dividend replay=%+v err=%v", replay, err)
	}
	if _, err := engine.StockMarket("guild", "member", "dividend", "", 0, assets, "dividend-second", 1); !errors.Is(err, ErrDividendAlreadyClaimed) {
		t.Fatalf("second same-day payout error=%v", err)
	}
	if _, err := engine.StockMarket("other-guild", "member", "dividend", "", 0, assets, "dividend-other", 1); !errors.Is(err, ErrNoDividend) {
		t.Fatalf("other-guild dividend error=%v", err)
	}
	now = now.Add(24 * time.Hour)
	next, err := engine.StockMarket("guild", "member", "dividend", "", 0, assets, "dividend-next-day", 1)
	if err != nil || next.Dividend != 10 || next.Balance != 320 || next.DividendDay != "2026-12-05" {
		t.Fatalf("next-day dividend=%+v err=%v", next, err)
	}
	audit, err := engine.ReconcileWallet("guild", "member")
	if err != nil || !audit.Consistent || audit.WalletBalance != 320 {
		t.Fatalf("dividend wallet audit=%+v err=%v", audit, err)
	}
	ledger, _, _, err := engine.LedgerPage("guild", "member", "", 10)
	if err != nil || len(ledger) < 3 || ledger[0].Kind != "stock-dividend" || ledger[0].Reference != "2026-12-05" {
		t.Fatalf("dividend ledger=%+v err=%v", ledger, err)
	}
}

func TestStockMarketRejectsBadAssetsAndInsufficientFundsWithoutTrades(t *testing.T) {
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	store, engine := openStockTestEngine(t, filepath.Join(t.TempDir(), "market-invalid.wal"), &now)
	defer store.Close()
	assets := []StockDefinition{{ID: "moon", Name: "Moonlight Co.", InitialPrice: 100, MinimumPrice: 10,
		MaximumPrice: 1_000, MaxDailyMoveBPS: 0}}
	if _, err := engine.StockMarket("guild", "member", "buy", "moon", 1, assets, "no-funds", 1); !errors.Is(err, ErrInsufficient) {
		t.Fatalf("buy without funds error=%v", err)
	}
	if balance, err := engine.Balance("guild", "member"); err != nil || balance != 0 {
		t.Fatalf("wallet after rejected purchase=%d err=%v", balance, err)
	}
	if _, err := engine.StockMarket("guild", "member", "buy", "missing", 1, assets, "missing-asset", 1); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("missing asset error=%v", err)
	}
	if _, err := engine.StockMarket("guild", "member", "quote", "", 0, []StockDefinition{{ID: "bad", Name: "@everyone",
		InitialPrice: 1, MinimumPrice: 1, MaximumPrice: 2}}, "bad-config", 1); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("invalid asset config error=%v", err)
	}
	if _, err := engine.StockMarket("guild", "member", "quote", "", 0, []StockDefinition{{ID: "bad", Name: "Valid Co.",
		InitialPrice: 1, MinimumPrice: 1, MaximumPrice: 2, DividendBPS: maxMarketDividendBPS + 1}}, "bad-dividend", 1); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("invalid dividend rate error=%v", err)
	}
	if _, err := engine.StockMarket("guild", "member", "quote", "", 0, assets, "clock-current", 1); err != nil {
		t.Fatalf("initial quote before clock regression: %v", err)
	}
	now = now.Add(-24 * time.Hour)
	if _, err := engine.StockMarket("guild", "member", "quote", "", 0, assets, "clock-regression", 1); !errors.Is(err, ErrMarketClockRegression) {
		t.Fatalf("market clock regression error=%v", err)
	}
}
