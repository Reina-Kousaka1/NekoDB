package economy

import (
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestCoinflipAtomicPayoutReplayAndRestart(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	path := filepath.Join(t.TempDir(), "coinflip.wal")
	store, engine := openTestEngine(t, path, &now)
	if _, err := engine.ClaimDaily("guild-1", "user-1", "fund-wallet"); err != nil {
		t.Fatal(err)
	}
	selectCalls := 0
	config := CoinflipConfig{MaxBet: 50, Cooldown: time.Minute, DefinitionVersion: 4,
		SelectSide: func() (string, error) { selectCalls++; return "heads", nil }}
	first, err := engine.PlayCoinflip("guild-1", "user-1", "flip-1", "heads", 10, config)
	if err != nil || first.Outcome != "heads" || !first.Won || first.Payout != 20 || first.Net != 10 || first.Balance != 110 || first.Duplicate {
		t.Fatalf("winning coinflip=%+v err=%v", first, err)
	}
	replay, err := engine.PlayCoinflip("guild-1", "user-1", "flip-1", "heads", 10, config)
	if err != nil || !replay.Duplicate || replay.Outcome != first.Outcome || replay.Balance != first.Balance || selectCalls != 1 {
		t.Fatalf("replayed coinflip=%+v calls=%d err=%v", replay, selectCalls, err)
	}
	if _, err := engine.PlayCoinflip("guild-1", "user-1", "flip-1", "tails", 10, config); !errors.Is(err, ErrIdempotency) {
		t.Fatalf("same request with a changed choice error=%v", err)
	}
	if _, err := engine.PlayCoinflip("guild-1", "user-1", "flip-2", "tails", 10, config); !errors.Is(err, ErrCooldown) {
		t.Fatalf("expected cooldown, got %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, engine = openTestEngine(t, path, &now)
	defer store.Close()
	config.DefinitionVersion = 5
	config.Cooldown = time.Minute
	recovered, err := engine.PlayCoinflip("guild-1", "user-1", "flip-1", "heads", 10, config)
	if err != nil || !recovered.Duplicate || recovered.DefinitionVersion != 4 || recovered.Balance != first.Balance {
		t.Fatalf("coinflip after restart=%+v err=%v", recovered, err)
	}
	entries, _, more, err := engine.LedgerPage("guild-1", "user-1", "", 10)
	if err != nil || more || len(entries) != 2 || entries[0].Kind != "coinflip" || entries[0].WalletDelta != 10 ||
		entries[1].Kind != "daily" {
		t.Fatalf("coinflip ledger=%+v more=%v err=%v", entries, more, err)
	}
	if balance, err := engine.Balance("guild-2", "user-1"); err != nil || balance != 0 {
		t.Fatalf("other-guild balance=%d err=%v", balance, err)
	}
}

func TestCoinflipLossAndInsufficientFundsDoNotOverdraw(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "coinflip-loss.wal"), &now)
	defer store.Close()
	if _, err := engine.ClaimDaily("guild", "user", "fund"); err != nil {
		t.Fatal(err)
	}
	config := CoinflipConfig{MaxBet: 100, Cooldown: time.Second, DefinitionVersion: 1,
		SelectSide: func() (string, error) { return "tails", nil }}
	loss, err := engine.PlayCoinflip("guild", "user", "lose", "heads", 100, config)
	if err != nil || loss.Won || loss.Payout != 0 || loss.Net != -100 || loss.Balance != 0 {
		t.Fatalf("losing coinflip=%+v err=%v", loss, err)
	}
	calls := 0
	config.SelectSide = func() (string, error) { calls++; return "heads", nil }
	if _, err := engine.PlayCoinflip("guild", "user", "unfunded", "heads", 1, config); !errors.Is(err, ErrInsufficient) {
		t.Fatalf("unfunded coinflip error=%v", err)
	}
	if calls != 0 {
		t.Fatalf("coinflip outcome selected before funds validation: calls=%d", calls)
	}
}

func TestConcurrentCoinflipReplayCreatesOneLedgerMutation(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "coinflip-concurrent.wal"), &now)
	defer store.Close()
	if _, err := engine.ClaimDaily("guild", "user", "fund"); err != nil {
		t.Fatal(err)
	}
	var wait sync.WaitGroup
	var mu sync.Mutex
	duplicates := 0
	config := CoinflipConfig{MaxBet: 10, Cooldown: time.Second, DefinitionVersion: 1,
		SelectSide: func() (string, error) { return "tails", nil }}
	for range 12 {
		wait.Add(1)
		go func() {
			defer wait.Done()
			result, err := engine.PlayCoinflip("guild", "user", "same-flip", "tails", 5, config)
			if err != nil {
				t.Errorf("concurrent coinflip: %v", err)
				return
			}
			mu.Lock()
			if result.Duplicate {
				duplicates++
			}
			mu.Unlock()
		}()
	}
	wait.Wait()
	if duplicates != 11 {
		t.Fatalf("duplicate results=%d, want 11", duplicates)
	}
	entries, _, more, err := engine.LedgerPage("guild", "user", "", 10)
	if err != nil || more || len(entries) != 2 || entries[0].Kind != "coinflip" || entries[0].WalletDelta != 5 {
		t.Fatalf("ledger after concurrent replay=%+v more=%v err=%v", entries, more, err)
	}
}

func TestConcurrentCoinflipRequestsRespectOneCooldown(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "coinflip-distinct-concurrent.wal"), &now)
	defer store.Close()
	if _, err := engine.ClaimDaily("guild", "user", "fund"); err != nil {
		t.Fatal(err)
	}
	config := CoinflipConfig{MaxBet: 10, Cooldown: time.Minute, DefinitionVersion: 1,
		SelectSide: func() (string, error) { return "tails", nil }}
	start := make(chan struct{})
	results := make(chan error, 2)
	for _, key := range []string{"flip-a", "flip-b"} {
		go func(key string) {
			<-start
			_, err := engine.PlayCoinflip("guild", "user", key, "heads", 5, config)
			results <- err
		}(key)
	}
	close(start)
	errorsSeen := []error{<-results, <-results}
	succeeded, cooledDown := 0, 0
	for _, err := range errorsSeen {
		switch {
		case err == nil:
			succeeded++
		case errors.Is(err, ErrCooldown):
			cooledDown++
		default:
			t.Fatalf("distinct concurrent coinflip error=%v", err)
		}
	}
	if succeeded != 1 || cooledDown != 1 {
		t.Fatalf("concurrent distinct requests: succeeded=%d cooled_down=%d errors=%v", succeeded, cooledDown, errorsSeen)
	}
	balance, err := engine.Balance("guild", "user")
	if err != nil || balance != 95 {
		t.Fatalf("balance after one concurrent wager=%d err=%v; want 95", balance, err)
	}
	entries, _, more, err := engine.LedgerPage("guild", "user", "", 10)
	if err != nil || more || len(entries) != 2 || entries[0].Kind != "coinflip" || entries[0].WalletDelta != -5 {
		t.Fatalf("ledger after concurrent distinct wagers=%+v more=%v err=%v", entries, more, err)
	}
}

func TestCoinflipRejectsInvalidConfigurationAndInputs(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "coinflip-invalid.wal"), &now)
	defer store.Close()
	selectSide := func() (string, error) { return "heads", nil }
	valid := CoinflipConfig{MaxBet: 10, Cooldown: time.Second, DefinitionVersion: 1, SelectSide: selectSide}
	for _, config := range []CoinflipConfig{{}, {MaxBet: maxCoinflipBet + 1, Cooldown: time.Second, DefinitionVersion: 1, SelectSide: selectSide},
		{MaxBet: 10, Cooldown: 0, DefinitionVersion: 1, SelectSide: selectSide},
		{MaxBet: 10, Cooldown: time.Second, DefinitionVersion: 0, SelectSide: selectSide}} {
		if err := ValidateCoinflipConfig(config); !errors.Is(err, ErrInvalidRequest) {
			t.Errorf("invalid config %+v error=%v", config, err)
		}
	}
	for _, test := range []struct {
		choice string
		bet    int64
	}{{"other", 1}, {"heads", 0}, {"tails", 11}} {
		if _, err := engine.PlayCoinflip("guild", "user", "request", test.choice, test.bet, valid); !errors.Is(err, ErrInvalidRequest) {
			t.Errorf("invalid choice/bet %+v error=%v", test, err)
		}
	}
}
