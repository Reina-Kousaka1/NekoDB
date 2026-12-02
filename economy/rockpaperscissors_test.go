package economy

import (
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestRPSWinTieLossReplayAndRestart(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	path := filepath.Join(t.TempDir(), "rps.wal")
	store, engine := openTestEngine(t, path, &now)
	if _, err := engine.ClaimDaily("guild", "user", "fund"); err != nil {
		t.Fatal(err)
	}
	moves := []string{"scissors", "rock", "paper"}
	selectCalls := 0
	config := RPSConfig{MaxBet: 50, Cooldown: time.Second, DefinitionVersion: 3,
		SelectMove: func() (string, error) { move := moves[selectCalls]; selectCalls++; return move, nil }}
	win, err := engine.PlayRockPaperScissors("guild", "user", "rps-win", "rock", 10, config)
	if err != nil || !win.Won || win.Tie || win.Payout != 20 || win.Net != 10 || win.Balance != 110 {
		t.Fatalf("RPS win=%+v err=%v", win, err)
	}
	if _, err := engine.PlayRockPaperScissors("guild", "user", "rps-win", "rock", 10, config); err != nil {
		t.Fatalf("exact RPS replay: %v", err)
	}
	if selectCalls != 1 {
		t.Fatalf("RPS replay requested fresh randomness %d times", selectCalls)
	}
	now = now.Add(time.Second)
	tie, err := engine.PlayRockPaperScissors("guild", "user", "rps-tie", "rock", 10, config)
	if err != nil || !tie.Tie || tie.Won || tie.Payout != 10 || tie.Net != 0 || tie.Balance != 110 {
		t.Fatalf("RPS tie=%+v err=%v", tie, err)
	}
	now = now.Add(time.Second)
	loss, err := engine.PlayRockPaperScissors("guild", "user", "rps-loss", "rock", 10, config)
	if err != nil || loss.Won || loss.Tie || loss.Payout != 0 || loss.Net != -10 || loss.Balance != 100 {
		t.Fatalf("RPS loss=%+v err=%v", loss, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, engine = openTestEngine(t, path, &now)
	defer store.Close()
	replay, err := engine.PlayRockPaperScissors("guild", "user", "rps-win", "rock", 10, config)
	if err != nil || !replay.Duplicate || replay.Outcome != "scissors" || replay.Balance != win.Balance {
		t.Fatalf("RPS replay after reopen=%+v err=%v", replay, err)
	}
	entries, _, more, err := engine.LedgerPage("guild", "user", "", 10)
	if err != nil || more || len(entries) != 4 || entries[0].Kind != "rockpaperscissors" || entries[0].WalletDelta != -10 {
		t.Fatalf("RPS ledger=%+v more=%v err=%v", entries, more, err)
	}
	if balance, err := engine.Balance("other-guild", "user"); err != nil || balance != 0 {
		t.Fatalf("RPS leaked to another guild: balance=%d err=%v", balance, err)
	}
}

func TestConcurrentRPSReplayCommitsOnceAndInsufficientBalanceDoesNotDraw(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "rps-concurrent.wal"), &now)
	defer store.Close()
	if _, err := engine.ClaimDaily("guild", "user", "fund"); err != nil {
		t.Fatal(err)
	}
	selectCalls := 0
	var selectMu sync.Mutex
	config := RPSConfig{MaxBet: 10, Cooldown: time.Second, DefinitionVersion: 1,
		SelectMove: func() (string, error) { selectMu.Lock(); selectCalls++; selectMu.Unlock(); return "paper", nil }}
	var wait sync.WaitGroup
	var resultMu sync.Mutex
	duplicates := 0
	for range 12 {
		wait.Add(1)
		go func() {
			defer wait.Done()
			result, err := engine.PlayRockPaperScissors("guild", "user", "same-rps", "rock", 5, config)
			if err != nil {
				t.Errorf("concurrent RPS replay: %v", err)
				return
			}
			resultMu.Lock()
			if result.Duplicate {
				duplicates++
			}
			resultMu.Unlock()
		}()
	}
	wait.Wait()
	if duplicates != 11 {
		t.Fatalf("duplicate results=%d, want 11", duplicates)
	}
	entries, _, more, err := engine.LedgerPage("guild", "user", "", 10)
	if err != nil || more || len(entries) != 2 || entries[0].Kind != "rockpaperscissors" || entries[0].WalletDelta != -5 {
		t.Fatalf("RPS ledger after replays=%+v more=%v err=%v", entries, more, err)
	}
	selectMu.Lock()
	beforeUnfunded := selectCalls
	selectMu.Unlock()
	if _, err := engine.PlayRockPaperScissors("guild", "poor", "unfunded", "rock", 1, config); !errors.Is(err, ErrInsufficient) {
		t.Fatalf("unfunded RPS error=%v", err)
	}
	selectMu.Lock()
	defer selectMu.Unlock()
	if selectCalls != beforeUnfunded {
		t.Fatalf("unfunded request consumed randomness: calls=%d before=%d", selectCalls, beforeUnfunded)
	}
}
