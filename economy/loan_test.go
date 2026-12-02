package economy

import (
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestLoanIsAtomicGuildScopedAndIdempotentAcrossRestart(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	path := filepath.Join(t.TempDir(), "loans.wal")
	store, engine := openTestEngine(t, path, &now)
	if _, err := engine.AdjustWallet("guild-a", "member-a", "operator", 500, "synthetic loan test funding", "fund-loan"); err != nil {
		t.Fatal(err)
	}
	config := LoanConfig{MaxPrincipal: 1_000, InterestBPS: 500, DefinitionVersion: 3}
	status, err := engine.LoanStatus("guild-a", "member-a")
	if err != nil || status.DebtBalance != 0 || status.WalletBalance != 500 {
		t.Fatalf("initial status=%+v err=%v", status, err)
	}
	borrow, err := engine.Loan("borrow", "guild-a", "member-a", 101, config, "borrow-1")
	if err != nil || borrow.Amount != 101 || borrow.Fee != 6 || borrow.DebtBalance != 107 || borrow.WalletBalance != 601 {
		t.Fatalf("borrow=%+v err=%v", borrow, err)
	}
	replay, err := engine.Loan("borrow", "guild-a", "member-a", 101, config, "borrow-1")
	if err != nil || !replay.Duplicate || replay.DebtBalance != 107 || replay.WalletBalance != 601 {
		t.Fatalf("borrow replay=%+v err=%v", replay, err)
	}
	if _, err := engine.Loan("borrow", "guild-a", "member-a", 100, config, "borrow-1"); !errors.Is(err, ErrIdempotency) {
		t.Fatalf("same idempotency key with changed payload err=%v", err)
	}
	if _, err := engine.Loan("borrow", "guild-a", "member-a", 10, config, "borrow-2"); !errors.Is(err, ErrLoanOutstanding) {
		t.Fatalf("second outstanding loan err=%v", err)
	}
	if _, err := engine.Loan("repay", "guild-a", "member-a", 108, config, "repay-too-much"); !errors.Is(err, ErrLoanNoDebt) {
		t.Fatalf("repayment beyond debt err=%v", err)
	}
	repayment, err := engine.Loan("repay", "guild-a", "member-a", 50, config, "repay-1")
	if err != nil || repayment.DebtBalance != 57 || repayment.WalletBalance != 551 {
		t.Fatalf("partial repayment=%+v err=%v", repayment, err)
	}
	if _, err := engine.Loan("repay", "guild-a", "member-a", 552, config, "repay-too-much-2"); !errors.Is(err, ErrLoanNoDebt) {
		t.Fatalf("repayment above remaining debt err=%v", err)
	}
	final, err := engine.Loan("repay", "guild-a", "member-a", 57, config, "repay-2")
	if err != nil || final.DebtBalance != 0 || final.WalletBalance != 494 {
		t.Fatalf("final repayment=%+v err=%v", final, err)
	}
	otherGuild, err := engine.LoanStatus("guild-b", "member-a")
	if err != nil || otherGuild.DebtBalance != 0 || otherGuild.WalletBalance != 0 {
		t.Fatalf("guild isolation status=%+v err=%v", otherGuild, err)
	}
	if audit, err := engine.ReconcileWallet("guild-a", "member-a"); err != nil || !audit.Consistent || audit.LoanBalance != 0 || audit.WalletBalance != 494 {
		t.Fatalf("loan ledger audit=%+v err=%v", audit, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, engine = openTestEngine(t, path, &now)
	defer store.Close()
	replayedAfterRestart, err := engine.Loan("borrow", "guild-a", "member-a", 101, config, "borrow-1")
	if err != nil || !replayedAfterRestart.Duplicate || replayedAfterRestart.DebtBalance != 107 {
		t.Fatalf("durable replay=%+v err=%v", replayedAfterRestart, err)
	}
	restored, err := engine.LoanStatus("guild-a", "member-a")
	if err != nil || restored.DebtBalance != 0 || restored.WalletBalance != 494 {
		t.Fatalf("reopened state=%+v err=%v", restored, err)
	}
}

func TestConcurrentDuplicateLoanCreditsWalletOnce(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "loan-race.wal"), &now)
	defer store.Close()
	const workers = 24
	var wg sync.WaitGroup
	var mu sync.Mutex
	duplicates := 0
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			result, err := engine.Loan("borrow", "guild", "member", 80,
				LoanConfig{MaxPrincipal: 100, InterestBPS: 0, DefinitionVersion: 1}, "same-borrow")
			if err != nil || result.DebtBalance != 80 || result.WalletBalance != 80 {
				t.Errorf("concurrent loan=%+v err=%v", result, err)
				return
			}
			if result.Duplicate {
				mu.Lock()
				duplicates++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	status, err := engine.LoanStatus("guild", "member")
	if err != nil || status.DebtBalance != 80 || status.WalletBalance != 80 || duplicates != workers-1 {
		t.Fatalf("post-race status=%+v duplicates=%d err=%v", status, duplicates, err)
	}
}

func TestConcurrentDistinctBorrowRequestsAllowOnlyOneOutstandingLoan(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "loan-distinct-race.wal"), &now)
	defer store.Close()
	const workers = 16
	var wg sync.WaitGroup
	var mu sync.Mutex
	committed, rejected := 0, 0
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			_, err := engine.Loan("borrow", "guild", "member", 50,
				LoanConfig{MaxPrincipal: 100, InterestBPS: 0, DefinitionVersion: 1}, fmt.Sprintf("borrow-%d", index))
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				committed++
			} else if errors.Is(err, ErrLoanOutstanding) {
				rejected++
			} else {
				t.Errorf("distinct concurrent borrow returned unexpected error: %v", err)
			}
		}(i)
	}
	wg.Wait()
	status, err := engine.LoanStatus("guild", "member")
	if err != nil || committed != 1 || rejected != workers-1 || status.DebtBalance != 50 || status.WalletBalance != 50 {
		t.Fatalf("concurrent borrow results committed=%d rejected=%d status=%+v err=%v", committed, rejected, status, err)
	}
}

func TestLoanRejectsOverflowAndInvalidTerms(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "loan-bounds.wal"), &now)
	defer store.Close()
	if _, err := engine.Loan("borrow", "guild", "member", 2, LoanConfig{MaxPrincipal: 1, DefinitionVersion: 1}, "over-limit"); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("over-limit principal err=%v", err)
	}
	if _, err := engine.Loan("borrow", "guild", "member", 1, LoanConfig{MaxPrincipal: 1, InterestBPS: 10_001, DefinitionVersion: 1}, "bad-rate"); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("invalid interest err=%v", err)
	}
	if _, err := engine.Loan("borrow", "guild", "member", 1, LoanConfig{MaxPrincipal: 1, InterestBPS: 1, DefinitionVersion: 0}, "bad-version"); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("invalid version err=%v", err)
	}
}
