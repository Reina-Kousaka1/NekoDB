package economy

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

func openTestEngine(t *testing.T, path string, now *time.Time) (*storage.Store, *Engine) {
	t.Helper()
	store, err := storage.Open(path, make([]byte, 32))
	if err != nil {
		t.Fatal("open synthetic store")
	}
	engine, err := New(store, DailyConfig{Reward: 100, Cooldown: 24 * time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	engine.now = func() time.Time { return *now }
	return store, engine
}

func TestDailyClaimIsGuildIsolatedAndPersistsIdempotency(t *testing.T) {
	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	path := filepath.Join(t.TempDir(), "nekodb.wal")
	store, engine := openTestEngine(t, path, &now)
	first, err := engine.ClaimDaily("guild-1", "user-1", "request-1")
	if err != nil || first.Balance != 100 || first.Streak != 1 || first.Duplicate {
		t.Fatalf("first claim=%+v err=%v", first, err)
	}
	if _, err := engine.ClaimDaily("guild-1", "user-1", "request-2"); !errors.Is(err, ErrCooldown) {
		t.Fatalf("expected cooldown, got %v", err)
	}
	otherGuild, err := engine.ClaimDaily("guild-2", "user-1", "request-1")
	if err != nil || otherGuild.Balance != 100 {
		t.Fatalf("other guild claim=%+v err=%v", otherGuild, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	store, engine = openTestEngine(t, path, &now)
	defer store.Close()
	repeated, err := engine.ClaimDaily("guild-1", "user-1", "request-1")
	if err != nil || !repeated.Duplicate || repeated.Balance != first.Balance || !repeated.ClaimedAt.Equal(first.ClaimedAt) {
		t.Fatalf("replayed claim=%+v err=%v", repeated, err)
	}
	balance, err := engine.Balance("guild-1", "user-1")
	if err != nil || balance != 100 {
		t.Fatalf("balance=%d err=%v", balance, err)
	}
	history, _, more, err := store.Scan("economy:v1:history:", "", 10)
	if err != nil || len(history) != 2 || more {
		t.Fatalf("history entries=%d more=%v err=%v", len(history), more, err)
	}
	if _, err := engine.ClaimDaily("guild-1", "user-1", "../bad"); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("invalid request ID error=%v", err)
	}
}

func TestLedgerPagesAreAtomicNewestFirstAndGuildIsolated(t *testing.T) {
	now := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "ledger.wal"), &now)
	defer store.Close()
	if _, err := engine.ClaimDaily("guild-1", "user-1", "daily-ledger"); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Purchase("guild-1", "user-1", "purchase-ledger", PurchaseConfig{
		ItemID: "ribbon", Name: "Ribbon", Price: 25, DefinitionVersion: 1,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.MoveBank("deposit", "guild-1", "user-1", 20, "deposit-ledger", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Transfer("guild-1", "user-1", "user-2", 10, "transfer-ledger"); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Transfer("guild-1", "user-1", "user-2", 10, "transfer-ledger"); err != nil {
		t.Fatal(err)
	}

	first, cursor, more, err := engine.LedgerPage("guild-1", "user-1", "", 2)
	if err != nil || !more || cursor == "" || len(first) != 2 {
		t.Fatalf("first page=%+v cursor=%q more=%v err=%v", first, cursor, more, err)
	}
	if first[0].Kind != "transfer" || first[0].WalletDelta != -10 || first[0].CounterpartyID != "user-2" ||
		first[1].Kind != "bank" || first[1].WalletDelta != -20 || first[1].BankDelta != 20 {
		t.Fatalf("newest ledger entries=%+v", first)
	}
	second, next, more, err := engine.LedgerPage("guild-1", "user-1", cursor, 2)
	if err != nil || more || next != "" || len(second) != 2 || second[0].Kind != "purchase" ||
		second[0].WalletDelta != -25 || second[1].Kind != "daily" || second[1].WalletDelta != 100 {
		t.Fatalf("second page=%+v cursor=%q more=%v err=%v", second, next, more, err)
	}
	otherGuild, _, otherMore, err := engine.LedgerPage("guild-2", "user-1", "", 10)
	if err != nil || len(otherGuild) != 0 || otherMore {
		t.Fatalf("other guild ledger=%+v more=%v err=%v", otherGuild, otherMore, err)
	}
	otherUser, _, otherMore, err := engine.LedgerPage("guild-1", "user-2", "", 10)
	if err != nil || len(otherUser) != 1 || otherUser[0].WalletDelta != 10 || otherUser[0].CounterpartyID != "user-1" || otherMore {
		t.Fatalf("recipient ledger=%+v more=%v err=%v", otherUser, otherMore, err)
	}
	if _, _, _, err := engine.LedgerPage("guild-1", "user-1", otherUser[0].ID, 10); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("cross-user cursor error=%v", err)
	}
}

func TestAdministrativeWalletAdjustmentIsAtomicAuditedAndIdempotent(t *testing.T) {
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	path := filepath.Join(t.TempDir(), "nekodb.wal")
	store, engine := openTestEngine(t, path, &now)
	defer store.Close()

	first, err := engine.AdjustWallet("guild-1", "user-1", "operator-1", 100, "verified grant", "adjust-1")
	if err != nil || first.Balance != 100 || first.Duplicate || first.ActorID != "operator-1" {
		t.Fatalf("initial adjustment=%+v err=%v", first, err)
	}
	replay, err := engine.AdjustWallet("guild-1", "user-1", "operator-1", 100, "verified grant", "adjust-1")
	if err != nil || !replay.Duplicate || replay.Balance != first.Balance || replay.AdjustedAt != first.AdjustedAt {
		t.Fatalf("adjustment replay=%+v err=%v", replay, err)
	}
	if _, err := engine.AdjustWallet("guild-1", "user-1", "operator-1", 101, "verified grant", "adjust-1"); !errors.Is(err, ErrIdempotency) {
		t.Fatalf("changed payload under same idempotency key error=%v", err)
	}
	debit, err := engine.AdjustWallet("guild-1", "user-1", "operator-1", -30, "duplicate reward reversal", "adjust-2")
	if err != nil || debit.Balance != 70 {
		t.Fatalf("debit adjustment=%+v err=%v", debit, err)
	}
	if _, err := engine.AdjustWallet("guild-1", "user-1", "operator-1", -71, "overdraw test", "adjust-3"); !errors.Is(err, ErrInsufficient) {
		t.Fatalf("overdraw adjustment error=%v", err)
	}
	if _, err := engine.AdjustWallet("guild-1", "user-1", "operator-1", math.MinInt64, "invalid amount", "adjust-4"); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("minimum int64 adjustment error=%v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, engine = openTestEngine(t, path, &now)
	defer store.Close()
	reopenedReplay, err := engine.AdjustWallet("guild-1", "user-1", "operator-1", 100, "verified grant", "adjust-1")
	if err != nil || !reopenedReplay.Duplicate || reopenedReplay.Balance != 100 {
		t.Fatalf("reopened adjustment replay=%+v err=%v", reopenedReplay, err)
	}
	entries, _, more, err := engine.LedgerPage("guild-1", "user-1", "", 10)
	if err != nil || more || len(entries) != 2 || entries[0].Kind != "adjustment" || entries[0].WalletDelta != -30 ||
		entries[0].ActorID != "operator-1" || entries[0].Reason != "duplicate reward reversal" {
		t.Fatalf("adjustment ledger entries=%+v more=%v err=%v", entries, more, err)
	}
	reconciled, err := engine.ReconcileWallet("guild-1", "user-1")
	if err != nil || !reconciled.Consistent || reconciled.WalletBalance != 70 || reconciled.LedgerEntries != 2 {
		t.Fatalf("adjustment reconciliation=%+v err=%v", reconciled, err)
	}
}

func TestConcurrentIdenticalWalletAdjustmentsCommitOnce(t *testing.T) {
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "nekodb.wal"), &now)
	defer store.Close()
	const workers = 12
	var wait sync.WaitGroup
	var failures atomic.Int64
	for range workers {
		wait.Add(1)
		go func() {
			defer wait.Done()
			result, err := engine.AdjustWallet("guild-1", "user-1", "operator-1", 25, "single retry-safe grant", "adjust-concurrent")
			if err != nil || result.Balance != 25 {
				failures.Add(1)
			}
		}()
	}
	wait.Wait()
	if failures.Load() != 0 {
		t.Fatalf("concurrent adjustment failures=%d", failures.Load())
	}
	balance, err := engine.Balance("guild-1", "user-1")
	entries, _, _, historyErr := engine.LedgerPage("guild-1", "user-1", "", 10)
	if err != nil || historyErr != nil || balance != 25 || len(entries) != 1 {
		t.Fatalf("concurrent adjustment balance=%d entries=%d balanceErr=%v historyErr=%v", balance, len(entries), err, historyErr)
	}
}

func TestReconcileWalletVerifiesLedgerBalancesAndPersistence(t *testing.T) {
	now := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	path := filepath.Join(t.TempDir(), "reconcile.wal")
	store, engine := openTestEngine(t, path, &now)
	if _, err := engine.ClaimDaily("guild-1", "user-1", "daily-audit"); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Purchase("guild-1", "user-1", "purchase-audit", PurchaseConfig{
		ItemID: "ribbon", Name: "Ribbon", Price: 25, DefinitionVersion: 1,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.MoveBank("deposit", "guild-1", "user-1", 20, "bank-audit", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Transfer("guild-1", "user-1", "user-2", 5, "transfer-audit"); err != nil {
		t.Fatal(err)
	}
	report, err := engine.ReconcileWallet("guild-1", "user-1")
	if err != nil || !report.Consistent || report.LedgerEntries != 4 || report.WalletBalance != 50 || report.BankBalance != 20 {
		t.Fatalf("reconciliation=%+v err=%v", report, err)
	}
	recipient, err := engine.ReconcileWallet("guild-1", "user-2")
	if err != nil || !recipient.Consistent || recipient.LedgerEntries != 1 || recipient.WalletBalance != 5 {
		t.Fatalf("recipient reconciliation=%+v err=%v", recipient, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	store, engine = openTestEngine(t, path, &now)
	defer store.Close()
	report, err = engine.ReconcileWallet("guild-1", "user-1")
	if err != nil || !report.Consistent || report.LedgerEntries != 4 {
		t.Fatalf("reopened reconciliation=%+v err=%v", report, err)
	}
}

func TestReconcileWalletFailsClosedOnBalanceMismatchAndMissingHistory(t *testing.T) {
	now := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "reconcile-mismatch.wal"), &now)
	defer store.Close()
	if _, err := engine.ClaimDaily("guild-1", "user-1", "daily-audit"); err != nil {
		t.Fatal(err)
	}
	accountKey := engine.key("account:guild-1:user-1")
	if _, err := store.Transact("tamper-account", strings.Repeat("b", 64), func(tx storage.ReadTx) ([]storage.Mutation, error) {
		var value account
		encoded, ok := tx.Get(accountKey)
		if !ok || json.Unmarshal(encoded, &value) != nil {
			return nil, storage.ErrCorrupt
		}
		value.Balance++
		replacement, marshalErr := json.Marshal(value)
		if marshalErr != nil {
			return nil, marshalErr
		}
		return []storage.Mutation{{Key: accountKey, Value: replacement}}, nil
	}); err != nil {
		t.Fatal(err)
	}
	report, err := engine.ReconcileWallet("guild-1", "user-1")
	if !errors.Is(err, ErrLedgerMismatch) || report.Consistent {
		t.Fatalf("mismatch report=%+v err=%v", report, err)
	}

	legacyStore, legacy := openTestEngine(t, filepath.Join(t.TempDir(), "legacy-account.wal"), &now)
	defer legacyStore.Close()
	legacyKey := legacy.key("account:guild-legacy:user-legacy")
	if _, err := legacyStore.Transact("legacy-account", strings.Repeat("c", 64), func(storage.ReadTx) ([]storage.Mutation, error) {
		encoded, marshalErr := json.Marshal(account{Balance: 50})
		return []storage.Mutation{{Key: legacyKey, Value: encoded}}, marshalErr
	}); err != nil {
		t.Fatal(err)
	}
	legacyReport, err := legacy.ReconcileWallet("guild-legacy", "user-legacy")
	if !errors.Is(err, ErrLedgerBaselineUnknown) || legacyReport.Consistent {
		t.Fatalf("legacy report=%+v err=%v", legacyReport, err)
	}

	seededStore, seeded := openTestEngine(t, filepath.Join(t.TempDir(), "seeded-account.wal"), &now)
	defer seededStore.Close()
	seededKey := seeded.key("account:guild-seeded:user-seeded")
	if _, err := seededStore.Transact("seed-account", strings.Repeat("e", 64), func(storage.ReadTx) ([]storage.Mutation, error) {
		encoded, marshalErr := json.Marshal(account{Balance: 50})
		return []storage.Mutation{{Key: seededKey, Value: encoded}}, marshalErr
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := seeded.ClaimDaily("guild-seeded", "user-seeded", "daily-seeded"); err != nil {
		t.Fatal(err)
	}
	seededReport, err := seeded.ReconcileWallet("guild-seeded", "user-seeded")
	if !errors.Is(err, ErrLedgerBaselineUnknown) || seededReport.Consistent {
		t.Fatalf("seeded report=%+v err=%v", seededReport, err)
	}
}

func TestReconcileWalletRejectsLedgerSequenceGap(t *testing.T) {
	now := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "reconcile-gap.wal"), &now)
	defer store.Close()
	if _, err := engine.ClaimDaily("guild-1", "user-1", "daily-gap"); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Purchase("guild-1", "user-1", "purchase-gap", PurchaseConfig{
		ItemID: "ribbon", Name: "Ribbon", Price: 1, DefinitionVersion: 1,
	}); err != nil {
		t.Fatal(err)
	}
	prefix := engine.key("ledger:guild-1:user-1:")
	entries, _, more, err := store.Scan(prefix, "", 10)
	if err != nil || more || len(entries) != 2 {
		t.Fatalf("ledger rows=%d more=%v err=%v", len(entries), more, err)
	}
	if _, err := store.Transact("remove-ledger-row", strings.Repeat("d", 64), func(storage.ReadTx) ([]storage.Mutation, error) {
		return []storage.Mutation{{Key: entries[0].Key, Delete: true}}, nil
	}); err != nil {
		t.Fatal(err)
	}
	report, err := engine.ReconcileWallet("guild-1", "user-1")
	if !errors.Is(err, storage.ErrCorrupt) || report.Consistent {
		t.Fatalf("gap report=%+v err=%v", report, err)
	}
}

func TestBankMovementsAreAtomicIdempotentAndGuildScoped(t *testing.T) {
	now := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	path := filepath.Join(t.TempDir(), "bank.wal")
	store, engine := openTestEngine(t, path, &now)
	defer store.Close()
	if _, err := engine.ClaimDaily("guild-1", "user-1", "seed-wallet"); err != nil {
		t.Fatal(err)
	}
	first, err := engine.MoveBank("deposit", "guild-1", "user-1", 40, "deposit-1", 1)
	if err != nil || first.WalletBalance != 60 || first.BankBalance != 40 || first.Duplicate {
		t.Fatalf("deposit result=%+v err=%v", first, err)
	}
	if _, err := engine.MoveBank("deposit", "guild-1", "user-1", 61, "deposit-too-much", 1); !errors.Is(err, ErrInsufficient) {
		t.Fatalf("overdraft deposit error=%v", err)
	}
	withdraw, err := engine.MoveBank("withdraw", "guild-1", "user-1", 10, "withdraw-1", 1)
	if err != nil || withdraw.WalletBalance != 70 || withdraw.BankBalance != 30 {
		t.Fatalf("withdraw result=%+v err=%v", withdraw, err)
	}
	replay, err := engine.MoveBank("deposit", "guild-1", "user-1", 40, "deposit-1", 1)
	if err != nil || !replay.Duplicate || replay.WalletBalance != first.WalletBalance || replay.BankBalance != first.BankBalance {
		t.Fatalf("deposit replay=%+v err=%v", replay, err)
	}
	if _, err := engine.MoveBank("deposit", "guild-1", "user-1", 39, "deposit-1", 1); !errors.Is(err, ErrIdempotency) {
		t.Fatalf("changed idempotent payload error=%v", err)
	}
	profile, err := engine.GetProfile("guild-1", "user-1")
	if err != nil || profile.Balance != 70 || profile.BankBalance != 30 {
		t.Fatalf("profile=%+v err=%v", profile, err)
	}
	otherGuild, err := engine.GetProfile("guild-2", "user-1")
	if err != nil || otherGuild.Balance != 0 || otherGuild.BankBalance != 0 {
		t.Fatalf("cross-guild bank state=%+v err=%v", otherGuild, err)
	}
}

func TestConcurrentBankReplayAppliesOnce(t *testing.T) {
	now := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "bank-concurrent.wal"), &now)
	defer store.Close()
	if _, err := engine.ClaimDaily("guild", "user", "seed-wallet"); err != nil {
		t.Fatal(err)
	}
	const workers = 16
	var wg sync.WaitGroup
	var mu sync.Mutex
	duplicates, failures := 0, 0
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			result, err := engine.MoveBank("deposit", "guild", "user", 25, "same-deposit", 1)
			mu.Lock()
			defer mu.Unlock()
			if err != nil || result.BankBalance != 25 {
				failures++
				return
			}
			if result.Duplicate {
				duplicates++
			}
		}()
	}
	wg.Wait()
	profile, err := engine.GetProfile("guild", "user")
	if failures != 0 || duplicates != workers-1 || err != nil || profile.Balance != 75 || profile.BankBalance != 25 {
		t.Fatalf("failures=%d duplicates=%d profile=%+v err=%v", failures, duplicates, profile, err)
	}
}

func TestDailyStreakResetAndConcurrentCooldown(t *testing.T) {
	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "nekodb.wal"), &now)
	defer store.Close()
	first, err := engine.ClaimDaily("guild", "user", "one")
	if err != nil || first.Streak != 1 {
		t.Fatalf("first claim=%+v err=%v", first, err)
	}
	now = now.Add(24 * time.Hour)
	second, err := engine.ClaimDaily("guild", "user", "two")
	if err != nil || second.Streak != 2 {
		t.Fatalf("second claim=%+v err=%v", second, err)
	}
	now = now.Add(49 * time.Hour)
	third, err := engine.ClaimDaily("guild", "user", "three")
	if err != nil || third.Streak != 1 {
		t.Fatalf("reset claim=%+v err=%v", third, err)
	}

	now = now.Add(24 * time.Hour)
	const workers = 24
	var wg sync.WaitGroup
	var mu sync.Mutex
	var success int
	var unexpected []error
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, err := engine.ClaimDaily("guild", "user", "parallel-"+string(rune('a'+i)))
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				success++
			} else if !errors.Is(err, ErrCooldown) {
				unexpected = append(unexpected, err)
			}
		}(i)
	}
	wg.Wait()
	if success != 1 || len(unexpected) != 0 {
		t.Fatalf("parallel successes=%d unexpected=%v", success, unexpected)
	}
}

func TestDailyClaimProtectsBalanceOverflow(t *testing.T) {
	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "nekodb.wal"), &now)
	defer store.Close()
	seed, _ := json.Marshal(account{Balance: math.MaxInt64})
	if _, err := store.Commit("seed-overflow", []storage.Mutation{{Key: "economy:v1:account:g:u", Value: seed}}); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.ClaimDaily("g", "u", "claim"); !errors.Is(err, ErrOverflow) {
		t.Fatalf("overflow error=%v", err)
	}
	balance, err := engine.Balance("g", "u")
	if err != nil || balance != math.MaxInt64 {
		t.Fatalf("overflow changed balance=%d err=%v", balance, err)
	}
}

func TestConcurrentEngineInstancesCannotLoseDailyClaims(t *testing.T) {
	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	store, firstEngine := openTestEngine(t, filepath.Join(t.TempDir(), "nekodb.wal"), &now)
	defer store.Close()
	secondEngine, err := New(store, DailyConfig{Reward: 100, Cooldown: 24 * time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	secondEngine.now = func() time.Time { return now }
	const workers = 16
	var wg sync.WaitGroup
	var mu sync.Mutex
	successes := 0
	var unexpected []error
	for i := 0; i < workers; i++ {
		engine := firstEngine
		if i%2 == 1 {
			engine = secondEngine
		}
		wg.Add(1)
		go func(i int, engine *Engine) {
			defer wg.Done()
			_, err := engine.ClaimDaily("guild", "user", "request-"+string(rune('a'+i)))
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				successes++
			} else if !errors.Is(err, ErrCooldown) {
				unexpected = append(unexpected, err)
			}
		}(i, engine)
	}
	wg.Wait()
	balance, balanceErr := firstEngine.Balance("guild", "user")
	if successes != 1 || len(unexpected) != 0 || balanceErr != nil || balance != 100 {
		t.Fatalf("successes=%d unexpected=%v balance=%d balanceErr=%v", successes, unexpected, balance, balanceErr)
	}
}

func TestTransferIsAtomicGuildScopedAndIdempotent(t *testing.T) {
	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "nekodb.wal"), &now)
	defer store.Close()
	sender, _ := json.Marshal(account{Balance: 250})
	recipient, _ := json.Marshal(account{Balance: 30})
	if _, err := store.Commit("seed-transfer-wallets", []storage.Mutation{
		{Key: "economy:v1:account:guild-1:sender", Value: sender},
		{Key: "economy:v1:account:guild-1:recipient", Value: recipient},
	}); err != nil {
		t.Fatal(err)
	}
	first, err := engine.Transfer("guild-1", "sender", "recipient", 120, "transfer-request")
	if err != nil || first.SenderBalance != 130 || first.RecipientBalance != 150 || first.Duplicate {
		t.Fatalf("transfer=%+v err=%v", first, err)
	}
	replay, err := engine.Transfer("guild-1", "sender", "recipient", 120, "transfer-request")
	expectedReplay := first
	expectedReplay.Duplicate = true
	if err != nil || !replay.Duplicate || replay != expectedReplay {
		t.Fatalf("replay=%+v err=%v", replay, err)
	}
	if _, err := engine.Transfer("guild-1", "sender", "other", 120, "transfer-request"); !errors.Is(err, ErrIdempotency) {
		t.Fatalf("changed idempotent request error=%v", err)
	}
	if _, err := engine.Transfer("guild-1", "sender", "recipient", 131, "insufficient"); !errors.Is(err, ErrInsufficient) {
		t.Fatalf("insufficient funds error=%v", err)
	}
	if _, err := engine.Transfer("guild-1", "sender", "sender", 1, "self"); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("self-transfer error=%v", err)
	}
	if _, err := engine.Transfer("guild-1", "sender", "recipient", 0, "zero"); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("zero transfer error=%v", err)
	}
	otherGuildBalance, err := engine.Balance("guild-2", "recipient")
	if err != nil || otherGuildBalance != 0 {
		t.Fatalf("other guild recipient balance=%d err=%v", otherGuildBalance, err)
	}
	history, _, more, err := store.Scan("economy:v1:transfer-history:", "", 10)
	if err != nil || len(history) != 1 || more {
		t.Fatalf("transfer history count=%d more=%v err=%v", len(history), more, err)
	}
}

func TestCooldownRewardsAreScopedAtomicAndIdempotentAcrossRestart(t *testing.T) {
	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	path := filepath.Join(t.TempDir(), "rewards.wal")
	store, engine := openTestEngine(t, path, &now)
	weeklyConfig := RewardConfig{Amount: 500, Cooldown: 7 * 24 * time.Hour, DefinitionVersion: 3}
	weekly, err := engine.ClaimReward("weekly", "guild-1", "user-1", "weekly-1", weeklyConfig)
	if err != nil || weekly.Balance != 500 || weekly.Amount != 500 || weekly.Duplicate || weekly.DefinitionVersion != 3 {
		t.Fatalf("weekly reward=%+v err=%v", weekly, err)
	}
	if _, err := engine.ClaimReward("weekly", "guild-1", "user-1", "weekly-2", weeklyConfig); !errors.Is(err, ErrCooldown) {
		t.Fatalf("weekly cooldown error=%v", err)
	}
	work, err := engine.ClaimReward("work", "guild-1", "user-1", "work-1", RewardConfig{Amount: 25, Cooldown: time.Hour, DefinitionVersion: 1})
	if err != nil || work.Balance != 525 || work.Duplicate {
		t.Fatalf("independent work reward=%+v err=%v", work, err)
	}
	otherGuild, err := engine.ClaimReward("weekly", "guild-2", "user-1", "weekly-1", weeklyConfig)
	if err != nil || otherGuild.Balance != 500 {
		t.Fatalf("guild-isolated weekly reward=%+v err=%v", otherGuild, err)
	}
	changedConfig := weeklyConfig
	changedConfig.Amount, changedConfig.DefinitionVersion = 900, 4
	replay, err := engine.ClaimReward("weekly", "guild-1", "user-1", "weekly-1", changedConfig)
	if err != nil || !replay.Duplicate || replay.Amount != 500 || replay.Balance != 500 || replay.DefinitionVersion != 3 {
		t.Fatalf("weekly replay changed committed result=%+v err=%v", replay, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, engine = openTestEngine(t, path, &now)
	defer store.Close()
	replay, err = engine.ClaimReward("weekly", "guild-1", "user-1", "weekly-1", changedConfig)
	if err != nil || !replay.Duplicate || replay.Amount != 500 || replay.DefinitionVersion != 3 {
		t.Fatalf("post-restart weekly replay=%+v err=%v", replay, err)
	}
	if balance, err := engine.Balance("guild-1", "user-1"); err != nil || balance != 525 {
		t.Fatalf("post-restart balance=%d err=%v", balance, err)
	}
}

func TestCooldownRewardConcurrentClaimsCreditOnce(t *testing.T) {
	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "parallel-rewards.wal"), &now)
	defer store.Close()
	const workers = 24
	var wg sync.WaitGroup
	var mu sync.Mutex
	successes, cooldowns := 0, 0
	var unexpected []error
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, err := engine.ClaimReward("work", "guild", "user", fmt.Sprintf("work-%d", i),
				RewardConfig{Amount: 25, Cooldown: time.Hour})
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				successes++
			case errors.Is(err, ErrCooldown):
				cooldowns++
			default:
				unexpected = append(unexpected, err)
			}
		}(i)
	}
	wg.Wait()
	if successes != 1 || cooldowns != workers-1 || len(unexpected) != 0 {
		t.Fatalf("successes=%d cooldowns=%d unexpected=%v", successes, cooldowns, unexpected)
	}
	if balance, err := engine.Balance("guild", "user"); err != nil || balance != 25 {
		t.Fatalf("concurrent reward balance=%d err=%v", balance, err)
	}
}

func TestProfileReadsWalletAndDailyStreakFromOneGuildScopedView(t *testing.T) {
	now := time.Date(2026, 11, 28, 0, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "profile.wal"), &now)
	defer store.Close()
	profile, err := engine.GetProfile("guild-1", "user-1")
	if err != nil || profile.GuildID != "guild-1" || profile.UserID != "user-1" || profile.Balance != 0 ||
		profile.DailyStreak != 0 || !profile.LastDailyClaim.IsZero() {
		t.Fatalf("empty profile=%+v err=%v", profile, err)
	}
	claim, err := engine.ClaimDaily("guild-1", "user-1", "daily-profile-1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := engine.ClaimReward("work", "guild-1", "user-1", "work-profile-1", RewardConfig{Amount: 25, Cooldown: time.Hour}); err != nil {
		t.Fatal(err)
	}
	profile, err = engine.GetProfile("guild-1", "user-1")
	if err != nil || profile.Balance != 125 || profile.DailyStreak != 1 || !profile.LastDailyClaim.Equal(claim.ClaimedAt) {
		t.Fatalf("claimed profile=%+v err=%v", profile, err)
	}
	otherGuild, err := engine.GetProfile("guild-2", "user-1")
	if err != nil || otherGuild.Balance != 0 || otherGuild.DailyStreak != 0 || !otherGuild.LastDailyClaim.IsZero() {
		t.Fatalf("other guild profile=%+v err=%v", otherGuild, err)
	}
}

func TestPurchaseIsAtomicGuildScopedAndIdempotentAcrossRestart(t *testing.T) {
	now := time.Date(2026, 11, 28, 1, 0, 0, 0, time.UTC)
	path := filepath.Join(t.TempDir(), "purchase.wal")
	store, engine := openTestEngine(t, path, &now)
	if _, err := engine.ClaimDaily("guild-1", "user-1", "purchase-seed"); err != nil {
		t.Fatal(err)
	}
	config := PurchaseConfig{ItemID: "tea-cup", Name: "Wonderland Tea Cup", Price: 30, DefinitionVersion: 1}
	first, err := engine.Purchase("guild-1", "user-1", "buy-1", config)
	if err != nil || first.Balance != 70 || first.Quantity != 1 || first.Price != 30 || first.Duplicate {
		t.Fatalf("purchase=%+v err=%v", first, err)
	}
	changedCatalog := config
	changedCatalog.Name, changedCatalog.Price, changedCatalog.DefinitionVersion = "Tea Cup", 1, 2
	replay, err := engine.Purchase("guild-1", "user-1", "buy-1", changedCatalog)
	if err != nil || !replay.Duplicate || replay.Balance != 70 || replay.Quantity != 1 || replay.Price != 30 ||
		replay.Name != "Wonderland Tea Cup" || replay.DefinitionVersion != 1 {
		t.Fatalf("purchase replay after catalog update=%+v err=%v", replay, err)
	}
	if _, err := engine.Purchase("guild-1", "user-1", "buy-1", PurchaseConfig{ItemID: "pocket-watch", Name: "Pocket Watch", Price: 10, DefinitionVersion: 1}); !errors.Is(err, ErrIdempotency) {
		t.Fatalf("item changed under one idempotency key: %v", err)
	}
	if _, err := engine.Purchase("guild-1", "user-1", "buy-too-much", PurchaseConfig{ItemID: "crown", Name: "Golden Crown", Price: 100, DefinitionVersion: 1}); !errors.Is(err, ErrInsufficient) {
		t.Fatalf("overspend accepted: %v", err)
	}
	inventory, err := engine.Inventory("guild-1", "user-1")
	if err != nil || len(inventory) != 1 || inventory[0] != (InventoryEntry{ItemID: "tea-cup", Quantity: 1}) {
		t.Fatalf("inventory=%+v err=%v", inventory, err)
	}
	otherGuild, err := engine.Inventory("guild-2", "user-1")
	if err != nil || len(otherGuild) != 0 {
		t.Fatalf("other guild inventory=%+v err=%v", otherGuild, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopenedStore, reopened := openTestEngine(t, path, &now)
	defer reopenedStore.Close()
	restored, err := reopened.Purchase("guild-1", "user-1", "buy-1", changedCatalog)
	if err != nil || !restored.Duplicate || restored.Balance != 70 || restored.Price != 30 {
		t.Fatalf("purchase replay after restart=%+v err=%v", restored, err)
	}
	inventory, err = reopened.Inventory("guild-1", "user-1")
	if err != nil || len(inventory) != 1 || inventory[0].Quantity != 1 {
		t.Fatalf("reopened inventory=%+v err=%v", inventory, err)
	}
}

func TestConcurrentPurchaseWithSameKeyDebitsOnce(t *testing.T) {
	now := time.Date(2026, 11, 28, 2, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "purchase-concurrent.wal"), &now)
	defer store.Close()
	if _, err := engine.ClaimDaily("guild", "user", "purchase-seed"); err != nil {
		t.Fatal(err)
	}
	const workers = 24
	var wg sync.WaitGroup
	var mu sync.Mutex
	duplicates := 0
	var failures []error
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			result, err := engine.Purchase("guild", "user", "purchase-shared", PurchaseConfig{
				ItemID: "storybook", Name: "Story Book", Price: 40, DefinitionVersion: 1})
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				failures = append(failures, err)
			} else if result.Duplicate {
				duplicates++
			}
		}()
	}
	wg.Wait()
	profile, err := engine.GetProfile("guild", "user")
	inventory, inventoryErr := engine.Inventory("guild", "user")
	if len(failures) != 0 || duplicates != workers-1 || err != nil || inventoryErr != nil || profile.Balance != 60 ||
		len(inventory) != 1 || inventory[0].Quantity != 1 {
		t.Fatalf("duplicates=%d failures=%v profile=%+v inventory=%+v errors=%v/%v", duplicates, failures, profile, inventory, err, inventoryErr)
	}
}

func TestLimitedStockIsAtomicGuildScopedAndRefundable(t *testing.T) {
	now := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "limited-stock.wal"), &now)
	defer store.Close()
	for _, user := range []string{"alice", "bob", "carol"} {
		if _, err := engine.ClaimDaily("guild-1", user, "seed"); err != nil {
			t.Fatal(err)
		}
	}
	product := PurchaseConfig{ItemID: "moon-bow", Name: "Moon Bow", Price: 10, StockLimit: 2, DefinitionVersion: 1}
	first, err := engine.Purchase("guild-1", "alice", "buy-alice", product)
	if err != nil || first.RemainingStock != 1 || first.StockLimit != 2 {
		t.Fatalf("first limited purchase=%+v err=%v", first, err)
	}
	second, err := engine.Purchase("guild-1", "bob", "buy-bob", product)
	if err != nil || second.RemainingStock != 0 {
		t.Fatalf("last limited purchase=%+v err=%v", second, err)
	}
	if _, err := engine.Purchase("guild-1", "carol", "buy-carol", product); !errors.Is(err, ErrSoldOut) {
		t.Fatalf("sold out purchase error=%v", err)
	}
	availability, err := engine.CatalogAvailability("guild-1", []PurchaseConfig{product})
	if err != nil || len(availability) != 1 || !availability[0].Limited || availability[0].Remaining != 0 {
		t.Fatalf("sold out availability=%+v err=%v", availability, err)
	}
	otherGuild, err := engine.CatalogAvailability("guild-2", []PurchaseConfig{product})
	if err != nil || len(otherGuild) != 1 || otherGuild[0].Remaining != 2 {
		t.Fatalf("other guild availability=%+v err=%v", otherGuild, err)
	}
	if _, err := engine.Refund("guild-1", "alice", first.Reference, "refund-alice"); err != nil {
		t.Fatal(err)
	}
	availability, err = engine.CatalogAvailability("guild-1", []PurchaseConfig{product})
	if err != nil || availability[0].Remaining != 1 {
		t.Fatalf("availability after refund=%+v err=%v", availability, err)
	}
	restocked, err := engine.Purchase("guild-1", "carol", "buy-carol-again", product)
	if err != nil || restocked.RemainingStock != 0 {
		t.Fatalf("purchase after refund=%+v err=%v", restocked, err)
	}
}

func TestConcurrentLimitedStockPurchasesHaveOneWinner(t *testing.T) {
	now := time.Date(2026, 11, 29, 13, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "limited-stock-concurrent.wal"), &now)
	defer store.Close()
	for _, user := range []string{"alice", "bob"} {
		if _, err := engine.ClaimDaily("guild", user, "seed"); err != nil {
			t.Fatal(err)
		}
	}
	product := PurchaseConfig{ItemID: "limited-dress", Name: "Limited Dress", Price: 10, StockLimit: 1, DefinitionVersion: 1}
	start := make(chan struct{})
	results := make(chan error, 2)
	for _, user := range []string{"alice", "bob"} {
		go func(user string) {
			<-start
			_, err := engine.Purchase("guild", user, "buy-"+user, product)
			results <- err
		}(user)
	}
	close(start)
	var successes, soldOut int
	for range 2 {
		err := <-results
		switch {
		case err == nil:
			successes++
		case errors.Is(err, ErrSoldOut):
			soldOut++
		default:
			t.Fatalf("concurrent purchase error=%v", err)
		}
	}
	if successes != 1 || soldOut != 1 {
		t.Fatalf("successful purchases=%d sold-out=%d", successes, soldOut)
	}
}

func TestRefundIsAtomicGuildScopedAndIdempotentAcrossRestart(t *testing.T) {
	now := time.Date(2026, 11, 29, 9, 0, 0, 0, time.UTC)
	path := filepath.Join(t.TempDir(), "refund.wal")
	store, engine := openTestEngine(t, path, &now)
	if _, err := engine.ClaimDaily("guild-1", "user-1", "refund-seed"); err != nil {
		t.Fatal(err)
	}
	purchase, err := engine.Purchase("guild-1", "user-1", "purchase-reference-1", PurchaseConfig{
		ItemID: "tea-cup", Name: "Tea Cup", Price: 35, DefinitionVersion: 1})
	if err != nil || purchase.Reference != "purchase-reference-1" || purchase.Balance != 65 || purchase.Quantity != 1 {
		t.Fatalf("purchase=%+v err=%v", purchase, err)
	}
	first, err := engine.Refund("guild-1", "user-1", purchase.Reference, "refund-request-1")
	if err != nil || first.Duplicate || first.Amount != 35 || first.Balance != 100 || first.Quantity != 0 || first.ItemID != "tea-cup" {
		t.Fatalf("first refund=%+v err=%v", first, err)
	}
	replay, err := engine.Refund("guild-1", "user-1", purchase.Reference, "refund-request-1")
	if err != nil || !replay.Duplicate || replay != firstWithDuplicate(first) {
		t.Fatalf("refund replay=%+v err=%v", replay, err)
	}
	if _, err := engine.Refund("guild-1", "user-1", purchase.Reference, "refund-request-2"); !errors.Is(err, ErrAlreadyRefunded) {
		t.Fatalf("second refund error=%v", err)
	}
	if _, err := engine.Refund("guild-2", "user-1", purchase.Reference, "refund-other-guild"); !errors.Is(err, ErrPurchaseNotFound) {
		t.Fatalf("cross-guild refund error=%v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopenedStore, reopened := openTestEngine(t, path, &now)
	defer reopenedStore.Close()
	profile, err := reopened.GetProfile("guild-1", "user-1")
	if err != nil || profile.Balance != 100 {
		t.Fatalf("restored profile=%+v err=%v", profile, err)
	}
	inventory, err := reopened.Inventory("guild-1", "user-1")
	if err != nil || len(inventory) != 0 {
		t.Fatalf("restored inventory=%+v err=%v", inventory, err)
	}
	postRestartReplay, err := reopened.Refund("guild-1", "user-1", purchase.Reference, "refund-request-1")
	if err != nil || !postRestartReplay.Duplicate || postRestartReplay.Balance != 100 || postRestartReplay.Quantity != 0 {
		t.Fatalf("post-restart replay=%+v err=%v", postRestartReplay, err)
	}
}

func TestRotatingCatalogStockResetsByGenerationAndOldRefundCannotInflateCurrentStock(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	path := filepath.Join(t.TempDir(), "rotation-stock.wal")
	store, engine := openTestEngine(t, path, &now)
	if _, err := engine.ClaimDaily("guild-1", "user-1", "rotation-seed"); err != nil {
		t.Fatal(err)
	}
	config := PurchaseConfig{ItemID: "limited-bow", Name: "Limited Bow", Price: 20, StockLimit: 1,
		DefinitionVersion: 1, StockScope: "rotation-v1-p100"}
	first, err := engine.Purchase("guild-1", "user-1", "period-one", config)
	if err != nil || first.RemainingStock != 0 || first.StockScope != config.StockScope {
		t.Fatalf("first rotation purchase=%+v err=%v", first, err)
	}
	periodTwo := config
	periodTwo.StockScope = "rotation-v1-p101"
	availability, err := engine.CatalogAvailability("guild-1", []PurchaseConfig{periodTwo})
	if err != nil || len(availability) != 1 || availability[0].Remaining != 1 {
		t.Fatalf("new-period stock=%+v err=%v", availability, err)
	}
	second, err := engine.Purchase("guild-1", "user-1", "period-two", periodTwo)
	if err != nil || second.RemainingStock != 0 {
		t.Fatalf("second rotation purchase=%+v err=%v", second, err)
	}
	if _, err := engine.Refund("guild-1", "user-1", first.Reference, "refund-period-one"); err != nil {
		t.Fatal(err)
	}
	availability, err = engine.CatalogAvailability("guild-1", []PurchaseConfig{periodTwo})
	if err != nil || availability[0].Remaining != 0 {
		t.Fatalf("expired refund changed current stock: %+v err=%v", availability, err)
	}
	if _, err := engine.Refund("guild-1", "user-1", second.Reference, "refund-period-two"); err != nil {
		t.Fatal(err)
	}
	availability, err = engine.CatalogAvailability("guild-1", []PurchaseConfig{periodTwo})
	if err != nil || availability[0].Remaining != 1 {
		t.Fatalf("current-period refund did not restore stock: %+v err=%v", availability, err)
	}
	otherGuild, err := engine.CatalogAvailability("guild-2", []PurchaseConfig{periodTwo})
	if err != nil || otherGuild[0].Remaining != 1 {
		t.Fatalf("guild stock leaked: %+v err=%v", otherGuild, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopenedStore, reopened := openTestEngine(t, path, &now)
	defer reopenedStore.Close()
	replay, err := reopened.Purchase("guild-1", "user-1", "period-one", periodTwo)
	if err != nil || !replay.Duplicate || replay.StockScope != config.StockScope || replay.Price != first.Price {
		t.Fatalf("rotation purchase replay=%+v err=%v", replay, err)
	}
}

func firstWithDuplicate(result RefundResult) RefundResult {
	result.Duplicate = true
	return result
}

func TestConcurrentRefundsCannotDoubleCredit(t *testing.T) {
	now := time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "refund-concurrent.wal"), &now)
	defer store.Close()
	if _, err := engine.ClaimDaily("guild", "user", "concurrent-refund-seed"); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Purchase("guild", "user", "purchase-ref", PurchaseConfig{ItemID: "cup", Name: "Cup", Price: 40, DefinitionVersion: 1}); err != nil {
		t.Fatal(err)
	}
	const workers = 16
	var wg sync.WaitGroup
	var mu sync.Mutex
	succeeded := 0
	duplicates := 0
	var failures []error
	for i := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := engine.Refund("guild", "user", "purchase-ref", fmt.Sprintf("refund-%d", i))
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				succeeded++
			} else if errors.Is(err, ErrAlreadyRefunded) {
				duplicates++
			} else {
				failures = append(failures, err)
			}
		}()
	}
	wg.Wait()
	profile, err := engine.GetProfile("guild", "user")
	inventory, inventoryErr := engine.Inventory("guild", "user")
	if succeeded != 1 || duplicates != workers-1 || len(failures) != 0 || err != nil || inventoryErr != nil ||
		profile.Balance != 100 || len(inventory) != 0 {
		t.Fatalf("success=%d already-refunded=%d failures=%v profile=%+v inventory=%+v errors=%v/%v",
			succeeded, duplicates, failures, profile, inventory, err, inventoryErr)
	}
}

func TestExperienceAwardIsGuildScopedCooldownSafeAndIdempotentAcrossRestart(t *testing.T) {
	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	path := filepath.Join(t.TempDir(), "experience.wal")
	store, engine := openTestEngine(t, path, &now)
	config := RewardConfig{Amount: 25, Cooldown: time.Minute, DefinitionVersion: 1}
	first, err := engine.AwardExperience("guild-1", "user-1", "message-1", config)
	if err != nil || first.Total != 25 || first.Level != 1 || first.Duplicate {
		t.Fatalf("first XP award=%+v err=%v", first, err)
	}
	replay, err := engine.AwardExperience("guild-1", "user-1", "message-1", config)
	if err != nil || !replay.Duplicate || replay.Total != 25 || replay.AwardedAt != first.AwardedAt {
		t.Fatalf("XP replay=%+v err=%v", replay, err)
	}
	if _, err := engine.AwardExperience("guild-1", "user-1", "message-2", config); !errors.Is(err, ErrCooldown) {
		t.Fatalf("XP cooldown error=%v", err)
	}
	otherGuild, err := engine.AwardExperience("guild-2", "user-1", "message-1", config)
	if err != nil || otherGuild.Total != 25 || otherGuild.Duplicate {
		t.Fatalf("other guild XP=%+v err=%v", otherGuild, err)
	}
	now = now.Add(time.Minute)
	second, err := engine.AwardExperience("guild-1", "user-1", "message-3", RewardConfig{Amount: 75, Cooldown: time.Minute, DefinitionVersion: 2})
	if err != nil || second.Total != 100 || second.Level != 2 {
		t.Fatalf("level-up XP award=%+v err=%v", second, err)
	}
	profile, err := engine.GetProfile("guild-1", "user-1")
	if err != nil || profile.Experience != 100 || profile.Level != 2 || profile.Balance != 0 {
		t.Fatalf("XP profile=%+v err=%v", profile, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, engine = openTestEngine(t, path, &now)
	defer store.Close()
	replay, err = engine.AwardExperience("guild-1", "user-1", "message-1", config)
	if err != nil || !replay.Duplicate || replay.Total != 25 {
		t.Fatalf("XP replay after restart=%+v err=%v", replay, err)
	}
	profile, err = engine.GetProfile("guild-1", "user-1")
	if err != nil || profile.Experience != 100 || profile.Level != 2 {
		t.Fatalf("persisted XP profile=%+v err=%v", profile, err)
	}
}

func TestExperienceLevelUsesStableThresholds(t *testing.T) {
	for _, test := range []struct {
		xp   int64
		want uint64
	}{{0, 1}, {99, 1}, {100, 2}, {399, 2}, {400, 3}, {900, 4}, {math.MaxInt64, 303700050}} {
		if got := ExperienceLevel(test.xp); got != test.want {
			t.Errorf("ExperienceLevel(%d)=%d want %d", test.xp, got, test.want)
		}
	}
}

func TestPrestigeClaimIsAtomicIdempotentAndGuildScoped(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	path := filepath.Join(t.TempDir(), "prestige.wal")
	store, engine := openTestEngine(t, path, &now)
	defer func() {
		_ = store.Close()
	}()
	config := PrestigeConfig{RequiredLevel: 2, DefinitionVersion: 1}
	if _, err := engine.ClaimPrestige("guild", "user", "too-early", config); !errors.Is(err, ErrPrestigeLevel) {
		t.Fatalf("claim below threshold err=%v", err)
	}
	if _, err := engine.AwardExperience("guild", "user", "xp", RewardConfig{Amount: 100, Cooldown: time.Minute, DefinitionVersion: 1}); err != nil {
		t.Fatal(err)
	}
	first, err := engine.ClaimPrestige("guild", "user", "claim", config)
	if err != nil || first.Duplicate || first.PreviousLevel != 2 || first.PreviousExperience != 100 || first.Prestige != 1 {
		t.Fatalf("first claim=%+v err=%v", first, err)
	}
	replay, err := engine.ClaimPrestige("guild", "user", "claim", config)
	if err != nil || !replay.Duplicate || replay.Prestige != 1 || replay.PreviousExperience != 100 {
		t.Fatalf("replay=%+v err=%v", replay, err)
	}
	profile, err := engine.GetProfile("guild", "user")
	if err != nil || profile.Experience != 0 || profile.Level != 1 || profile.Prestige != 1 {
		t.Fatalf("profile after prestige=%+v err=%v", profile, err)
	}
	otherGuild, err := engine.GetProfile("other-guild", "user")
	if err != nil || otherGuild.Prestige != 0 {
		t.Fatalf("other guild profile=%+v err=%v", otherGuild, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, engine = openTestEngine(t, path, &now)
	profile, err = engine.GetProfile("guild", "user")
	if err != nil || profile.Prestige != 1 || profile.Experience != 0 {
		t.Fatalf("reopened profile=%+v err=%v", profile, err)
	}
}

func TestConcurrentPrestigeReplayDoesNotIncrementTwice(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "concurrent-prestige.wal"), &now)
	defer store.Close()
	if _, err := engine.AwardExperience("guild", "user", "xp", RewardConfig{Amount: 100, Cooldown: time.Minute, DefinitionVersion: 1}); err != nil {
		t.Fatal(err)
	}
	const callers = 16
	var wg sync.WaitGroup
	var success atomic.Int64
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			result, err := engine.ClaimPrestige("guild", "user", "same-claim", PrestigeConfig{RequiredLevel: 2, DefinitionVersion: 1})
			if err == nil && result.Prestige == 1 {
				success.Add(1)
			}
		}()
	}
	wg.Wait()
	profile, err := engine.GetProfile("guild", "user")
	if err != nil || profile.Prestige != 1 || profile.Experience != 0 || success.Load() != callers {
		t.Fatalf("profile=%+v successful callers=%d err=%v", profile, success.Load(), err)
	}
}

func TestConcurrentDistinctPrestigeClaimsHaveOneWinner(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "distinct-prestige.wal"), &now)
	defer store.Close()
	if _, err := engine.AwardExperience("guild", "user", "xp", RewardConfig{Amount: 100, Cooldown: time.Minute, DefinitionVersion: 1}); err != nil {
		t.Fatal(err)
	}
	const callers = 8
	var wg sync.WaitGroup
	var winners atomic.Int64
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			_, err := engine.ClaimPrestige("guild", "user", fmt.Sprintf("claim-%d", index),
				PrestigeConfig{RequiredLevel: 2, DefinitionVersion: 1})
			if err == nil {
				winners.Add(1)
			} else if !errors.Is(err, ErrPrestigeLevel) {
				t.Errorf("unexpected concurrent claim error: %v", err)
			}
		}(i)
	}
	wg.Wait()
	profile, err := engine.GetProfile("guild", "user")
	if err != nil || winners.Load() != 1 || profile.Prestige != 1 || profile.Experience != 0 {
		t.Fatalf("profile=%+v winners=%d err=%v", profile, winners.Load(), err)
	}
}

func TestConcurrentExperienceRetryCommitsOnce(t *testing.T) {
	now := time.Date(2026, 11, 28, 13, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "experience-concurrent.wal"), &now)
	defer store.Close()
	const workers = 20
	var wg sync.WaitGroup
	var mu sync.Mutex
	var failures, duplicates int
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			result, err := engine.AwardExperience("guild", "user", "same-message", RewardConfig{
				Amount: 15, Cooldown: time.Minute, DefinitionVersion: 1})
			mu.Lock()
			defer mu.Unlock()
			if err != nil || result.Total != 15 {
				failures++
			} else if result.Duplicate {
				duplicates++
			}
		}()
	}
	wg.Wait()
	profile, err := engine.GetProfile("guild", "user")
	if failures != 0 || duplicates != workers-1 || err != nil || profile.Experience != 15 {
		t.Fatalf("failures=%d duplicates=%d profile=%+v err=%v", failures, duplicates, profile, err)
	}
}

func TestExperienceAwardRejectsOverflow(t *testing.T) {
	now := time.Date(2026, 11, 28, 14, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "experience-overflow.wal"), &now)
	defer store.Close()
	seed, _ := json.Marshal(account{Experience: math.MaxInt64, LastExperienceMS: now.Add(-time.Minute).UnixMilli()})
	if _, err := store.Commit("seed-experience-overflow", []storage.Mutation{{Key: "economy:v1:account:g:u", Value: seed}}); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.AwardExperience("g", "u", "award", RewardConfig{Amount: 1, Cooldown: time.Minute, DefinitionVersion: 1}); !errors.Is(err, ErrOverflow) {
		t.Fatalf("XP overflow error=%v", err)
	}
}

func TestConcurrentTransfersCannotOverdrawWallet(t *testing.T) {
	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "nekodb.wal"), &now)
	defer store.Close()
	sender, _ := json.Marshal(account{Balance: 100})
	if _, err := store.Commit("seed-concurrent-transfer", []storage.Mutation{{Key: "economy:v1:account:guild:sender", Value: sender}}); err != nil {
		t.Fatal(err)
	}
	const workers = 16
	var wg sync.WaitGroup
	var mu sync.Mutex
	successes := 0
	var unexpected []error
	for i := range workers {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, err := engine.Transfer("guild", "sender", "receiver", 10, fmt.Sprintf("parallel-%d", i))
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				successes++
			case errors.Is(err, ErrInsufficient):
			default:
				unexpected = append(unexpected, err)
			}
		}(i)
	}
	wg.Wait()
	senderBalance, senderErr := engine.Balance("guild", "sender")
	receiverBalance, receiverErr := engine.Balance("guild", "receiver")
	if successes != 10 || len(unexpected) != 0 || senderErr != nil || receiverErr != nil ||
		senderBalance != 0 || receiverBalance != 100 {
		t.Fatalf("successes=%d sender=%d/%v receiver=%d/%v unexpected=%v", successes, senderBalance,
			senderErr, receiverBalance, receiverErr, unexpected)
	}
}

func TestTransferOverflowLeavesBothWalletsUnchanged(t *testing.T) {
	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "nekodb.wal"), &now)
	defer store.Close()
	sender, _ := json.Marshal(account{Balance: 10})
	recipient, _ := json.Marshal(account{Balance: math.MaxInt64})
	if _, err := store.Commit("seed-overflow-transfer", []storage.Mutation{
		{Key: "economy:v1:account:guild:sender", Value: sender},
		{Key: "economy:v1:account:guild:recipient", Value: recipient},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Transfer("guild", "sender", "recipient", 1, "overflow"); !errors.Is(err, ErrOverflow) {
		t.Fatalf("overflow transfer error=%v", err)
	}
	if balance, err := engine.Balance("guild", "sender"); err != nil || balance != 10 {
		t.Fatalf("sender balance=%d err=%v", balance, err)
	}
	if balance, err := engine.Balance("guild", "recipient"); err != nil || balance != math.MaxInt64 {
		t.Fatalf("recipient balance=%d err=%v", balance, err)
	}
}

func TestScopedEnginesIsolateGuildEconomyAndReceipts(t *testing.T) {
	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	store, _ := openTestEngine(t, filepath.Join(t.TempDir(), "nekodb.wal"), &now)
	defer store.Close()
	one, err := NewScoped(store, DailyConfig{Reward: 100, Cooldown: 24 * time.Hour}, "nekotori\x00primary")
	if err != nil {
		t.Fatal(err)
	}
	two, err := NewScoped(store, DailyConfig{Reward: 100, Cooldown: 24 * time.Hour}, "nekotori\x00secondary")
	if err != nil {
		t.Fatal(err)
	}
	first, err := one.ClaimDaily("guild", "user", "same-discord-request")
	if err != nil || first.Balance != 100 || first.Duplicate {
		t.Fatalf("first namespace claim=%+v err=%v", first, err)
	}
	second, err := two.ClaimDaily("guild", "user", "same-discord-request")
	if err != nil || second.Balance != 100 || second.Duplicate {
		t.Fatalf("second namespace claim=%+v err=%v", second, err)
	}
	if balance, err := one.Balance("guild", "user"); err != nil || balance != 100 {
		t.Fatalf("first namespace balance=%d err=%v", balance, err)
	}
	if balance, err := two.Balance("guild", "user"); err != nil || balance != 100 {
		t.Fatalf("second namespace balance=%d err=%v", balance, err)
	}
	transfer, err := one.Transfer("guild", "user", "recipient", 30, "transfer-request")
	if err != nil || transfer.SenderBalance != 70 || transfer.RecipientBalance != 30 {
		t.Fatalf("first namespace transfer=%+v err=%v", transfer, err)
	}
	if balance, err := two.Balance("guild", "user"); err != nil || balance != 100 {
		t.Fatalf("second namespace changed after first namespace transfer: balance=%d err=%v", balance, err)
	}
}
