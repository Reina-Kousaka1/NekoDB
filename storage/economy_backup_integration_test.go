package storage_test

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/economy"
	"github.com/Reina-Kousaka1/NekoDB/storage"
)

func TestEconomyStateAndIdempotencyRestoreWithoutSourceStore(t *testing.T) {
	root := t.TempDir()
	key := make([]byte, 32)
	sourcePath := filepath.Join(root, "source-nekodb.wal")
	store, err := storage.Open(sourcePath, key)
	if err != nil {
		t.Fatal(err)
	}
	clock := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	newEngine := func(store *storage.Store) *economy.Engine {
		t.Helper()
		engine, err := economy.NewScopedWithClock(store,
			economy.DailyConfig{Reward: 100, Cooldown: 24 * time.Hour}, "nekotori\x00primary", func() time.Time { return clock })
		if err != nil {
			t.Fatal(err)
		}
		return engine
	}
	engine := newEngine(store)
	const (
		guildA = "guild-100"
		guildB = "guild-200"
		userA  = "user-1"
		userB  = "user-2"
	)
	daily, err := engine.ClaimDaily(guildA, userA, "daily-interaction-1")
	if err != nil || daily.Balance != 100 || daily.Duplicate {
		t.Fatalf("daily claim=%+v err=%v", daily, err)
	}
	transfer, err := engine.Transfer(guildA, userA, userB, 25, "transfer-interaction-1")
	if err != nil || transfer.SenderBalance != 75 || transfer.RecipientBalance != 25 || transfer.Duplicate {
		t.Fatalf("transfer=%+v err=%v", transfer, err)
	}
	purchase, err := engine.Purchase(guildA, userA, "purchase-interaction-1", economy.PurchaseConfig{
		ItemID: "silver-bell", Name: "Silver Bell", Price: 10, DefinitionVersion: 1,
	})
	if err != nil || purchase.Balance != 65 || purchase.Duplicate {
		t.Fatalf("purchase=%+v err=%v", purchase, err)
	}
	otherGuildDaily, err := engine.ClaimDaily(guildB, userA, "daily-interaction-1")
	if err != nil || otherGuildDaily.Balance != 100 {
		t.Fatalf("second-guild claim=%+v err=%v", otherGuildDaily, err)
	}
	wantBalances := map[string]int64{}
	for _, identity := range []struct{ guild, user string }{{guildA, userA}, {guildA, userB}, {guildB, userA}} {
		balance, balanceErr := engine.Balance(identity.guild, identity.user)
		if balanceErr != nil {
			t.Fatal(balanceErr)
		}
		wantBalances[identity.guild+"/"+identity.user] = balance
	}
	wantLedgers := make(map[string][]economy.LedgerEntry, len(wantBalances))
	for _, identity := range []struct{ guild, user string }{{guildA, userA}, {guildA, userB}, {guildB, userA}} {
		entries, cursor, more, pageErr := engine.LedgerPage(identity.guild, identity.user, "", 19)
		if pageErr != nil || cursor != "" || more {
			t.Fatalf("ledger page %s/%s cursor=%q more=%t err=%v", identity.guild, identity.user, cursor, more, pageErr)
		}
		wantLedgers[identity.guild+"/"+identity.user] = entries
		if audit, auditErr := engine.ReconcileWallet(identity.guild, identity.user); auditErr != nil || !audit.Consistent {
			t.Fatalf("pre-backup reconciliation %s/%s report=%+v err=%v", identity.guild, identity.user, audit, auditErr)
		}
	}
	backupDir := filepath.Join(root, "independent-backups")
	if err := os.Mkdir(backupDir, 0o700); err != nil {
		t.Fatal(err)
	}
	backupPath := filepath.Join(backupDir, "economy.nekobak")
	backupInfo, err := store.CreateCompactBackup(backupPath, key)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	// Move the original database file out of its original path before restoring.
	if err := os.Rename(sourcePath, filepath.Join(root, "source-unavailable.wal")); err != nil {
		t.Fatal(err)
	}
	restoreDir := filepath.Join(root, "restored")
	if err := os.Mkdir(restoreDir, 0o700); err != nil {
		t.Fatal(err)
	}
	restoredPath := filepath.Join(restoreDir, "nekodb.wal")
	restoredInfo, err := storage.RestoreBackup(backupPath, restoredPath, key)
	if err != nil || restoredInfo != backupInfo {
		t.Fatalf("restored info=%+v expected=%+v err=%v", restoredInfo, backupInfo, err)
	}
	restoredStore, err := storage.Open(restoredPath, key)
	if err != nil {
		t.Fatal(err)
	}
	restoredEngine := newEngine(restoredStore)
	assertEconomicState := func(stage string, target *economy.Engine) {
		t.Helper()
		for _, identity := range []struct{ guild, user string }{{guildA, userA}, {guildA, userB}, {guildB, userA}} {
			key := identity.guild + "/" + identity.user
			balance, balanceErr := target.Balance(identity.guild, identity.user)
			if balanceErr != nil || balance != wantBalances[key] {
				t.Fatalf("%s balance %s=%d want=%d err=%v", stage, key, balance, wantBalances[key], balanceErr)
			}
			entries, cursor, more, pageErr := target.LedgerPage(identity.guild, identity.user, "", 19)
			if pageErr != nil || cursor != "" || more || !reflect.DeepEqual(entries, wantLedgers[key]) {
				t.Fatalf("%s ledger %s entries=%+v want=%+v cursor=%q more=%t err=%v", stage, key, entries, wantLedgers[key], cursor, more, pageErr)
			}
			audit, auditErr := target.ReconcileWallet(identity.guild, identity.user)
			if auditErr != nil || !audit.Consistent {
				t.Fatalf("%s reconciliation %s report=%+v err=%v", stage, key, audit, auditErr)
			}
		}
	}
	assertEconomicState("restored", restoredEngine)

	duplicateDaily, err := restoredEngine.ClaimDaily(guildA, userA, "daily-interaction-1")
	if err != nil || !duplicateDaily.Duplicate || duplicateDaily.Balance != daily.Balance {
		t.Fatalf("restored daily replay=%+v err=%v", duplicateDaily, err)
	}
	duplicateTransfer, err := restoredEngine.Transfer(guildA, userA, userB, 25, "transfer-interaction-1")
	if err != nil || !duplicateTransfer.Duplicate || duplicateTransfer.SenderBalance != transfer.SenderBalance ||
		duplicateTransfer.RecipientBalance != transfer.RecipientBalance {
		t.Fatalf("restored transfer replay=%+v err=%v", duplicateTransfer, err)
	}
	duplicatePurchase, err := restoredEngine.Purchase(guildA, userA, "purchase-interaction-1", economy.PurchaseConfig{
		ItemID: "silver-bell", Name: "Silver Bell", Price: 10, DefinitionVersion: 1,
	})
	if err != nil || !duplicatePurchase.Duplicate || duplicatePurchase.Balance != purchase.Balance {
		t.Fatalf("restored purchase replay=%+v err=%v", duplicatePurchase, err)
	}
	assertEconomicState("after idempotent replays", restoredEngine)
	if err := restoredStore.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen after another process lifetime and verify state and idempotency again.
	reopenedStore, err := storage.Open(restoredPath, key)
	if err != nil {
		t.Fatal(err)
	}
	defer reopenedStore.Close()
	reopenedEngine := newEngine(reopenedStore)
	assertEconomicState("after restart", reopenedEngine)
	duplicateAfterRestart, err := reopenedEngine.ClaimDaily(guildA, userA, "daily-interaction-1")
	if err != nil || !duplicateAfterRestart.Duplicate || duplicateAfterRestart.Balance != daily.Balance {
		t.Fatalf("post-restart daily replay=%+v err=%v", duplicateAfterRestart, err)
	}
}
