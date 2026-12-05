package storage

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/Reina-Kousaka1/NekoDB/internal/securefile"
)

func TestCompactionMetricsTrackOutcomeAndResetOnReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "metrics.wal")
	key := testKey()
	store, err := Open(path, key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit("metrics-seed", []Mutation{{Key: "account", Value: []byte("42")}}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Compact([]byte("wrong-key")); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("invalid-key compaction error=%v", err)
	}
	failed, err := store.Stats()
	if err != nil || failed.CompactionAttempts != 1 || failed.CompactionFailures != 1 || !failed.LastCompactionAt.IsZero() {
		t.Fatalf("failed compaction metrics=%+v err=%v", failed, err)
	}
	if _, err := store.Compact(key); err != nil {
		t.Fatal("compact store:", err)
	}
	completed, err := store.Stats()
	if err != nil || completed.CompactionAttempts != 2 || completed.CompactionFailures != 1 ||
		completed.CompactionDurationNanosTotal == 0 || completed.LastCompactionAt.IsZero() {
		t.Fatalf("completed compaction metrics=%+v err=%v", completed, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = Open(path, key)
	if err != nil {
		t.Fatal("reopen store:", err)
	}
	defer store.Close()
	reopened, err := store.Stats()
	if err != nil || reopened.CompactionAttempts != 0 || reopened.CompactionFailures != 0 ||
		reopened.CompactionDurationNanosTotal != 0 || !reopened.LastCompactionAt.IsZero() {
		t.Fatalf("compaction metrics persisted across process boundary: %+v err=%v", reopened, err)
	}
}

func TestTransactionCommitMetricsTrackOutcomeAndResetOnReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "transaction-metrics.wal")
	key := testKey()
	store, err := Open(path, key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit("metrics-success", []Mutation{{Key: "account", Value: []byte("42")}}); err != nil {
		t.Fatal("successful commit:", err)
	}
	store.appendFrameForTest = func([]byte) error { return errors.New("injected append failure") }
	if _, err := store.Commit("metrics-failure", []Mutation{{Key: "account", Value: []byte("43")}}); !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("failed append result=%v", err)
	}
	stats, err := store.Stats()
	if err != nil || stats.TransactionCommitAttempts != 2 || stats.TransactionCommitFailures != 1 ||
		stats.TransactionCommitDurationNanosTotal == 0 || stats.LastTransactionCommitAt.IsZero() {
		t.Fatalf("transaction commit metrics=%+v err=%v", stats, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = Open(path, key)
	if err != nil {
		t.Fatal("reopen store:", err)
	}
	defer store.Close()
	reopened, err := store.Stats()
	if err != nil || reopened.TransactionCommitAttempts != 0 || reopened.TransactionCommitFailures != 0 ||
		reopened.TransactionCommitDurationNanosTotal != 0 || !reopened.LastTransactionCommitAt.IsZero() {
		t.Fatalf("transaction commit metrics persisted across process boundary: %+v err=%v", reopened, err)
	}
}

func TestActiveCompactPreservesValuesAndReceiptsAcrossReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "active.wal")
	key := testKey()
	store, err := Open(path, key)
	if err != nil {
		t.Fatal(err)
	}
	first, err := store.Commit("compact-first", []Mutation{{Key: "account/1", Value: []byte("100")}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit("compact-second", []Mutation{{Key: "account/2", Value: []byte("250")}}); err != nil {
		t.Fatal(err)
	}
	info, err := store.Compact(key)
	if err != nil {
		t.Fatalf("compact active WAL: %v", err)
	}
	if info.Sequence != 2 || info.Receipts != 2 {
		t.Fatalf("checkpoint info=%+v", info)
	}
	if got, ok, err := store.Get("account/1"); err != nil || !ok || string(got) != "100" {
		t.Fatalf("account/1=%q exists=%v err=%v", got, ok, err)
	}
	duplicate, err := store.Commit("compact-first", []Mutation{{Key: "account/1", Value: []byte("100")}})
	if err != nil || !duplicate.Duplicate || duplicate.Sequence != first.Sequence {
		t.Fatalf("idempotent replay=%+v err=%v", duplicate, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = Open(path, key)
	if err != nil {
		t.Fatalf("reopen compacted WAL: %v", err)
	}
	defer store.Close()
	duplicate, err = store.Commit("compact-second", []Mutation{{Key: "account/2", Value: []byte("250")}})
	if err != nil || !duplicate.Duplicate || duplicate.Sequence != 2 {
		t.Fatalf("replayed receipt after reopen=%+v err=%v", duplicate, err)
	}
	stats, err := store.Stats()
	if err != nil || stats.Sequence != 2 || stats.Receipts != 2 || stats.WALBytes != 0 {
		t.Fatalf("post-compaction stats=%+v err=%v", stats, err)
	}
}

func TestActiveCompactWithBackupPublishesExactRestorableStateFirst(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "active.wal")
	backupPath := filepath.Join(root, "rollback.nekobak")
	key := testKey()
	store, err := Open(path, key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit("compact-backup-one", []Mutation{{Key: "account/one", Value: []byte("125")}}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit("compact-backup-two", []Mutation{{Key: "account/two", Value: []byte("250")}}); err != nil {
		t.Fatal(err)
	}
	checkpoint, backup, err := store.CompactWithBackup(key, backupPath)
	if err != nil {
		t.Fatalf("compact with verified rollback backup: %v", err)
	}
	if checkpoint.Sequence != 2 || backup.Sequence != checkpoint.Sequence || backup.DatabaseID != checkpoint.DatabaseID {
		t.Fatalf("checkpoint=%+v rollback backup=%+v", checkpoint, backup)
	}
	verified, err := VerifyBackup(backupPath, key)
	if err != nil || verified.BackupID != backup.BackupID || verified.Sequence != checkpoint.Sequence {
		t.Fatalf("verified rollback backup=%+v err=%v", verified, err)
	}
	restoredPath := filepath.Join(root, "restored.wal")
	if _, err := RestoreBackup(backupPath, restoredPath, key); err != nil {
		t.Fatalf("restore rollback backup: %v", err)
	}
	restored, err := Open(restoredPath, key)
	if err != nil {
		t.Fatalf("open restored rollback state: %v", err)
	}
	for keyName, want := range map[string]string{"account/one": "125", "account/two": "250"} {
		got, ok, readErr := restored.Get(keyName)
		if readErr != nil || !ok || string(got) != want {
			_ = restored.Close()
			t.Fatalf("restored %s=%q exists=%v err=%v", keyName, got, ok, readErr)
		}
	}
	for id, keyName := range map[string]string{"compact-backup-one": "account/one", "compact-backup-two": "account/two"} {
		value := "125"
		if keyName == "account/two" {
			value = "250"
		}
		replay, replayErr := restored.Commit(id, []Mutation{{Key: keyName, Value: []byte(value)}})
		if replayErr != nil || !replay.Duplicate {
			_ = restored.Close()
			t.Fatalf("restored idempotency receipt %s=%+v err=%v", id, replay, replayErr)
		}
	}
	if err := restored.Close(); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(path, key)
	if err != nil {
		t.Fatalf("reopen compacted active state: %v", err)
	}
	defer reopened.Close()
	stats, err := reopened.Stats()
	if err != nil || stats.Sequence != checkpoint.Sequence || stats.WALBytes != 0 {
		t.Fatalf("reopened compacted stats=%+v err=%v", stats, err)
	}
}

func TestActiveCompactWithBackupFailureLeavesSourceWritable(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "active.wal")
	key := testKey()
	store, err := Open(path, key)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if _, err := store.Commit("compact-backup-failure-seed", []Mutation{{Key: "account", Value: []byte("100")}}); err != nil {
		t.Fatal(err)
	}
	_, _, err = store.CompactWithBackup(key, filepath.Join(root, "missing", "rollback.nekobak"))
	if err == nil || errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("backup creation failure=%v; want a known failure before publication", err)
	}
	if got, ok, readErr := store.Get("account"); readErr != nil || !ok || string(got) != "100" {
		t.Fatalf("source state after backup failure=%q exists=%v err=%v", got, ok, readErr)
	}
	if _, err := store.Commit("compact-backup-failure-after", []Mutation{{Key: "audit", Value: []byte("writable")}}); err != nil {
		t.Fatalf("source store was not writable after backup failure: %v", err)
	}
}

func TestActiveCompactInvalidatesTransactionsStartedBeforeDelete(t *testing.T) {
	path := filepath.Join(t.TempDir(), "compact-active-transaction.wal")
	key := testKey()
	store, err := Open(path, key)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if _, err := store.Commit("compact-tx-seed", []Mutation{{Key: "slot", Value: []byte("occupied")}}); err != nil {
		t.Fatal(err)
	}

	started := make(chan struct{})
	release := make(chan struct{})
	var attempts atomic.Int32
	result := make(chan error, 1)
	go func() {
		_, err := store.Transact("compact-tx-claim", fmt.Sprintf("%064x", 470), func(tx ReadTx) ([]Mutation, error) {
			attempt := attempts.Add(1)
			if attempt == 1 {
				close(started)
				<-release
			}
			if _, exists := tx.Get("slot"); !exists {
				return []Mutation{{Key: "claim/accepted", Value: []byte("yes")}}, nil
			}
			return nil, nil
		})
		result <- err
	}()
	<-started
	if _, err := store.Commit("compact-tx-delete", []Mutation{{Key: "slot", Delete: true}}); err != nil {
		close(release)
		t.Fatal(err)
	}
	if _, err := store.Compact(key); err != nil {
		close(release)
		t.Fatalf("compact while transaction is active: %v", err)
	}
	close(release)
	if err := <-result; err != nil {
		t.Fatalf("transaction after compaction: %v", err)
	}
	if got := attempts.Load(); got != 2 {
		t.Fatalf("transaction callback attempts=%d, want retry after compaction", got)
	}
	if value, ok, err := store.Get("claim/accepted"); err != nil || !ok || string(value) != "yes" {
		t.Fatalf("claim=%q exists=%v err=%v", value, ok, err)
	}
}

func TestConcurrentCommitsAndActiveCompactRemainConsistent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "concurrent-active.wal")
	key := testKey()
	store, err := Open(path, key)
	if err != nil {
		t.Fatal(err)
	}
	const workers, perWorker = 4, 12
	start := make(chan struct{})
	errCh := make(chan error, workers*perWorker)
	var wg sync.WaitGroup
	for worker := 0; worker < workers; worker++ {
		worker := worker
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for item := 0; item < perWorker; item++ {
				keyName := fmt.Sprintf("worker/%d/%d", worker, item)
				id := "commit-" + keyName
				if _, err := store.Commit(id, []Mutation{{Key: keyName, Value: []byte("durable")}}); err != nil {
					errCh <- err
				}
			}
		}()
	}
	close(start)
	_, compactErr := store.Compact(key)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent commit failed: %v", err)
	}
	if compactErr != nil && !errors.Is(compactErr, ErrCompactConflict) {
		t.Fatalf("concurrent compaction error=%v", compactErr)
	}
	if _, err := store.Compact(key); err != nil {
		t.Fatalf("compact quiescent store: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = Open(path, key)
	if err != nil {
		t.Fatalf("reopen concurrently compacted store: %v", err)
	}
	defer store.Close()
	stats, err := store.Stats()
	if err != nil || stats.Sequence != workers*perWorker || stats.Receipts != workers*perWorker {
		t.Fatalf("stats=%+v err=%v", stats, err)
	}
	for worker := 0; worker < workers; worker++ {
		for item := 0; item < perWorker; item++ {
			keyName := fmt.Sprintf("worker/%d/%d", worker, item)
			value, ok, err := store.Get(keyName)
			if err != nil || !ok || string(value) != "durable" {
				t.Fatalf("%s=%q exists=%v err=%v", keyName, value, ok, err)
			}
		}
	}
}

func TestActiveCompactPublicationFailureBeforeReplaceKeepsStoreUsable(t *testing.T) {
	path := filepath.Join(t.TempDir(), "compact-before-publish.wal")
	key := testKey()
	store, err := Open(path, key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit("before-publish-seed", []Mutation{{Key: "account", Value: []byte("10")}}); err != nil {
		t.Fatal(err)
	}
	_, err = store.compactWithPublisher(key, func(string, string) error { return os.ErrPermission })
	if err == nil || errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("pre-publication failure=%v, want a known non-published error", err)
	}
	if _, err := store.Commit("after-publish-failure", []Mutation{{Key: "audit", Value: []byte("still writable")}}); err != nil {
		t.Fatalf("store was poisoned despite known pre-publication failure: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = Open(path, key)
	if err != nil {
		t.Fatalf("reopen after known publication failure: %v", err)
	}
	defer store.Close()
	if value, ok, err := store.Get("account"); err != nil || !ok || string(value) != "10" {
		t.Fatalf("account=%q exists=%v err=%v", value, ok, err)
	}
	if value, ok, err := store.Get("audit"); err != nil || !ok || string(value) != "still writable" {
		t.Fatalf("audit=%q exists=%v err=%v", value, ok, err)
	}
}

func TestActiveCompactPublicationOutcomeUnknownReopensReadOnly(t *testing.T) {
	path := filepath.Join(t.TempDir(), "compact-unknown-publish.wal")
	key := testKey()
	store, err := Open(path, key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit("unknown-publish-seed", []Mutation{{Key: "account", Value: []byte("25")}}); err != nil {
		t.Fatal(err)
	}
	_, err = store.compactWithPublisher(key, func(tempPath, destination string) error {
		if err := publishReplace(tempPath, destination); err != nil {
			return err
		}
		return ErrOutcomeUnknown
	})
	if !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("post-replace failure=%v, want unknown outcome", err)
	}
	if _, err := store.Commit("must-not-commit", []Mutation{{Key: "account", Value: []byte("999")}}); !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("write after unknown publication outcome=%v", err)
	}
	if value, ok, err := store.Get("account"); err != nil || !ok || string(value) != "25" {
		t.Fatalf("account after unknown outcome=%q exists=%v err=%v", value, ok, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = Open(path, key)
	if err != nil {
		t.Fatalf("reopen after unknown publication outcome: %v", err)
	}
	defer store.Close()
	if duplicate, err := store.Commit("unknown-publish-seed", []Mutation{{Key: "account", Value: []byte("25")}}); err != nil || !duplicate.Duplicate {
		t.Fatalf("seed receipt after reopen=%+v err=%v", duplicate, err)
	}
}

func TestRotateKeyPublishesVerifiedGenerationAndExactRollbackBackup(t *testing.T) {
	root := t.TempDir()
	activePath := filepath.Join(root, "active", "store.wal")
	backupPath := filepath.Join(root, "recovery", "before-rotation.nekobak")
	if err := os.MkdirAll(filepath.Dir(activePath), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(backupPath), 0o700); err != nil {
		t.Fatal(err)
	}
	oldKey := bytes.Repeat([]byte{0x31}, 32)
	newKey := bytes.Repeat([]byte{0x92}, 32)
	ring, err := NewKeyring("old-key", map[string][]byte{"old-key": oldKey, "new-key": newKey}, "")
	if err != nil {
		t.Fatal(err)
	}
	store, err := OpenWithKeyring(activePath, ring)
	if err != nil {
		t.Fatal(err)
	}
	requestDigest := fmt.Sprintf("%064x", 0x991)
	first, err := store.Transact("daily:guild:user", requestDigest, func(ReadTx) ([]Mutation, error) {
		return []Mutation{{Key: "wallet/guild/user", Value: []byte("125")},
			{Key: "history/daily/guild/user", Value: []byte("credited")}}, nil
	})
	if err != nil || first.Duplicate || first.Sequence != 1 {
		t.Fatalf("seed transaction=%+v err=%v", first, err)
	}
	if _, err := store.Commit("second", []Mutation{{Key: "wallet/other/user", Value: []byte("500")}}); err != nil {
		t.Fatal(err)
	}

	rotation, err := store.RotateKey(oldKey, newKey, "new-key", backupPath)
	if err != nil {
		t.Fatalf("rotate active store key: %+v err=%v", rotation, err)
	}
	if rotation.Checkpoint.KeyID != "new-key" || rotation.Checkpoint.Sequence != 2 ||
		rotation.Backup.Sequence != rotation.Checkpoint.Sequence || rotation.Backup.DatabaseID != rotation.Checkpoint.DatabaseID {
		t.Fatalf("rotation metadata=%+v", rotation)
	}
	if store.KeyID() != "new-key" {
		t.Fatalf("active key ID=%q, want new-key", store.KeyID())
	}
	if _, err := Open(activePath, oldKey); err == nil {
		t.Fatal("rotated store still opened with the old key")
	}
	if value, ok, err := store.Get("wallet/guild/user"); err != nil || !ok || string(value) != "125" {
		t.Fatalf("rotated wallet=%q exists=%v err=%v", value, ok, err)
	}
	replay, err := store.Transact("daily:guild:user", requestDigest, func(ReadTx) ([]Mutation, error) {
		t.Fatal("rotation lost the committed idempotency receipt")
		return nil, nil
	})
	if err != nil || !replay.Duplicate || replay.Sequence != first.Sequence {
		t.Fatalf("rotated receipt=%+v err=%v", replay, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenWithKeyring(activePath, ring)
	if err != nil {
		t.Fatalf("reopen rotated store: %v", err)
	}
	if reopened.KeyID() != "new-key" {
		t.Fatalf("reopened key ID=%q", reopened.KeyID())
	}
	_ = reopened.Close()

	restoredPath := filepath.Join(root, "restored", "store.wal")
	if err := os.MkdirAll(filepath.Dir(restoredPath), 0o700); err != nil {
		t.Fatal(err)
	}
	backupInfo, err := RestoreBackup(backupPath, restoredPath, oldKey)
	if err != nil || backupInfo.Sequence != rotation.Checkpoint.Sequence {
		t.Fatalf("restore rollback backup=%+v err=%v", backupInfo, err)
	}
	restored, err := Open(restoredPath, oldKey)
	if err != nil {
		t.Fatalf("open rollback restore with old key: %v", err)
	}
	defer restored.Close()
	for key, want := range map[string]string{"wallet/guild/user": "125", "history/daily/guild/user": "credited", "wallet/other/user": "500"} {
		if value, ok, err := restored.Get(key); err != nil || !ok || string(value) != want {
			t.Fatalf("rollback %s=%q exists=%v err=%v, want %q", key, value, ok, err, want)
		}
	}
	replay, err = restored.Transact("daily:guild:user", requestDigest, func(ReadTx) ([]Mutation, error) {
		t.Fatal("rollback backup lost the committed idempotency receipt")
		return nil, nil
	})
	if err != nil || !replay.Duplicate || replay.Sequence != first.Sequence {
		t.Fatalf("rollback receipt=%+v err=%v", replay, err)
	}
}

func TestRotateKeyPreservesConcurrentTransactionAndExactBackupBoundary(t *testing.T) {
	root := t.TempDir()
	activePath := filepath.Join(root, "active.wal")
	backupPath := filepath.Join(root, "backups", "before-rotation.nekobak")
	if err := os.MkdirAll(filepath.Dir(backupPath), 0o700); err != nil {
		t.Fatal(err)
	}
	oldKey, newKey := testKey(), bytes.Repeat([]byte{0x73}, 32)
	ring, err := NewKeyring("old-key", map[string][]byte{"old-key": oldKey, "new-key": newKey}, "")
	if err != nil {
		t.Fatal(err)
	}
	store, err := OpenWithKeyring(activePath, ring)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if _, err := store.Commit("confirmed-before-rotation", []Mutation{{Key: "wallet/confirmed", Value: []byte("125")}}); err != nil {
		t.Fatal(err)
	}

	type transactionResult struct {
		receipt Receipt
		err     error
	}
	callbackReady := make(chan struct{})
	releaseCallback := make(chan struct{})
	var releaseOnce sync.Once
	var callbackReadyOnce sync.Once
	defer releaseOnce.Do(func() { close(releaseCallback) })
	transactionDone := make(chan transactionResult, 1)
	requestDigest := fmt.Sprintf("%064x", 0x712)
	go func() {
		receipt, err := store.Transact("pending-during-rotation", requestDigest, func(ReadTx) ([]Mutation, error) {
			callbackReadyOnce.Do(func() { close(callbackReady) })
			<-releaseCallback
			return []Mutation{{Key: "wallet/pending", Value: []byte("25")}}, nil
		})
		transactionDone <- transactionResult{receipt: receipt, err: err}
	}()
	<-callbackReady

	rotation, rotationErr := store.RotateKey(oldKey, newKey, "new-key", backupPath)
	releaseOnce.Do(func() { close(releaseCallback) })
	transaction := <-transactionDone
	if rotationErr != nil {
		t.Fatalf("rotate active store while a transaction callback was in flight: %v", rotationErr)
	}
	if transaction.err != nil || transaction.receipt.Duplicate || transaction.receipt.Sequence != rotation.Checkpoint.Sequence+1 {
		t.Fatalf("transaction after key publication=%+v err=%v; checkpoint=%+v", transaction.receipt, transaction.err, rotation.Checkpoint)
	}
	if rotation.Checkpoint.Sequence != 1 || rotation.Checkpoint.KeyID != "new-key" || store.KeyID() != "new-key" {
		t.Fatalf("rotation checkpoint=%+v active key ID=%q", rotation.Checkpoint, store.KeyID())
	}
	if value, ok, err := store.Get("wallet/pending"); err != nil || !ok || string(value) != "25" {
		t.Fatalf("post-rotation transaction value=%q exists=%v err=%v", value, ok, err)
	}
	replay, err := store.Transact("pending-during-rotation", requestDigest, func(ReadTx) ([]Mutation, error) {
		return nil, errors.New("committed transaction callback ran during idempotent replay")
	})
	if err != nil || !replay.Duplicate || replay.Sequence != transaction.receipt.Sequence {
		t.Fatalf("post-rotation idempotent replay=%+v err=%v", replay, err)
	}

	restoredPath := filepath.Join(root, "restored", "backup.wal")
	if err := os.MkdirAll(filepath.Dir(restoredPath), 0o700); err != nil {
		t.Fatal(err)
	}
	backup, err := RestoreBackup(backupPath, restoredPath, oldKey)
	if err != nil || backup.Sequence != rotation.Checkpoint.Sequence {
		t.Fatalf("restore exact pre-rotation backup=%+v err=%v", backup, err)
	}
	rollbackStore, err := Open(restoredPath, oldKey)
	if err != nil {
		t.Fatalf("open pre-rotation backup: %v", err)
	}
	if value, ok, err := rollbackStore.Get("wallet/confirmed"); err != nil || !ok || string(value) != "125" {
		t.Fatalf("confirmed backup value=%q exists=%v err=%v", value, ok, err)
	}
	if _, ok, err := rollbackStore.Get("wallet/pending"); err != nil || ok {
		t.Fatalf("uncommitted transaction appeared in rotation backup: exists=%v err=%v", ok, err)
	}
	if err := rollbackStore.Close(); err != nil {
		t.Fatal(err)
	}

	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenWithKeyring(activePath, ring)
	if err != nil {
		t.Fatalf("reopen rotated store after concurrent commit: %v", err)
	}
	defer reopened.Close()
	if value, ok, err := reopened.Get("wallet/pending"); err != nil || !ok || string(value) != "25" {
		t.Fatalf("reopened post-rotation value=%q exists=%v err=%v", value, ok, err)
	}
	replay, err = reopened.Transact("pending-during-rotation", requestDigest, func(ReadTx) ([]Mutation, error) {
		return nil, errors.New("reopened committed callback ran during idempotent replay")
	})
	if err != nil || !replay.Duplicate || replay.Sequence != transaction.receipt.Sequence {
		t.Fatalf("reopened idempotent replay=%+v err=%v", replay, err)
	}
}

func TestRotateKeyRejectsInvalidInputsBeforeChangingStore(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rotate-invalid.wal")
	oldKey, newKey := testKey(), bytes.Repeat([]byte{0x65}, 32)
	store, err := Open(path, oldKey)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if _, err := store.Commit("seed", []Mutation{{Key: "wallet", Value: []byte("10")}}); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name, id  string
		old, next []byte
		backup    string
	}{
		{name: "same-key", id: "next", old: oldKey, next: oldKey, backup: filepath.Join(t.TempDir(), "same.nekobak")},
		{name: "invalid-id", id: "bad/id", old: oldKey, next: newKey, backup: filepath.Join(t.TempDir(), "bad-id.nekobak")},
		{name: "wrong-source-key", id: "next", old: newKey, next: bytes.Repeat([]byte{0x18}, 32), backup: filepath.Join(t.TempDir(), "wrong-key.nekobak")},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := store.RotateKey(test.old, test.next, test.id, test.backup); err == nil {
				t.Fatal("invalid rotation request succeeded")
			}
			if value, ok, err := store.Get("wallet"); err != nil || !ok || string(value) != "10" {
				t.Fatalf("failed rotation changed active state: value=%q exists=%v err=%v", value, ok, err)
			}
		})
	}
	if _, err := store.RotateKey(oldKey, newKey, "next", path); err == nil {
		t.Fatal("rotation accepted the active store path as the rollback backup")
	}
}

func TestRotateKeyKnownPublicationFailureRetainsOldStoreAndRollbackBackup(t *testing.T) {
	root := t.TempDir()
	active := filepath.Join(root, "active.wal")
	backup := filepath.Join(root, "rollback.nekobak")
	oldKey, newKey := testKey(), bytes.Repeat([]byte{0x44}, 32)
	store, err := Open(active, oldKey)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if _, err := store.Commit("seed", []Mutation{{Key: "wallet", Value: []byte("77")}}); err != nil {
		t.Fatal(err)
	}
	_, rollback, err := store.compactWithKeysAndPublisher(oldKey, newKey, "next", backup,
		func(string, string) error { return os.ErrPermission })
	if err == nil || errors.Is(err, ErrOutcomeUnknown) || rollback.BackupID == "" {
		t.Fatalf("known publication failure backup=%+v err=%v", rollback, err)
	}
	if store.KeyID() != "" {
		t.Fatalf("source store key ID changed after failed publication: %q", store.KeyID())
	}
	if value, ok, err := store.Get("wallet"); err != nil || !ok || string(value) != "77" {
		t.Fatalf("old store after failed publication=%q exists=%v err=%v", value, ok, err)
	}
	if _, err := VerifyBackup(backup, oldKey); err != nil {
		t.Fatalf("verified rollback backup was not retained: %v", err)
	}
}

func TestRotateKeyUnknownPublicationReopensNewGenerationReadOnly(t *testing.T) {
	root := t.TempDir()
	active := filepath.Join(root, "active.wal")
	backup := filepath.Join(root, "rollback.nekobak")
	oldKey, newKey := testKey(), bytes.Repeat([]byte{0x57}, 32)
	store, err := Open(active, oldKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit("seed", []Mutation{{Key: "wallet", Value: []byte("88")}}); err != nil {
		t.Fatal(err)
	}
	_, rollback, err := store.compactWithKeysAndPublisher(oldKey, newKey, "next", backup,
		func(tempPath, destination string) error {
			if err := publishReplace(tempPath, destination); err != nil {
				return err
			}
			return ErrOutcomeUnknown
		})
	if !errors.Is(err, ErrOutcomeUnknown) || rollback.BackupID == "" {
		t.Fatalf("unknown publication backup=%+v err=%v", rollback, err)
	}
	if store.KeyID() != "next" {
		t.Fatalf("uncertain store key ID=%q, want new generation", store.KeyID())
	}
	if _, err := store.Commit("must-not-write", []Mutation{{Key: "wallet", Value: []byte("999")}}); !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("write after unknown key publication=%v", err)
	}
	if value, ok, err := store.Get("wallet"); err != nil || !ok || string(value) != "88" {
		t.Fatalf("read after uncertain key publication=%q exists=%v err=%v", value, ok, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(active, newKey)
	if err != nil {
		t.Fatalf("published new generation did not reopen: %v", err)
	}
	defer reopened.Close()
	if value, ok, err := reopened.Get("wallet"); err != nil || !ok || string(value) != "88" {
		t.Fatalf("reopened rotated state=%q exists=%v err=%v", value, ok, err)
	}
}

func TestCheckpointIsCompactReopenableAndPreservesIdempotency(t *testing.T) {
	dir := t.TempDir()
	key := bytes.Repeat([]byte{0x73}, 32)
	sourcePath := filepath.Join(dir, "source.wal")
	source, err := Open(sourcePath, key)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()

	initial := []Mutation{{Key: "guild/1/wallet", Value: []byte("100")}, {Key: "guild/1/profile", Value: []byte("profile-v1")}}
	if _, err := source.Commit("credit-1", initial); err != nil {
		t.Fatal(err)
	}
	if _, err := source.Commit("update-profile", []Mutation{{Key: "guild/1/profile", Value: []byte("profile-v2")}}); err != nil {
		t.Fatal(err)
	}
	if _, err := source.Commit("debit-1", []Mutation{{Key: "guild/1/wallet", Value: []byte("80")}}); err != nil {
		t.Fatal(err)
	}

	checkpointPath := filepath.Join(dir, "checkpoint.db")
	info, err := source.CreateCheckpoint(checkpointPath, key)
	if err != nil {
		t.Fatal(err)
	}
	if info.Sequence != 3 || info.LiveKeys != 2 || info.Receipts != 3 || info.PayloadBytes == 0 {
		t.Fatalf("checkpoint info = %#v", info)
	}

	checkpoint, err := Open(checkpointPath, key)
	if err != nil {
		t.Fatal(err)
	}
	if checkpoint.format != checkpointVersion {
		t.Fatalf("checkpoint format = %d, want %d", checkpoint.format, checkpointVersion)
	}
	compactStats, err := checkpoint.Stats()
	if err != nil || compactStats.BaseBytes <= headerSize || compactStats.WALBytes != 0 ||
		compactStats.StorageBytes != compactStats.BaseBytes || compactStats.MaxWALBytes != maxStoreBytes-compactStats.BaseBytes {
		t.Fatalf("checkpoint storage stats = %#v, %v", compactStats, err)
	}
	for key, want := range map[string]string{"guild/1/wallet": "80", "guild/1/profile": "profile-v2"} {
		got, ok, err := checkpoint.Get(key)
		if err != nil || !ok || string(got) != want {
			t.Fatalf("checkpoint Get(%q) = %q, %v, %v; want %q", key, got, ok, err, want)
		}
	}
	prior, ok, err := checkpoint.Receipt("credit-1")
	if err != nil || !ok || prior.Sequence != 1 {
		t.Fatalf("checkpoint receipt = %#v, %v, %v", prior, ok, err)
	}
	duplicate, err := checkpoint.Commit("credit-1", initial)
	if err != nil || !duplicate.Duplicate || duplicate.Sequence != 1 {
		t.Fatalf("duplicate after checkpoint = %#v, %v", duplicate, err)
	}
	if got, _, _ := checkpoint.Get("guild/1/wallet"); string(got) != "80" {
		t.Fatalf("duplicate replay changed checkpointed wallet: %q", got)
	}

	if _, err := checkpoint.Commit("credit-2", []Mutation{{Key: "guild/1/wallet", Value: []byte("95")}}); err != nil {
		t.Fatal(err)
	}
	if err := checkpoint.Close(); err != nil {
		t.Fatal(err)
	}
	checkpoint, err = Open(checkpointPath, key)
	if err != nil {
		t.Fatal(err)
	}
	defer checkpoint.Close()
	stats, err := checkpoint.Stats()
	if err != nil || stats.Sequence != 4 || stats.Receipts != 4 || stats.BaseBytes <= headerSize ||
		stats.WALBytes <= 0 || stats.StorageBytes != stats.BaseBytes+stats.WALBytes {
		t.Fatalf("reopened checkpoint stats = %#v, %v", stats, err)
	}
	if got, _, _ := checkpoint.Get("guild/1/wallet"); string(got) != "95" {
		t.Fatalf("post-checkpoint commit = %q, want 95", got)
	}
}

func TestCheckpointRejectsWrongKeyTamperingAndTruncation(t *testing.T) {
	dir := t.TempDir()
	key := bytes.Repeat([]byte{0x24}, 32)
	source, err := Open(filepath.Join(dir, "source.wal"), key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := source.Commit("one", []Mutation{{Key: "wallet", Value: []byte("1")}}); err != nil {
		t.Fatal(err)
	}
	checkpointPath := filepath.Join(dir, "checkpoint.db")
	if _, err := source.CreateCheckpoint(checkpointPath, key); err != nil {
		t.Fatal(err)
	}
	if err := source.Close(); err != nil {
		t.Fatal(err)
	}

	wrongKey := bytes.Repeat([]byte{0x25}, 32)
	if _, err := Open(checkpointPath, wrongKey); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("wrong-key open error = %v, want ErrInvalidKey", err)
	}

	corruptPath := filepath.Join(dir, "corrupt.db")
	data, err := os.ReadFile(checkpointPath)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] ^= 0x80
	if err := securefile.WritePrivateNew(corruptPath, data); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(corruptPath, key); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("tampered checkpoint open error = %v, want ErrCorrupt", err)
	}

	truncatedPath := filepath.Join(dir, "truncated.db")
	if err := securefile.WritePrivateNew(truncatedPath, data[:len(data)-1]); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(truncatedPath, key); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("truncated checkpoint open error = %v, want ErrCorrupt", err)
	}
}

func TestCheckpointNeverReplacesExistingDestination(t *testing.T) {
	dir := t.TempDir()
	key := bytes.Repeat([]byte{0x55}, 32)
	source, err := Open(filepath.Join(dir, "source.wal"), key)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	if _, err := source.Commit("one", []Mutation{{Key: "wallet", Value: []byte("1")}}); err != nil {
		t.Fatal(err)
	}
	destination := filepath.Join(dir, "existing.db")
	if err := os.WriteFile(destination, []byte("leave-me"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := source.CreateCheckpoint(destination, key); !errors.Is(err, ErrCheckpointExists) {
		t.Fatalf("existing destination error = %v, want ErrCheckpointExists", err)
	}
	got, err := os.ReadFile(destination)
	if err != nil || string(got) != "leave-me" {
		t.Fatalf("existing destination was modified: %q, %v", got, err)
	}
	if _, err := source.Commit("two", []Mutation{{Key: "wallet", Value: []byte("2")}}); err != nil {
		t.Fatalf("source unavailable after rejected checkpoint: %v", err)
	}
}
