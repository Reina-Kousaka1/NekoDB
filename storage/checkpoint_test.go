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
)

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
	if err := os.WriteFile(corruptPath, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(corruptPath, key); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("tampered checkpoint open error = %v, want ErrCorrupt", err)
	}

	truncatedPath := filepath.Join(dir, "truncated.db")
	if err := os.WriteFile(truncatedPath, data[:len(data)-1], 0o600); err != nil {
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
