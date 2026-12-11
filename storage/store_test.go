package storage

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func testKey() []byte { return bytes.Repeat([]byte{0x5a}, 32) }

func mustMarshalTest(t *testing.T, value any) []byte {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatal("marshal synthetic WAL payload:", err)
	}
	return encoded
}

func FuzzOpenStoreRecovery(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte("NEKOWAL1"))
	f.Add(bytes.Repeat([]byte{0xa5}, headerSize))

	seedDir := f.TempDir()
	seedPath := filepath.Join(seedDir, "valid.wal")
	seedStore, err := Open(seedPath, testKey())
	if err != nil {
		f.Fatal(err)
	}
	if _, err := seedStore.Commit("fuzz-seed", []Mutation{{Key: "seed", Value: []byte("synthetic")}}); err != nil {
		_ = seedStore.Close()
		f.Fatal(err)
	}
	if err := seedStore.Close(); err != nil {
		f.Fatal(err)
	}
	seed, err := os.ReadFile(seedPath)
	if err != nil {
		f.Fatal(err)
	}
	f.Add(seed)

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > maxStoreBytes {
			t.Skip()
		}
		path := filepath.Join(t.TempDir(), "candidate.wal")
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
		store, err := Open(path, testKey())
		if err != nil {
			return
		}
		if err := store.Close(); err != nil {
			t.Fatalf("opened fuzz store could not close cleanly: %v", err)
		}
	})
}

func TestEncryptedBatchPersistsAndReplays(t *testing.T) {
	path := filepath.Join(t.TempDir(), "data", "nekodb.wal")
	s, err := Open(path, testKey())
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("private-synthetic-value-7dd93e")
	receipt, err := s.Commit("daily:guild-1:user-4", []Mutation{
		{Key: "wallet/user-4", Value: payload},
		{Key: "audit/1", Value: []byte("credited")},
	})
	if err != nil || receipt.Sequence != 1 || receipt.Duplicate {
		t.Fatalf("commit receipt=%+v err=%v", receipt, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	onDisk, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(onDisk, payload) {
		t.Fatal("plaintext value found in encrypted WAL")
	}

	reopened, err := Open(path, testKey())
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	got, ok, err := reopened.Get("wallet/user-4")
	if err != nil || !ok || !bytes.Equal(got, payload) {
		t.Fatalf("replayed value=%q ok=%v err=%v", got, ok, err)
	}
	gotReceipt, ok, err := reopened.Receipt(receipt.ID)
	if err != nil || !ok || gotReceipt.Sequence != receipt.Sequence || gotReceipt.Digest != receipt.Digest {
		t.Fatalf("replayed receipt=%+v ok=%v err=%v", gotReceipt, ok, err)
	}
}

func TestReadTxValueEqualsTracksValueWithoutCopying(t *testing.T) {
	store, err := Open(filepath.Join(t.TempDir(), "value-equals.wal"), testKey())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if _, err := store.Commit("value-equals-seed", []Mutation{{Key: "index/owner", Value: []byte("document-1")}}); err != nil {
		t.Fatal("seed value:", err)
	}
	if err := store.View(func(tx ReadTx) error {
		if equal, exists := tx.ValueEquals("index/owner", []byte("document-1")); !exists || !equal {
			t.Fatalf("matching value equal=%v exists=%v", equal, exists)
		}
		if equal, exists := tx.ValueEquals("index/owner", []byte("document-2")); !exists || equal {
			t.Fatalf("different value equal=%v exists=%v", equal, exists)
		}
		if equal, exists := tx.ValueEquals("index/missing", []byte("document-1")); exists || equal {
			t.Fatalf("missing value equal=%v exists=%v", equal, exists)
		}
		return nil
	}); err != nil {
		t.Fatal("compare values in view:", err)
	}
	_, err = store.Transact("value-equals-transaction", fmt.Sprintf("%064x", 14), func(tx ReadTx) ([]Mutation, error) {
		if equal, exists := tx.ValueEquals("index/owner", []byte("document-1")); !exists || !equal {
			return nil, fmt.Errorf("transactional value equal=%v exists=%v", equal, exists)
		}
		return []Mutation{{Key: "comparison/verified", Value: []byte("yes")}}, nil
	})
	if err != nil {
		t.Fatal("compare value in transaction:", err)
	}
}

func TestReadTxValueEqualsRetriesWhenObservedValueChanges(t *testing.T) {
	store, err := Open(filepath.Join(t.TempDir(), "value-equals-conflict.wal"), testKey())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if _, err := store.Commit("value-equals-conflict-seed", []Mutation{{Key: "state", Value: []byte("before")}}); err != nil {
		t.Fatal("seed state:", err)
	}
	started, release := make(chan struct{}), make(chan struct{})
	var attempts atomic.Int32
	type result struct {
		receipt Receipt
		err     error
	}
	done := make(chan result, 1)
	go func() {
		receipt, err := store.Transact("value-equals-conflict-transaction", fmt.Sprintf("%064x", 15), func(tx ReadTx) ([]Mutation, error) {
			attempt := attempts.Add(1)
			before, exists := tx.ValueEquals("state", []byte("before"))
			if !exists {
				return nil, errors.New("observed state is missing")
			}
			if attempt == 1 {
				close(started)
				<-release
			}
			value := "after"
			if before {
				value = "before"
			}
			return []Mutation{{Key: "result", Value: []byte(value)}}, nil
		})
		done <- result{receipt: receipt, err: err}
	}()
	<-started
	if _, err := store.Commit("value-equals-conflict-update", []Mutation{{Key: "state", Value: []byte("after")}}); err != nil {
		close(release)
		t.Fatal("update observed state:", err)
	}
	close(release)
	got := <-done
	if got.err != nil || got.receipt.Sequence != 3 || attempts.Load() != 2 {
		t.Fatalf("transaction receipt=%+v err=%v attempts=%d", got.receipt, got.err, attempts.Load())
	}
	value, exists, err := store.Get("result")
	if err != nil || !exists || string(value) != "after" {
		t.Fatalf("transaction result=%q exists=%v err=%v", value, exists, err)
	}
}

func TestCommitSyncFailurePoisonsStoreAndReopenResolvesByIdempotency(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sync-failure.wal")
	store, err := Open(path, testKey())
	if err != nil {
		t.Fatal(err)
	}
	mutations := []Mutation{
		{Key: "wallet/guild-1/user-1", Value: []byte("125")},
		{Key: "ledger/entry-1", Value: []byte("credited")},
	}
	store.syncFileForTest = func() error { return errors.New("injected WAL sync failure") }
	if _, err := store.Commit("sync-uncertain-transaction", mutations); !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("commit sync error=%v, want ErrOutcomeUnknown", err)
	}
	if value, exists, err := store.Get("wallet/guild-1/user-1"); err != nil || exists || len(value) != 0 {
		t.Fatalf("failed commit was applied in memory: value=%q exists=%v err=%v", value, exists, err)
	}
	if _, err := store.Commit("sync-uncertain-transaction", mutations); !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("poisoned store retry error=%v, want ErrOutcomeUnknown", err)
	}
	store.syncFileForTest = nil
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(path, testKey())
	if err != nil {
		t.Fatalf("reopen after unknown commit: %v", err)
	}
	defer reopened.Close()
	for key, want := range map[string]string{
		"wallet/guild-1/user-1": "125",
		"ledger/entry-1":        "credited",
	} {
		value, exists, err := reopened.Get(key)
		if err != nil || !exists || string(value) != want {
			t.Fatalf("recovered %s=%q exists=%v err=%v, want %q", key, value, exists, err, want)
		}
	}
	replayed, err := reopened.Commit("sync-uncertain-transaction", mutations)
	if err != nil || !replayed.Duplicate || replayed.Sequence != 1 {
		t.Fatalf("replay after unknown commit=%+v err=%v", replayed, err)
	}
	if _, err := reopened.Commit("sync-uncertain-transaction", []Mutation{
		{Key: "wallet/guild-1/user-1", Value: []byte("126")},
	}); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("changed payload replay error=%v, want ErrIdempotencyConflict", err)
	}
}

func TestOpenReadOnlyRecoversWithoutMutatingAndRejectsWrites(t *testing.T) {
	path := filepath.Join(t.TempDir(), "read-only.wal")
	store, err := Open(path, testKey())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit("read-only-fixture", []Mutation{{Key: "profile", Value: []byte("synthetic")}}); err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	if _, err := OpenReadOnly(path, testKey()); !errors.Is(err, ErrStoreLocked) {
		_ = store.Close()
		t.Fatalf("concurrent read-only open error=%v, want ErrStoreLocked", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" {
		if err := os.Chmod(path, 0o640); err != nil {
			t.Fatal(err)
		}
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	infoBefore, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	readOnly, err := OpenReadOnly(path, testKey())
	if err != nil {
		t.Fatal(err)
	}
	if got, ok, getErr := readOnly.Get("profile"); getErr != nil || !ok || string(got) != "synthetic" {
		t.Fatalf("read-only recovery value=%q exists=%t error=%v", got, ok, getErr)
	}
	if _, err := readOnly.Commit("forbidden-write", []Mutation{{Key: "other", Value: []byte("value")}}); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("Commit error=%v, want ErrReadOnly", err)
	}
	called := false
	if _, err := readOnly.Transact("forbidden-transaction", "0000000000000000000000000000000000000000000000000000000000000000", func(ReadTx) ([]Mutation, error) {
		called = true
		return []Mutation{{Key: "other", Value: []byte("value")}}, nil
	}); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("Transact error=%v, want ErrReadOnly", err)
	}
	if called {
		t.Fatal("read-only Transact invoked its callback")
	}
	if err := readOnly.Close(); err != nil {
		t.Fatal(err)
	}
	after, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatalf("read-only open changed WAL bytes: read error=%v", err)
	}
	infoAfter, err := os.Stat(path)
	if err != nil || !infoAfter.ModTime().Equal(infoBefore.ModTime()) || infoAfter.Mode() != infoBefore.Mode() {
		t.Fatalf("read-only open changed store metadata: before=%v after=%v stat error=%v", infoBefore, infoAfter, err)
	}
}

func TestIdempotencySamePayloadReturnsReceiptAndChangedPayloadFails(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "store.wal"), testKey())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	mutations := []Mutation{{Key: "wallet/1", Value: []byte("100")}}
	first, err := s.Commit("daily:1", mutations)
	if err != nil {
		t.Fatal(err)
	}
	second, err := s.Commit("daily:1", mutations)
	if err != nil || !second.Duplicate || second.Sequence != first.Sequence {
		t.Fatalf("duplicate receipt=%+v err=%v", second, err)
	}
	if _, err := s.Commit("daily:1", []Mutation{{Key: "wallet/1", Value: []byte("101")}}); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("changed payload error=%v", err)
	}
}

func TestConcurrentDuplicateClaimsAppendOnce(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "store.wal"), testKey())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	const workers = 32
	var wg sync.WaitGroup
	var mu sync.Mutex
	var firstCount int
	var failures []error
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			receipt, err := s.Commit("daily:g1:u1", []Mutation{{Key: "wallet/u1", Value: []byte("100")}})
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				failures = append(failures, err)
				return
			}
			if !receipt.Duplicate {
				firstCount++
			}
		}()
	}
	wg.Wait()
	if len(failures) != 0 || firstCount != 1 || s.sequence != 1 {
		t.Fatalf("failures=%v first claims=%d sequence=%d", failures, firstCount, s.sequence)
	}
}

func TestWrongKeyTamperAndTruncationFailClosed(t *testing.T) {
	t.Run("wrong key", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "store.wal")
		s, err := Open(path, testKey())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Commit("txn-1", []Mutation{{Key: "k", Value: []byte("v")}}); err != nil {
			t.Fatal(err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		wrong := bytes.Repeat([]byte{0x33}, 32)
		if _, err := Open(path, wrong); !errors.Is(err, ErrInvalidKey) {
			t.Fatalf("wrong key error=%v", err)
		}
	})

	t.Run("tampered ciphertext", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "store.wal")
		s, err := Open(path, testKey())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Commit("txn-1", []Mutation{{Key: "k", Value: []byte("v")}}); err != nil {
			t.Fatal(err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		data[len(data)-1] ^= 0x80
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := Open(path, testKey()); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("tamper error=%v", err)
		}
	})

	t.Run("truncated frame", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "store.wal")
		s, err := Open(path, testKey())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Commit("txn-1", []Mutation{{Key: "k", Value: []byte("v")}}); err != nil {
			t.Fatal(err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
		if err != nil {
			t.Fatal(err)
		}
		_, writeErr := f.Write([]byte{0, 0})
		closeErr := f.Close()
		if writeErr != nil || closeErr != nil {
			t.Fatalf("append=%v close=%v", writeErr, closeErr)
		}
		if _, err := Open(path, testKey()); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("truncation error=%v", err)
		}
	})
}

func TestRecoveryRejectsAuthenticatedWALJSONExtensions(t *testing.T) {
	for _, test := range []struct {
		name    string
		payload func(t *testing.T, tx diskTransaction) []byte
	}{
		{
			name: "unknown transaction field",
			payload: func(t *testing.T, tx diskTransaction) []byte {
				t.Helper()
				return mustMarshalTest(t, struct {
					diskTransaction
					Unexpected string `json:"unexpected"`
				}{diskTransaction: tx, Unexpected: "not part of the WAL contract"})
			},
		},
		{
			name: "trailing JSON value",
			payload: func(t *testing.T, tx diskTransaction) []byte {
				t.Helper()
				encoded := mustMarshalTest(t, tx)
				return append(encoded, []byte(` {"unexpected":true}`)...)
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "strict-json.wal")
			store, err := Open(path, testKey())
			if err != nil {
				t.Fatal(err)
			}
			mutations := []Mutation{{Key: "strict-json/key", Value: []byte("synthetic")}}
			digest, err := digestMutations(mutations)
			if err != nil {
				t.Fatal(err)
			}
			transaction := diskTransaction{ID: "strict-json-transaction", Digest: digest,
				RequestDigest: strings.Repeat("a", sha256.Size*2), Mutations: mutations}
			plaintext := test.payload(t, transaction)
			nonce := bytes.Repeat([]byte{0x5a}, nonceSize)
			sequence := uint64(1)
			ciphertext := store.aead.Seal(nil, nonce, plaintext, store.associatedData(sequence))
			frameLength := sequenceSize + nonceSize + len(ciphertext)
			frame := make([]byte, framePrefixSize+frameLength)
			binary.BigEndian.PutUint32(frame[:framePrefixSize], uint32(frameLength))
			binary.BigEndian.PutUint64(frame[framePrefixSize:framePrefixSize+sequenceSize], sequence)
			copy(frame[framePrefixSize+sequenceSize:framePrefixSize+sequenceSize+nonceSize], nonce)
			copy(frame[framePrefixSize+sequenceSize+nonceSize:], ciphertext)
			if _, err := store.file.WriteAt(frame, store.baseBytes); err != nil {
				t.Fatal("write authenticated synthetic WAL frame:", err)
			}
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			if _, err := Open(path, testKey()); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("reopen error=%v, want ErrCorrupt", err)
			}
		})
	}
}

func TestLimitsAndKeyLength(t *testing.T) {
	if _, err := Open(filepath.Join(t.TempDir(), "bad.wal"), []byte("short")); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("key length error=%v", err)
	}
	s, err := Open(filepath.Join(t.TempDir(), "store.wal"), testKey())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := s.Commit(" ", []Mutation{{Key: "k", Value: []byte("v")}}); !errors.Is(err, ErrInvalidMutation) {
		t.Fatalf("invalid id error=%v", err)
	}
	if _, err := s.Commit("txn", []Mutation{{Key: "k", Value: bytes.Repeat([]byte{'x'}, maxValueBytes+1)}}); !errors.Is(err, ErrLimit) {
		t.Fatalf("oversized value error=%v", err)
	}
}

func TestBoundedPrefixScanAndOperationalStats(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "store.wal"), testKey())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	_, err = s.Commit("seed", []Mutation{
		{Key: "guild/2", Value: []byte("two")},
		{Key: "guild/1", Value: []byte("one")},
		{Key: "other/1", Value: []byte("other")},
	})
	if err != nil {
		t.Fatal(err)
	}

	page, cursor, more, err := s.Scan("guild/", "", 1)
	if err != nil || len(page) != 1 || page[0].Key != "guild/1" || cursor != "guild/1" || !more {
		t.Fatalf("first page=%+v cursor=%q more=%v err=%v", page, cursor, more, err)
	}
	page[0].Value[0] = 'X'
	second, next, more, err := s.Scan("guild/", cursor, 1)
	if err != nil || len(second) != 1 || second[0].Key != "guild/2" || next != "guild/2" || more {
		t.Fatalf("second page=%+v cursor=%q more=%v err=%v", second, next, more, err)
	}
	value, ok, err := s.Get("guild/1")
	if err != nil || !ok || string(value) != "one" {
		t.Fatalf("scan exposed mutable store value=%q ok=%v err=%v", value, ok, err)
	}
	seen := make(map[string]string)
	if err := s.View(func(tx ReadTx) error {
		count, scanErr := tx.ScanEach("guild/", 2, func(key string, value []byte) error {
			seen[key] = string(value)
			return nil
		})
		if scanErr != nil || count != 2 {
			return fmt.Errorf("scan each count=%d err=%w", count, scanErr)
		}
		return nil
	}); err != nil || seen["guild/1"] != "one" || seen["guild/2"] != "two" {
		t.Fatalf("scan each values=%v err=%v", seen, err)
	}
	seenAll := make(map[string]string)
	if err := s.View(func(tx ReadTx) error {
		count, scanErr := tx.ScanAllEach("guild/", MaxLiveKeys, func(key string, value []byte) error {
			seenAll[key] = string(value)
			return nil
		})
		if scanErr != nil || count != 2 {
			return fmt.Errorf("scan all each count=%d err=%w", count, scanErr)
		}
		return nil
	}); err != nil || seenAll["guild/1"] != "one" || seenAll["guild/2"] != "two" {
		t.Fatalf("scan all each values=%v err=%v", seenAll, err)
	}
	allKeys := 0
	if err := s.View(func(tx ReadTx) error {
		count, scanErr := tx.ScanAllEach("", MaxLiveKeys, func(string, []byte) error {
			allKeys++
			return nil
		})
		if scanErr != nil || count != 3 {
			return fmt.Errorf("unprefixed scan all each count=%d err=%w", count, scanErr)
		}
		return nil
	}); err != nil || allKeys != 3 {
		t.Fatalf("unprefixed scan all each callbacks=%d err=%v", allKeys, err)
	}
	callbacks := 0
	if err := s.View(func(tx ReadTx) error {
		_, scanErr := tx.ScanAllEach("guild/", 1, func(string, []byte) error { callbacks++; return nil })
		return scanErr
	}); !errors.Is(err, ErrLimit) || callbacks != 0 {
		t.Fatalf("over-limit scan all each err=%v callbacks=%d", err, callbacks)
	}
	callbacks = 0
	if err := s.View(func(tx ReadTx) error {
		_, scanErr := tx.ScanEach("guild/", 1, func(string, []byte) error { callbacks++; return nil })
		return scanErr
	}); !errors.Is(err, ErrLimit) || callbacks != 0 {
		t.Fatalf("oversized scan each err=%v callbacks=%d", err, callbacks)
	}
	stats, err := s.Stats()
	if err != nil || !stats.Ready || stats.Sequence != 1 || stats.LiveKeys != 3 || stats.Receipts != 1 ||
		stats.BaseBytes != headerSize || stats.WALBytes <= 0 || stats.StorageBytes != stats.BaseBytes+stats.WALBytes ||
		stats.MaxStorageBytes != maxStoreBytes || stats.MaxWALBytes != maxStoreBytes-stats.BaseBytes {
		t.Fatalf("stats=%+v err=%v", stats, err)
	}
	if _, _, _, err := s.Scan("", "", maxScanPage+1); !errors.Is(err, ErrLimit) {
		t.Fatalf("oversized scan page error=%v", err)
	}
	if _, err := s.Transact("scan-all-each-in-transaction", fmt.Sprintf("%064x", 123), func(tx ReadTx) ([]Mutation, error) {
		count, scanErr := tx.ScanAllEach("guild/", MaxLiveKeys, func(string, []byte) error { return nil })
		if scanErr != nil || count != 2 {
			return nil, fmt.Errorf("transaction scan all each count=%d err=%w", count, scanErr)
		}
		return []Mutation{{Key: "scan-marker", Value: []byte("visited")}}, nil
	}); err != nil {
		t.Fatalf("transaction scan all each error=%v", err)
	}
}

func TestTransactRetriesReadModifyWriteConflictsAndScopesIdempotency(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "store.wal"), testKey())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	const workers = 48
	var wg sync.WaitGroup
	var mu sync.Mutex
	var failures []error
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			id := "increment-" + strconv.Itoa(i)
			var err error
			for attempt := 0; attempt < workers*workers; attempt++ {
				_, err = s.Transact(id, fmt.Sprintf("%064x", i+1), func(tx ReadTx) ([]Mutation, error) {
					var value int
					if raw, ok := tx.Get("counter"); ok {
						value, _ = strconv.Atoi(string(raw))
					}
					return []Mutation{{Key: "counter", Value: []byte(strconv.Itoa(value + 1))}}, nil
				})
				if !errors.Is(err, ErrTransactionConflict) {
					break
				}
				runtime.Gosched()
			}
			if err != nil {
				mu.Lock()
				failures = append(failures, err)
				mu.Unlock()
			}
		}(i)
	}
	wg.Wait()
	if len(failures) != 0 {
		t.Fatalf("transact failures: %v", failures)
	}
	value, ok, err := s.Get("counter")
	if err != nil || !ok || string(value) != strconv.Itoa(workers) {
		t.Fatalf("serialized counter=%q ok=%v err=%v", value, ok, err)
	}

	called := false
	receipt, err := s.Transact("stable-id", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", func(ReadTx) ([]Mutation, error) {
		called = true
		return []Mutation{{Key: "once", Value: []byte("yes")}}, nil
	})
	if err != nil || receipt.Duplicate || !called {
		t.Fatalf("first transaction receipt=%+v called=%v err=%v", receipt, called, err)
	}
	called = false
	receipt, err = s.Transact("stable-id", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", func(ReadTx) ([]Mutation, error) {
		called = true
		return nil, nil
	})
	if err != nil || !receipt.Duplicate || called {
		t.Fatalf("retry receipt=%+v called=%v err=%v", receipt, called, err)
	}
	if _, err := s.Transact("stable-id", "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", func(ReadTx) ([]Mutation, error) {
		return nil, nil
	}); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("changed semantic request error=%v", err)
	}
}

func TestTransactCallbacksOverlapForIndependentKeys(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "store.wal"), testKey())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := s.Commit("seed-independent", []Mutation{
		{Key: "guild/a", Value: []byte("0")}, {Key: "guild/b", Value: []byte("0")},
	}); err != nil {
		t.Fatal(err)
	}

	ready := make(chan struct{}, 2)
	release := make(chan struct{})
	results := make(chan error, 2)
	for _, key := range []string{"guild/a", "guild/b"} {
		key := key
		go func() {
			_, err := s.Transact("increment-"+key, fmt.Sprintf("%064x", len(key)), func(tx ReadTx) ([]Mutation, error) {
				value, ok := tx.Get(key)
				if !ok {
					return nil, ErrCorrupt
				}
				ready <- struct{}{}
				<-release
				current, _ := strconv.Atoi(string(value))
				return []Mutation{{Key: key, Value: []byte(strconv.Itoa(current + 1))}}, nil
			})
			results <- err
		}()
	}
	for range 2 {
		select {
		case <-ready:
		case <-time.After(2 * time.Second):
			close(release)
			t.Fatal("independent transaction callbacks did not overlap")
		}
	}
	close(release)
	for range 2 {
		if err := <-results; err != nil {
			t.Fatalf("independent transaction error=%v", err)
		}
	}
	for _, key := range []string{"guild/a", "guild/b"} {
		value, ok, err := s.Get(key)
		if err != nil || !ok || string(value) != "1" {
			t.Fatalf("independent key %q=%q ok=%v err=%v", key, value, ok, err)
		}
	}
}

func TestTransactDetectsReadWriteAndScanPhantomConflicts(t *testing.T) {
	t.Run("read-write", func(t *testing.T) {
		s, err := Open(filepath.Join(t.TempDir(), "store.wal"), testKey())
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		if _, err := s.Commit("seed-counter", []Mutation{{Key: "counter", Value: []byte("0")}}); err != nil {
			t.Fatal(err)
		}
		ready := make(chan struct{}, 2)
		release := make(chan struct{})
		results := make(chan error, 2)
		for i := 0; i < 2; i++ {
			go func(i int) {
				var once sync.Once
				_, err := s.Transact(fmt.Sprintf("concurrent-%d", i), fmt.Sprintf("%064x", i+1), func(tx ReadTx) ([]Mutation, error) {
					value, ok := tx.Get("counter")
					if !ok {
						return nil, ErrCorrupt
					}
					once.Do(func() {
						ready <- struct{}{}
						<-release
					})
					current, _ := strconv.Atoi(string(value))
					return []Mutation{{Key: "counter", Value: []byte(strconv.Itoa(current + 1))}}, nil
				})
				results <- err
			}(i)
		}
		for range 2 {
			select {
			case <-ready:
			case <-time.After(2 * time.Second):
				close(release)
				t.Fatal("same-key transaction callbacks did not overlap")
			}
		}
		close(release)
		first, second := <-results, <-results
		if first != nil || second != nil {
			t.Fatalf("bounded retry outcomes: first=%v second=%v", first, second)
		}
		value, ok, err := s.Get("counter")
		if err != nil || !ok || string(value) != "2" {
			t.Fatalf("counter after conflict=%q ok=%v err=%v", value, ok, err)
		}
	})

	t.Run("scan-phantom", func(t *testing.T) {
		s, err := Open(filepath.Join(t.TempDir(), "store.wal"), testKey())
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		ready := make(chan struct{})
		release := make(chan struct{})
		result := make(chan error, 1)
		go func() {
			var once sync.Once
			_, err := s.Transact("scan-transaction", fmt.Sprintf("%064x", 9), func(tx ReadTx) ([]Mutation, error) {
				count, err := tx.ScanAllEach("member/", MaxLiveKeys, func(string, []byte) error { return nil })
				if err != nil {
					return nil, err
				}
				once.Do(func() {
					close(ready)
					<-release
				})
				return []Mutation{{Key: "summary/count", Value: []byte(strconv.Itoa(count))}}, nil
			})
			result <- err
		}()
		<-ready
		if _, err := s.Commit("insert-scan-phantom", []Mutation{{Key: "member/new", Value: []byte("x")}}); err != nil {
			close(release)
			t.Fatal(err)
		}
		close(release)
		if err := <-result; err != nil {
			t.Fatalf("scan phantom retry error=%v", err)
		}
		count, ok, err := s.Get("summary/count")
		if err != nil || !ok || string(count) != "1" {
			t.Fatalf("scan phantom summary=%q ok=%v err=%v", count, ok, err)
		}
	})
}

func TestTransactFullScanRetriesCommitBetweenValuePages(t *testing.T) {
	store, err := Open(filepath.Join(t.TempDir(), "full-scan-page-conflict.wal"), testKey())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	const initialMembers = maxScanPage + 1
	for start, batch := 0, 0; start < initialMembers; batch++ {
		end := min(start+maxMutations, initialMembers)
		mutations := make([]Mutation, 0, end-start)
		for i := start; i < end; i++ {
			mutations = append(mutations, Mutation{Key: fmt.Sprintf("member/%04d", i), Value: []byte("present")})
		}
		if _, err := store.Commit(fmt.Sprintf("full-scan-seed-%d", batch), mutations); err != nil {
			t.Fatalf("seed members %d-%d: %v", start, end, err)
		}
		start = end
	}

	started, release := make(chan struct{}), make(chan struct{})
	var attempts atomic.Int32
	var countGate atomic.Int32
	type result struct{ err error }
	done := make(chan result, 1)
	go func() {
		_, err := store.Transact("full-scan-page-conflict", fmt.Sprintf("%064x", 16), func(tx ReadTx) ([]Mutation, error) {
			attempt := attempts.Add(1)
			count, scanErr := tx.ScanAllEach("member/", MaxLiveKeys, func(string, []byte) error {
				if attempt == 1 && countGate.Add(1) == 1 {
					close(started)
					<-release
				}
				return nil
			})
			if scanErr != nil {
				return nil, scanErr
			}
			return []Mutation{{Key: "summary/member-count", Value: []byte(strconv.Itoa(count))}}, nil
		})
		done <- result{err: err}
	}()
	<-started
	if _, err := store.Commit("full-scan-insert-phantom", []Mutation{{Key: "member/new", Value: []byte("present")}}); err != nil {
		close(release)
		t.Fatal("insert concurrent member:", err)
	}
	close(release)
	if got := <-done; got.err != nil {
		t.Fatalf("full-scan transaction error=%v", got.err)
	}
	if got := attempts.Load(); got != 2 {
		t.Fatalf("transaction attempts=%d, want retry after the first scanned page", got)
	}
	value, exists, err := store.Get("summary/member-count")
	if err != nil || !exists || string(value) != strconv.Itoa(initialMembers+1) {
		t.Fatalf("committed member count=%q exists=%v err=%v", value, exists, err)
	}
}

func TestTransactReadsOneMVCCSnapshotAcrossGetAndScan(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "store.wal"), testKey())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := s.Commit("seed-mvcc", []Mutation{
		{Key: "counter", Value: []byte("old")},
		{Key: "members/a", Value: []byte("old")},
	}); err != nil {
		t.Fatal(err)
	}

	started := make(chan struct{})
	release := make(chan struct{})
	firstObservation := make(chan string, 1)
	var attempts atomic.Int32
	result := make(chan error, 1)
	go func() {
		_, err := s.Transact("mvcc-observer", fmt.Sprintf("%064x", 47), func(tx ReadTx) ([]Mutation, error) {
			attempt := attempts.Add(1)
			counter, exists := tx.Get("counter")
			if !exists {
				return nil, ErrCorrupt
			}
			if attempt == 1 {
				close(started)
				<-release
			}
			members, _, _, err := tx.Scan("members/", "", 10)
			if err != nil {
				return nil, err
			}
			member := "none"
			if len(members) != 0 {
				member = string(members[0].Value)
			}
			observation := fmt.Sprintf("%s:%d:%s", counter, len(members), member)
			if attempt == 1 {
				firstObservation <- observation
			}
			return []Mutation{{Key: "observed-snapshot", Value: []byte(observation)}}, nil
		})
		result <- err
	}()
	<-started
	if _, err := s.Commit("advance-mvcc", []Mutation{
		{Key: "counter", Value: []byte("new")},
		{Key: "members/a", Value: []byte("new")},
		{Key: "members/b", Value: []byte("added")},
	}); err != nil {
		close(release)
		t.Fatal(err)
	}
	close(release)
	if got := <-firstObservation; got != "old:1:old" {
		t.Fatalf("first attempt mixed transaction snapshot: got %q, want old:1:old", got)
	}
	if err := <-result; err != nil {
		t.Fatalf("MVCC transaction: %v", err)
	}
	if got := attempts.Load(); got != 2 {
		t.Fatalf("attempts=%d, want first stable snapshot rejected at commit and retried", got)
	}
	observed, exists, err := s.Get("observed-snapshot")
	if err != nil || !exists || string(observed) != "new:2:new" {
		t.Fatalf("committed observation=%q exists=%v err=%v", observed, exists, err)
	}
}

func TestTransactAbortsOverlongSnapshotAndRetriesSafely(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "store.wal"), testKey())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := s.Commit("seed-history-limit", []Mutation{{Key: "source", Value: []byte("old")}}); err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	release := make(chan struct{})
	var attempts atomic.Int32
	result := make(chan error, 1)
	go func() {
		_, err := s.Transact("history-limit-observer", fmt.Sprintf("%064x", 48), func(tx ReadTx) ([]Mutation, error) {
			attempt := attempts.Add(1)
			value, exists := tx.Get("source")
			if !exists {
				return nil, ErrCorrupt
			}
			if attempt == 1 {
				close(started)
				<-release
			}
			return []Mutation{{Key: "history-limit-result", Value: value}}, nil
		})
		result <- err
	}()
	<-started
	s.mu.Lock()
	s.historyBytes = maxMVCCHistoryBytes - 1
	s.mu.Unlock()
	if _, err := s.Commit("cross-history-limit", []Mutation{{Key: "source", Value: []byte("new")}}); err != nil {
		close(release)
		t.Fatal(err)
	}
	close(release)
	if err := <-result; err != nil {
		t.Fatalf("transaction did not retry after retained-history limit: %v", err)
	}
	if got := attempts.Load(); got != 2 {
		t.Fatalf("attempts=%d, want one safely aborted attempt plus retry", got)
	}
	value, exists, err := s.Get("history-limit-result")
	if err != nil || !exists || string(value) != "new" {
		t.Fatalf("committed value=%q exists=%v err=%v", value, exists, err)
	}
}

func TestTransactRetriesOnABAChangeEvenWhenValueIsRestored(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "store.wal"), testKey())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := s.Commit("seed-aba", []Mutation{{Key: "counter", Value: []byte("0")}}); err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	release := make(chan struct{})
	var attempts atomic.Int32
	result := make(chan error, 1)
	go func() {
		_, err := s.Transact("aba-observer", fmt.Sprintf("%064x", 44), func(tx ReadTx) ([]Mutation, error) {
			value, ok := tx.Get("counter")
			if !ok {
				return nil, ErrCorrupt
			}
			if attempts.Add(1) == 1 {
				close(started)
				<-release
			}
			return []Mutation{{Key: "observed", Value: value}}, nil
		})
		result <- err
	}()
	<-started
	if _, err := s.Commit("aba-away", []Mutation{{Key: "counter", Value: []byte("1")}}); err != nil {
		close(release)
		t.Fatal(err)
	}
	if _, err := s.Commit("aba-back", []Mutation{{Key: "counter", Value: []byte("0")}}); err != nil {
		close(release)
		t.Fatal(err)
	}
	close(release)
	if err := <-result; err != nil {
		t.Fatalf("ABA transaction error=%v", err)
	}
	if got := attempts.Load(); got != 2 {
		t.Fatalf("callback attempts=%d, want retry after ABA", got)
	}
}

func TestTransactRejectsMixedStartSequenceReads(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "store.wal"), testKey())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := s.Commit("seed-paired-values", []Mutation{
		{Key: "pair/a", Value: []byte("0")}, {Key: "pair/b", Value: []byte("0")},
	}); err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	release := make(chan struct{})
	var attempts atomic.Int32
	result := make(chan error, 1)
	go func() {
		_, err := s.Transact("consistent-pair", fmt.Sprintf("%064x", 45), func(tx ReadTx) ([]Mutation, error) {
			attempt := attempts.Add(1)
			a, ok := tx.Get("pair/a")
			if !ok {
				return nil, ErrCorrupt
			}
			if attempt == 1 {
				close(started)
				<-release
			}
			b, ok := tx.Get("pair/b")
			if !ok {
				return nil, ErrCorrupt
			}
			return []Mutation{{Key: "pair/observed", Value: []byte(string(a) + ":" + string(b))}}, nil
		})
		result <- err
	}()
	<-started
	if _, err := s.Commit("update-paired-values", []Mutation{
		{Key: "pair/a", Value: []byte("1")}, {Key: "pair/b", Value: []byte("1")},
	}); err != nil {
		close(release)
		t.Fatal(err)
	}
	close(release)
	if err := <-result; err != nil {
		t.Fatalf("consistent read transaction error=%v", err)
	}
	if got := attempts.Load(); got != 2 {
		t.Fatalf("callback attempts=%d, want retry after start-sequence change", got)
	}
	if value, ok, err := s.Get("pair/observed"); err != nil || !ok || string(value) != "1:1" {
		t.Fatalf("observed=%q exists=%v err=%v", value, ok, err)
	}
}

func TestTransactDetectsAbsentKeyInsertedThenDeleted(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "store.wal"), testKey())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	started := make(chan struct{})
	release := make(chan struct{})
	var attempts atomic.Int32
	result := make(chan error, 1)
	go func() {
		_, err := s.Transact("absent-key-observer", fmt.Sprintf("%064x", 46), func(tx ReadTx) ([]Mutation, error) {
			_, exists := tx.Get("slot/empty")
			if attempts.Add(1) == 1 {
				close(started)
				<-release
			}
			if exists {
				return nil, ErrCorrupt
			}
			return []Mutation{{Key: "observed-absent", Value: []byte("yes")}}, nil
		})
		result <- err
	}()
	<-started
	if _, err := s.Commit("temporary-insert", []Mutation{{Key: "slot/empty", Value: []byte("present")}}); err != nil {
		close(release)
		t.Fatal(err)
	}
	if _, err := s.Commit("temporary-delete", []Mutation{{Key: "slot/empty", Delete: true}}); err != nil {
		close(release)
		t.Fatal(err)
	}
	close(release)
	if err := <-result; err != nil {
		t.Fatalf("absent-key transaction error=%v", err)
	}
	if got := attempts.Load(); got != 2 {
		t.Fatalf("callback attempts=%d, want retry after insert/delete", got)
	}
}

func TestTransactBoundsConcurrentCallbacks(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "store.wal"), testKey())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	started := make(chan struct{}, maxActiveTransactions)
	release := make(chan struct{})
	results := make(chan error, maxActiveTransactions)
	for index := 0; index < maxActiveTransactions; index++ {
		index := index
		go func() {
			_, err := s.Transact(fmt.Sprintf("bounded-%d", index), fmt.Sprintf("%064x", index+100), func(ReadTx) ([]Mutation, error) {
				started <- struct{}{}
				<-release
				return []Mutation{{Key: fmt.Sprintf("bounded/%d", index), Value: []byte("ok")}}, nil
			})
			results <- err
		}()
	}
	for range maxActiveTransactions {
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			close(release)
			t.Fatal("not all bounded transaction callbacks started")
		}
	}
	called := false
	if _, err := s.Transact("over-bound", fmt.Sprintf("%064x", 999), func(ReadTx) ([]Mutation, error) {
		called = true
		return []Mutation{{Key: "over-bound", Value: []byte("bad")}}, nil
	}); !errors.Is(err, ErrLimit) {
		close(release)
		t.Fatalf("over-bound transaction error=%v", err)
	}
	if called {
		close(release)
		t.Fatal("over-bound transaction callback ran")
	}
	close(release)
	for range maxActiveTransactions {
		if err := <-results; err != nil {
			t.Fatalf("bounded transaction error=%v", err)
		}
	}
}

func TestTransactValidatesReadSetBeforeReturningCallbackError(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "store.wal"), testKey())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := s.Commit("seed-gate", []Mutation{{Key: "gate", Value: []byte("closed")}}); err != nil {
		t.Fatal(err)
	}

	ready := make(chan struct{})
	release := make(chan struct{})
	result := make(chan error, 1)
	var attempts atomic.Int32
	go func() {
		_, err := s.Transact("gate-operation", fmt.Sprintf("%064x", 31), func(tx ReadTx) ([]Mutation, error) {
			attempt := attempts.Add(1)
			value, ok := tx.Get("gate")
			if !ok {
				return nil, ErrCorrupt
			}
			if attempt == 1 {
				close(ready)
				<-release
			}
			if string(value) == "closed" {
				return nil, errors.New("gate is closed")
			}
			return []Mutation{{Key: "result", Value: []byte("opened")}}, nil
		})
		result <- err
	}()
	<-ready
	if _, err := s.Commit("open-gate", []Mutation{{Key: "gate", Value: []byte("open")}}); err != nil {
		close(release)
		t.Fatal(err)
	}
	close(release)
	if err := <-result; err != nil {
		t.Fatalf("transaction did not retry from a stale callback error: %v", err)
	}
	if got := attempts.Load(); got != 2 {
		t.Fatalf("callback attempts=%d, want 2", got)
	}
	if value, ok, err := s.Get("result"); err != nil || !ok || string(value) != "opened" {
		t.Fatalf("result=%q ok=%v err=%v", value, ok, err)
	}
}

func TestTransactCallbackErrorReturnsPriorConcurrentReceipt(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "store.wal"), testKey())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := s.Commit("seed-duplicate", []Mutation{{Key: "state", Value: []byte("before")}}); err != nil {
		t.Fatal(err)
	}

	ready := make(chan struct{})
	release := make(chan struct{})
	result := make(chan struct {
		receipt Receipt
		err     error
	}, 1)
	go func() {
		receipt, err := s.Transact("concurrent-id", fmt.Sprintf("%064x", 32), func(tx ReadTx) ([]Mutation, error) {
			if _, ok := tx.Get("state"); !ok {
				return nil, ErrCorrupt
			}
			close(ready)
			<-release
			return nil, errors.New("business precondition failed")
		})
		result <- struct {
			receipt Receipt
			err     error
		}{receipt, err}
	}()
	<-ready
	committed, err := s.Transact("concurrent-id", fmt.Sprintf("%064x", 32), func(ReadTx) ([]Mutation, error) {
		return []Mutation{{Key: "state", Value: []byte("after")}}, nil
	})
	if err != nil || committed.Duplicate {
		close(release)
		t.Fatalf("initial commit receipt=%+v err=%v", committed, err)
	}
	close(release)
	duplicate := <-result
	if duplicate.err != nil || !duplicate.receipt.Duplicate || duplicate.receipt.Sequence != committed.Sequence {
		t.Fatalf("concurrent retry receipt=%+v err=%v; want committed duplicate", duplicate.receipt, duplicate.err)
	}
}

func TestTransactBoundsTrackedReadsAndScans(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "store.wal"), testKey())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	t.Run("read-keys", func(t *testing.T) {
		_, err := s.Transact("too-many-reads", fmt.Sprintf("%064x", 10), func(tx ReadTx) ([]Mutation, error) {
			for i := 0; i <= maxTrackedReadKeys; i++ {
				tx.Get(fmt.Sprintf("read/%d", i))
			}
			return []Mutation{{Key: "must-not-commit", Value: []byte("x")}}, nil
		})
		if !errors.Is(err, ErrLimit) {
			t.Fatalf("read-set limit error=%v", err)
		}
		if _, exists, err := s.Get("must-not-commit"); err != nil || exists {
			t.Fatalf("read-set overflow wrote data: exists=%v err=%v", exists, err)
		}
	})
	t.Run("scan-queries", func(t *testing.T) {
		_, err := s.Transact("too-many-scans", fmt.Sprintf("%064x", 11), func(tx ReadTx) ([]Mutation, error) {
			for i := 0; i <= maxTrackedScans; i++ {
				if _, _, _, err := tx.Scan("", "", 1); err != nil {
					return nil, err
				}
			}
			return []Mutation{{Key: "must-not-commit", Value: []byte("x")}}, nil
		})
		if !errors.Is(err, ErrLimit) {
			t.Fatalf("scan-tracking limit error=%v", err)
		}
		if _, exists, err := s.Get("must-not-commit"); err != nil || exists {
			t.Fatalf("scan-tracking overflow wrote data: exists=%v err=%v", exists, err)
		}
	})
	t.Run("oversized-key", func(t *testing.T) {
		_, err := s.Transact("too-long-read-key", fmt.Sprintf("%064x", 12), func(tx ReadTx) ([]Mutation, error) {
			tx.Get(strings.Repeat("x", maxKeyBytes+1))
			return []Mutation{{Key: "must-not-commit", Value: []byte("x")}}, nil
		})
		if !errors.Is(err, ErrLimit) {
			t.Fatalf("oversized read-key error=%v", err)
		}
	})
	t.Run("ignored-invalid-scan", func(t *testing.T) {
		_, err := s.Transact("ignored-invalid-scan", fmt.Sprintf("%064x", 13), func(tx ReadTx) ([]Mutation, error) {
			_, _, _, _ = tx.Scan("", "", maxScanPage+1)
			return []Mutation{{Key: "must-not-commit", Value: []byte("x")}}, nil
		})
		if !errors.Is(err, ErrLimit) {
			t.Fatalf("ignored invalid-scan error=%v", err)
		}
	})
}

func TestFullScanPagesShareTheTransactionScanBudget(t *testing.T) {
	tracker := &readTracker{}
	if err := tracker.observeFullScan(maxTrackedScans - 1); err != nil {
		t.Fatalf("record full scan pages: %v", err)
	}
	tracker.observeScan()
	if err := tracker.failure(); err != nil {
		t.Fatalf("scan budget rejected exactly %d pages: %v", maxTrackedScans, err)
	}
	tracker.observeScan()
	if err := tracker.failure(); !errors.Is(err, ErrLimit) {
		t.Fatalf("scan budget overflow error=%v, want ErrLimit", err)
	}

	overflow := &readTracker{}
	if err := overflow.observeFullScan(maxTrackedScans + 1); !errors.Is(err, ErrLimit) {
		t.Fatalf("oversized full-scan page budget error=%v, want ErrLimit", err)
	}
}

func TestCrossProcessStoreLock(t *testing.T) {
	path := filepath.Join(t.TempDir(), "locked.wal")
	owner, err := Open(path, testKey())
	if err != nil {
		t.Fatal(err)
	}
	if output := runLockHelper(t, path); !strings.Contains(output, "RESULT=LOCKED") {
		_ = owner.Close()
		t.Fatalf("second process did not observe owner lock: %q", output)
	}
	if err := owner.Close(); err != nil {
		t.Fatal(err)
	}
	if output := runLockHelper(t, path); !strings.Contains(output, "RESULT=ACQUIRED") {
		t.Fatalf("second process could not open store after owner closed: %q", output)
	}
}

func TestHardlinkAliasCannotOpenConcurrentStoreWriter(t *testing.T) {
	directory := t.TempDir()
	path := filepath.Join(directory, "primary.wal")
	alias := filepath.Join(directory, "alias.wal")
	owner, err := Open(path, testKey())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Link(path, alias); err != nil {
		_ = owner.Close()
		t.Fatalf("create same-volume hard-link alias: %v", err)
	}
	if _, err := Open(alias, testKey()); !errors.Is(err, ErrStoreLocked) {
		_ = owner.Close()
		t.Fatalf("open through hard-link alias error=%v, want ErrStoreLocked", err)
	}
	if err := owner.Close(); err != nil {
		t.Fatal(err)
	}
	viaAlias, err := Open(alias, testKey())
	if err != nil {
		t.Fatalf("open alias after releasing original writer: %v", err)
	}
	if err := viaAlias.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestProcessCrashPreservesAcknowledgedCommit(t *testing.T) {
	path := filepath.Join(t.TempDir(), "crash-recovery.wal")
	command := exec.Command(os.Args[0], "-test.run=^TestProcessCrashHelper$")
	command.Env = append(os.Environ(), "NEKODB_CRASH_HELPER=1", "NEKODB_CRASH_PATH="+path)
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("crash helper failed: %v; output=%q", err, output)
	}
	if !strings.Contains(string(output), "ACKNOWLEDGED_SEQUENCE=1") {
		t.Fatalf("crash helper did not acknowledge its durable commit: %q", output)
	}

	reopened, err := Open(path, testKey())
	if err != nil {
		t.Fatalf("reopen after abrupt process exit: %v", err)
	}
	defer reopened.Close()
	for key, want := range map[string]string{"wallet/guild-1/user-1": "125", "ledger/entry-1": "credited"} {
		value, exists, err := reopened.Get(key)
		if err != nil || !exists || string(value) != want {
			t.Fatalf("recovered %s=%q exists=%v err=%v, want %q", key, value, exists, err, want)
		}
	}
	replay, err := reopened.Commit("crash-acknowledged-transaction", []Mutation{
		{Key: "wallet/guild-1/user-1", Value: []byte("125")},
		{Key: "ledger/entry-1", Value: []byte("credited")},
	})
	if err != nil || !replay.Duplicate || replay.Sequence != 1 {
		t.Fatalf("replay after abrupt process exit=%+v err=%v", replay, err)
	}
}

// TestProcessCrashHelper exits immediately after Commit has synced and
// acknowledged the transaction. The parent process then verifies recovery and
// idempotent replay without relying on the child's deferred cleanup.
func TestProcessCrashHelper(t *testing.T) {
	if os.Getenv("NEKODB_CRASH_HELPER") != "1" {
		return
	}
	store, err := Open(os.Getenv("NEKODB_CRASH_PATH"), testKey())
	if err != nil {
		fmt.Fprintln(os.Stderr, "OPEN_FAILED")
		os.Exit(2)
	}
	receipt, err := store.Commit("crash-acknowledged-transaction", []Mutation{
		{Key: "wallet/guild-1/user-1", Value: []byte("125")},
		{Key: "ledger/entry-1", Value: []byte("credited")},
	})
	if err != nil || receipt.Sequence != 1 || receipt.Duplicate {
		fmt.Fprintln(os.Stderr, "COMMIT_FAILED")
		os.Exit(3)
	}
	fmt.Println("ACKNOWLEDGED_SEQUENCE=1")
	os.Exit(0)
}

func TestProcessCrashDuringWALAppendFailsClosed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "partial-crash.wal")
	store, err := Open(path, testKey())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit("crash-before-partial-frame", []Mutation{{Key: "confirmed", Value: []byte("preserve")}}); err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	command := exec.Command(os.Args[0], "-test.run=^TestProcessCrashDuringWALAppendHelper$")
	command.Env = append(os.Environ(), "NEKODB_PARTIAL_CRASH_HELPER=1", "NEKODB_CRASH_PATH="+path)
	output, err := command.CombinedOutput()
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() != 78 || !strings.Contains(string(output), "PARTIAL_WAL_FRAME_WRITTEN") {
		t.Fatalf("partial-append helper did not exit at its failpoint: err=%v output=%q", err, output)
	}
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Open(path, testKey()); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("reopen after partial WAL append error=%v, want ErrCorrupt", err)
	}
	_, err = OpenReadOnly(path, testKey())
	var tail *IncompleteWALTailError
	if !errors.As(err, &tail) || !errors.Is(err, ErrCorrupt) || tail.LastVerifiedSequence != 1 {
		t.Fatalf("read-only diagnosis after process exit: %v", err)
	}
	after, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if after.Size() != before.Size() {
		t.Fatalf("failed recovery changed WAL size from %d to %d", before.Size(), after.Size())
	}
}

func TestProcessCrashDuringWALAppendHelper(t *testing.T) {
	if os.Getenv("NEKODB_PARTIAL_CRASH_HELPER") != "1" {
		return
	}
	store, err := Open(os.Getenv("NEKODB_CRASH_PATH"), testKey())
	if err != nil {
		fmt.Fprintln(os.Stderr, "OPEN_FAILED")
		os.Exit(2)
	}
	store.appendFrameForTest = func(frame []byte) error {
		partial := len(frame) / 2
		written, err := store.file.Write(frame[:partial])
		if err != nil || written != partial {
			fmt.Fprintln(os.Stderr, "PARTIAL_APPEND_FAILED")
			os.Exit(3)
		}
		fmt.Println("PARTIAL_WAL_FRAME_WRITTEN")
		os.Exit(78)
		return nil
	}
	_, _ = store.Commit("unacknowledged-partial-transaction", []Mutation{{Key: "unconfirmed", Value: bytes.Repeat([]byte("x"), 4096)}})
	os.Exit(4)
}

func TestConcurrentFirstOpenPublishesOneCompleteStore(t *testing.T) {
	path := filepath.Join(t.TempDir(), "concurrent.wal")
	const workers = 12
	start := make(chan struct{})
	stores := make(chan *Store, workers)
	errs := make(chan error, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			store, err := Open(path, testKey())
			if err != nil {
				errs <- err
				return
			}
			stores <- store
		}()
	}
	close(start)
	wg.Wait()
	close(stores)
	close(errs)

	var winner *Store
	for store := range stores {
		if winner != nil {
			_ = store.Close()
			t.Fatal("concurrent first opens acquired the same store more than once")
		}
		winner = store
	}
	if winner == nil {
		t.Fatal("no concurrent opener acquired the new store")
	}
	for err := range errs {
		if !errors.Is(err, ErrStoreLocked) {
			t.Fatalf("concurrent opener returned unexpected error: %v", err)
		}
	}
	if _, err := winner.Commit("first-commit", []Mutation{{Key: "ready", Value: []byte("complete")}}); err != nil {
		t.Fatalf("published store is not writable: %v", err)
	}
	if err := winner.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(path, testKey())
	if err != nil {
		t.Fatalf("published store did not reopen: %v", err)
	}
	defer reopened.Close()
	if value, ok, err := reopened.Get("ready"); err != nil || !ok || string(value) != "complete" {
		t.Fatalf("reopened store value=%q exists=%v err=%v", value, ok, err)
	}
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 2 || entries[0].Name() != filepath.Base(path) || entries[1].Name() != filepath.Base(path)+".lock" {
		t.Fatalf("unexpected files remain after successful open: %v", entries)
	}
}

func TestCrossProcessStoreLockHelper(t *testing.T) {
	if os.Getenv("NEKODB_LOCK_HELPER") != "1" {
		return
	}
	path := os.Getenv("NEKODB_LOCK_PATH")
	store, err := Open(path, testKey())
	if errors.Is(err, ErrStoreLocked) {
		fmt.Println("RESULT=LOCKED")
		return
	}
	if err != nil {
		fmt.Println("RESULT=ERROR")
		return
	}
	_ = store.Close()
	fmt.Println("RESULT=ACQUIRED")
}

func runLockHelper(t *testing.T, path string) string {
	t.Helper()
	command := exec.Command(os.Args[0], "-test.run=^TestCrossProcessStoreLockHelper$")
	command.Env = append(os.Environ(), "NEKODB_LOCK_HELPER=1", "NEKODB_LOCK_PATH="+path)
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("cross-process lock helper failed: %v; output=%q", err, output)
	}
	return string(output)
}
