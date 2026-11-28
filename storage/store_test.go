package storage

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
)

func testKey() []byte { return bytes.Repeat([]byte{0x5a}, 32) }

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
	stats, err := s.Stats()
	if err != nil || !stats.Ready || stats.Sequence != 1 || stats.LiveKeys != 3 || stats.Receipts != 1 || stats.WALBytes <= 0 {
		t.Fatalf("stats=%+v err=%v", stats, err)
	}
	if _, _, _, err := s.Scan("", "", maxScanPage+1); !errors.Is(err, ErrLimit) {
		t.Fatalf("oversized scan page error=%v", err)
	}
}

func TestTransactSerializesReadModifyWriteAndScopesIdempotency(t *testing.T) {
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
			_, err := s.Transact(id, fmt.Sprintf("%064x", i+1), func(tx ReadTx) ([]Mutation, error) {
				var value int
				if raw, ok := tx.Get("counter"); ok {
					value, _ = strconv.Atoi(string(raw))
				}
				return []Mutation{{Key: "counter", Value: []byte(strconv.Itoa(value + 1))}}, nil
			})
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
