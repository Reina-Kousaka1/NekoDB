package storage

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/internal/securefile"
)

func TestExpiringReceiptsRequireCheckpointAndSurviveRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store.wal")
	store, err := Open(path, testKey())
	if err != nil {
		t.Fatal(err)
	}

	digestBytes := sha256.Sum256([]byte("audit-event"))
	digest := hex.EncodeToString(digestBytes[:])
	build := func(value string) func(ReadTx) ([]Mutation, error) {
		return func(ReadTx) ([]Mutation, error) {
			return []Mutation{{Key: "audit/guild/message", Value: []byte(value)}}, nil
		}
	}
	if _, err := store.TransactWithReceiptTTL("event-1", digest, time.Second, build("first")); !errors.Is(err, ErrReceiptRetentionRequiresCheckpoint) {
		t.Fatalf("uncompacted store TTL error=%v", err)
	}
	if _, err := store.Compact(testKey()); err != nil {
		t.Fatalf("upgrade to checkpoint-v3: %v", err)
	}
	first, err := store.TransactWithReceiptTTL("event-1", digest, time.Second, build("first"))
	if err != nil || first.Sequence != 1 || first.Duplicate {
		t.Fatalf("first expiring transaction=%+v err=%v", first, err)
	}
	replay, err := store.TransactWithReceiptTTL("event-1", digest, time.Second, build("changed"))
	if err != nil || !replay.Duplicate || replay.Sequence != first.Sequence {
		t.Fatalf("live retry=%+v err=%v", replay, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(1100 * time.Millisecond)

	store, err = Open(path, testKey())
	if err != nil {
		t.Fatalf("reopen after receipt expiry: %v", err)
	}
	if _, found, err := store.Receipt("event-1"); err != nil || found {
		t.Fatalf("expired receipt found=%v err=%v", found, err)
	}
	reused, err := store.TransactWithReceiptTTL("event-1", digest, time.Second, build("second"))
	if err != nil || reused.Duplicate || reused.Sequence != first.Sequence+1 {
		t.Fatalf("expired key reuse=%+v err=%v", reused, err)
	}
	if value, found, err := store.Get("audit/guild/message"); err != nil || !found || string(value) != "second" {
		t.Fatalf("post-expiry state=%q found=%v err=%v", value, found, err)
	}
	if _, err := store.Compact(testKey()); err != nil {
		t.Fatalf("compact after receipt expiry: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	store, err = Open(path, testKey())
	if err != nil {
		t.Fatalf("reopen compacted store: %v", err)
	}
	defer store.Close()
	duplicate, err := store.TransactWithReceiptTTL("event-1", digest, time.Second, build("changed again"))
	if err != nil || !duplicate.Duplicate || duplicate.Sequence != reused.Sequence {
		t.Fatalf("retained receipt after checkpoint=%+v err=%v", duplicate, err)
	}
	if value, found, err := store.Get("audit/guild/message"); err != nil || !found || string(value) != "second" {
		t.Fatalf("checkpoint state=%q found=%v err=%v", value, found, err)
	}
}

func TestExpiringReceiptBoundsAndDigestConflict(t *testing.T) {
	path := filepath.Join(t.TempDir(), "receipt-bounds.wal")
	store, err := Open(path, testKey())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if _, err := store.Compact(testKey()); err != nil {
		t.Fatal(err)
	}

	build := func(ReadTx) ([]Mutation, error) {
		return []Mutation{{Key: "audit/event", Value: []byte("recorded")}}, nil
	}
	digestBytes := sha256.Sum256([]byte("audit-event"))
	digest := hex.EncodeToString(digestBytes[:])
	for _, ttl := range []time.Duration{0, minReceiptTTL - 1, maxReceiptTTL + 1} {
		if _, err := store.TransactWithReceiptTTL("event-1", digest, ttl, build); !errors.Is(err, ErrInvalidReceiptTTL) {
			t.Errorf("TTL %s error=%v, want ErrInvalidReceiptTTL", ttl, err)
		}
	}
	if _, err := store.TransactWithReceiptTTL("event-1", digest, time.Minute, build); err != nil {
		t.Fatal(err)
	}
	differentRequest := sha256.Sum256([]byte("different request"))
	if _, err := store.TransactWithReceiptTTL("event-1", hex.EncodeToString(differentRequest[:]), time.Minute, build); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("different request digest error=%v, want ErrIdempotencyConflict", err)
	}
}

func TestPermanentAndExpiringReceiptsAcrossRestartAndCompaction(t *testing.T) {
	path := filepath.Join(t.TempDir(), "receipt-lifecycle.wal")
	store, err := Open(path, testKey())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if _, err := store.Compact(testKey()); err != nil {
		t.Fatal(err)
	}
	digestBytes := sha256.Sum256([]byte("business-event"))
	digest := hex.EncodeToString(digestBytes[:])
	build := func(ReadTx) ([]Mutation, error) {
		return []Mutation{{Key: "wallet", Value: []byte("100")}}, nil
	}
	permanent, err := store.Transact("economy-claim", digest, build)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.TransactWithReceiptTTL("audit-event", digest, time.Second, func(ReadTx) ([]Mutation, error) {
		return []Mutation{{Key: "audit/value", Value: []byte("recorded")}}, nil
	}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(1100 * time.Millisecond)
	for _, compact := range []bool{false, true} {
		if compact {
			if _, err := store.Compact(testKey()); err != nil {
				t.Fatal(err)
			}
		}
		if err := store.Close(); err != nil {
			t.Fatal(err)
		}
		reopened, err := Open(path, testKey())
		if err != nil {
			t.Fatal(err)
		}
		store = reopened
		replayed, err := store.Transact("economy-claim", digest, func(ReadTx) ([]Mutation, error) {
			t.Fatal("permanent retry callback ran again")
			return nil, nil
		})
		if err != nil || !replayed.Duplicate || replayed.Sequence != permanent.Sequence {
			t.Fatalf("permanent receipt replay=%+v err=%v (compacted=%t)", replayed, err, compact)
		}
		if _, found, err := store.Receipt("audit-event"); err != nil || found {
			t.Fatalf("expired receipt found=%v err=%v (compacted=%t)", found, err, compact)
		}
		if value, found, err := store.Get("audit/value"); err != nil || !found || string(value) != "recorded" {
			t.Fatalf("committed value changed after receipt expiry: %q, %v, %v", value, found, err)
		}
	}
}

func TestLegacyV2CheckpointStillOpens(t *testing.T) {
	path := filepath.Join(t.TempDir(), "legacy-v2.wal")
	key := testKey()
	var databaseID [16]byte
	for i := range databaseID {
		databaseID[i] = byte(i + 1)
	}
	mutation := []Mutation{{Key: "legacy/value", Value: []byte("preserved")}}
	mutationDigest, err := digestMutations(mutation)
	if err != nil {
		t.Fatal(err)
	}
	requestBytes := sha256.Sum256([]byte("legacy request"))
	requestDigest := hex.EncodeToString(requestBytes[:])
	checkpointID := "00112233445566778899aabbccddeeff"
	payload := checkpointPayload{CheckpointID: checkpointID, DatabaseID: hex.EncodeToString(databaseID[:]), Sequence: 1,
		Values: []checkpointValue{{Key: "legacy/value", Value: []byte("preserved")}},
		Receipts: []checkpointReceipt{{ID: "legacy-id", RequestDigest: requestDigest,
			Receipt: Receipt{ID: "legacy-id", Sequence: 1, Digest: mutationDigest}}}}
	plaintext, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	header, err := makeStoreHeader(key, databaseID, legacyCheckpointVersion)
	if err != nil {
		t.Fatal(err)
	}
	aead, err := newCheckpointAEAD(key, databaseID[:], legacyCheckpointVersion)
	if err != nil {
		t.Fatal(err)
	}
	var prefix [checkpointPrefixSize]byte
	copy(prefix[:8], checkpointMagic[:])
	binary.BigEndian.PutUint64(prefix[8:16], 1)
	binary.BigEndian.PutUint32(prefix[16:20], uint32(len(plaintext)+aead.Overhead()))
	nonce := bytes.Repeat([]byte{0x7a}, checkpointNonceSize)
	copy(prefix[20:], nonce)
	ciphertext := aead.Seal(nil, nonce, plaintext, checkpointAAD(header, prefix[:20]))
	artifact := append(append(append([]byte(nil), header...), prefix[:]...), ciphertext...)
	legacyFile, err := securefile.CreatePrivateTemp(filepath.Dir(path), ".legacy-v2-")
	if err != nil {
		t.Fatal("create private legacy checkpoint fixture:", err)
	}
	legacyTempPath := legacyFile.Name()
	if _, err := legacyFile.Write(artifact); err != nil {
		_ = legacyFile.Close()
		_ = os.Remove(legacyTempPath)
		t.Fatal("write legacy checkpoint fixture:", err)
	}
	if err := legacyFile.Sync(); err != nil {
		_ = legacyFile.Close()
		_ = os.Remove(legacyTempPath)
		t.Fatal("sync legacy checkpoint fixture:", err)
	}
	if err := legacyFile.Close(); err != nil {
		_ = os.Remove(legacyTempPath)
		t.Fatal("close legacy checkpoint fixture:", err)
	}
	if err := os.Rename(legacyTempPath, path); err != nil {
		_ = os.Remove(legacyTempPath)
		t.Fatal("publish legacy checkpoint fixture:", err)
	}

	store, err := Open(path, key)
	if err != nil {
		t.Fatalf("open legacy v2 checkpoint: %v", err)
	}
	defer store.Close()
	if store.format != legacyCheckpointVersion {
		t.Fatalf("opened format=%d, want legacy v2=%d", store.format, legacyCheckpointVersion)
	}
	if value, found, err := store.Get("legacy/value"); err != nil || !found || string(value) != "preserved" {
		t.Fatalf("legacy value=%q found=%v err=%v", value, found, err)
	}
	if receipt, found, err := store.Receipt("legacy-id"); err != nil || !found || receipt.Sequence != 1 {
		t.Fatalf("legacy receipt=%+v found=%v err=%v", receipt, found, err)
	}
}
