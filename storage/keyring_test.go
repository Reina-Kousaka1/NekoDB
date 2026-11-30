package storage

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func keyringTestKey(fill byte) []byte {
	return bytes.Repeat([]byte{fill}, 32)
}

func TestKeyringCreatesAndReopensStoreByAuthenticatedKeyID(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "keyed.wal")
	keys := map[string][]byte{"rotation-2026-01": keyringTestKey(0x31), "rotation-2026-02": keyringTestKey(0x72)}
	ring, err := NewKeyring("rotation-2026-01", keys, "")
	if err != nil {
		t.Fatal(err)
	}
	store, err := OpenWithKeyring(path, ring)
	if err != nil {
		t.Fatal(err)
	}
	if got := store.KeyID(); got != "rotation-2026-01" {
		t.Fatalf("key ID = %q", got)
	}
	if _, err := store.Commit("first", []Mutation{{Key: "wallet/1", Value: []byte("42")}}); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	rotatedRing, err := NewKeyring("rotation-2026-02", keys, "")
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenWithKeyring(path, rotatedRing)
	if err != nil {
		t.Fatal(err)
	}
	if got := reopened.KeyID(); got != "rotation-2026-01" {
		t.Fatalf("reopened key ID = %q", got)
	}
	if value, ok, err := reopened.Get("wallet/1"); err != nil || !ok || string(value) != "42" {
		t.Fatalf("wallet=%q exists=%v err=%v", value, ok, err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}

	wrongRing, err := NewKeyring("rotation-2026-02", map[string][]byte{"rotation-2026-02": keys["rotation-2026-02"]}, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := OpenWithKeyring(path, wrongRing); !errors.Is(err, ErrUnknownKeyID) {
		t.Fatalf("missing historical key error = %v", err)
	}
}

func TestKeyringLegacyFormatRequiresExplicitLegacyKey(t *testing.T) {
	path := filepath.Join(t.TempDir(), "legacy.wal")
	legacyKey := keyringTestKey(0x44)
	store, err := Open(path, legacyKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit("legacy", []Mutation{{Key: "a", Value: []byte("b")}}); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	withoutLegacy, err := NewKeyring("current", map[string][]byte{"current": keyringTestKey(0x55)}, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := OpenWithKeyring(path, withoutLegacy); !errors.Is(err, ErrUnknownKeyID) {
		t.Fatalf("opening old store without legacy ID returned %v", err)
	}
	withLegacy, err := NewKeyring("current", map[string][]byte{"current": keyringTestKey(0x55), "legacy": legacyKey}, "legacy")
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenWithKeyring(path, withLegacy)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if _, ok, err := reopened.Get("a"); err != nil || !ok {
		t.Fatalf("legacy value exists=%v err=%v", ok, err)
	}
}

func TestKeyringCopiesInputKeysAndSupportsReadOnlyOpen(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "readonly.wal")
	inputKey := keyringTestKey(0x5a)
	ring, err := NewKeyring("readonly-1", map[string][]byte{"readonly-1": inputKey}, "")
	if err != nil {
		t.Fatal(err)
	}
	clear(inputKey)
	store, err := OpenWithKeyring(path, ring)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit("readonly-data", []Mutation{{Key: "k", Value: []byte("v")}}); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	readOnly, err := OpenReadOnlyWithKeyring(path, ring)
	if err != nil {
		t.Fatal(err)
	}
	defer readOnly.Close()
	if value, ok, err := readOnly.Get("k"); err != nil || !ok || string(value) != "v" {
		t.Fatalf("value=%q exists=%v err=%v", value, ok, err)
	}
	if _, err := readOnly.Commit("forbidden", []Mutation{{Key: "x", Value: []byte("y")}}); !errors.Is(err, ErrReadOnly) {
		t.Fatalf("read-only commit error = %v", err)
	}
}

func TestKeyIDCheckpointAndCompactKeepKeyID(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "active.wal")
	key := keyringTestKey(0x62)
	ring, err := NewKeyring("stable-1", map[string][]byte{"stable-1": key}, "")
	if err != nil {
		t.Fatal(err)
	}
	store, err := OpenWithKeyring(path, ring)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit("wallet", []Mutation{{Key: "wallet", Value: []byte("99")}}); err != nil {
		t.Fatal(err)
	}
	checkpointPath := filepath.Join(dir, "checkpoint.wal")
	if _, err := store.CreateCheckpoint(checkpointPath, key); err != nil {
		t.Fatal(err)
	}
	checkpoint, err := OpenWithKeyring(checkpointPath, ring)
	if err != nil {
		t.Fatal(err)
	}
	if checkpoint.KeyID() != "stable-1" {
		t.Fatalf("checkpoint key ID = %q", checkpoint.KeyID())
	}
	if err := checkpoint.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Compact(key); err != nil {
		t.Fatal(err)
	}
	if store.KeyID() != "stable-1" {
		t.Fatalf("compacted store key ID = %q", store.KeyID())
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenWithKeyring(path, ring)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if value, ok, err := reopened.Get("wallet"); err != nil || !ok || string(value) != "99" {
		t.Fatalf("wallet=%q exists=%v err=%v", value, ok, err)
	}
}

func TestKeyIDCompactBackupRestoresAndReopensWithKeyring(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "source.wal")
	key := keyringTestKey(0x29)
	ring, err := NewKeyring("backup-key-1", map[string][]byte{"backup-key-1": key}, "")
	if err != nil {
		t.Fatal(err)
	}
	store, err := OpenWithKeyring(path, ring)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit("backed-up", []Mutation{{Key: "profile/7", Value: []byte("synthetic")}}); err != nil {
		t.Fatal(err)
	}
	backupPath := filepath.Join(dir, "standalone.backup")
	if _, err := store.CreateCompactBackup(backupPath, key); err != nil {
		t.Fatal(err)
	}
	backupKeyID, err := BackupKeyID(backupPath)
	if err != nil || backupKeyID != "backup-key-1" {
		t.Fatalf("backup key ID=%q err=%v", backupKeyID, err)
	}
	truncatedPath := filepath.Join(dir, "truncated.backup")
	backupBytes, err := os.ReadFile(backupPath)
	if err != nil {
		t.Fatal("read test backup:", err)
	}
	if err := os.WriteFile(truncatedPath, backupBytes[:backupCoreSize+backupTrailerSize], 0o600); err != nil {
		t.Fatal("write truncated test backup:", err)
	}
	if _, err := BackupKeyID(truncatedPath); !errors.Is(err, ErrBackupCorrupt) {
		t.Fatalf("BackupKeyID accepted truncated artifact: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	restoredPath := filepath.Join(dir, "restored.wal")
	if _, err := RestoreBackup(backupPath, restoredPath, key); err != nil {
		t.Fatal(err)
	}
	restored, err := OpenWithKeyring(restoredPath, ring)
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	if restored.KeyID() != "backup-key-1" {
		t.Fatalf("restored key ID = %q", restored.KeyID())
	}
	if value, ok, err := restored.Get("profile/7"); err != nil || !ok || string(value) != "synthetic" {
		t.Fatalf("profile=%q exists=%v err=%v", value, ok, err)
	}
}

func TestKeyringRejectsMalformedAndTamperedKeyIDHeader(t *testing.T) {
	if _, err := NewKeyring("bad/id", map[string][]byte{"bad/id": keyringTestKey(1)}, ""); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("invalid ID error = %v", err)
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "tampered.wal")
	key := keyringTestKey(2)
	ring, err := NewKeyring("valid-id", map[string][]byte{"valid-id": key, "valid-ie": key}, "")
	if err != nil {
		t.Fatal(err)
	}
	store, err := OpenWithKeyring(path, ring)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[headerCoreSize+1+len("valid-id")-1] = 'e'
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenWithKeyring(path, ring); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("tampered ID returned %v", err)
	}
}
