package main

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/command"
	"github.com/Reina-Kousaka1/NekoDB/document"
	"github.com/Reina-Kousaka1/NekoDB/economy"
	"github.com/Reina-Kousaka1/NekoDB/internal/securefile"
	"github.com/Reina-Kousaka1/NekoDB/storage"
)

func TestOfflineIndexRebuildPublishesVerifiedGenerationAndRetainsSource(t *testing.T) {
	root := t.TempDir()
	key := []byte("0123456789abcdef0123456789abcdef")
	keyPath := filepath.Join(root, "test.key")
	if err := securefile.WritePrivateNew(keyPath, key); err != nil {
		t.Fatal(err)
	}
	t.Setenv("NEKODB_MASTER_KEY_FILE", keyPath)
	sourcePath := filepath.Join(root, "source.wal")
	store, err := storage.Open(sourcePath, key)
	if err != nil {
		t.Fatal(err)
	}
	profiles, err := document.Open(store, "profiles", []document.Index{{Field: "guild_id"}, {Field: "discord_id", Unique: true}})
	if err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		body := []byte(`{"guild_id":"guild-1","discord_id":"user-` + string(rune('1'+i)) + `","ribbons":100}`)
		if _, err := profiles.Put("profile-"+string(rune('1'+i)), "user-"+string(rune('1'+i)), body); err != nil {
			_ = store.Close()
			t.Fatal(err)
		}
	}
	var indexKey string
	if err := store.View(func(tx storage.ReadTx) error {
		entries, _, _, err := tx.Scan("_idx/profiles/guild_id/", "", 10)
		if err == nil && len(entries) > 0 {
			indexKey = entries[0].Key
		}
		return err
	}); err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	if indexKey == "" {
		_ = store.Close()
		t.Fatal("fixture did not create a secondary index entry")
	}
	if _, err := store.Commit("corrupt-secondary", []storage.Mutation{{Key: indexKey, Delete: true}}); err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	if _, err := document.VerifyAllIndexes(store); !errors.Is(err, document.ErrIndexCorrupt) {
		_ = store.Close()
		t.Fatalf("fixture index corruption was not detected: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	sourceBefore, err := os.ReadFile(sourcePath)
	if err != nil {
		t.Fatal(err)
	}
	destination := filepath.Join(root, "rebuilt.wal")
	var output bytes.Buffer
	if err := run([]string{"rebuild-indexes", "--source", sourcePath, "--output", destination}, &output); err != nil {
		t.Fatalf("index rebuild output=%q err=%v", output.String(), err)
	}
	if !strings.Contains(output.String(), "collections=1 documents=3") || !strings.Contains(output.String(), "source_unchanged=true") {
		t.Fatalf("index rebuild output=%q", output.String())
	}
	sourceAfter, err := os.ReadFile(sourcePath)
	if err != nil || !bytes.Equal(sourceBefore, sourceAfter) {
		t.Fatalf("source store changed: readErr=%v", err)
	}
	rebuilt, err := storage.Open(destination, key)
	if err != nil {
		t.Fatalf("open rebuilt generation: %v", err)
	}
	defer rebuilt.Close()
	if _, err := document.VerifyAllIndexes(rebuilt); err != nil {
		t.Fatalf("published generation indexes failed verification: %v", err)
	}
	rebuiltProfiles, err := document.Open(rebuilt, "profiles", []document.Index{{Field: "guild_id"}, {Field: "discord_id", Unique: true}})
	if err != nil {
		t.Fatal(err)
	}
	results, err := rebuiltProfiles.Find("guild_id", "guild-1")
	if err != nil || len(results) != 3 {
		t.Fatalf("restored indexed query returned %d rows, err=%v", len(results), err)
	}
	if err := rebuilt.Close(); err != nil {
		t.Fatal(err)
	}
	if err := run([]string{"rebuild-indexes", "--source", sourcePath, "--output", destination}, &bytes.Buffer{}); err == nil {
		t.Fatal("index rebuild overwrote an existing output generation")
	}
	stillCorrupt, err := storage.Open(sourcePath, key)
	if err != nil {
		t.Fatal(err)
	}
	defer stillCorrupt.Close()
	if _, err := document.VerifyAllIndexes(stillCorrupt); !errors.Is(err, document.ErrIndexCorrupt) {
		t.Fatalf("source corruption was modified by offline rebuild: %v", err)
	}
}

func TestPKICommandsProvisionNekoDBServerAndClientIdentities(t *testing.T) {
	dir := t.TempDir()
	caCertificate, caKey := filepath.Join(dir, "ca.crt"), filepath.Join(dir, "ca.key")
	var output bytes.Buffer
	if err := run([]string{"pki-ca", "--certificate", caCertificate, "--private-key", caKey}, &output); err != nil {
		t.Fatalf("generate CA: %v", err)
	}
	clientCertificate, clientKey := filepath.Join(dir, "client.crt"), filepath.Join(dir, "client.key")
	if err := run([]string{"pki-client", "--ca-certificate", caCertificate, "--ca-private-key", caKey,
		"--application", "nekotori", "--certificate", clientCertificate, "--private-key", clientKey}, &output); err != nil {
		t.Fatalf("issue client identity: %v", err)
	}
	serverCertificate, serverKey := filepath.Join(dir, "server.crt"), filepath.Join(dir, "server.key")
	if err := run([]string{"pki-server", "--ca-certificate", caCertificate, "--ca-private-key", caKey,
		"--dns-name", "nekodb.example.test", "--certificate", serverCertificate, "--private-key", serverKey}, &output); err != nil {
		t.Fatalf("issue server identity: %v", err)
	}
	text := output.String()
	if !strings.Contains(text, "spiffe://nekodb.local/apps/nekotori") || strings.Contains(text, "PRIVATE KEY") {
		t.Fatalf("PKI command output exposed a secret or omitted client identity: %q", text)
	}
	for _, path := range []string{caCertificate, caKey, clientCertificate, clientKey, serverCertificate, serverKey} {
		if info, err := os.Stat(path); err != nil || !info.Mode().IsRegular() {
			t.Fatalf("generated certificate file %q missing or invalid: info=%v err=%v", filepath.Base(path), info, err)
		}
	}
}

func TestOfflineIndexRebuildRejectsOversizedCandidateWithoutPublishing(t *testing.T) {
	root := t.TempDir()
	key := []byte("0123456789abcdef0123456789abcdef")
	keyPath := filepath.Join(root, "test.key")
	if err := securefile.WritePrivateNew(keyPath, key); err != nil {
		t.Fatal(err)
	}
	t.Setenv("NEKODB_MASTER_KEY_FILE", keyPath)
	sourcePath := filepath.Join(root, "source.wal")
	store, err := storage.Open(sourcePath, key)
	if err != nil {
		t.Fatal(err)
	}
	products, err := document.Open(store, "products", []document.Index{{Field: "color"}, {Field: "kind"}})
	if err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	stale := make([]storage.Mutation, 0, 260)
	for i := 0; i < 130; i++ {
		id := fmt.Sprintf("item-%03d", i)
		if _, err := products.Put("put-"+id, id, json.RawMessage(`{"color":"blue","kind":"dress"}`)); err != nil {
			_ = store.Close()
			t.Fatal(err)
		}
		stale = append(stale,
			storage.Mutation{Key: "_idx/products/color/stale/" + id, Value: []byte(id)},
			storage.Mutation{Key: "_idx/products/kind/stale/" + id, Value: []byte(id)},
		)
	}
	if _, err := store.Commit("stale-indexes-a", stale[:256]); err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	if _, err := store.Commit("stale-indexes-b", stale[256:]); err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	sourceBefore, err := os.ReadFile(sourcePath)
	if err != nil {
		t.Fatal(err)
	}
	destination := filepath.Join(root, "rebuilt.wal")
	if err := run([]string{"rebuild-indexes", "--source", sourcePath, "--output", destination}, &bytes.Buffer{}); err == nil {
		t.Fatal("oversized index rebuild unexpectedly succeeded")
	}
	if _, err := os.Lstat(destination); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed rebuild published or left a destination: %v", err)
	}
	sourceAfter, err := os.ReadFile(sourcePath)
	if err != nil || !bytes.Equal(sourceBefore, sourceAfter) {
		t.Fatalf("failed rebuild changed source: readErr=%v", err)
	}
}

func TestOfflineStoreVerificationChecksIndexesWithoutMutation(t *testing.T) {
	root := t.TempDir()
	key := []byte("0123456789abcdef0123456789abcdef")
	keyPath := filepath.Join(root, "test.key")
	if err := securefile.WritePrivateNew(keyPath, key); err != nil {
		t.Fatal(err)
	}
	t.Setenv("NEKODB_MASTER_KEY_FILE", keyPath)
	storePath := filepath.Join(root, "store.wal")
	store, err := storage.Open(storePath, key)
	if err != nil {
		t.Fatal(err)
	}
	profiles, err := document.Open(store, "profiles", []document.Index{{Field: "guild_id"}})
	if err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	if _, err := profiles.Put("profile-write", "user-1", json.RawMessage(`{"guild_id":"guild-1"}`)); err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(storePath)
	if err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	if err := run([]string{"verify-store", "--store", storePath}, &output); err != nil {
		t.Fatalf("valid store verification output=%q err=%v", output.String(), err)
	}
	if !strings.Contains(output.String(), "collections=1 documents=1") {
		t.Fatalf("verification output=%q", output.String())
	}
	after, err := os.ReadFile(storePath)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatalf("read-only verification changed the store: readErr=%v", err)
	}

	store, err = storage.Open(storePath, key)
	if err != nil {
		t.Fatal(err)
	}
	var indexKey string
	if err := store.View(func(tx storage.ReadTx) error {
		entries, _, _, err := tx.Scan("_idx/profiles/guild_id/", "", 10)
		if err == nil && len(entries) != 0 {
			indexKey = entries[0].Key
		}
		return err
	}); err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	if indexKey == "" {
		_ = store.Close()
		t.Fatal("fixture index entry missing")
	}
	if _, err := store.Commit("damage-index", []storage.Mutation{{Key: indexKey, Delete: true}}); err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	damagedBefore, err := os.ReadFile(storePath)
	if err != nil {
		t.Fatal(err)
	}
	output.Reset()
	if err := run([]string{"verify-store", "--store", storePath}, &output); err == nil {
		t.Fatal("store integrity verifier accepted a damaged index")
	}
	damagedAfter, err := os.ReadFile(storePath)
	if err != nil || !bytes.Equal(damagedBefore, damagedAfter) {
		t.Fatalf("failed read-only verification changed the store: readErr=%v", err)
	}
}

func TestOfflineStoreVerificationRequiresExistingLockSidecar(t *testing.T) {
	root := t.TempDir()
	key := []byte("0123456789abcdef0123456789abcdef")
	keyPath := filepath.Join(root, "test.key")
	if err := securefile.WritePrivateNew(keyPath, key); err != nil {
		t.Fatal(err)
	}
	t.Setenv("NEKODB_MASTER_KEY_FILE", keyPath)
	storePath := filepath.Join(root, "store.wal")
	if err := os.WriteFile(storePath, []byte("synthetic"), 0o600); err != nil {
		t.Fatal(err)
	}
	output := new(bytes.Buffer)
	if err := run([]string{"verify-store", "--store", storePath}, output); err == nil {
		t.Fatal("verification accepted a store without an existing lock sidecar")
	}
	if _, err := os.Lstat(storePath + ".lock"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("verification created a lock sidecar: stat error=%v", err)
	}
}

func TestKeyringCheckVerifiesStoreReadOnly(t *testing.T) {
	directory := t.TempDir()
	keyDirectory := filepath.Join(directory, "keys")
	if err := os.Mkdir(keyDirectory, 0o700); err != nil {
		t.Fatal(err)
	}
	key := []byte("0123456789abcdef0123456789abcdef")
	if err := securefile.WritePrivateNew(filepath.Join(keyDirectory, "admin-check-1.key"), key); err != nil {
		t.Fatal(err)
	}
	ring, err := storage.NewKeyring("admin-check-1", map[string][]byte{"admin-check-1": key}, "")
	if err != nil {
		t.Fatal("create test keyring:", err)
	}
	storePath := filepath.Join(directory, "store.wal")
	store, err := storage.OpenWithKeyring(storePath, ring)
	if err != nil {
		t.Fatal("create keyed test store:", err)
	}
	if _, err := store.Commit("keyring-check-seed", []storage.Mutation{{Key: "test/key", Value: []byte("value")}}); err != nil {
		t.Fatal("seed keyed store:", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal("close keyed store:", err)
	}
	before, err := os.ReadFile(storePath)
	if err != nil {
		t.Fatal("read store before verification:", err)
	}
	t.Setenv("NEKODB_MASTER_KEY_FILE", "")
	t.Setenv("NEKODB_KEYRING_DIRECTORY", keyDirectory)
	t.Setenv("NEKODB_ACTIVE_KEY_ID", "admin-check-1")
	t.Setenv("NEKODB_LEGACY_KEY_ID", "")
	var output bytes.Buffer
	if err := run([]string{"keyring-check", "--store", storePath}, &output); err != nil {
		t.Fatal("verify store with keyring:", err)
	}
	if !strings.Contains(output.String(), "key_id=admin-check-1") || !strings.Contains(output.String(), "sequence=1") {
		t.Fatalf("keyring-check output is incomplete: %q", output.String())
	}
	after, err := os.ReadFile(storePath)
	if err != nil {
		t.Fatal("read store after verification:", err)
	}
	if !bytes.Equal(before, after) {
		t.Fatal("keyring-check modified the store")
	}

	if err := os.Remove(filepath.Join(keyDirectory, "admin-check-1.key")); err != nil {
		t.Fatal("remove test key:", err)
	}
	output.Reset()
	if err := run([]string{"keyring-check", "--store", storePath}, &output); err == nil {
		t.Fatal("keyring-check accepted a missing key")
	}
	if strings.Contains(output.String(), string(key)) {
		t.Fatal("keyring-check exposed key material")
	}
}

func TestKeyringBackupSetUsesTheStoreKeyID(t *testing.T) {
	root := t.TempDir()
	keyDirectory := filepath.Join(root, "keys")
	backupDirectory := filepath.Join(root, "backups")
	for _, directory := range []string{keyDirectory, backupDirectory} {
		if err := os.Mkdir(directory, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	oldKey := []byte("0123456789abcdef0123456789abcdef")
	activeKey := []byte("abcdef0123456789abcdef0123456789")
	for name, key := range map[string][]byte{"old-1.key": oldKey, "active-2.key": activeKey} {
		if err := securefile.WritePrivateNew(filepath.Join(keyDirectory, name), key); err != nil {
			t.Fatal(err)
		}
	}
	oldRing, err := storage.NewKeyring("old-1", map[string][]byte{"old-1": oldKey}, "")
	if err != nil {
		t.Fatal("create source keyring:", err)
	}
	storePath := filepath.Join(root, "source.wal")
	store, err := storage.OpenWithKeyring(storePath, oldRing)
	if err != nil {
		t.Fatal("create source store:", err)
	}
	if _, err := store.Commit("backup-set-seed", []storage.Mutation{{Key: "economy/account", Value: []byte("balance")}}); err != nil {
		t.Fatal("seed source store:", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal("close source store:", err)
	}
	before, err := os.ReadFile(storePath)
	if err != nil {
		t.Fatal("read source before backup:", err)
	}
	t.Setenv("NEKODB_MASTER_KEY_FILE", "")
	t.Setenv("NEKODB_KEYRING_DIRECTORY", keyDirectory)
	t.Setenv("NEKODB_ACTIVE_KEY_ID", "active-2")
	t.Setenv("NEKODB_LEGACY_KEY_ID", "")
	args := []string{"keyring-backup-set", "--store", storePath, "--directory", backupDirectory, "--retain", "2"}
	for attempt := 0; attempt < 2; attempt++ {
		var output bytes.Buffer
		if err := run(args, &output); err != nil {
			t.Fatalf("create keyring backup generation %d: %v", attempt+1, err)
		}
		if !strings.Contains(output.String(), "key_id=old-1") || strings.Contains(output.String(), string(oldKey)) {
			t.Fatalf("backup result did not identify the selected key safely: %q", output.String())
		}
	}
	entries, err := os.ReadDir(backupDirectory)
	if err != nil {
		t.Fatal("read backup generations:", err)
	}
	var generations int
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), ".nekobak") {
			continue
		}
		generations++
		if _, err := storage.VerifyBackup(filepath.Join(backupDirectory, entry.Name()), oldKey); err != nil {
			t.Fatalf("verify backup with authenticated store key: %v", err)
		}
	}
	if generations != 2 {
		t.Fatalf("retained backup generations = %d, want 2", generations)
	}
	after, err := os.ReadFile(storePath)
	if err != nil {
		t.Fatal("read source after backup:", err)
	}
	if !bytes.Equal(before, after) {
		t.Fatal("keyring backup set modified its source store")
	}
}

func TestKeyringRestoreSelectsEmbeddedKeyAndPreservesIdempotency(t *testing.T) {
	root := t.TempDir()
	keyDirectory := filepath.Join(root, "keys")
	if err := os.Mkdir(keyDirectory, 0o700); err != nil {
		t.Fatal(err)
	}
	oldKey := []byte("0123456789abcdef0123456789abcdef")
	activeKey := []byte("abcdef0123456789abcdef0123456789")
	for name, key := range map[string][]byte{"old-1.key": oldKey, "active-2.key": activeKey} {
		if err := securefile.WritePrivateNew(filepath.Join(keyDirectory, name), key); err != nil {
			t.Fatal(err)
		}
	}
	oldRing, err := storage.NewKeyring("old-1", map[string][]byte{"old-1": oldKey}, "")
	if err != nil {
		t.Fatal("create source keyring:", err)
	}
	sourcePath := filepath.Join(root, "source.wal")
	store, err := storage.OpenWithKeyring(sourcePath, oldRing)
	if err != nil {
		t.Fatal("create source store:", err)
	}
	storeOpen := true
	t.Cleanup(func() {
		if storeOpen {
			_ = store.Close()
		}
	})
	requestDigest := strings.Repeat("0", 64)
	if _, err := store.Transact("daily:g1:u1", requestDigest, func(storage.ReadTx) ([]storage.Mutation, error) {
		return []storage.Mutation{{Key: "wallet/g1/u1", Value: []byte("100")},
			{Key: "history/daily:g1:u1", Value: []byte("100")}}, nil
	}); err != nil {
		t.Fatal("write source transaction:", err)
	}
	backupPath := filepath.Join(root, "standalone.nekobak")
	if _, err := store.CreateCompactBackup(backupPath, oldKey); err != nil {
		t.Fatal("create standalone backup:", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal("close source store:", err)
	}
	storeOpen = false
	t.Setenv("NEKODB_MASTER_KEY_FILE", "")
	t.Setenv("NEKODB_KEYRING_DIRECTORY", keyDirectory)
	t.Setenv("NEKODB_ACTIVE_KEY_ID", "active-2")
	t.Setenv("NEKODB_LEGACY_KEY_ID", "")
	restoredPath := filepath.Join(root, "restored.wal")
	var output bytes.Buffer
	if err := run([]string{"keyring-restore", "--backup", backupPath, "--target", restoredPath}, &output); err != nil {
		t.Fatal("restore using keyring:", err)
	}
	if !strings.Contains(output.String(), "key_id=old-1") || strings.Contains(output.String(), string(oldKey)) {
		t.Fatalf("restore output does not identify selected key safely: %q", output.String())
	}
	before, err := os.ReadFile(restoredPath)
	if err != nil {
		t.Fatal(err)
	}
	assertMissingLock := func(command string) {
		t.Helper()
		var verifyOutput bytes.Buffer
		err := run([]string{command, "--store", restoredPath}, &verifyOutput)
		if err == nil || !strings.Contains(err.Error(), "store lock file (.lock) is missing") || verifyOutput.Len() != 0 {
			t.Fatalf("%s output=%q error=%v, want explicit missing-lock error", command, verifyOutput.String(), err)
		}
		if _, err := os.Lstat(restoredPath + ".lock"); !os.IsNotExist(err) {
			t.Fatalf("%s did not leave the lock absent: %v", command, err)
		}
		after, err := os.ReadFile(restoredPath)
		if err != nil || !bytes.Equal(before, after) {
			t.Fatalf("%s changed the restored store: %v", command, err)
		}
	}
	assertMissingLock("keyring-check")
	t.Setenv("NEKODB_MASTER_KEY_FILE", filepath.Join(keyDirectory, "old-1.key"))
	assertMissingLock("verify-store")
	t.Setenv("NEKODB_MASTER_KEY_FILE", "")
	ring, err := storage.NewKeyring("active-2", map[string][]byte{"old-1": oldKey, "active-2": activeKey}, "")
	if err != nil {
		t.Fatal("create restore verification keyring:", err)
	}
	restored, err := storage.OpenWithKeyring(restoredPath, ring)
	if err != nil {
		t.Fatal("reopen restored store:", err)
	}
	defer restored.Close()
	if restored.KeyID() != "old-1" {
		t.Fatalf("restored key ID = %q", restored.KeyID())
	}
	if balance, ok, err := restored.Get("wallet/g1/u1"); err != nil || !ok || string(balance) != "100" {
		t.Fatalf("restored balance=%q exists=%v err=%v", balance, ok, err)
	}
	replay, err := restored.Transact("daily:g1:u1", requestDigest, func(storage.ReadTx) ([]storage.Mutation, error) {
		return []storage.Mutation{{Key: "wallet/g1/u1", Value: []byte("200")}}, nil
	})
	if err != nil || !replay.Duplicate || replay.Sequence != 1 {
		t.Fatalf("restored idempotency receipt=%+v err=%v", replay, err)
	}
	if err := restored.Close(); err != nil {
		t.Fatal(err)
	}
	output.Reset()
	if err := run([]string{"keyring-check", "--store", restoredPath}, &output); err != nil || !strings.Contains(output.String(), "key_id=old-1 sequence=1") {
		t.Fatalf("keyring-check after normal open: output=%q err=%v", output.String(), err)
	}
	after, err := os.ReadFile(restoredPath)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatalf("normal reopen, duplicate retry and check changed the store: %v", err)
	}
}

func TestKeyringRekeyUsesAuthenticatedSourceAndConfiguredReplacement(t *testing.T) {
	root := t.TempDir()
	keyDirectory := filepath.Join(root, "keys")
	if err := os.Mkdir(keyDirectory, 0o700); err != nil {
		t.Fatal(err)
	}
	oldKey := []byte("0123456789abcdef0123456789abcdef")
	activeKey := []byte("abcdef0123456789abcdef0123456789")
	newKey := []byte("fedcba9876543210fedcba9876543210")
	for name, key := range map[string][]byte{"old-1.key": oldKey, "active-2.key": activeKey, "new-3.key": newKey} {
		if err := securefile.WritePrivateNew(filepath.Join(keyDirectory, name), key); err != nil {
			t.Fatal(err)
		}
	}
	newKeyPath := filepath.Join(root, "replacement.key")
	if err := securefile.WritePrivateNew(newKeyPath, newKey); err != nil {
		t.Fatal(err)
	}
	oldRing, err := storage.NewKeyring("old-1", map[string][]byte{"old-1": oldKey}, "")
	if err != nil {
		t.Fatal("create source keyring:", err)
	}
	sourcePath := filepath.Join(root, "source.wal")
	source, err := storage.OpenWithKeyring(sourcePath, oldRing)
	if err != nil {
		t.Fatal("create source store:", err)
	}
	requestDigest := strings.Repeat("a", 64)
	if _, err := source.Transact("daily:guild:user", requestDigest, func(storage.ReadTx) ([]storage.Mutation, error) {
		return []storage.Mutation{{Key: "wallet/guild/user", Value: []byte("175")}}, nil
	}); err != nil {
		t.Fatal("seed source store:", err)
	}
	if err := source.Close(); err != nil {
		t.Fatal("close source store:", err)
	}
	originalBytes, err := os.ReadFile(sourcePath)
	if err != nil {
		t.Fatal("read original source:", err)
	}
	t.Setenv("NEKODB_MASTER_KEY_FILE", "")
	t.Setenv("NEKODB_KEYRING_DIRECTORY", keyDirectory)
	t.Setenv("NEKODB_ACTIVE_KEY_ID", "active-2")
	t.Setenv("NEKODB_LEGACY_KEY_ID", "")
	outputPath := filepath.Join(root, "rekeyed.wal")
	var output bytes.Buffer
	if err := run([]string{"keyring-rekey", "--source", sourcePath, "--output", outputPath,
		"--new-key-file", newKeyPath, "--new-key-id", "missing-3"}, &output); err == nil {
		t.Fatal("keyring-rekey accepted a replacement ID missing from the configured keyring")
	}
	if _, err := os.Lstat(outputPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed preflight published output: %v", err)
	}
	if err := run([]string{"keyring-rekey", "--source", sourcePath, "--output", outputPath,
		"--new-key-file", newKeyPath, "--new-key-id", "active-2"}, &output); err == nil {
		t.Fatal("keyring-rekey accepted a replacement file that differs from its configured ID")
	}
	if _, err := os.Lstat(outputPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("mismatched replacement key published output: %v", err)
	}
	if err := run([]string{"keyring-rekey", "--source", sourcePath, "--output", outputPath,
		"--new-key-file", newKeyPath, "--new-key-id", "new-3"}, &output); err != nil {
		t.Fatal("rekey with configured keyring:", err)
	}
	if !strings.Contains(output.String(), "source_key_id=old-1") || !strings.Contains(output.String(), "key_id=new-3") ||
		strings.Contains(output.String(), string(oldKey)) || strings.Contains(output.String(), string(newKey)) {
		t.Fatalf("rekey output is missing safe key IDs or exposed key material: %q", output.String())
	}
	newRing, err := storage.NewKeyring("new-3", map[string][]byte{"new-3": newKey, "old-1": oldKey}, "")
	if err != nil {
		t.Fatal("create replacement keyring:", err)
	}
	rekeyed, err := storage.OpenWithKeyring(outputPath, newRing)
	if err != nil {
		t.Fatal("open rekeyed store with replacement keyring:", err)
	}
	if rekeyed.KeyID() != "new-3" {
		t.Fatalf("rekeyed key ID = %q", rekeyed.KeyID())
	}
	if value, ok, err := rekeyed.Get("wallet/guild/user"); err != nil || !ok || string(value) != "175" {
		t.Fatalf("rekeyed balance=%q exists=%v err=%v", value, ok, err)
	}
	replayed, err := rekeyed.Transact("daily:guild:user", requestDigest, func(storage.ReadTx) ([]storage.Mutation, error) {
		return []storage.Mutation{{Key: "wallet/guild/user", Value: []byte("350")}}, nil
	})
	if err != nil || !replayed.Duplicate || replayed.Sequence != 1 {
		t.Fatalf("rekeyed idempotency receipt=%+v err=%v", replayed, err)
	}
	if err := rekeyed.Close(); err != nil {
		t.Fatal("close rekeyed store:", err)
	}
	unchanged, err := os.ReadFile(sourcePath)
	if err != nil || !bytes.Equal(unchanged, originalBytes) {
		t.Fatalf("rekey modified the retained source: err=%v", err)
	}
	original, err := storage.Open(sourcePath, oldKey)
	if err != nil {
		t.Fatalf("original source no longer opens with old key: %v", err)
	}
	if err := original.Close(); err != nil {
		t.Fatal("close original source after verification:", err)
	}
}

func TestKeyringRotateReplacesStoppedStoreAndKeepsVerifiedRollback(t *testing.T) {
	root := t.TempDir()
	keyDirectory := filepath.Join(root, "keys")
	if err := os.Mkdir(keyDirectory, 0o700); err != nil {
		t.Fatal(err)
	}
	oldKey := []byte("0123456789abcdef0123456789abcdef")
	newKey := []byte("fedcba9876543210fedcba9876543210")
	for name, key := range map[string][]byte{"old-1.key": oldKey, "new-2.key": newKey} {
		if err := securefile.WritePrivateNew(filepath.Join(keyDirectory, name), key); err != nil {
			t.Fatal(err)
		}
	}
	oldRing, err := storage.NewKeyring("old-1", map[string][]byte{"old-1": oldKey}, "")
	if err != nil {
		t.Fatal("create source keyring:", err)
	}
	storePath := filepath.Join(root, "active.wal")
	store, err := storage.OpenWithKeyring(storePath, oldRing)
	if err != nil {
		t.Fatal("create source store:", err)
	}
	requestDigest := strings.Repeat("b", 64)
	if _, err := store.Transact("daily:guild:user", requestDigest, func(storage.ReadTx) ([]storage.Mutation, error) {
		return []storage.Mutation{{Key: "wallet/guild/user", Value: []byte("240")},
			{Key: "history/daily/guild/user", Value: []byte("credited")}}, nil
	}); err != nil {
		t.Fatal("seed source store:", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal("close source store:", err)
	}
	t.Setenv("NEKODB_MASTER_KEY_FILE", "")
	t.Setenv("NEKODB_KEYRING_DIRECTORY", keyDirectory)
	t.Setenv("NEKODB_ACTIVE_KEY_ID", "old-1")
	t.Setenv("NEKODB_LEGACY_KEY_ID", "")
	backupPath := filepath.Join(root, "independent", "rollback.nekobak")
	if err := os.Mkdir(filepath.Dir(backupPath), 0o700); err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	if err := run([]string{"keyring-rotate", "--store", storePath, "--new-key-id", "new-2",
		"--rollback-backup", backupPath}, &output); err != nil {
		t.Fatal("rotate stopped store:", err)
	}
	if !strings.Contains(output.String(), "source_key_id=old-1") || !strings.Contains(output.String(), "key_id=new-2") ||
		!strings.Contains(output.String(), "rollback_backup_id=") || strings.Contains(output.String(), string(oldKey)) ||
		strings.Contains(output.String(), string(newKey)) {
		t.Fatalf("rotation output is incomplete or exposed key material: %q", output.String())
	}
	ring, err := storage.NewKeyring("new-2", map[string][]byte{"old-1": oldKey, "new-2": newKey}, "")
	if err != nil {
		t.Fatal("create post-rotation keyring:", err)
	}
	reopened, err := storage.OpenWithKeyring(storePath, ring)
	if err != nil {
		t.Fatal("reopen rotated store:", err)
	}
	if reopened.KeyID() != "new-2" {
		t.Fatalf("rotated store key ID=%q", reopened.KeyID())
	}
	if balance, ok, err := reopened.Get("wallet/guild/user"); err != nil || !ok || string(balance) != "240" {
		t.Fatalf("rotated wallet=%q exists=%v err=%v", balance, ok, err)
	}
	replay, err := reopened.Transact("daily:guild:user", requestDigest, func(storage.ReadTx) ([]storage.Mutation, error) {
		return []storage.Mutation{{Key: "wallet/guild/user", Value: []byte("480")}}, nil
	})
	if err != nil || !replay.Duplicate || replay.Sequence != 1 {
		t.Fatalf("rotated idempotency receipt=%+v err=%v", replay, err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal("close rotated store:", err)
	}
	if _, err := storage.Open(storePath, oldKey); err == nil {
		t.Fatal("active rotated store still opened with the old key")
	}
	restoredPath := filepath.Join(root, "restored.wal")
	if _, err := storage.RestoreBackup(backupPath, restoredPath, oldKey); err != nil {
		t.Fatal("restore rollback backup with the retained old key:", err)
	}
	restored, err := storage.Open(restoredPath, oldKey)
	if err != nil {
		t.Fatal("open rollback restore:", err)
	}
	defer restored.Close()
	if balance, ok, err := restored.Get("wallet/guild/user"); err != nil || !ok || string(balance) != "240" {
		t.Fatalf("rollback wallet=%q exists=%v err=%v", balance, ok, err)
	}
	replay, err = restored.Transact("daily:guild:user", requestDigest, func(storage.ReadTx) ([]storage.Mutation, error) {
		return []storage.Mutation{{Key: "wallet/guild/user", Value: []byte("480")}}, nil
	})
	if err != nil || !replay.Duplicate || replay.Sequence != 1 {
		t.Fatalf("rollback idempotency receipt=%+v err=%v", replay, err)
	}
}

func TestKeyringRotateFailsClosedWhileStoreIsOpen(t *testing.T) {
	root := t.TempDir()
	keyDirectory := filepath.Join(root, "keys")
	if err := os.Mkdir(keyDirectory, 0o700); err != nil {
		t.Fatal(err)
	}
	oldKey := []byte("0123456789abcdef0123456789abcdef")
	newKey := []byte("fedcba9876543210fedcba9876543210")
	for name, key := range map[string][]byte{"old-1.key": oldKey, "new-2.key": newKey} {
		if err := securefile.WritePrivateNew(filepath.Join(keyDirectory, name), key); err != nil {
			t.Fatal(err)
		}
	}
	oldRing, err := storage.NewKeyring("old-1", map[string][]byte{"old-1": oldKey}, "")
	if err != nil {
		t.Fatal("create source keyring:", err)
	}
	storePath := filepath.Join(root, "active.wal")
	store, err := storage.OpenWithKeyring(storePath, oldRing)
	if err != nil {
		t.Fatal("open source store:", err)
	}
	if _, err := store.Commit("rotation-lock-check", []storage.Mutation{{Key: "wallet", Value: []byte("240")}}); err != nil {
		_ = store.Close()
		t.Fatal("seed source store:", err)
	}
	t.Setenv("NEKODB_MASTER_KEY_FILE", "")
	t.Setenv("NEKODB_KEYRING_DIRECTORY", keyDirectory)
	t.Setenv("NEKODB_ACTIVE_KEY_ID", "old-1")
	t.Setenv("NEKODB_LEGACY_KEY_ID", "")
	backupPath := filepath.Join(root, "rollback", "before-rotation.nekobak")
	if err := os.Mkdir(filepath.Dir(backupPath), 0o700); err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	if err := run([]string{"keyring-rotate", "--store", storePath, "--new-key-id", "new-2",
		"--rollback-backup", backupPath}, &bytes.Buffer{}); err == nil {
		_ = store.Close()
		t.Fatal("keyring-rotate accepted a store held open by another process context")
	}
	if _, err := os.Lstat(backupPath); !errors.Is(err, os.ErrNotExist) {
		_ = store.Close()
		t.Fatalf("failed rotation published a rollback backup: %v", err)
	}
	if value, ok, err := store.Get("wallet"); err != nil || !ok || string(value) != "240" {
		_ = store.Close()
		t.Fatalf("running source changed after rejected rotation: value=%q exists=%v err=%v", value, ok, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal("close source store:", err)
	}
	reopened, err := storage.OpenWithKeyring(storePath, oldRing)
	if err != nil {
		t.Fatal("reopen unchanged source store:", err)
	}
	defer reopened.Close()
	if reopened.KeyID() != "old-1" {
		t.Fatalf("rejected rotation changed active key ID: %q", reopened.KeyID())
	}
	if value, ok, err := reopened.Get("wallet"); err != nil || !ok || string(value) != "240" {
		t.Fatalf("reopened source value=%q exists=%v err=%v", value, ok, err)
	}
}

func TestKeygenCreatesPrivateKeyWithoutMasterKeyAndNeverReplaces(t *testing.T) {
	t.Setenv("NEKODB_MASTER_KEY_FILE", "")
	path := filepath.Join(t.TempDir(), "master.key")
	var output bytes.Buffer
	if err := run([]string{"keygen", "--output", path}, &output); err != nil {
		t.Fatalf("generate master key without existing key: %v", err)
	}
	key, err := os.ReadFile(path)
	if err != nil || len(key) != 32 {
		t.Fatalf("generated key length=%d err=%v", len(key), err)
	}
	if bytes.Contains(output.Bytes(), key) || bytes.Contains(output.Bytes(), []byte(hex.EncodeToString(key))) {
		t.Fatal("keygen included key bytes in its success output")
	}
	if err := run([]string{"keygen", "--output", path}, &output); err == nil {
		t.Fatal("keygen replaced an existing key file")
	}
	after, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(after, key) {
		t.Fatalf("existing key changed after rejected replacement: err=%v", err)
	}
}

func TestKeygenRequiresAbsoluteDestination(t *testing.T) {
	var output bytes.Buffer
	if err := run([]string{"keygen", "--output", "relative.key"}, &output); err == nil {
		t.Fatal("keygen accepted a relative destination")
	}
}

func TestOfflineEconomyReconciliationCommand(t *testing.T) {
	root := t.TempDir()
	key := []byte("0123456789abcdef0123456789abcdef")
	keyPath := filepath.Join(root, "test.key")
	if err := securefile.WritePrivateNew(keyPath, key); err != nil {
		t.Fatal(err)
	}
	t.Setenv("NEKODB_MASTER_KEY_FILE", keyPath)
	storePath := filepath.Join(root, "economy.wal")
	store, err := storage.Open(storePath, key)
	if err != nil {
		t.Fatal(err)
	}
	economyEngine, err := economy.NewScoped(store, economy.DailyConfig{Reward: 10, Cooldown: time.Hour}, "nekotori\x00primary")
	if err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	if _, err := economyEngine.ClaimDaily("guild-1", "user-1", "claim-1"); err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	err = run([]string{"reconcile", "--store", storePath, "--guild", "guild-1", "--user", "user-1",
		"--application", "nekotori", "--namespace", "primary"}, &output)
	if err != nil || !strings.Contains(output.String(), "entries=1 consistent=true") {
		t.Fatalf("reconcile output=%q err=%v", output.String(), err)
	}
}

func TestOfflineEconomyExportImportPreservesLedgerAndIdempotencyWithoutSource(t *testing.T) {
	root := t.TempDir()
	key := []byte("0123456789abcdef0123456789abcdef")
	keyPath := filepath.Join(root, "test.key")
	if err := securefile.WritePrivateNew(keyPath, key); err != nil {
		t.Fatal(err)
	}
	t.Setenv("NEKODB_MASTER_KEY_FILE", keyPath)
	sourcePath := filepath.Join(root, "source.wal")
	store, err := storage.Open(sourcePath, key)
	if err != nil {
		t.Fatal(err)
	}
	engine, err := economy.NewScopedWithClock(store,
		economy.DailyConfig{Reward: 100, Cooldown: 24 * time.Hour}, "nekotori\x00primary",
		func() time.Time { return time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC) })
	if err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	daily, err := engine.ClaimDaily("guild-1", "user-1", "daily-source-request")
	if err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	transfer, err := engine.Transfer("guild-1", "user-1", "user-2", 25, "transfer-source-request")
	if err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	artifact := filepath.Join(root, "exports", "economy.nekobak")
	if err := os.Mkdir(filepath.Dir(artifact), 0o700); err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	if err := run([]string{"economy-export", "--source", sourcePath, "--output", artifact}, &output); err != nil {
		t.Fatalf("economy export output=%q err=%v", output.String(), err)
	}
	if !strings.Contains(output.String(), "Encrypted full-store economy export verified:") {
		t.Fatalf("economy export output=%q", output.String())
	}
	if err := os.Rename(sourcePath, filepath.Join(root, "source-unavailable.wal")); err != nil {
		t.Fatal(err)
	}
	restoredPath := filepath.Join(root, "restored", "nekodb.wal")
	if err := os.Mkdir(filepath.Dir(restoredPath), 0o700); err != nil {
		t.Fatal(err)
	}
	output.Reset()
	if err := run([]string{"economy-import", "--backup", artifact, "--target", restoredPath}, &output); err != nil {
		t.Fatalf("economy import output=%q err=%v", output.String(), err)
	}
	if !strings.Contains(output.String(), "Encrypted full-store economy import verified:") {
		t.Fatalf("economy import output=%q", output.String())
	}
	restored, err := storage.Open(restoredPath, key)
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	restoredEngine, err := economy.NewScoped(restored, economy.DailyConfig{Reward: 100, Cooldown: 24 * time.Hour}, "nekotori\x00primary")
	if err != nil {
		t.Fatal(err)
	}
	if balance, err := restoredEngine.Balance("guild-1", "user-1"); err != nil || balance != 75 {
		t.Fatalf("restored sender balance=%d err=%v", balance, err)
	}
	if balance, err := restoredEngine.Balance("guild-1", "user-2"); err != nil || balance != 25 {
		t.Fatalf("restored recipient balance=%d err=%v", balance, err)
	}
	duplicateDaily, err := restoredEngine.ClaimDaily("guild-1", "user-1", "daily-source-request")
	if err != nil || !duplicateDaily.Duplicate || duplicateDaily.Balance != daily.Balance {
		t.Fatalf("restored daily replay=%+v err=%v", duplicateDaily, err)
	}
	duplicateTransfer, err := restoredEngine.Transfer("guild-1", "user-1", "user-2", 25, "transfer-source-request")
	if err != nil || !duplicateTransfer.Duplicate || duplicateTransfer.SenderBalance != transfer.SenderBalance ||
		duplicateTransfer.RecipientBalance != transfer.RecipientBalance {
		t.Fatalf("restored transfer replay=%+v err=%v", duplicateTransfer, err)
	}
	occupied := filepath.Join(root, "occupied.wal")
	if err := os.WriteFile(occupied, []byte("keep this file"), 0o600); err != nil {
		t.Fatal(err)
	}
	output.Reset()
	if err := run([]string{"economy-import", "--backup", artifact, "--target", occupied}, &output); err == nil {
		t.Fatal("economy import replaced an occupied target")
	}
	contents, err := os.ReadFile(occupied)
	if err != nil || string(contents) != "keep this file" {
		t.Fatalf("occupied target changed: contents=%q err=%v", contents, err)
	}
}

func TestActiveCompactCommand(t *testing.T) {
	root := t.TempDir()
	key := []byte("0123456789abcdef0123456789abcdef")
	keyPath := filepath.Join(root, "test.key")
	if err := securefile.WritePrivateNew(keyPath, key); err != nil {
		t.Fatal(err)
	}
	t.Setenv("NEKODB_MASTER_KEY_FILE", keyPath)
	storePath := filepath.Join(root, "active.wal")
	store, err := storage.Open(storePath, key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit("active-compact-claim", []storage.Mutation{{Key: "account", Value: []byte("100")}}); err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	rollbackBackup := filepath.Join(root, "rollback.nekobak")
	var output bytes.Buffer
	if err := run([]string{"compact-active", "--store", storePath, "--rollback-backup", rollbackBackup}, &output); err != nil {
		t.Fatalf("compact-active output=%q err=%v", output.String(), err)
	}
	if !strings.Contains(output.String(), "Active store compacted and verified:") ||
		!strings.Contains(output.String(), "rollback_backup_id=") ||
		!strings.Contains(output.String(), "rollback_backup_sequence=1") {
		t.Fatalf("compact-active output=%q", output.String())
	}
	backup, err := storage.VerifyBackup(rollbackBackup, key)
	if err != nil || backup.Sequence != 1 {
		t.Fatalf("compact-active rollback backup=%+v err=%v", backup, err)
	}
	reopened, err := storage.Open(storePath, key)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	duplicate, err := reopened.Commit("active-compact-claim", []storage.Mutation{{Key: "account", Value: []byte("100")}})
	if err != nil || !duplicate.Duplicate {
		t.Fatalf("compacted receipt=%+v err=%v", duplicate, err)
	}
}

func TestActiveCompactRejectsMissingStoreWithoutCreatingIt(t *testing.T) {
	root := t.TempDir()
	keyPath := filepath.Join(root, "test.key")
	if err := securefile.WritePrivateNew(keyPath, []byte("0123456789abcdef0123456789abcdef")); err != nil {
		t.Fatal(err)
	}
	t.Setenv("NEKODB_MASTER_KEY_FILE", keyPath)
	storePath := filepath.Join(root, "missing.wal")
	if err := run([]string{"compact-active", "--store", storePath}, &bytes.Buffer{}); err == nil {
		t.Fatal("active compaction accepted a missing rollback-backup destination")
	}
	if err := run([]string{"compact-active", "--store", storePath,
		"--rollback-backup", filepath.Join(root, "rollback.nekobak")}, &bytes.Buffer{}); err == nil {
		t.Fatal("missing store was unexpectedly compacted")
	}
	if _, err := os.Lstat(storePath); !os.IsNotExist(err) {
		t.Fatalf("missing store path was created: err=%v", err)
	}
}

func TestOfflineBackupVerifyAndRestoreCommands(t *testing.T) {
	root := t.TempDir()
	key := []byte("0123456789abcdef0123456789abcdef")
	if len(key) != 32 {
		t.Fatalf("test key length=%d", len(key))
	}
	keyPath := filepath.Join(root, "test.key")
	if err := securefile.WritePrivateNew(keyPath, key); err != nil {
		t.Fatal(err)
	}
	t.Setenv("NEKODB_MASTER_KEY_FILE", keyPath)

	source := filepath.Join(root, "source", "store.wal")
	store, err := storage.Open(source, key)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	fingerprint := strings.Repeat("a", 64)
	if _, err := store.Transact("receipt-one", fingerprint, func(storage.ReadTx) ([]storage.Mutation, error) {
		return []storage.Mutation{{Key: "profile:user-1", Value: []byte("synthetic-profile")}}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	backupPath := filepath.Join(root, "backups", "daily.nekobk")
	if err := os.MkdirAll(filepath.Dir(backupPath), 0o700); err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	if err := run([]string{"backup", "--source", source, "--output", backupPath}, &output); err != nil {
		t.Fatalf("backup command: %v", err)
	}
	if !strings.Contains(output.String(), "Backup verified:") {
		t.Fatalf("backup output=%q", output.String())
	}
	compactPath := filepath.Join(root, "backups", "daily-compact.nekobk")
	output.Reset()
	if err := run([]string{"backup", "--source", source, "--output", compactPath, "--compact"}, &output); err != nil {
		t.Fatalf("compact backup command output=%q err=%v", output.String(), err)
	}
	if !strings.Contains(output.String(), "mode=compact") {
		t.Fatalf("compact backup output=%q", output.String())
	}
	output.Reset()
	if err := run([]string{"verify", "--backup", backupPath}, &output); err != nil || !strings.Contains(output.String(), "Backup verified:") {
		t.Fatalf("verify command output=%q err=%v", output.String(), err)
	}

	target := filepath.Join(root, "restored", "store.wal")
	if err := os.MkdirAll(filepath.Dir(target), 0o700); err != nil {
		t.Fatal(err)
	}
	output.Reset()
	if err := run([]string{"restore", "--backup", backupPath, "--target", target}, &output); err != nil {
		t.Fatalf("restore command output=%q err=%v", output.String(), err)
	}
	restored, err := storage.Open(target, key)
	if err != nil {
		t.Fatalf("open restored store: %v", err)
	}
	t.Cleanup(func() { _ = restored.Close() })
	value, found, err := restored.Get("profile:user-1")
	if err != nil || !found || string(value) != "synthetic-profile" {
		t.Fatalf("restored value=%q found=%v err=%v", value, found, err)
	}
	duplicate, err := restored.Transact("receipt-one", fingerprint, func(storage.ReadTx) ([]storage.Mutation, error) {
		t.Fatal("restored idempotency receipt reran its mutation callback")
		return nil, nil
	})
	if err != nil || !duplicate.Duplicate {
		t.Fatalf("restored receipt=%+v err=%v", duplicate, err)
	}
	if err := restored.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := storage.Open(target, key)
	if err != nil {
		t.Fatalf("reopen restored store: %v", err)
	}
	defer reopened.Close()
	value, found, err = reopened.Get("profile:user-1")
	if err != nil || !found || string(value) != "synthetic-profile" {
		t.Fatalf("reopened value=%q found=%v err=%v", value, found, err)
	}
}

func TestOfflineBackupSetCommandCreatesVerifiedGeneration(t *testing.T) {
	root := t.TempDir()
	key := []byte("0123456789abcdef0123456789abcdef")
	keyPath := filepath.Join(root, "test.key")
	if err := securefile.WritePrivateNew(keyPath, key); err != nil {
		t.Fatal(err)
	}
	t.Setenv("NEKODB_MASTER_KEY_FILE", keyPath)
	source := filepath.Join(root, "source.wal")
	store, err := storage.Open(source, key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit("backup-set-receipt", []storage.Mutation{{Key: "wallet/user", Value: []byte("125")}}); err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	backupDir := filepath.Join(root, "backup-set")
	if err := os.Mkdir(backupDir, 0o700); err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	if err := run([]string{"backup-set", "--source", source, "--directory", backupDir}, &output); err != nil {
		t.Fatalf("backup-set output=%q err=%v", output.String(), err)
	}
	if !strings.Contains(output.String(), "Backup generation verified:") || !strings.Contains(output.String(), "sequence=1") {
		t.Fatalf("backup-set output=%q", output.String())
	}
	entries, err := os.ReadDir(backupDir)
	if err != nil {
		t.Fatal(err)
	}
	verified := 0
	for _, entry := range entries {
		if !strings.HasPrefix(entry.Name(), "nekodb-gen-") {
			continue
		}
		info, err := storage.VerifyBackup(filepath.Join(backupDir, entry.Name()), key)
		if err != nil || info.Sequence != 1 {
			t.Fatalf("generation=%+v err=%v", info, err)
		}
		verified++
	}
	if verified != 1 {
		t.Fatalf("verified generation count=%d, want 1", verified)
	}
}

func TestOfflineBackupStatusCommandReportsVerifiedGenerations(t *testing.T) {
	root := t.TempDir()
	key := []byte("0123456789abcdef0123456789abcdef")
	keyPath := filepath.Join(root, "test.key")
	if err := securefile.WritePrivateNew(keyPath, key); err != nil {
		t.Fatal(err)
	}
	t.Setenv("NEKODB_MASTER_KEY_FILE", keyPath)
	source := filepath.Join(root, "source.wal")
	store, err := storage.Open(source, key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit("backup-status-receipt", []storage.Mutation{{Key: "wallet/user", Value: []byte("125")}}); err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	backupDir := filepath.Join(root, "backups")
	if err := os.Mkdir(backupDir, 0o700); err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	if _, err := store.CreateBackupGeneration(backupDir, key, 2); err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	if err := run([]string{"backup-status", "--directory", backupDir}, &output); err != nil {
		t.Fatalf("backup-status output=%q err=%v", output.String(), err)
	}
	if !strings.Contains(output.String(), "generations=1") || !strings.Contains(output.String(), "oldest_sequence=1 newest_sequence=1") || !strings.Contains(output.String(), "total_bytes=") {
		t.Fatalf("backup-status output=%q", output.String())
	}
	if strings.Contains(output.String(), backupDir) || strings.Contains(output.String(), "125") {
		t.Fatalf("backup-status exposed path or stored value: %q", output.String())
	}
}

func TestKeyringBackupStatusCommandUsesArtifactKeyID(t *testing.T) {
	root := t.TempDir()
	key := []byte("0123456789abcdef0123456789abcdef")
	keyDir := filepath.Join(root, "keys")
	if err := os.Mkdir(keyDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := securefile.WritePrivateNew(filepath.Join(keyDir, "active.key"), key); err != nil {
		t.Fatal(err)
	}
	t.Setenv("NEKODB_MASTER_KEY_FILE", "")
	t.Setenv("NEKODB_KEYRING_DIRECTORY", keyDir)
	t.Setenv("NEKODB_ACTIVE_KEY_ID", "active")
	t.Setenv("NEKODB_LEGACY_KEY_ID", "")
	ring, err := storage.NewKeyring("active", map[string][]byte{"active": key}, "")
	if err != nil {
		t.Fatal(err)
	}
	store, err := storage.OpenWithKeyring(filepath.Join(root, "store.wal"), ring)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit("keyring-status-receipt", []storage.Mutation{{Key: "wallet", Value: []byte("synthetic")}}); err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	backupDir := filepath.Join(root, "backups")
	if err := os.Mkdir(backupDir, 0o700); err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	if _, err := store.CreateBackupGeneration(backupDir, key, 2); err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	if err := run([]string{"keyring-backup-status", "--directory", backupDir}, &output); err != nil {
		t.Fatalf("keyring-backup-status output=%q err=%v", output.String(), err)
	}
	if !strings.Contains(output.String(), "generations=1") || !strings.Contains(output.String(), "oldest_sequence=1 newest_sequence=1") ||
		strings.Contains(output.String(), backupDir) || strings.Contains(output.String(), "synthetic") {
		t.Fatalf("unexpected keyring backup status output=%q", output.String())
	}
}

func TestBackupCommandDoesNotCreateMissingSource(t *testing.T) {
	keyPath := filepath.Join(t.TempDir(), "test.key")
	if err := securefile.WritePrivateNew(keyPath, make([]byte, 32)); err != nil {
		t.Fatal(err)
	}
	t.Setenv("NEKODB_MASTER_KEY_FILE", keyPath)
	root := t.TempDir()
	source := filepath.Join(root, "missing", "source.wal")
	err := run([]string{"backup", "--source", source, "--output", filepath.Join(root, "backup")}, &bytes.Buffer{})
	if err == nil {
		t.Fatal("missing source was accepted")
	}
	if _, err := os.Stat(filepath.Dir(source)); !os.IsNotExist(err) {
		t.Fatalf("backup command created a missing source parent: %v", err)
	}
}

func TestOfflineStatsReportsBoundedCountersWithoutStoreContents(t *testing.T) {
	root := t.TempDir()
	key := []byte("0123456789abcdef0123456789abcdef")
	keyPath := filepath.Join(root, "test.key")
	if err := securefile.WritePrivateNew(keyPath, key); err != nil {
		t.Fatal(err)
	}
	t.Setenv("NEKODB_MASTER_KEY_FILE", keyPath)
	storePath := filepath.Join(root, "store.wal")
	store, err := storage.Open(storePath, key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit("synthetic-stats", []storage.Mutation{{Key: "secret-profile-key", Value: []byte("private-profile-value")}}); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	var output bytes.Buffer
	if err := run([]string{"stats", "--store", storePath}, &output); err != nil {
		t.Fatalf("stats command failed: %v", err)
	}
	text := output.String()
	for _, expected := range []string{"sequence=1", "live_keys=1/250000", "receipts=1/100000", "base_bytes=", "wal_bytes=", "storage_bytes=", "/268435456", "filesystem_available_bytes=", "ready=true"} {
		if !strings.Contains(text, expected) {
			t.Errorf("stats output %q does not contain %q", text, expected)
		}
	}
	for _, private := range []string{"secret-profile-key", "private-profile-value", storePath} {
		if strings.Contains(text, private) {
			t.Errorf("stats output exposed private value %q", private)
		}
	}
}

func TestOfflineTransformationDefinitionRegistration(t *testing.T) {
	root := t.TempDir()
	key := []byte("0123456789abcdef0123456789abcdef")
	keyPath := filepath.Join(root, "test.key")
	if err := securefile.WritePrivateNew(keyPath, key); err != nil {
		t.Fatal(err)
	}
	t.Setenv("NEKODB_MASTER_KEY_FILE", keyPath)
	storePath := filepath.Join(root, "store.wal")
	store, err := storage.Open(storePath, key)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	variantsPath := filepath.Join(root, "variants.json")
	variants := `[{"id":"mooncat","name":"Moonlit Neko","ears":"silver","tail":"ribbon","outfit":"starlight"}]`
	if err := os.WriteFile(variantsPath, []byte(variants), 0o600); err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	if err := run([]string{"command", "--store", storePath, "--application", "nekotori", "--namespace", "nekotori",
		"--name", "transform", "--version", "1", "--kind", command.KindTransformation, "--transformations-file", variantsPath}, &output); err != nil {
		t.Fatalf("registration output=%q err=%v", output.String(), err)
	}
	store, err = storage.Open(storePath, key)
	if err != nil {
		t.Fatal(err)
	}
	engine, err := command.New(store)
	if err != nil {
		t.Fatal(err)
	}
	definition, found, err := engine.Definition("nekotori", "nekotori", "transform")
	if err != nil || !found || len(definition.Transformations) != 1 || definition.Transformations[0].ID != "mooncat" {
		t.Fatalf("definition=%+v found=%t err=%v", definition, found, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := readTransformations(variantsPath); err != nil {
		t.Fatalf("read variants: %v", err)
	}
	badPath := filepath.Join(root, "bad.json")
	if err := os.WriteFile(badPath, []byte(`[{"id":"mooncat","unknown":true}]`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := readTransformations(badPath); err == nil {
		t.Fatal("unknown transformation field accepted")
	}
}

func TestOfflinePersonaResponseDefinitionRegistration(t *testing.T) {
	root := t.TempDir()
	key := []byte("0123456789abcdef0123456789abcdef")
	keyPath := filepath.Join(root, "test.key")
	if err := securefile.WritePrivateNew(keyPath, key); err != nil {
		t.Fatal(err)
	}
	t.Setenv("NEKODB_MASTER_KEY_FILE", keyPath)
	storePath := filepath.Join(root, "store.wal")
	store, err := storage.Open(storePath, key)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	responsesPath := filepath.Join(root, "responses.json")
	responses := `[{"id":"boutique","context":"mention","text":"A fresh, configured line. ♡","weight":3}]`
	if err := os.WriteFile(responsesPath, []byte(responses), 0o600); err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	if err := run([]string{"command", "--store", storePath, "--application", "nekotori", "--namespace", "nekotori",
		"--name", "persona-mention", "--version", "1", "--kind", command.KindPersonaResponse, "--responses-file", responsesPath}, &output); err != nil {
		t.Fatalf("registration output=%q err=%v", output.String(), err)
	}
	store, err = storage.Open(storePath, key)
	if err != nil {
		t.Fatal(err)
	}
	engine, err := command.New(store)
	if err != nil {
		t.Fatal(err)
	}
	definition, found, err := engine.Definition("nekotori", "nekotori", "persona-mention")
	if err != nil || !found || len(definition.ResponseVariants) != 1 || definition.ResponseVariants[0].Text != "A fresh, configured line. ♡" {
		t.Fatalf("definition=%+v found=%t err=%v", definition, found, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestOfflineStatsRejectsMissingAndSymlinkTargets(t *testing.T) {
	root := t.TempDir()
	keyPath := filepath.Join(root, "test.key")
	if err := securefile.WritePrivateNew(keyPath, make([]byte, 32)); err != nil {
		t.Fatal(err)
	}
	t.Setenv("NEKODB_MASTER_KEY_FILE", keyPath)
	if err := run([]string{"stats", "--store", filepath.Join(root, "missing.wal")}, &bytes.Buffer{}); err == nil {
		t.Fatal("stats accepted a missing store")
	}
	storePath := filepath.Join(root, "regular.wal")
	if err := os.WriteFile(storePath, []byte("not a database"), 0o600); err != nil {
		t.Fatal(err)
	}
	linkPath := filepath.Join(root, "linked.wal")
	if err := os.Symlink(storePath, linkPath); err != nil {
		t.Skipf("symlink creation is unavailable: %v", err)
	}
	if err := run([]string{"stats", "--store", linkPath}, &bytes.Buffer{}); err == nil {
		t.Fatal("stats accepted a symlink target")
	}
}

func TestOfflineCheckpointCommandPublishesVerifiedReopenableStore(t *testing.T) {
	root := t.TempDir()
	key := []byte("0123456789abcdef0123456789abcdef")
	keyPath := filepath.Join(root, "test.key")
	if err := securefile.WritePrivateNew(keyPath, key); err != nil {
		t.Fatal(err)
	}
	t.Setenv("NEKODB_MASTER_KEY_FILE", keyPath)
	sourcePath := filepath.Join(root, "source.wal")
	store, err := storage.Open(sourcePath, key)
	if err != nil {
		t.Fatal(err)
	}
	requestDigest := strings.Repeat("b", 64)
	if _, err := store.Transact("daily-user-1", requestDigest, func(storage.ReadTx) ([]storage.Mutation, error) {
		return []storage.Mutation{{Key: "guild/1/user/1/wallet", Value: []byte("100")}}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit("update-profile", []storage.Mutation{{Key: "guild/1/user/1/profile", Value: []byte("synthetic")}}); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	checkpointPath := filepath.Join(root, "compact", "checkpoint.db")
	if err := os.MkdirAll(filepath.Dir(checkpointPath), 0o700); err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	if err := run([]string{"checkpoint", "--source", sourcePath, "--output", checkpointPath}, &output); err != nil {
		t.Fatalf("checkpoint command output=%q err=%v", output.String(), err)
	}
	if !strings.Contains(output.String(), "Checkpoint verified:") || !strings.Contains(output.String(), "sequence=2") {
		t.Fatalf("checkpoint output=%q", output.String())
	}
	checkpoint, err := storage.Open(checkpointPath, key)
	if err != nil {
		t.Fatalf("open published checkpoint: %v", err)
	}
	defer checkpoint.Close()
	duplicate, err := checkpoint.Transact("daily-user-1", requestDigest, func(storage.ReadTx) ([]storage.Mutation, error) {
		t.Fatal("checkpoint lost a committed idempotency receipt")
		return nil, nil
	})
	if err != nil || !duplicate.Duplicate || duplicate.Sequence != 1 {
		t.Fatalf("checkpoint duplicate receipt=%+v err=%v", duplicate, err)
	}
}

func TestOfflineRekeyPublishesNewGenerationAndRetainsSource(t *testing.T) {
	root := t.TempDir()
	oldKey := []byte("0123456789abcdef0123456789abcdef")
	newKey := []byte("abcdef0123456789abcdef0123456789")
	oldKeyPath := filepath.Join(root, "old.key")
	newKeyPath := filepath.Join(root, "new.key")
	if err := securefile.WritePrivateNew(oldKeyPath, oldKey); err != nil {
		t.Fatal(err)
	}
	if err := securefile.WritePrivateNew(newKeyPath, newKey); err != nil {
		t.Fatal(err)
	}
	t.Setenv("NEKODB_MASTER_KEY_FILE", oldKeyPath)
	source := filepath.Join(root, "source.wal")
	store, err := storage.Open(source, oldKey)
	if err != nil {
		t.Fatal(err)
	}
	requestDigest := strings.Repeat("c", 64)
	if _, err := store.Transact("stable-claim", requestDigest, func(storage.ReadTx) ([]storage.Mutation, error) {
		return []storage.Mutation{{Key: "guild/1/user/2/wallet", Value: []byte("250")},
			{Key: "guild/1/user/2/history/1", Value: []byte("synthetic-claim")}}, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	sourceBefore, err := os.ReadFile(source)
	if err != nil {
		t.Fatal(err)
	}

	destination := filepath.Join(root, "new-key-store.wal")
	var output bytes.Buffer
	newKeyID := "rotation-2026-11"
	if err := run([]string{"rekey", "--source", source, "--output", destination, "--new-key-file", newKeyPath,
		"--new-key-id", newKeyID}, &output); err != nil {
		t.Fatalf("rekey output=%q err=%v", output.String(), err)
	}
	if !strings.Contains(output.String(), "Rekeyed checkpoint verified:") || !strings.Contains(output.String(), "source retained") {
		t.Fatalf("rekey result=%q", output.String())
	}
	replacementRing, err := storage.NewKeyring(newKeyID, map[string][]byte{newKeyID: newKey}, "")
	if err != nil {
		t.Fatal(err)
	}
	rekeyed, err := storage.OpenWithKeyring(destination, replacementRing)
	if err != nil {
		t.Fatalf("open rekeyed generation: %v", err)
	}
	defer rekeyed.Close()
	if wallet, ok, err := rekeyed.Get("guild/1/user/2/wallet"); err != nil || !ok || string(wallet) != "250" {
		t.Fatalf("rekeyed wallet=%q exists=%v err=%v", wallet, ok, err)
	}
	if rekeyed.KeyID() != newKeyID {
		t.Fatalf("replacement key ID=%q, want %q", rekeyed.KeyID(), newKeyID)
	}
	if history, ok, err := rekeyed.Get("guild/1/user/2/history/1"); err != nil || !ok || string(history) != "synthetic-claim" {
		t.Fatalf("rekeyed history=%q exists=%v err=%v", history, ok, err)
	}
	replayed, err := rekeyed.Transact("stable-claim", requestDigest, func(storage.ReadTx) ([]storage.Mutation, error) {
		t.Fatal("rekeyed receipt reran its mutation callback")
		return nil, nil
	})
	if err != nil || !replayed.Duplicate {
		t.Fatalf("rekeyed receipt=%+v err=%v", replayed, err)
	}
	if err := rekeyed.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := storage.Open(destination, oldKey); !errors.Is(err, storage.ErrInvalidKey) {
		t.Fatalf("old key opened replacement generation: %v", err)
	}
	original, err := storage.Open(source, oldKey)
	if err != nil {
		t.Fatalf("source generation was not retained: %v", err)
	}
	if _, ok, err := original.Get("guild/1/user/2/wallet"); err != nil || !ok {
		t.Fatalf("original generation no longer contains wallet: exists=%v err=%v", ok, err)
	}
	if err := original.Close(); err != nil {
		t.Fatal(err)
	}
	sourceAfter, err := os.ReadFile(source)
	if err != nil || !bytes.Equal(sourceAfter, sourceBefore) {
		t.Fatalf("source changed during rekey: readErr=%v", err)
	}
	if err := run([]string{"rekey", "--source", source, "--output", destination, "--new-key-file", newKeyPath,
		"--new-key-id", newKeyID}, &output); err == nil {
		t.Fatal("rekey overwrote an existing generation")
	}
}

func TestOfflineRekeyRejectsTheCurrentKeyAsReplacement(t *testing.T) {
	path := filepath.Join(t.TempDir(), "key")
	key := []byte("0123456789abcdef0123456789abcdef")
	if err := securefile.WritePrivateNew(path, key); err != nil {
		t.Fatal(err)
	}
	t.Setenv("NEKODB_MASTER_KEY_FILE", path)
	root := t.TempDir()
	err := run([]string{"rekey", "--source", filepath.Join(root, "missing.wal"),
		"--output", filepath.Join(root, "new.wal"), "--new-key-file", path}, &bytes.Buffer{})
	if err == nil || !strings.Contains(err.Error(), "distinct") {
		t.Fatalf("same key was accepted for rekey: %v", err)
	}
}

func TestOfflineCommandDefinitionRegistrationIsVersionedAndDurable(t *testing.T) {
	root := t.TempDir()
	key := []byte("0123456789abcdef0123456789abcdef")
	keyPath := filepath.Join(root, "test.key")
	if err := securefile.WritePrivateNew(keyPath, key); err != nil {
		t.Fatal(err)
	}
	t.Setenv("NEKODB_MASTER_KEY_FILE", keyPath)
	storePath := filepath.Join(root, "store.wal")
	store, err := storage.Open(storePath, key)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	args := []string{"command", "--store", storePath, "--application", "nekotori-local", "--namespace", "nekotori",
		"--name", "daily", "--version", "1", "--kind", command.KindDaily, "--daily-reward", "100", "--cooldown-ms", "86400000"}
	var output bytes.Buffer
	if err := run(args, &output); err != nil || !strings.Contains(output.String(), "duplicate=false") {
		t.Fatalf("first registration output=%q err=%v", output.String(), err)
	}
	output.Reset()
	if err := run(args, &output); err != nil || !strings.Contains(output.String(), "duplicate=true") {
		t.Fatalf("idempotent registration output=%q err=%v", output.String(), err)
	}
	store, err = storage.Open(storePath, key)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	engine, err := command.New(store)
	if err != nil {
		t.Fatal(err)
	}
	definition, found, err := engine.Definition("nekotori-local", "nekotori", "daily")
	if err != nil || !found || definition.Version != 1 || definition.DailyReward != 100 || definition.CooldownMS != 86400000 {
		t.Fatalf("persisted definition=%+v found=%v err=%v", definition, found, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	changed := append([]string(nil), args...)
	for i := range changed {
		if changed[i] == "100" {
			changed[i] = "200"
			break
		}
	}
	if err := run(changed, &bytes.Buffer{}); err == nil {
		t.Fatal("changed content reused a committed definition version")
	}

	weeklyArgs := []string{"command", "--store", storePath, "--application", "nekotori-local", "--namespace", "nekotori",
		"--name", "weekly", "--version", "1", "--kind", command.KindWeekly, "--reward-amount", "500", "--cooldown-ms", "604800000"}
	output.Reset()
	if err := run(weeklyArgs, &output); err != nil || !strings.Contains(output.String(), "duplicate=false") {
		t.Fatalf("weekly registration output=%q err=%v", output.String(), err)
	}
	store, err = storage.Open(storePath, key)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	engine, err = command.New(store)
	if err != nil {
		t.Fatal(err)
	}
	definition, found, err = engine.Definition("nekotori-local", "nekotori", "weekly")
	if err != nil || !found || definition.Version != 1 || definition.RewardAmount != 500 || definition.CooldownMS != 604800000 {
		t.Fatalf("persisted weekly definition=%+v found=%v err=%v", definition, found, err)
	}
}

func TestOfflineCommandBundleRegistrationIsAtomicAndReplaySafe(t *testing.T) {
	root := t.TempDir()
	key := []byte("0123456789abcdef0123456789abcdef")
	keyPath := filepath.Join(root, "test.key")
	if err := securefile.WritePrivateNew(keyPath, key); err != nil {
		t.Fatal(err)
	}
	t.Setenv("NEKODB_MASTER_KEY_FILE", keyPath)
	storePath := filepath.Join(root, "store.wal")
	store, err := storage.Open(storePath, key)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	definitions := []command.Definition{
		{Name: "daily", Version: 1, Kind: command.KindDaily, Enabled: true, DailyReward: 100, CooldownMS: 86_400_000},
		{Name: "weekly", Version: 1, Kind: command.KindWeekly, Enabled: true, RewardAmount: 500, CooldownMS: 604_800_000},
		{Name: "buy", Version: 2, Kind: command.KindPurchase, Enabled: false,
			Rotation: &command.CatalogRotation{IntervalMS: 604_800_000, Count: 2},
			Products: []command.Product{
				{ID: "tea-cup", Name: "Royal Tea Cup", Price: 35, RotationWeight: 3},
				{ID: "moon-bow", Name: "Moon Bow", Price: 25},
				{ID: "storybook", Name: "Moonlit Storybook", Price: 55, RotationWeight: 2},
			}},
	}
	encoded, err := json.Marshal(definitions)
	if err != nil {
		t.Fatal(err)
	}
	definitionsPath := filepath.Join(root, "definitions.json")
	if err := os.WriteFile(definitionsPath, encoded, 0o600); err != nil {
		t.Fatal(err)
	}
	args := []string{"command-bundle", "--store", storePath, "--application", "nekotori-local", "--namespace", "nekotori",
		"--definitions-file", definitionsPath}
	var output bytes.Buffer
	if err := run(args, &output); err != nil || !strings.Contains(output.String(), "definitions=3 duplicate=false") {
		t.Fatalf("first bundle output=%q err=%v", output.String(), err)
	}
	store, err = storage.Open(storePath, key)
	if err != nil {
		t.Fatal(err)
	}
	stats, err := store.Stats()
	if err != nil || stats.Sequence != 1 {
		t.Fatalf("bundle used more than one durable transaction: sequence=%d err=%v", stats.Sequence, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	output.Reset()
	if err := run(args, &output); err != nil || !strings.Contains(output.String(), "definitions=3 duplicate=true") {
		t.Fatalf("bundle replay output=%q err=%v", output.String(), err)
	}
	store, err = storage.Open(storePath, key)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	stats, err = store.Stats()
	if err != nil || stats.Sequence != 1 {
		t.Fatalf("bundle replay changed durable state: sequence=%d err=%v", stats.Sequence, err)
	}
	engine, err := command.New(store)
	if err != nil {
		t.Fatal(err)
	}
	for _, expected := range definitions {
		actual, found, getErr := engine.Definition("nekotori-local", "nekotori", expected.Name)
		if getErr != nil || !found || actual.Version != expected.Version || actual.Kind != expected.Kind {
			t.Fatalf("definition %q=%+v found=%v err=%v", expected.Name, actual, found, getErr)
		}
		if expected.Name == "buy" && (actual.Rotation == nil || *actual.Rotation != *expected.Rotation ||
			len(actual.Products) != len(expected.Products) || actual.Products[0].RotationWeight != 3 ||
			actual.Products[1].RotationWeight != 0 || actual.Products[2].RotationWeight != 2) {
			t.Fatalf("rotated purchase definition did not survive bundle storage: %+v", actual)
		}
	}
}

func TestCommandDefinitionBundleReaderRejectsUnknownFieldsAndOversize(t *testing.T) {
	path := filepath.Join(t.TempDir(), "definitions.json")
	if err := os.WriteFile(path, []byte(`[{"name":"daily","version":1,"kind":"economy.daily.v1","enabled":true,"unexpected":true}]`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := readCommandDefinitions(path); err == nil {
		t.Fatal("bundle reader accepted an unknown definition field")
	}
	if err := os.WriteFile(path, bytes.Repeat([]byte{' '}, command.MaxDefinitionBundleBytes+1), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := readCommandDefinitions(path); err == nil {
		t.Fatal("bundle reader accepted an oversized input")
	}
}

func TestOfflinePurchaseCatalogRegistrationIsValidatedAndDurable(t *testing.T) {
	root := t.TempDir()
	keyPath := filepath.Join(root, "test.key")
	if err := securefile.WritePrivateNew(keyPath, []byte("0123456789abcdef0123456789abcdef")); err != nil {
		t.Fatal(err)
	}
	t.Setenv("NEKODB_MASTER_KEY_FILE", keyPath)
	storePath := filepath.Join(root, "store.wal")
	store, err := storage.Open(storePath, []byte("0123456789abcdef0123456789abcdef"))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	catalogPath := filepath.Join(root, "catalog.json")
	if err := os.WriteFile(catalogPath, []byte(`[{"id":"tea-cup","name":"Royal Tea Cup","price":35}]`), 0o600); err != nil {
		t.Fatal(err)
	}
	args := []string{"command", "--store", storePath, "--application", "nekotori-local", "--namespace", "nekotori",
		"--name", "buy", "--version", "1", "--kind", command.KindPurchase, "--products-file", catalogPath}
	if err := run(args, &bytes.Buffer{}); err != nil {
		t.Fatalf("register catalog: %v", err)
	}
	store, err = storage.Open(storePath, []byte("0123456789abcdef0123456789abcdef"))
	if err != nil {
		t.Fatal(err)
	}
	engine, err := command.New(store)
	if err != nil {
		t.Fatal(err)
	}
	definition, found, err := engine.Definition("nekotori-local", "nekotori", "buy")
	if err != nil || !found || len(definition.Products) != 1 || definition.Products[0] != (command.Product{ID: "tea-cup", Name: "Royal Tea Cup", Price: 35}) {
		t.Fatalf("stored purchase definition=%+v found=%v err=%v", definition, found, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(catalogPath, []byte(`[{"id":"tea-cup","name":"@everyone","price":35}]`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := run(args, &bytes.Buffer{}); err == nil {
		t.Fatal("unsafe product name was accepted")
	}
}

func TestCommandRegistersCanonicalMarketplaceDefinition(t *testing.T) {
	root := t.TempDir()
	keyPath := filepath.Join(root, "test.key")
	const key = "0123456789abcdef0123456789abcdef"
	if err := securefile.WritePrivateNew(keyPath, []byte(key)); err != nil {
		t.Fatal(err)
	}
	t.Setenv("NEKODB_MASTER_KEY_FILE", keyPath)
	storePath := filepath.Join(root, "store.wal")
	store, err := storage.Open(storePath, []byte(key))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	productsPath := filepath.Join(root, "market-products.json")
	if err := os.WriteFile(productsPath, []byte(`[{"id":"silver-bell","name":"Silver Bell"}]`), 0o600); err != nil {
		t.Fatal(err)
	}
	args := []string{"command", "--store", storePath, "--application", "nekotori-local", "--namespace", "nekotori",
		"--name", "market", "--version", "1", "--kind", command.KindMarketplace, "--products-file", productsPath}
	if err := run(args, &bytes.Buffer{}); err != nil {
		t.Fatalf("register marketplace: %v", err)
	}
	store, err = storage.Open(storePath, []byte(key))
	if err != nil {
		t.Fatal(err)
	}
	engine, err := command.New(store)
	if err != nil {
		t.Fatal(err)
	}
	definition, found, err := engine.Definition("nekotori-local", "nekotori", "market")
	if err != nil || !found || definition.Kind != command.KindMarketplace || len(definition.Products) != 1 ||
		definition.Products[0].ID != "silver-bell" || definition.Products[0].Name != "Silver Bell" || definition.Products[0].Price != 0 {
		t.Fatalf("stored marketplace definition=%+v found=%v err=%v", definition, found, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(productsPath, []byte(`[{"id":"silver-bell","name":"Silver Bell","price":1}]`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := run(args, &bytes.Buffer{}); err == nil {
		t.Fatal("marketplace definition with a mutable price was accepted")
	}
}
