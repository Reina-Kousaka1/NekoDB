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
	"testing"
)

func TestBackupGenerationRetentionKeepsTwoRestorableGenerations(t *testing.T) {
	root := t.TempDir()
	backupDir := filepath.Join(root, "backups")
	if err := os.Mkdir(backupDir, 0o700); err != nil {
		t.Fatal(err)
	}
	store, err := Open(filepath.Join(root, "store.wal"), testKey())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	for sequence := 1; sequence <= 4; sequence++ {
		if _, err := store.Commit(fmt.Sprintf("generation-%d", sequence), []Mutation{{
			Key: "wallet/user", Value: []byte(strconv.Itoa(sequence * 100)),
		}}); err != nil {
			t.Fatal(err)
		}
		result, err := store.CreateBackupGeneration(backupDir, testKey(), 2)
		if err != nil {
			t.Fatalf("generation %d: %v", sequence, err)
		}
		wantCount := sequence
		if wantCount > 2 {
			wantCount = 2
		}
		if result.GenerationCount != wantCount || result.Created.Sequence != uint64(sequence) {
			t.Fatalf("generation %d result=%+v", sequence, result)
		}
	}

	generations, err := readVerifiedGenerations(backupDir, testKey(), hexDatabaseID(store))
	if err != nil {
		t.Fatal(err)
	}
	if len(generations) != 2 || generations[0].info.Sequence != 3 || generations[1].info.Sequence != 4 {
		t.Fatalf("retained generations=%+v", generations)
	}
	for _, generation := range generations {
		restoredPath := filepath.Join(root, fmt.Sprintf("restored-%d.wal", generation.info.Sequence))
		if _, err := RestoreBackup(generation.path, restoredPath, testKey()); err != nil {
			t.Fatalf("restore retained sequence %d: %v", generation.info.Sequence, err)
		}
		restored, err := Open(restoredPath, testKey())
		if err != nil {
			t.Fatal(err)
		}
		value, ok, err := restored.Get("wallet/user")
		closeErr := restored.Close()
		if err != nil || closeErr != nil || !ok || string(value) != strconv.Itoa(int(generation.info.Sequence)*100) {
			t.Fatalf("restored sequence %d balance=%q ok=%v err=%v close=%v", generation.info.Sequence, value, ok, err, closeErr)
		}
	}
}

func TestInspectBackupSetVerifiesAndReportsAggregatesWithoutMutation(t *testing.T) {
	root := t.TempDir()
	backupDir := filepath.Join(root, "backups")
	if err := os.Mkdir(backupDir, 0o700); err != nil {
		t.Fatal(err)
	}
	store, err := Open(filepath.Join(root, "store.wal"), testKey())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	empty, err := InspectBackupSet(backupDir, testKey())
	if err != nil || empty != (BackupSetStatus{}) {
		t.Fatalf("empty status=%+v err=%v", empty, err)
	}
	for sequence := 1; sequence <= 3; sequence++ {
		if _, err := store.Commit(fmt.Sprintf("inspect-%d", sequence), []Mutation{{
			Key: "wallet", Value: []byte(strconv.Itoa(sequence)),
		}}); err != nil {
			t.Fatal(err)
		}
		if _, err := store.CreateBackupGeneration(backupDir, testKey(), 3); err != nil {
			t.Fatal(err)
		}
	}
	before, err := os.ReadDir(backupDir)
	if err != nil {
		t.Fatal(err)
	}
	var expectedBytes int64
	for _, entry := range before {
		if strings.HasSuffix(entry.Name(), ".nekobak") {
			info, err := entry.Info()
			if err != nil {
				t.Fatal(err)
			}
			expectedBytes += info.Size()
		}
	}
	status, err := InspectBackupSet(backupDir, testKey())
	if err != nil {
		t.Fatal(err)
	}
	if status.GenerationCount != 3 || status.OldestSequence != 1 || status.NewestSequence != 3 || status.TotalBytes != expectedBytes {
		t.Fatalf("status=%+v expected_bytes=%d", status, expectedBytes)
	}
	after, err := os.ReadDir(backupDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(after) != len(before) {
		t.Fatalf("inspection changed directory entry count: before=%d after=%d", len(before), len(after))
	}
	if _, err := InspectBackupSet(backupDir, []byte("wrong-key")); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("invalid key error=%v", err)
	}
	if _, err := InspectBackupSet(filepath.Join(root, "missing"), testKey()); err == nil {
		t.Fatal("missing directory was accepted")
	}
}

func TestInspectBackupSetRejectsDamagedGeneration(t *testing.T) {
	root := t.TempDir()
	backupDir := filepath.Join(root, "backups")
	if err := os.Mkdir(backupDir, 0o700); err != nil {
		t.Fatal(err)
	}
	store, err := Open(filepath.Join(root, "store.wal"), testKey())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if _, err := store.Commit("inspect-corrupt", []Mutation{{Key: "wallet", Value: []byte("1")}}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateBackupGeneration(backupDir, testKey(), 2); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(backupDir)
	if err != nil {
		t.Fatal(err)
	}
	var artifact string
	for _, entry := range entries {
		if strings.HasSuffix(entry.Name(), ".nekobak") {
			artifact = filepath.Join(backupDir, entry.Name())
			break
		}
	}
	contents, err := os.ReadFile(artifact)
	if err != nil {
		t.Fatal(err)
	}
	contents[len(contents)-1] ^= 0x80
	if err := os.WriteFile(artifact, contents, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := InspectBackupSet(backupDir, testKey()); !errors.Is(err, ErrBackupSetCorrupt) {
		t.Fatalf("damaged backup error=%v", err)
	}
}

func TestInspectBackupSetWithKeyringVerifiesRotatedGenerations(t *testing.T) {
	root := t.TempDir()
	backupDir := filepath.Join(root, "backups")
	if err := os.Mkdir(backupDir, 0o700); err != nil {
		t.Fatal(err)
	}
	oldKey, newKey := testKey(), bytes.Repeat([]byte{0x73}, 32)
	oldRing, err := NewKeyring("old-key", map[string][]byte{"old-key": oldKey}, "")
	if err != nil {
		t.Fatal(err)
	}
	store, err := OpenWithKeyring(filepath.Join(root, "store.wal"), oldRing)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if _, err := store.Commit("keyring-inspect-1", []Mutation{{Key: "wallet", Value: []byte("1")}}); err != nil {
		t.Fatal(err)
	}
	first, err := store.CreateBackupGenerationWithKeyring(backupDir, oldKey, oldRing, "", 2)
	if err != nil {
		t.Fatal(err)
	}
	if first.Created.Sequence != 1 {
		t.Fatalf("first backup sequence=%d", first.Created.Sequence)
	}
	if _, err := store.RotateKey(oldKey, newKey, "new-key", filepath.Join(root, "rollback.nekobak")); err != nil {
		t.Fatalf("rotate test store key: %v", err)
	}
	ring, err := NewKeyring("new-key", map[string][]byte{"old-key": oldKey, "new-key": newKey}, "old-key")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit("keyring-inspect-2", []Mutation{{Key: "wallet", Value: []byte("2")}}); err != nil {
		t.Fatal(err)
	}
	second, err := store.CreateBackupGenerationWithKeyring(backupDir, newKey, ring, "old-key", 2)
	if err != nil || second.Created.Sequence != 2 {
		t.Fatalf("second backup=%+v err=%v", second, err)
	}
	if _, err := store.Commit("keyring-inspect-3", []Mutation{{Key: "wallet", Value: []byte("3")}}); err != nil {
		t.Fatal(err)
	}
	third, err := store.CreateBackupGenerationWithKeyring(backupDir, newKey, ring, "old-key", 2)
	if err != nil {
		t.Fatal(err)
	}
	if third.Created.Sequence != 3 || third.Removed != 1 || third.GenerationCount != 2 {
		t.Fatalf("third backup retention=%+v", third)
	}
	status, err := InspectBackupSetWithKeyring(backupDir, ring, "old-key")
	if err != nil {
		t.Fatal(err)
	}
	if status.GenerationCount != 2 || status.OldestSequence != 2 || status.NewestSequence != 3 {
		t.Fatalf("rotated backup status=%+v", status)
	}
	if _, err := InspectBackupSetWithKeyring(backupDir, oldRing, ""); !errors.Is(err, ErrBackupSetCorrupt) {
		t.Fatalf("missing rotated key error=%v", err)
	}
}

func TestBackupGenerationRefusesCorruptExistingGenerationWithoutDeletingIt(t *testing.T) {
	root := t.TempDir()
	backupDir := filepath.Join(root, "backups")
	if err := os.Mkdir(backupDir, 0o700); err != nil {
		t.Fatal(err)
	}
	store, err := Open(filepath.Join(root, "store.wal"), testKey())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if _, err := store.Commit("generation-1", []Mutation{{Key: "wallet", Value: []byte("10")}}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateBackupGeneration(backupDir, testKey(), 2); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(backupDir)
	if err != nil {
		t.Fatal(err)
	}
	var artifact string
	for _, entry := range entries {
		if len(entry.Name()) >= len("nekodb-gen-") && entry.Name()[:len("nekodb-gen-")] == "nekodb-gen-" {
			artifact = filepath.Join(backupDir, entry.Name())
		}
	}
	if artifact == "" {
		t.Fatal("generation artifact not found")
	}
	contents, err := os.ReadFile(artifact)
	if err != nil {
		t.Fatal(err)
	}
	contents[len(contents)-1] ^= 0xff
	if err := os.WriteFile(artifact, contents, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit("generation-2", []Mutation{{Key: "wallet", Value: []byte("20")}}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateBackupGeneration(backupDir, testKey(), 2); !errors.Is(err, ErrBackupSetCorrupt) {
		t.Fatalf("corrupt generation error=%v", err)
	}
	if _, err := os.Stat(artifact); err != nil {
		t.Fatalf("corrupt source generation was deleted: %v", err)
	}
}

func TestBackupGenerationPruningFailureLeavesTwoVerifiedGenerations(t *testing.T) {
	root := t.TempDir()
	backupDir := filepath.Join(root, "backups")
	if err := os.Mkdir(backupDir, 0o700); err != nil {
		t.Fatal(err)
	}
	store, err := Open(filepath.Join(root, "store.wal"), testKey())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	for sequence := 1; sequence <= 4; sequence++ {
		if _, err := store.Commit(fmt.Sprintf("prune-%d", sequence), []Mutation{{Key: "counter", Value: []byte(strconv.Itoa(sequence))}}); err != nil {
			t.Fatal(err)
		}
		if _, err := store.CreateBackupGeneration(backupDir, testKey(), maxBackupGenerations); err != nil {
			t.Fatal(err)
		}
	}
	generations, err := readVerifiedGenerations(backupDir, testKey(), hexDatabaseID(store))
	if err != nil || len(generations) != 4 {
		t.Fatalf("generations=%d err=%v", len(generations), err)
	}
	removeCalls := 0
	remaining, removed, err := pruneBackupGenerations(generations, 2, testKey(), func(path string) error {
		removeCalls++
		if removeCalls == 2 {
			return errors.New("synthetic removal interruption")
		}
		return os.Remove(path)
	})
	if err == nil || removed != 1 || len(remaining) != 3 {
		t.Fatalf("remaining=%d removed=%d err=%v", len(remaining), removed, err)
	}
	for _, generation := range remaining {
		if err := verifyGeneration(generation.path, testKey(), generation.info); err != nil {
			t.Fatalf("remaining generation %d is not restorable: %v", generation.info.Sequence, err)
		}
	}
}

func TestBackupGenerationRejectsStaleSourceAndInterruptedSet(t *testing.T) {
	root := t.TempDir()
	backupDir := filepath.Join(root, "backups")
	if err := os.Mkdir(backupDir, 0o700); err != nil {
		t.Fatal(err)
	}
	sourcePath := filepath.Join(root, "source.wal")
	store, err := Open(sourcePath, testKey())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit("generation-1", []Mutation{{Key: "wallet", Value: []byte("10")}}); err != nil {
		t.Fatal(err)
	}
	oldBackup := filepath.Join(root, "old.nekobak")
	if _, err := store.CreateBackup(oldBackup, testKey()); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit("generation-2", []Mutation{{Key: "wallet", Value: []byte("20")}}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateBackupGeneration(backupDir, testKey(), 2); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	stalePath := filepath.Join(root, "stale.wal")
	if _, err := RestoreBackup(oldBackup, stalePath, testKey()); err != nil {
		t.Fatal(err)
	}
	stale, err := Open(stalePath, testKey())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stale.CreateBackupGeneration(backupDir, testKey(), 2); !errors.Is(err, ErrBackupSetRollback) {
		t.Fatalf("stale source error=%v", err)
	}
	if err := stale.Close(); err != nil {
		t.Fatal(err)
	}

	pending := filepath.Join(backupDir, ".nekodb-pending-interrupted.nekobak")
	if err := os.WriteFile(pending, []byte("partial"), 0o600); err != nil {
		t.Fatal(err)
	}
	current, err := Open(sourcePath, testKey())
	if err != nil {
		t.Fatal(err)
	}
	defer current.Close()
	if _, err := current.CreateBackupGeneration(backupDir, testKey(), 2); !errors.Is(err, ErrBackupSetInterrupted) {
		t.Fatalf("interrupted set error=%v", err)
	}
	if _, err := os.Stat(pending); err != nil {
		t.Fatalf("interrupted artifact was removed: %v", err)
	}
}

func TestBackupGenerationSerializesWritersAcrossStoreHandles(t *testing.T) {
	root := t.TempDir()
	backupDir := filepath.Join(root, "backups")
	if err := os.Mkdir(backupDir, 0o700); err != nil {
		t.Fatal(err)
	}
	store, err := Open(filepath.Join(root, "store.wal"), testKey())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	lock, err := openBackupSetLock(filepath.Join(backupDir, ".nekodb-backup-set.lock"))
	if err != nil {
		t.Fatal(err)
	}
	if err := lockBackupSetFile(lock); err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	if _, err := store.CreateBackupGeneration(backupDir, testKey(), 2); !errors.Is(err, ErrBackupSetLocked) {
		t.Fatalf("concurrent set writer error=%v", err)
	}
}

func TestCrossProcessBackupSetLock(t *testing.T) {
	if path := os.Getenv("NEKODB_BACKUP_SET_LOCK_HELPER"); path != "" {
		file, err := openBackupSetLock(path)
		if err != nil {
			t.Fatal(err)
		}
		defer file.Close()
		if err := lockBackupSetFile(file); !errors.Is(err, ErrStoreLocked) {
			t.Fatalf("competing process lock error=%v", err)
		}
		return
	}
	path := filepath.Join(t.TempDir(), ".nekodb-backup-set.lock")
	owner, err := openBackupSetLock(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := lockBackupSetFile(owner); err != nil {
		_ = owner.Close()
		t.Fatal(err)
	}
	defer owner.Close()

	command := exec.Command(os.Args[0], "-test.run=^TestCrossProcessBackupSetLock$")
	command.Env = append(os.Environ(), "NEKODB_BACKUP_SET_LOCK_HELPER="+path)
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("competing process failed: %v; output=%q", err, output)
	}
}

func hexDatabaseID(store *Store) string {
	return fmt.Sprintf("%x", store.dbID[:])
}

func TestParseGenerationFilename(t *testing.T) {
	validID := "00112233445566778899aabbccddeeff"
	sequence, backupID, ok := parseGenerationFilename("nekodb-gen-00000000000000000042-" + validID + ".nekobak")
	if !ok || sequence != 42 || backupID != validID {
		t.Fatalf("parsed filename sequence=%d id=%q ok=%v", sequence, backupID, ok)
	}
	for _, name := range []string{
		"nekodb-gen-42-" + validID + ".nekobak",
		"nekodb-gen-00000000000000000042-xyz.nekobak",
		"nekodb-gen-00000000000000000042-00112233445566778899aabbccddeeff.extra",
	} {
		if _, _, ok := parseGenerationFilename(name); ok {
			t.Errorf("accepted malformed generation filename %q", name)
		}
	}
}
