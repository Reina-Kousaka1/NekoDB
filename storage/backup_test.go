package storage

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestStandaloneBackupRestoreWithoutSourceStore(t *testing.T) {
	root := t.TempDir()
	sourceDir := filepath.Join(root, "source")
	if err := os.Mkdir(sourceDir, 0o700); err != nil {
		t.Fatal(err)
	}
	sourcePath := filepath.Join(sourceDir, "store.wal")
	s, err := Open(sourcePath, testKey())
	if err != nil {
		t.Fatal(err)
	}
	requests := []struct {
		id, digest string
		key, value string
	}{
		{"daily:g1:u1", digestFor("daily-1"), "wallet/g1/u1", "100"},
		{"daily:g1:u2", digestFor("daily-2"), "wallet/g1/u2", "250"},
		{"purchase:g1:u1:1", digestFor("purchase-1"), "wallet/g1/u1", "75"},
	}
	for _, request := range requests {
		_, err := s.Transact(request.id, request.digest, func(ReadTx) ([]Mutation, error) {
			return []Mutation{{Key: request.key, Value: []byte(request.value)}, {Key: "history/" + request.id, Value: []byte(request.value)}}, nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	backupPath := filepath.Join(root, "independent", "royal-backup.nekobak")
	if err := os.Mkdir(filepath.Dir(backupPath), 0o700); err != nil {
		t.Fatal(err)
	}
	info, err := s.CreateBackup(backupPath, testKey())
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	// Move the complete source tree out of reach before restoring.
	if err := os.Rename(sourceDir, filepath.Join(root, "source-unavailable")); err != nil {
		t.Fatal(err)
	}
	restoreDir := filepath.Join(root, "restored")
	if err := os.Mkdir(restoreDir, 0o700); err != nil {
		t.Fatal(err)
	}
	restorePath := filepath.Join(restoreDir, "store.wal")
	restoredInfo, err := RestoreBackup(backupPath, restorePath, testKey())
	if err != nil || restoredInfo != info {
		t.Fatalf("restore info=%+v expected=%+v err=%v", restoredInfo, info, err)
	}
	restored, err := Open(restorePath, testKey())
	if err != nil {
		t.Fatal(err)
	}
	for _, expected := range []struct{ key, value string }{
		{"wallet/g1/u1", "75"}, {"wallet/g1/u2", "250"},
		{"history/daily:g1:u1", "100"}, {"history/daily:g1:u2", "250"},
		{"history/purchase:g1:u1:1", "75"},
	} {
		value, ok, err := restored.Get(expected.key)
		if err != nil || !ok || string(value) != expected.value {
			t.Fatalf("key=%q value=%q ok=%v err=%v", expected.key, value, ok, err)
		}
	}
	for _, request := range requests {
		receipt, ok, err := restored.Receipt(request.id)
		if err != nil || !ok || receipt.Sequence == 0 {
			t.Fatalf("receipt %q=%+v ok=%v err=%v", request.id, receipt, ok, err)
		}
		duplicate, err := restored.Transact(request.id, request.digest, func(ReadTx) ([]Mutation, error) {
			t.Fatal("duplicate request unexpectedly invoked transaction builder")
			return nil, nil
		})
		if err != nil || !duplicate.Duplicate || duplicate.Sequence != receipt.Sequence {
			t.Fatalf("duplicate receipt=%+v original=%+v err=%v", duplicate, receipt, err)
		}
	}
	if err := restored.Close(); err != nil {
		t.Fatal(err)
	}
	// A second open represents another process lifetime and must retain both
	// balances and idempotency receipts.
	reopened, err := Open(restorePath, testKey())
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if got, ok, err := reopened.Get("wallet/g1/u2"); err != nil || !ok || string(got) != "250" {
		t.Fatalf("post-restart balance=%q ok=%v err=%v", got, ok, err)
	}
	if duplicate, err := reopened.Transact("daily:g1:u2", digestFor("daily-2"), func(ReadTx) ([]Mutation, error) {
		t.Fatal("post-restart duplicate unexpectedly invoked transaction builder")
		return nil, nil
	}); err != nil || !duplicate.Duplicate {
		t.Fatalf("post-restart duplicate=%+v err=%v", duplicate, err)
	}
}

func FuzzVerifyBackup(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte("NEKOBK01"))
	f.Add(makeFuzzBackup(f))

	f.Fuzz(func(t *testing.T, artifact []byte) {
		// Keep fuzz cases small; the format's full 256 MiB bound is covered by
		// regular size-limit tests rather than allocating that amount per input.
		if len(artifact) > 1<<20 {
			t.Skip()
		}
		path := filepath.Join(t.TempDir(), "candidate.nekobak")
		if err := os.WriteFile(path, artifact, 0o600); err != nil {
			t.Fatal(err)
		}
		_, _ = VerifyBackup(path, testKey())
	})
}

func FuzzRestoreBackup(f *testing.F) {
	f.Add([]byte{})
	f.Add(makeFuzzBackup(f))

	f.Fuzz(func(t *testing.T, artifact []byte) {
		if len(artifact) > 1<<20 {
			t.Skip()
		}
		dir := t.TempDir()
		backupPath := filepath.Join(dir, "candidate.nekobak")
		destination := filepath.Join(dir, "restored.wal")
		if err := os.WriteFile(backupPath, artifact, 0o600); err != nil {
			t.Fatal(err)
		}
		_, restoreErr := RestoreBackup(backupPath, destination, testKey())
		if restoreErr != nil {
			if _, err := os.Lstat(destination); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("failed restore left a destination behind: %v", err)
			}
			return
		}
		store, err := Open(destination, testKey())
		if err != nil {
			t.Fatalf("successful restore could not be reopened: %v", err)
		}
		if err := store.Close(); err != nil {
			t.Fatalf("restored store could not close cleanly: %v", err)
		}
	})
}

func makeFuzzBackup(f *testing.F) []byte {
	f.Helper()
	dir := f.TempDir()
	store, err := Open(filepath.Join(dir, "source.wal"), testKey())
	if err != nil {
		f.Fatal(err)
	}
	if _, err := store.Commit("fuzz-backup-seed", []Mutation{{Key: "seed", Value: []byte("synthetic")}}); err != nil {
		_ = store.Close()
		f.Fatal(err)
	}
	if _, err := store.CreateBackup(filepath.Join(dir, "seed.nekobak"), testKey()); err != nil {
		_ = store.Close()
		f.Fatal(err)
	}
	if err := store.Close(); err != nil {
		f.Fatal(err)
	}
	seed, err := os.ReadFile(filepath.Join(dir, "seed.nekobak"))
	if err != nil {
		f.Fatal(err)
	}
	return seed
}

func TestBackupReadersRejectSymlinkPaths(t *testing.T) {
	root := t.TempDir()
	source, err := Open(filepath.Join(root, "source.wal"), testKey())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := source.Commit("backup-symlink-seed", []Mutation{{Key: "synthetic", Value: []byte("value")}}); err != nil {
		_ = source.Close()
		t.Fatal(err)
	}
	backupPath := filepath.Join(root, "valid.backup")
	if _, err := source.CreateBackup(backupPath, testKey()); err != nil {
		_ = source.Close()
		t.Fatal(err)
	}
	if err := source.Close(); err != nil {
		t.Fatal(err)
	}
	linkPath := filepath.Join(root, "backup-link")
	if err := os.Symlink(backupPath, linkPath); err != nil {
		t.Skipf("symlinks are unavailable in this environment: %v", err)
	}
	if _, err := VerifyBackup(linkPath, testKey()); !errors.Is(err, ErrBackupCorrupt) {
		t.Fatalf("VerifyBackup followed symlink: %v", err)
	}
	if _, err := RestoreBackup(linkPath, filepath.Join(root, "restored.wal"), testKey()); !errors.Is(err, ErrBackupCorrupt) {
		t.Fatalf("RestoreBackup followed symlink: %v", err)
	}
}

func TestBackupReadersRejectDirectoryPaths(t *testing.T) {
	root := t.TempDir()
	if _, err := VerifyBackup(root, testKey()); !errors.Is(err, ErrBackupCorrupt) {
		t.Fatalf("VerifyBackup accepted a directory: %v", err)
	}
	if _, err := RestoreBackup(root, filepath.Join(root, "restored.wal"), testKey()); !errors.Is(err, ErrBackupCorrupt) {
		t.Fatalf("RestoreBackup accepted a directory: %v", err)
	}
}

func TestCreateBackupRejectsExternallyCorruptedWALBeforePublication(t *testing.T) {
	root := t.TempDir()
	sourcePath := filepath.Join(root, "store.wal")
	store, err := Open(sourcePath, testKey())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if _, err := store.Commit("seed", []Mutation{{Key: "wallet/user", Value: []byte("100")}}); err != nil {
		t.Fatal(err)
	}

	// The lifetime lock prevents another NekoDB opener from writing, but it
	// cannot prevent a same-permission process from directly modifying the file.
	file, err := os.OpenFile(sourcePath, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	position := int64(headerSize + framePrefixSize + sequenceSize + nonceSize)
	var original [1]byte
	if _, err := file.ReadAt(original[:], position); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	corrupted := []byte{original[0] ^ 0x80}
	if _, err := file.WriteAt(corrupted, position); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}

	backupPath := filepath.Join(root, "backup.nekobak")
	if _, err := store.CreateBackup(backupPath, testKey()); !errors.Is(err, ErrBackupCorrupt) {
		t.Fatalf("backup from corrupted WAL error=%v", err)
	}
	if _, err := os.Lstat(backupPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("invalid backup was published: stat error=%v", err)
	}
}

func TestStandaloneBackupRestoresCompactCheckpoint(t *testing.T) {
	dir := t.TempDir()
	key := testKey()
	source, err := Open(filepath.Join(dir, "source.wal"), key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := source.Transact("daily:g1:u1", digestFor("daily"), func(ReadTx) ([]Mutation, error) {
		return []Mutation{{Key: "wallet/g1/u1", Value: []byte("120")}}, nil
	}); err != nil {
		t.Fatal(err)
	}
	var finalValue []byte
	for i := 0; i < 20; i++ {
		finalValue = bytes.Repeat([]byte{byte('a' + i%26)}, 64<<10)
		if _, err := source.Commit(fmt.Sprintf("rewrite-%02d", i), []Mutation{{Key: "wallet/g1/u1", Value: finalValue}}); err != nil {
			t.Fatal(err)
		}
	}
	sourceStats, err := source.Stats()
	if err != nil {
		t.Fatal(err)
	}
	sourceFileStat, err := source.file.Stat()
	if err != nil {
		t.Fatal(err)
	}
	sourceBefore, err := io.ReadAll(io.NewSectionReader(source.file, 0, sourceFileStat.Size()))
	if err != nil {
		t.Fatal(err)
	}
	backupPath := filepath.Join(dir, "external", "checkpoint-backup")
	if err := os.Mkdir(filepath.Dir(backupPath), 0o700); err != nil {
		t.Fatal(err)
	}
	backupInfo, err := source.CreateCompactBackup(backupPath, key)
	if err != nil {
		t.Fatal(err)
	}
	if backupInfo.PayloadBytes >= sourceStats.StorageBytes {
		t.Fatalf("compact backup payload=%d, source store bytes=%d", backupInfo.PayloadBytes, sourceStats.StorageBytes)
	}
	sourceFileStat, err = source.file.Stat()
	if err != nil {
		t.Fatal(err)
	}
	sourceAfter, err := io.ReadAll(io.NewSectionReader(source.file, 0, sourceFileStat.Size()))
	if err != nil || !bytes.Equal(sourceBefore, sourceAfter) {
		t.Fatalf("compact backup changed the source WAL: read error=%v", err)
	}
	if err := source.Close(); err != nil {
		t.Fatal(err)
	}
	restoredPath := filepath.Join(dir, "restored", "store.wal")
	if err := os.Mkdir(filepath.Dir(restoredPath), 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := RestoreBackup(backupPath, restoredPath, key); err != nil {
		t.Fatal(err)
	}
	restored, err := Open(restoredPath, key)
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	if got, ok, err := restored.Get("wallet/g1/u1"); err != nil || !ok || !bytes.Equal(got, finalValue) {
		t.Fatalf("restored compact value length=%d ok=%v err=%v", len(got), ok, err)
	}
	if duplicate, err := restored.Transact("daily:g1:u1", digestFor("daily"), func(ReadTx) ([]Mutation, error) {
		t.Fatal("checkpoint backup lost its idempotency receipt")
		return nil, nil
	}); err != nil || !duplicate.Duplicate {
		t.Fatalf("restored checkpoint duplicate=%+v err=%v", duplicate, err)
	}
}

func TestBackupRejectsCorruptionWrongKeyAndOccupiedRestore(t *testing.T) {
	root := t.TempDir()
	s, err := Open(filepath.Join(root, "store.wal"), testKey())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Commit("seed", []Mutation{{Key: "wallet/1", Value: []byte("42")}}); err != nil {
		t.Fatal(err)
	}
	backupPath := filepath.Join(root, "backup")
	if _, err := s.CreateBackup(backupPath, testKey()); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	wrong := bytes.Repeat([]byte{0x19}, 32)
	if _, err := VerifyBackup(backupPath, wrong); !errors.Is(err, ErrBackupAuthentication) {
		t.Fatalf("wrong key error=%v", err)
	}
	occupied := filepath.Join(root, "occupied.wal")
	if err := os.WriteFile(occupied, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := RestoreBackup(backupPath, occupied, testKey()); !errors.Is(err, ErrBackupExists) {
		t.Fatalf("occupied destination error=%v", err)
	}
	before, _ := os.ReadFile(occupied)
	if string(before) != "keep" {
		t.Fatal("restore modified an occupied destination")
	}
	data, err := os.ReadFile(backupPath)
	if err != nil {
		t.Fatal(err)
	}
	tampered := filepath.Join(root, "tampered")
	data[backupCoreSize+headerSize] ^= 0x01
	if err := os.WriteFile(tampered, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyBackup(tampered, testKey()); !errors.Is(err, ErrBackupAuthentication) {
		t.Fatalf("tampered backup error=%v", err)
	}
	truncated := filepath.Join(root, "truncated")
	if err := os.WriteFile(truncated, data[:len(data)-1], 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyBackup(truncated, testKey()); !errors.Is(err, ErrBackupCorrupt) {
		t.Fatalf("truncated backup error=%v", err)
	}
	unknown := filepath.Join(root, "unknown-version")
	data, _ = os.ReadFile(backupPath)
	data[9]++
	if err := os.WriteFile(unknown, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyBackup(unknown, testKey()); !errors.Is(err, ErrBackupCorrupt) {
		t.Fatalf("unknown version error=%v", err)
	}
	if _, err := RestoreBackup(backupPath, filepath.Join(root, "absent", "store.wal"), testKey()); err == nil {
		t.Fatal("restore accepted a missing parent directory")
	}
}

func TestRestoreNeverPublishesWhenPayloadFailsAuthentication(t *testing.T) {
	root := t.TempDir()
	s, err := Open(filepath.Join(root, "store.wal"), testKey())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Commit("seed", []Mutation{{Key: "k", Value: []byte("v")}}); err != nil {
		t.Fatal(err)
	}
	backupPath := filepath.Join(root, "backup")
	if _, err := s.CreateBackup(backupPath, testKey()); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(backupPath)
	if err != nil {
		t.Fatal(err)
	}
	data[backupCoreSize+headerSize] ^= 0x10
	badPath := filepath.Join(root, "bad-backup")
	if err := os.WriteFile(badPath, data, 0o600); err != nil {
		t.Fatal(err)
	}
	destination := filepath.Join(root, "destination", "store.wal")
	if err := os.Mkdir(filepath.Dir(destination), 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := RestoreBackup(badPath, destination, testKey()); !errors.Is(err, ErrBackupAuthentication) {
		t.Fatalf("restore error=%v", err)
	}
	if _, err := os.Lstat(destination); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("partial store was published: stat error=%v", err)
	}
	entries, err := os.ReadDir(filepath.Dir(destination))
	if err != nil || len(entries) != 0 {
		t.Fatalf("temporary restore artifacts remain: entries=%v err=%v", entries, err)
	}
}

func digestFor(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}
