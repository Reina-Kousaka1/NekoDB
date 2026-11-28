package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

func TestOfflineBackupVerifyAndRestoreCommands(t *testing.T) {
	root := t.TempDir()
	key := []byte("0123456789abcdef0123456789abcdef")
	if len(key) != 32 {
		t.Fatalf("test key length=%d", len(key))
	}
	keyPath := filepath.Join(root, "test.key")
	if err := os.WriteFile(keyPath, key, 0o600); err != nil {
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

func TestBackupCommandDoesNotCreateMissingSource(t *testing.T) {
	keyPath := filepath.Join(t.TempDir(), "test.key")
	if err := os.WriteFile(keyPath, make([]byte, 32), 0o600); err != nil {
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
