//go:build aix || darwin || dragonfly || freebsd || linux || netbsd || openbsd || solaris

package storage

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestOpenRejectsSymlinkStorePath(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "target.wal")
	if err := os.WriteFile(target, []byte("not a database"), 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "linked.wal")
	if err := os.Symlink(target, link); err != nil {
		t.Skipf("symlink creation unavailable: %v", err)
	}
	if _, err := Open(link, testKey()); err == nil || errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Open followed a symlink or treated it as a missing store: %v", err)
	}
	if data, err := os.ReadFile(target); err != nil || string(data) != "not a database" {
		t.Fatalf("symlink target changed: data=%q err=%v", data, err)
	}
}

func TestOpenTightensExistingStorePermissions(t *testing.T) {
	path := filepath.Join(t.TempDir(), "permissions.wal")
	store, err := Open(path, testKey())
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0o644); err != nil {
		t.Fatal(err)
	}
	store, err = Open(path, testKey())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Fatalf("existing store permissions=%#o, want 0600", got)
	}
}
