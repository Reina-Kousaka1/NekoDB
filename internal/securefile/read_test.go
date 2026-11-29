package securefile

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestReadBoundedValidatesSizeAndFileType(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "small.json")
	if err := os.WriteFile(path, []byte("1234"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := ReadBounded(path, 4)
	if err != nil || string(got) != "1234" {
		t.Fatalf("bounded read=%q err=%v", got, err)
	}
	if got, err := ReadBounded(path, 3); !errors.Is(err, ErrInvalidFile) || got != nil {
		t.Fatalf("oversized read=%q err=%v", got, err)
	}
	if _, err := ReadBounded(dir, 100); !errors.Is(err, ErrInvalidFile) {
		t.Fatalf("directory read err=%v", err)
	}
	if _, err := ReadBounded(path, 0); !errors.Is(err, ErrInvalidFile) {
		t.Fatalf("zero-limit read err=%v", err)
	}
}

func TestReadBoundedRejectsSymlink(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "target")
	if err := os.WriteFile(target, []byte("synthetic"), 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "link")
	if err := os.Symlink(target, link); err != nil {
		t.Skipf("symlink creation unavailable: %v", err)
	}
	if data, err := ReadBounded(link, 64); !errors.Is(err, ErrInvalidFile) || data != nil {
		t.Fatalf("symlink read=%q err=%v", data, err)
	}
	if data, err := os.ReadFile(target); err != nil || string(data) != "synthetic" {
		t.Fatalf("symlink target changed: data=%q err=%v", data, err)
	}
}
