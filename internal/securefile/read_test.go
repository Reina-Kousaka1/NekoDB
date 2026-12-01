package securefile

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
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

func TestReadPrivateAcceptsPublishedSecretAndRejectsUnprotectedFile(t *testing.T) {
	dir := t.TempDir()
	privatePath := filepath.Join(dir, "private.key")
	if err := WritePrivateNew(privatePath, []byte("synthetic secret")); err != nil {
		t.Fatal("publish private fixture:", err)
	}
	got, err := ReadPrivate(privatePath, 64)
	if err != nil || string(got) != "synthetic secret" {
		t.Fatalf("read private file=%q err=%v", got, err)
	}

	unprotectedPath := filepath.Join(dir, "unprotected.key")
	if err := os.WriteFile(unprotectedPath, []byte("synthetic secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" {
		if err := os.Chmod(unprotectedPath, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if got, err := ReadPrivate(unprotectedPath, 64); !errors.Is(err, ErrInvalidFile) || got != nil {
		t.Fatalf("unprotected file was accepted: data=%q err=%v", got, err)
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

func TestWritePrivateNewPublishesWithoutReplacing(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "new.key")
	want := []byte("synthetic-key-material")
	if err := WritePrivateNew(path, want); err != nil {
		t.Fatalf("write new private file: %v", err)
	}
	if runtime.GOOS != "windows" {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm() != 0o600 {
			t.Fatalf("private file mode=%v, want 0600", info.Mode().Perm())
		}
	}
	got, err := ReadBounded(path, int64(len(want)))
	if err != nil || string(got) != string(want) {
		t.Fatalf("read published file=%q err=%v", got, err)
	}
	if err := WritePrivateNew(path, []byte("replacement")); !errors.Is(err, ErrDestinationExists) {
		t.Fatalf("second write err=%v, want ErrDestinationExists", err)
	}
	got, err = ReadBounded(path, int64(len(want)))
	if err != nil || string(got) != string(want) {
		t.Fatalf("existing file changed after rejected replacement: data=%q err=%v", got, err)
	}
}

func TestWritePrivateNewRejectsInvalidDestinations(t *testing.T) {
	dir := t.TempDir()
	if err := WritePrivateNew(filepath.Join(dir, "missing", "key"), []byte("value")); !errors.Is(err, ErrInvalidFile) {
		t.Fatalf("missing parent err=%v, want ErrInvalidFile", err)
	}
	if err := WritePrivateNew(filepath.Join(dir, "empty"), nil); !errors.Is(err, ErrInvalidFile) {
		t.Fatalf("empty data err=%v, want ErrInvalidFile", err)
	}
	target := filepath.Join(dir, "target")
	if err := os.WriteFile(target, []byte("untouched"), 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "link")
	if err := os.Symlink(target, link); err != nil {
		t.Skipf("symlink creation unavailable: %v", err)
	}
	if err := WritePrivateNew(link, []byte("replacement")); !errors.Is(err, ErrDestinationExists) {
		t.Fatalf("symlink destination err=%v, want ErrDestinationExists", err)
	}
	got, err := os.ReadFile(target)
	if err != nil || string(got) != "untouched" {
		t.Fatalf("symlink target changed: data=%q err=%v", got, err)
	}
}

func TestWritePrivateNewConcurrentPublishHasSingleWinner(t *testing.T) {
	path := filepath.Join(t.TempDir(), "shared.key")
	const writers = 12
	var successes atomic.Int32
	var conflicts atomic.Int32
	var wait sync.WaitGroup
	for i := 0; i < writers; i++ {
		wait.Add(1)
		go func(value byte) {
			defer wait.Done()
			err := WritePrivateNew(path, []byte{value, value + 1, value + 2})
			switch {
			case err == nil:
				successes.Add(1)
			case errors.Is(err, ErrDestinationExists):
				conflicts.Add(1)
			default:
				t.Errorf("concurrent private publish failed unexpectedly: %v", err)
			}
		}(byte(i + 1))
	}
	wait.Wait()
	if successes.Load() != 1 || conflicts.Load() != writers-1 {
		t.Fatalf("publish successes=%d conflicts=%d, want one winner", successes.Load(), conflicts.Load())
	}
	data, err := ReadBounded(path, 3)
	if err != nil || len(data) != 3 || data[1] != data[0]+1 || data[2] != data[0]+2 {
		t.Fatalf("published content=%v err=%v; expected one complete writer's value", data, err)
	}
}
