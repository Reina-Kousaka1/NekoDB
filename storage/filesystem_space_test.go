package storage

import (
	"path/filepath"
	"runtime"
	"testing"
)

func TestFilesystemAvailableBytesIsBoundedToDirectoryProbes(t *testing.T) {
	directory := t.TempDir()
	available, known := FilesystemAvailableBytes(directory)
	if (runtime.GOOS == "linux" || runtime.GOOS == "windows") && !known {
		t.Fatal("filesystem capacity should be available on the supported host platform")
	}
	if known && available == 0 {
		t.Log("filesystem reports no unprivileged free bytes")
	}
	if _, known := FilesystemAvailableBytes(filepath.Join(directory, "missing")); known {
		t.Fatal("missing directory returned a filesystem capacity")
	}
	if _, known := FilesystemAvailableBytes(""); known {
		t.Fatal("empty path returned a filesystem capacity")
	}
}
