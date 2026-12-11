package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Reina-Kousaka1/NekoDB/internal/securefile"
	"github.com/Reina-Kousaka1/NekoDB/storage"
)

func TestVerifyStoreOfflineRecovery(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "store.wal")
	key := []byte("0123456789abcdef0123456789abcdef")
	keyPath := filepath.Join(root, "test.key")
	if err := securefile.WritePrivateNew(keyPath, key); err != nil {
		t.Fatal(err)
	}
	t.Setenv("NEKODB_MASTER_KEY_FILE", keyPath)
	store, err := storage.Open(path, key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit("first", []storage.Mutation{{Key: "a", Value: []byte("first")}}); err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	first, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	store, err = storage.Open(path, key)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if _, err := store.Commit("second", []storage.Mutation{{Key: "b", Value: []byte("second")}}); err != nil {
		t.Fatal(err)
	}
	verify := func(path string) (string, error) {
		var out bytes.Buffer
		err := run([]string{"verify-store", "--store", path}, &out)
		return out.String(), err
	}
	if _, err := verify(path); err == nil || !strings.Contains(err.Error(), "store is locked") {
		t.Fatalf("active store returned %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	complete, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(complete) <= len(first)+4 {
		t.Fatal("fixture did not include a second record")
	}
	corrupt := bytes.Clone(complete)
	corrupt[len(corrupt)-1] ^= 1
	for _, tc := range []struct {
		name, diagnostic string
		data             []byte
	}{
		{name: "clean", data: complete},
		{name: "short final length", data: complete[:len(first)+2], diagnostic: "incomplete WAL tail after verified sequence 1"},
		{name: "missing final payload", data: complete[:len(first)+4], diagnostic: "incomplete WAL tail after verified sequence 1"},
		{name: "short final payload", data: complete[:len(complete)-1], diagnostic: "incomplete WAL tail after verified sequence 1"},
		{name: "full unauthenticated record", data: corrupt, diagnostic: "authenticated integrity verification failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(path, tc.data, 0600); err != nil {
				t.Fatal(err)
			}
			out, err := verify(path)
			if tc.diagnostic == "" {
				if err != nil || !strings.Contains(out, "sequence=2") {
					t.Fatalf("clean verification: output=%q error=%v", out, err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tc.diagnostic) || out != "" {
				t.Fatalf("verification: output=%q error=%v, want %q", out, err, tc.diagnostic)
			}
			after, err := os.ReadFile(path)
			if err != nil || !bytes.Equal(after, tc.data) {
				t.Fatalf("verification changed the source: %v", err)
			}
		})
	}
}
