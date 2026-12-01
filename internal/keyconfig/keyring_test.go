package keyconfig

import (
	"path/filepath"
	"testing"

	"github.com/Reina-Kousaka1/NekoDB/internal/securefile"
)

func TestLoadBoundedKeyring(t *testing.T) {
	directory := t.TempDir()
	active := make([]byte, 32)
	legacy := make([]byte, 32)
	legacy[0] = 1
	if err := securefile.WritePrivateNew(filepath.Join(directory, "active-2.key"), active); err != nil {
		t.Fatal(err)
	}
	if err := securefile.WritePrivateNew(filepath.Join(directory, "legacy-1.key"), legacy); err != nil {
		t.Fatal(err)
	}
	ring, err := Load(directory, "active-2", "legacy-1")
	if err != nil {
		t.Fatal("load valid keyring:", err)
	}
	if ring.ActiveKeyID() != "active-2" {
		t.Fatalf("active key ID = %q", ring.ActiveKeyID())
	}
	key, err := ring.KeyForID("legacy-1")
	if err != nil || len(key) != 32 || key[0] != 1 {
		t.Fatalf("legacy key lookup failed: len=%d err=%v", len(key), err)
	}
	clear(key)
}

func TestLoadRejectsInvalidKeyringInputs(t *testing.T) {
	directory := t.TempDir()
	tests := []struct {
		name     string
		activeID string
		legacyID string
		keyBytes []byte
		filename string
	}{
		{name: "missing active key", activeID: "missing", filename: "present.key", keyBytes: make([]byte, 32)},
		{name: "invalid key length", activeID: "short", filename: "short.key", keyBytes: []byte("short")},
		{name: "invalid ID", activeID: "bad/id", filename: "bad_id.key", keyBytes: make([]byte, 32)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			current := t.TempDir()
			if err := securefile.WritePrivateNew(filepath.Join(current, test.filename), test.keyBytes); err != nil {
				t.Fatal(err)
			}
			if _, err := Load(current, test.activeID, test.legacyID); err == nil {
				t.Fatal("Load accepted an invalid keyring")
			}
		})
	}
	if _, err := Load(directory, "active", ""); err == nil {
		t.Fatal("Load accepted an empty keyring directory")
	}
	if _, err := Load(filepath.Join(directory, "missing"), "active", ""); err == nil {
		t.Fatal("Load accepted a missing keyring directory")
	}
}
