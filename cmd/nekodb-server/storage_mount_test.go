package main

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestStorageMountPolicy(t *testing.T) {
	rootInput := t.TempDir()
	root, err := filepath.EvalSymlinks(rootInput)
	if err != nil {
		t.Fatal(err)
	}
	store := filepath.Join(rootInput, "not-created", "store.wal")
	for _, tc := range []struct {
		name      string
		class     mountClass
		allow     bool
		probeErr  error
		wantError string
	}{
		{name: "local", class: mountLocal},
		{name: "unknown", wantError: allowUnknownStorageEnv},
		{name: "unknown override", allow: true},
		{name: "network", class: mountNetwork, wantError: "network storage"},
		{name: "network override refused", class: mountNetwork, allow: true, wantError: "network storage"},
		{name: "inspection error cannot be overridden", allow: true, probeErr: os.ErrPermission, wantError: "determine"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			probes := 0
			overridden, err := validateStorageMount(store, tc.allow, func(path string) (mountClass, error) {
				probes++
				if path != root {
					t.Fatalf("checked %q instead of existing ancestor %q", path, root)
				}
				return tc.class, tc.probeErr
			})
			if tc.wantError == "" && err != nil || tc.wantError != "" && (err == nil || !strings.Contains(err.Error(), tc.wantError)) {
				t.Fatalf("error %v, want %q", err, tc.wantError)
			}
			if probes != 1 || overridden != (tc.name == "unknown override") {
				t.Fatalf("probes=%d overridden=%v", probes, overridden)
			}
			if _, err := os.Stat(filepath.Dir(store)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("validation modified the path: %v", err)
			}
		})
	}
}

func TestStorageMountChecksExistingWALSeparately(t *testing.T) {
	store := filepath.Join(t.TempDir(), "store.wal")
	if err := os.WriteFile(store, []byte("fixture"), 0600); err != nil {
		t.Fatal(err)
	}
	_, err := validateStorageMount(store, true, func(path string) (mountClass, error) {
		if filepath.Base(path) == "store.wal" {
			return mountNetwork, nil
		}
		return mountLocal, nil
	})
	if err == nil || !strings.Contains(err.Error(), "network storage") {
		t.Fatalf("network-mounted WAL not refused: %v", err)
	}
	if _, err := os.Stat(store + ".lock"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("validation created a lock: %v", err)
	}
}
