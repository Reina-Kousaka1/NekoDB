package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadPrincipalsStrictAndBounded(t *testing.T) {
	t.Run("valid policy", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "principals.json")
		policy := `{"nekotori":{"role":"application","namespaces":["dev"],"operations":["health","get"]}}`
		if err := os.WriteFile(path, []byte(policy), 0o600); err != nil {
			t.Fatal(err)
		}
		principals, err := loadPrincipals(path)
		if err != nil || principals["nekotori"].Role != "application" {
			t.Fatalf("principals=%v err=%v", principals, err)
		}
	})
	t.Run("unknown field", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "principals.json")
		if err := os.WriteFile(path, []byte(`{"app":{"role":"application","namespaces":[],"operations":["health"],"admin":true}}`), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := loadPrincipals(path); err == nil {
			t.Fatal("unknown policy field was accepted")
		}
	})
	t.Run("oversized file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "principals.json")
		if err := os.WriteFile(path, make([]byte, maxPolicyFile+1), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := loadPrincipals(path); err == nil {
			t.Fatal("oversized policy file was accepted")
		}
	})
}
