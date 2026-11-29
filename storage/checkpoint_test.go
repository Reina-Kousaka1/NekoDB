package storage

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestCheckpointIsCompactReopenableAndPreservesIdempotency(t *testing.T) {
	dir := t.TempDir()
	key := bytes.Repeat([]byte{0x73}, 32)
	sourcePath := filepath.Join(dir, "source.wal")
	source, err := Open(sourcePath, key)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()

	initial := []Mutation{{Key: "guild/1/wallet", Value: []byte("100")}, {Key: "guild/1/profile", Value: []byte("profile-v1")}}
	if _, err := source.Commit("credit-1", initial); err != nil {
		t.Fatal(err)
	}
	if _, err := source.Commit("update-profile", []Mutation{{Key: "guild/1/profile", Value: []byte("profile-v2")}}); err != nil {
		t.Fatal(err)
	}
	if _, err := source.Commit("debit-1", []Mutation{{Key: "guild/1/wallet", Value: []byte("80")}}); err != nil {
		t.Fatal(err)
	}

	checkpointPath := filepath.Join(dir, "checkpoint.db")
	info, err := source.CreateCheckpoint(checkpointPath, key)
	if err != nil {
		t.Fatal(err)
	}
	if info.Sequence != 3 || info.LiveKeys != 2 || info.Receipts != 3 || info.PayloadBytes == 0 {
		t.Fatalf("checkpoint info = %#v", info)
	}

	checkpoint, err := Open(checkpointPath, key)
	if err != nil {
		t.Fatal(err)
	}
	if checkpoint.format != checkpointVersion {
		t.Fatalf("checkpoint format = %d, want %d", checkpoint.format, checkpointVersion)
	}
	compactStats, err := checkpoint.Stats()
	if err != nil || compactStats.BaseBytes <= headerSize || compactStats.WALBytes != 0 ||
		compactStats.StorageBytes != compactStats.BaseBytes || compactStats.MaxWALBytes != maxStoreBytes-compactStats.BaseBytes {
		t.Fatalf("checkpoint storage stats = %#v, %v", compactStats, err)
	}
	for key, want := range map[string]string{"guild/1/wallet": "80", "guild/1/profile": "profile-v2"} {
		got, ok, err := checkpoint.Get(key)
		if err != nil || !ok || string(got) != want {
			t.Fatalf("checkpoint Get(%q) = %q, %v, %v; want %q", key, got, ok, err, want)
		}
	}
	prior, ok, err := checkpoint.Receipt("credit-1")
	if err != nil || !ok || prior.Sequence != 1 {
		t.Fatalf("checkpoint receipt = %#v, %v, %v", prior, ok, err)
	}
	duplicate, err := checkpoint.Commit("credit-1", initial)
	if err != nil || !duplicate.Duplicate || duplicate.Sequence != 1 {
		t.Fatalf("duplicate after checkpoint = %#v, %v", duplicate, err)
	}
	if got, _, _ := checkpoint.Get("guild/1/wallet"); string(got) != "80" {
		t.Fatalf("duplicate replay changed checkpointed wallet: %q", got)
	}

	if _, err := checkpoint.Commit("credit-2", []Mutation{{Key: "guild/1/wallet", Value: []byte("95")}}); err != nil {
		t.Fatal(err)
	}
	if err := checkpoint.Close(); err != nil {
		t.Fatal(err)
	}
	checkpoint, err = Open(checkpointPath, key)
	if err != nil {
		t.Fatal(err)
	}
	defer checkpoint.Close()
	stats, err := checkpoint.Stats()
	if err != nil || stats.Sequence != 4 || stats.Receipts != 4 || stats.BaseBytes <= headerSize ||
		stats.WALBytes <= 0 || stats.StorageBytes != stats.BaseBytes+stats.WALBytes {
		t.Fatalf("reopened checkpoint stats = %#v, %v", stats, err)
	}
	if got, _, _ := checkpoint.Get("guild/1/wallet"); string(got) != "95" {
		t.Fatalf("post-checkpoint commit = %q, want 95", got)
	}
}

func TestCheckpointRejectsWrongKeyTamperingAndTruncation(t *testing.T) {
	dir := t.TempDir()
	key := bytes.Repeat([]byte{0x24}, 32)
	source, err := Open(filepath.Join(dir, "source.wal"), key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := source.Commit("one", []Mutation{{Key: "wallet", Value: []byte("1")}}); err != nil {
		t.Fatal(err)
	}
	checkpointPath := filepath.Join(dir, "checkpoint.db")
	if _, err := source.CreateCheckpoint(checkpointPath, key); err != nil {
		t.Fatal(err)
	}
	if err := source.Close(); err != nil {
		t.Fatal(err)
	}

	wrongKey := bytes.Repeat([]byte{0x25}, 32)
	if _, err := Open(checkpointPath, wrongKey); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("wrong-key open error = %v, want ErrInvalidKey", err)
	}

	corruptPath := filepath.Join(dir, "corrupt.db")
	data, err := os.ReadFile(checkpointPath)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] ^= 0x80
	if err := os.WriteFile(corruptPath, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(corruptPath, key); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("tampered checkpoint open error = %v, want ErrCorrupt", err)
	}

	truncatedPath := filepath.Join(dir, "truncated.db")
	if err := os.WriteFile(truncatedPath, data[:len(data)-1], 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(truncatedPath, key); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("truncated checkpoint open error = %v, want ErrCorrupt", err)
	}
}

func TestCheckpointNeverReplacesExistingDestination(t *testing.T) {
	dir := t.TempDir()
	key := bytes.Repeat([]byte{0x55}, 32)
	source, err := Open(filepath.Join(dir, "source.wal"), key)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	if _, err := source.Commit("one", []Mutation{{Key: "wallet", Value: []byte("1")}}); err != nil {
		t.Fatal(err)
	}
	destination := filepath.Join(dir, "existing.db")
	if err := os.WriteFile(destination, []byte("leave-me"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := source.CreateCheckpoint(destination, key); !errors.Is(err, ErrCheckpointExists) {
		t.Fatalf("existing destination error = %v, want ErrCheckpointExists", err)
	}
	got, err := os.ReadFile(destination)
	if err != nil || string(got) != "leave-me" {
		t.Fatalf("existing destination was modified: %q, %v", got, err)
	}
	if _, err := source.Commit("two", []Mutation{{Key: "wallet", Value: []byte("2")}}); err != nil {
		t.Fatalf("source unavailable after rejected checkpoint: %v", err)
	}
}
