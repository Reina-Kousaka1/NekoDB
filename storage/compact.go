package storage

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// Compact replaces the active WAL with a verified encrypted checkpoint of the
// same committed state. It retains every idempotency receipt. The Store must
// be opened by this version, which holds a stable sidecar lock for its entire
// lifetime; older binaries must be stopped before upgrading and compacting.
// A concurrent in-process commit causes ErrCompactConflict and leaves the WAL
// unchanged. The compacted file is atomically renamed over the active path.
func (s *Store) Compact(masterKey []byte) (CheckpointInfo, error) {
	return s.compactWithPublisher(masterKey, publishReplace)
}

func (s *Store) compactWithPublisher(masterKey []byte, publish func(string, string) error) (CheckpointInfo, error) {
	if s == nil || len(masterKey) != 32 {
		return CheckpointInfo{}, ErrInvalidKey
	}
	if publish == nil {
		return CheckpointInfo{}, ErrInvalidMutation
	}
	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return CheckpointInfo{}, ErrClosed
	}
	dir, activePath := filepath.Dir(s.path), s.path
	s.mu.RUnlock()

	placeholder, err := os.CreateTemp(dir, ".nekodb-active-checkpoint-*")
	if err != nil {
		return CheckpointInfo{}, fmt.Errorf("reserve active checkpoint path: %w", err)
	}
	checkpointPath := placeholder.Name()
	if err := placeholder.Close(); err != nil {
		_ = os.Remove(checkpointPath)
		return CheckpointInfo{}, fmt.Errorf("close reserved active checkpoint path: %w", err)
	}
	if err := os.Remove(checkpointPath); err != nil {
		return CheckpointInfo{}, fmt.Errorf("prepare active checkpoint path: %w", err)
	}
	defer os.Remove(checkpointPath)

	info, err := s.CreateCheckpoint(checkpointPath, masterKey)
	if err != nil {
		return CheckpointInfo{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.file == nil || s.lockFile == nil {
		return CheckpointInfo{}, ErrClosed
	}
	if s.poisoned {
		return CheckpointInfo{}, ErrOutcomeUnknown
	}
	if s.sequence != info.Sequence || s.dbIDHex() != info.DatabaseID {
		return CheckpointInfo{}, ErrCompactConflict
	}
	if err := s.file.Sync(); err != nil {
		s.poisoned = true
		return CheckpointInfo{}, ErrOutcomeUnknown
	}
	if err := s.verifyDiskStateLocked(masterKey); err != nil {
		return CheckpointInfo{}, err
	}

	candidate, err := openExistingStoreFile(checkpointPath)
	if err != nil {
		return CheckpointInfo{}, fmt.Errorf("open verified checkpoint candidate: %w", err)
	}
	candidateStore := newStore(candidate, checkpointPath)
	if err := candidateStore.recover(masterKey); err != nil {
		_ = candidate.Close()
		return CheckpointInfo{}, fmt.Errorf("verify checkpoint candidate: %w", err)
	}
	if !sameStoreState(s, candidateStore) {
		_ = candidate.Close()
		return CheckpointInfo{}, ErrCorrupt
	}
	if err := candidate.Close(); err != nil {
		return CheckpointInfo{}, fmt.Errorf("close verified checkpoint candidate: %w", err)
	}

	oldFile := s.file
	if err := oldFile.Sync(); err != nil {
		s.poisoned = true
		return CheckpointInfo{}, ErrOutcomeUnknown
	}
	if err := oldFile.Close(); err != nil {
		s.file = nil
		if reopenErr := s.reopenActiveLocked(masterKey, true); reopenErr != nil {
			s.closed = true
		}
		return CheckpointInfo{}, fmt.Errorf("close active WAL before compaction: %w", ErrOutcomeUnknown)
	}
	s.file = nil
	if err := publish(checkpointPath, activePath); err != nil {
		uncertain := errors.Is(err, ErrOutcomeUnknown)
		reopenErr := s.reopenActiveLocked(masterKey, uncertain)
		if reopenErr != nil {
			s.closed = true
			return CheckpointInfo{}, fmt.Errorf("active compaction failed (%v); reopening the store failed: %w", err, ErrOutcomeUnknown)
		}
		if uncertain {
			return CheckpointInfo{}, fmt.Errorf("active compaction publication outcome is unknown: %w", ErrOutcomeUnknown)
		}
		return CheckpointInfo{}, fmt.Errorf("active compaction was not published: %w", err)
	}
	if err := s.reopenActiveLocked(masterKey, false); err != nil {
		s.poisoned = true
		s.closed = true
		return CheckpointInfo{}, fmt.Errorf("compacted store was published but could not be reopened: %w", ErrOutcomeUnknown)
	}
	return info, nil
}

func (s *Store) dbIDHex() string { return fmt.Sprintf("%x", s.dbID[:]) }

func sameStoreState(left, right *Store) bool {
	if left.dbID != right.dbID || left.sequence != right.sequence || right.format != checkpointVersion ||
		len(left.values) != len(right.values) || len(left.receipts) != len(right.receipts) {
		return false
	}
	for key, value := range left.values {
		other, ok := right.values[key]
		if !ok || !bytes.Equal(value, other) {
			return false
		}
	}
	for id, receipt := range left.receipts {
		if other, ok := right.receipts[id]; !ok || other != receipt {
			return false
		}
	}
	return true
}

// reopenActiveLocked restores a usable handle after replacement. If the
// publication was uncertain, the caller keeps writes disabled even when the
// visible file can be reopened successfully.
func (s *Store) reopenActiveLocked(masterKey []byte, uncertain bool) error {
	file, err := openExistingStoreFile(s.path)
	if err != nil {
		return err
	}
	if err := lockStoreFile(file); err != nil {
		_ = file.Close()
		return err
	}
	if err := secureStoreFile(file); err != nil {
		_ = file.Close()
		return err
	}
	recovered := newStore(file, s.path)
	if err := recovered.recover(masterKey); err != nil {
		_ = file.Close()
		return err
	}
	if !sameLogicalState(s, recovered) {
		_ = file.Close()
		return ErrCorrupt
	}
	// Compaction can discard key history, including delete tombstones needed
	// by transactions that began before publication. Force those callbacks to
	// retry against the reopened checkpoint before adopting its reconstructed
	// key-version map.
	for tracker := range s.activeTrackers {
		tracker.fail(ErrTransactionConflict)
	}
	s.file = file
	s.aead, s.header = recovered.aead, recovered.header
	s.values, s.receipts = recovered.values, recovered.receipts
	s.keyVersions, s.tombstones = recovered.keyVersions, recovered.tombstones
	s.sequence, s.baseBytes, s.format = recovered.sequence, recovered.baseBytes, recovered.format
	if uncertain {
		s.poisoned = true
	}
	return nil
}

func sameLogicalState(left, right *Store) bool {
	if left.dbID != right.dbID || left.sequence != right.sequence ||
		len(left.values) != len(right.values) || len(left.receipts) != len(right.receipts) {
		return false
	}
	for key, value := range left.values {
		if other, ok := right.values[key]; !ok || !bytes.Equal(value, other) {
			return false
		}
	}
	for id, receipt := range left.receipts {
		if other, ok := right.receipts[id]; !ok || other != receipt {
			return false
		}
	}
	return true
}
