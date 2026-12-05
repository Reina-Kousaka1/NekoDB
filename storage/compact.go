package storage

import (
	"bytes"
	"crypto/subtle"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/internal/securefile"
)

// Compact replaces the active WAL with a verified encrypted checkpoint of the
// same committed state. It retains every idempotency receipt. The Store must
// be opened by this version, which holds a stable sidecar lock for its entire
// lifetime; older binaries must be stopped before upgrading and compacting.
// A concurrent in-process commit causes ErrCompactConflict and leaves the WAL
// unchanged. The compacted file is atomically renamed over the active path.
// Compact does not create a rollback backup; use CompactWithBackup when the
// caller needs a verified recovery artifact before active-path replacement.
func (s *Store) Compact(masterKey []byte) (CheckpointInfo, error) {
	return s.compactWithPublisher(masterKey, publishReplace)
}

// CompactWithBackup publishes and verifies a standalone rollback backup of the
// exact compacted state before replacing the active WAL. The backup destination
// must be new, have an existing parent directory, and must not name the active
// store. Keep the backup until the compacted store has been independently
// verified. A backup on the same device does not protect against device loss.
func (s *Store) CompactWithBackup(masterKey []byte, rollbackBackupPath string) (CheckpointInfo, BackupInfo, error) {
	if s == nil {
		return CheckpointInfo{}, BackupInfo{}, ErrClosed
	}
	if len(masterKey) != 32 {
		return CheckpointInfo{}, BackupInfo{}, ErrInvalidKey
	}
	if rollbackBackupPath == "" {
		return CheckpointInfo{}, BackupInfo{}, ErrInvalidMutation
	}
	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return CheckpointInfo{}, BackupInfo{}, ErrClosed
	}
	activePath := s.path
	keyID := s.keyID
	s.mu.RUnlock()
	activeAbs, err := filepath.Abs(activePath)
	if err != nil {
		return CheckpointInfo{}, BackupInfo{}, ErrInvalidMutation
	}
	backupAbs, err := filepath.Abs(rollbackBackupPath)
	if err != nil || samePath(activeAbs, backupAbs) {
		return CheckpointInfo{}, BackupInfo{}, ErrInvalidMutation
	}
	checkpoint, backup, err := s.compactWithKeysAndPublisher(masterKey, masterKey, keyID, backupAbs, publishReplace)
	return checkpoint, backup, err
}

func (s *Store) compactWithPublisher(masterKey []byte, publish func(string, string) error) (CheckpointInfo, error) {
	if s == nil {
		return CheckpointInfo{}, ErrClosed
	}
	keyID := s.KeyID()
	info, _, err := s.compactWithKeysAndPublisher(masterKey, masterKey, keyID, "", publish)
	return info, err
}

// KeyRotationInfo identifies the verified replacement generation and the
// independently restorable rollback backup created before it was published.
type KeyRotationInfo struct {
	Checkpoint CheckpointInfo
	Backup     BackupInfo
}

// RotateKey replaces the active store with a compact generation encrypted by
// destinationMasterKey. Before replacement, it creates and verifies a compact
// rollback backup of that exact generation using sourceMasterKey. The backup
// destination must be new and must not name the active store. Keep both keys
// and the rollback backup until the new generation and the service configuration
// have been independently verified. An uncertain publication leaves this Store
// poisoned and reports ErrOutcomeUnknown; close it and inspect the active file
// before any retry. The backup location should be on an independent device for
// protection against loss of the active device.
func (s *Store) RotateKey(sourceMasterKey, destinationMasterKey []byte, destinationKeyID, rollbackBackupPath string) (KeyRotationInfo, error) {
	if s == nil || len(sourceMasterKey) != 32 || len(destinationMasterKey) != 32 ||
		!validKeyID(destinationKeyID) || rollbackBackupPath == "" ||
		subtle.ConstantTimeCompare(sourceMasterKey, destinationMasterKey) == 1 {
		return KeyRotationInfo{}, ErrInvalidKey
	}
	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return KeyRotationInfo{}, ErrClosed
	}
	sourceKeyID := s.keyID
	activePath := s.path
	s.mu.RUnlock()
	if destinationKeyID == sourceKeyID {
		return KeyRotationInfo{}, ErrInvalidKey
	}
	activeAbs, err := filepath.Abs(activePath)
	if err != nil {
		return KeyRotationInfo{}, ErrInvalidMutation
	}
	backupAbs, err := filepath.Abs(rollbackBackupPath)
	if err != nil || samePath(activeAbs, backupAbs) {
		return KeyRotationInfo{}, ErrInvalidMutation
	}
	checkpoint, backup, err := s.compactWithKeysAndPublisher(sourceMasterKey, destinationMasterKey,
		destinationKeyID, backupAbs, publishReplace)
	return KeyRotationInfo{Checkpoint: checkpoint, Backup: backup}, err
}

func samePath(left, right string) bool {
	left, right = filepath.Clean(left), filepath.Clean(right)
	if runtime.GOOS == "windows" {
		return strings.EqualFold(left, right)
	}
	return left == right
}

func (s *Store) compactWithKeysAndPublisher(sourceMasterKey, destinationMasterKey []byte, destinationKeyID, rollbackBackupPath string,
	publish func(string, string) error) (checkpoint CheckpointInfo, backup BackupInfo, resultErr error) {
	started := time.Now()
	defer func() { s.recordCompaction(started, resultErr) }()
	if s == nil || len(sourceMasterKey) != 32 || len(destinationMasterKey) != 32 ||
		(destinationKeyID != "" && !validKeyID(destinationKeyID)) {
		return CheckpointInfo{}, BackupInfo{}, ErrInvalidKey
	}
	if publish == nil {
		return CheckpointInfo{}, BackupInfo{}, ErrInvalidMutation
	}
	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return CheckpointInfo{}, BackupInfo{}, ErrClosed
	}
	dir, activePath, sourceKeyID := filepath.Dir(s.path), s.path, s.keyID
	s.mu.RUnlock()

	placeholder, err := securefile.CreatePrivateTemp(dir, ".nekodb-active-checkpoint-")
	if err != nil {
		return CheckpointInfo{}, BackupInfo{}, fmt.Errorf("reserve active checkpoint path: %w", err)
	}
	checkpointPath := placeholder.Name()
	if err := placeholder.Close(); err != nil {
		_ = os.Remove(checkpointPath)
		return CheckpointInfo{}, BackupInfo{}, fmt.Errorf("close reserved active checkpoint path: %w", err)
	}
	if err := os.Remove(checkpointPath); err != nil {
		return CheckpointInfo{}, BackupInfo{}, fmt.Errorf("prepare active checkpoint path: %w", err)
	}
	defer os.Remove(checkpointPath)

	info, err := s.CreateCheckpointWithKeyIDs(checkpointPath, sourceMasterKey, destinationMasterKey, destinationKeyID)
	if err != nil {
		return CheckpointInfo{}, BackupInfo{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.file == nil || s.lockFile == nil {
		return CheckpointInfo{}, BackupInfo{}, ErrClosed
	}
	if s.poisoned {
		return CheckpointInfo{}, BackupInfo{}, ErrOutcomeUnknown
	}
	if s.sequence != info.Sequence || s.dbIDHex() != info.DatabaseID {
		return CheckpointInfo{}, BackupInfo{}, ErrCompactConflict
	}
	if err := s.file.Sync(); err != nil {
		s.poisoned = true
		return CheckpointInfo{}, BackupInfo{}, ErrOutcomeUnknown
	}
	if err := s.verifyDiskStateLocked(sourceMasterKey); err != nil {
		return CheckpointInfo{}, BackupInfo{}, err
	}

	candidate, err := openExistingStoreFile(checkpointPath)
	if err != nil {
		return CheckpointInfo{}, BackupInfo{}, fmt.Errorf("open verified checkpoint candidate: %w", err)
	}
	candidateStore := newStore(candidate, checkpointPath)
	if err := candidateStore.recover(destinationMasterKey); err != nil {
		_ = candidate.Close()
		return CheckpointInfo{}, BackupInfo{}, fmt.Errorf("verify checkpoint candidate: %w", err)
	}
	if !sameStoreState(s, candidateStore) {
		_ = candidate.Close()
		return CheckpointInfo{}, BackupInfo{}, ErrCorrupt
	}
	var rollbackBackup BackupInfo
	if rollbackBackupPath != "" {
		rollbackBackup, err = createRotationRollbackBackup(checkpointPath, destinationMasterKey,
			sourceMasterKey, sourceKeyID, rollbackBackupPath, info)
		if err != nil {
			_ = candidate.Close()
			return CheckpointInfo{}, rollbackBackup, fmt.Errorf("create verified key-rotation rollback backup: %w", err)
		}
	}
	if err := candidate.Close(); err != nil {
		return CheckpointInfo{}, rollbackBackup, fmt.Errorf("close verified checkpoint candidate: %w", err)
	}

	oldFile := s.file
	if err := oldFile.Sync(); err != nil {
		s.poisoned = true
		return CheckpointInfo{}, rollbackBackup, ErrOutcomeUnknown
	}
	if err := oldFile.Close(); err != nil {
		s.file = nil
		if reopenErr := s.reopenActiveWithKeysLocked(destinationMasterKey, sourceMasterKey, true); reopenErr != nil {
			s.closed = true
		}
		return CheckpointInfo{}, rollbackBackup, fmt.Errorf("close active WAL before compaction: %w", ErrOutcomeUnknown)
	}
	s.file = nil
	if err := publish(checkpointPath, activePath); err != nil {
		uncertain := errors.Is(err, ErrOutcomeUnknown)
		reopenErr := s.reopenActiveWithKeysLocked(destinationMasterKey, sourceMasterKey, uncertain)
		if reopenErr != nil {
			s.closed = true
			return CheckpointInfo{}, rollbackBackup, fmt.Errorf("active compaction failed (%v); reopening the store failed: %w", err, ErrOutcomeUnknown)
		}
		if uncertain {
			return CheckpointInfo{}, rollbackBackup, fmt.Errorf("active compaction publication outcome is unknown: %w", ErrOutcomeUnknown)
		}
		return CheckpointInfo{}, rollbackBackup, fmt.Errorf("active compaction was not published: %w", err)
	}
	if err := s.reopenActiveWithKeysLocked(destinationMasterKey, sourceMasterKey, false); err != nil {
		s.poisoned = true
		s.closed = true
		return CheckpointInfo{}, rollbackBackup, fmt.Errorf("compacted store was published but could not be reopened: %w", ErrOutcomeUnknown)
	}
	return info, rollbackBackup, nil
}

func (s *Store) recordCompaction(started time.Time, err error) {
	if s == nil {
		return
	}
	s.compactionMetricsMu.Lock()
	defer s.compactionMetricsMu.Unlock()
	s.compactionAttempts++
	if err != nil {
		s.compactionFailures++
	} else {
		s.lastCompactionAt = time.Now().UTC()
	}
	s.compactionDurationNanosTotal += uint64(max(int64(0), time.Since(started).Nanoseconds()))
}

func createRotationRollbackBackup(candidatePath string, candidateKey, rollbackKey []byte, rollbackKeyID, backupPath string,
	rotation CheckpointInfo) (BackupInfo, error) {
	dir, err := os.MkdirTemp("", "nekodb-key-rotation-backup-")
	if err != nil {
		return BackupInfo{}, err
	}
	defer os.RemoveAll(dir)
	newCheckpointPath := filepath.Join(dir, "rollback.wal")
	candidateFile, err := openExistingStoreFile(candidatePath)
	if err != nil {
		return BackupInfo{}, err
	}
	candidateStore := newStore(candidateFile, candidatePath)
	if err := candidateStore.recover(candidateKey); err != nil {
		_ = candidateFile.Close()
		return BackupInfo{}, ErrCheckpointCorrupt
	}
	defer candidateStore.Close()
	oldCheckpoint, checkpointErr := candidateStore.CreateCheckpointWithKeyIDs(newCheckpointPath, candidateKey, rollbackKey, rollbackKeyID)
	if checkpointErr != nil || oldCheckpoint.Sequence != rotation.Sequence || oldCheckpoint.DatabaseID != rotation.DatabaseID {
		return BackupInfo{}, ErrCheckpointCorrupt
	}
	rollbackStore, err := Open(newCheckpointPath, rollbackKey)
	if err != nil {
		return BackupInfo{}, ErrCheckpointCorrupt
	}
	if !sameStoreState(candidateStore, rollbackStore) {
		_ = rollbackStore.Close()
		return BackupInfo{}, ErrCheckpointCorrupt
	}
	backup, backupErr := rollbackStore.CreateCompactBackup(backupPath, rollbackKey)
	closeErr := rollbackStore.Close()
	if backupErr != nil || closeErr != nil {
		return backup, ErrBackupCorrupt
	}
	verified, err := VerifyBackup(backupPath, rollbackKey)
	if err != nil || verified.BackupID != backup.BackupID || verified.DatabaseID != rotation.DatabaseID ||
		verified.Sequence != rotation.Sequence {
		return backup, ErrBackupCorrupt
	}
	return backup, nil
}

func (s *Store) dbIDHex() string { return fmt.Sprintf("%x", s.dbID[:]) }

func sameStoreState(left, right *Store) bool {
	if left.dbID != right.dbID || left.sequence != right.sequence ||
		(right.format != checkpointVersion && right.format != keyIDCheckpointVersion) ||
		len(left.values) != len(right.values) || !sameReceiptsAt(left.receipts, right.receipts, time.Now().UTC()) {
		return false
	}
	for key, value := range left.values {
		other, ok := right.values[key]
		if !ok || !bytes.Equal(value, other) {
			return false
		}
	}
	return true
}

// reopenActiveLocked restores a usable handle after replacement. If the
// publication was uncertain, the caller keeps writes disabled even when the
// visible file can be reopened successfully.
func (s *Store) reopenActiveLocked(masterKey []byte, uncertain bool) error {
	return s.reopenActiveWithKeysLocked(masterKey, nil, uncertain)
}

func (s *Store) reopenActiveWithKeysLocked(primaryKey, fallbackKey []byte, uncertain bool) error {
	recovered, err := openActiveWithKey(s.path, primaryKey)
	if err != nil && len(fallbackKey) == 32 && subtle.ConstantTimeCompare(primaryKey, fallbackKey) != 1 {
		recovered, err = openActiveWithKey(s.path, fallbackKey)
	}
	if err != nil {
		return err
	}
	defer func() {
		if recovered != nil {
			_ = recovered.file.Close()
		}
	}()
	if !sameLogicalState(s, recovered) {
		return ErrCorrupt
	}
	for tracker := range s.activeTrackers {
		tracker.fail(ErrTransactionConflict)
	}
	s.file = recovered.file
	s.aead, s.header, s.keyID = recovered.aead, recovered.header, recovered.keyID
	s.values, s.receipts = recovered.values, recovered.receipts
	s.keyVersions, s.tombstones = recovered.keyVersions, recovered.tombstones
	s.sequence, s.baseBytes, s.format = recovered.sequence, recovered.baseBytes, recovered.format
	recovered.file = nil
	if uncertain {
		s.poisoned = true
	}
	return nil
}

func openActiveWithKey(path string, masterKey []byte) (*Store, error) {
	file, err := openExistingStoreFile(path)
	if err != nil {
		return nil, err
	}
	if err := lockStoreFile(file); err != nil {
		_ = file.Close()
		return nil, err
	}
	if err := secureStoreFile(file); err != nil {
		_ = file.Close()
		return nil, err
	}
	recovered := newStore(file, path)
	if err := recovered.recover(masterKey); err != nil {
		_ = file.Close()
		return nil, err
	}
	return recovered, nil
}

func sameLogicalState(left, right *Store) bool {
	if left.dbID != right.dbID || left.sequence != right.sequence ||
		len(left.values) != len(right.values) || !sameReceiptsAt(left.receipts, right.receipts, time.Now().UTC()) {
		return false
	}
	for key, value := range left.values {
		if other, ok := right.values[key]; !ok || !bytes.Equal(value, other) {
			return false
		}
	}
	return true
}
