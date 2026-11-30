package storage

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

const (
	backupVersion     = uint16(1)
	backupIDSize      = 16
	backupCoreSize    = 8 + 2 + backupIDSize + 16 + 8 + 8
	backupTagSize     = sha256.Size
	backupHeaderSize  = backupCoreSize
	backupTrailerSize = backupTagSize
)

var (
	backupMagic                 = [8]byte{'N', 'E', 'K', 'O', 'B', 'K', '0', '1'}
	ErrBackupCorrupt            = errors.New("NekoDB backup is corrupt or unsupported")
	ErrBackupAuthentication     = errors.New("NekoDB backup authentication failed")
	ErrBackupExists             = errors.New("NekoDB backup destination already exists")
	ErrBackupPublicationUnknown = errors.New("NekoDB backup publication durability is unknown")
)

type BackupInfo struct {
	BackupID     string
	DatabaseID   string
	Sequence     uint64
	PayloadBytes int64
}

// BackupKeyID extracts the embedded store key ID from a bounded backup
// artifact. The returned ID is an unauthenticated selection hint only; callers
// must still authenticate the complete artifact with the selected key through
// VerifyBackup or RestoreBackup. Legacy payloads return an empty ID.
func BackupKeyID(path string) (string, error) {
	file, err := openReadOnlyRegularFile(path)
	if err != nil {
		return "", ErrBackupCorrupt
	}
	defer file.Close()
	stat, err := file.Stat()
	if err != nil || stat.Size() < int64(backupCoreSize+backupTrailerSize+headerSize) ||
		stat.Size() > int64(backupCoreSize+backupTrailerSize+maxStoreBytes) {
		return "", ErrBackupCorrupt
	}
	manifest := make([]byte, backupCoreSize)
	if _, err := file.ReadAt(manifest, 0); err != nil || string(manifest[:8]) != string(backupMagic[:]) ||
		binary.BigEndian.Uint16(manifest[8:10]) != backupVersion {
		return "", ErrBackupCorrupt
	}
	payloadBytes := binary.BigEndian.Uint64(manifest[10+backupIDSize+16+8:])
	if payloadBytes < headerSize || payloadBytes > maxStoreBytes ||
		uint64(stat.Size()) != uint64(backupCoreSize+backupTrailerSize)+payloadBytes {
		return "", ErrBackupCorrupt
	}
	var fixed [10]byte
	if _, err := file.ReadAt(fixed[:], backupCoreSize); err != nil || string(fixed[:8]) != string(fileMagic[:]) {
		return "", ErrBackupCorrupt
	}
	version := binary.BigEndian.Uint16(fixed[8:])
	if version == keyIDFormatVersion || version == keyIDCheckpointVersion {
		core := make([]byte, keyIDHeaderCoreSize)
		if _, err := file.ReadAt(core, backupCoreSize); err != nil {
			return "", ErrBackupCorrupt
		}
		return parseKeyIDHeader(core)
	}
	if version == formatVersion || version == legacyCheckpointVersion || version == checkpointVersion {
		return "", nil
	}
	return "", ErrBackupCorrupt
}

// CreateBackup copies the complete encrypted WAL into a versioned, authenticated
// artifact. The source is held under a read lock for a consistent commit point.
// Publication never replaces an existing destination.
func (s *Store) CreateBackup(destination string, masterKey []byte) (BackupInfo, error) {
	return s.createBackupArtifact(destination, masterKey)
}

// CreateCompactBackup writes a standalone authenticated backup whose encrypted
// store payload is a verified compact checkpoint. It preserves the current
// values and every idempotency receipt while omitting superseded WAL frames.
// The source store is never modified, and an existing destination is never
// replaced.
func (s *Store) CreateCompactBackup(destination string, masterKey []byte) (BackupInfo, error) {
	if s == nil || len(masterKey) != 32 {
		return BackupInfo{}, ErrInvalidKey
	}
	dir, err := os.MkdirTemp("", "nekodb-compact-backup-")
	if err != nil {
		return BackupInfo{}, fmt.Errorf("create private compact-backup directory: %w", err)
	}
	defer os.RemoveAll(dir)

	checkpointPath := filepath.Join(dir, "compact.wal")
	if _, err := s.CreateCheckpoint(checkpointPath, masterKey); err != nil {
		return BackupInfo{}, fmt.Errorf("create compact backup checkpoint: %w", err)
	}
	compacted, err := Open(checkpointPath, masterKey)
	if err != nil {
		return BackupInfo{}, ErrCheckpointCorrupt
	}
	info, backupErr := compacted.createBackupArtifact(destination, masterKey)
	closeErr := compacted.Close()
	if backupErr != nil {
		return BackupInfo{}, backupErr
	}
	if closeErr != nil {
		return BackupInfo{}, fmt.Errorf("compact backup was published but checkpoint store close failed: %w", closeErr)
	}
	return info, nil
}

func (s *Store) createBackupArtifact(destination string, masterKey []byte) (BackupInfo, error) {
	if s == nil || len(masterKey) != 32 {
		return BackupInfo{}, ErrInvalidKey
	}
	abs, err := filepath.Abs(destination)
	if err != nil {
		return BackupInfo{}, fmt.Errorf("resolve backup path: %w", err)
	}
	dir := filepath.Dir(abs)
	if info, err := os.Stat(dir); err != nil || !info.IsDir() {
		return BackupInfo{}, errors.New("backup parent directory must already exist")
	}
	if _, err := os.Lstat(abs); err == nil {
		return BackupInfo{}, ErrBackupExists
	} else if !errors.Is(err, os.ErrNotExist) {
		return BackupInfo{}, fmt.Errorf("inspect backup destination: %w", err)
	}

	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return BackupInfo{}, ErrClosed
	}
	if s.poisoned {
		return BackupInfo{}, ErrOutcomeUnknown
	}
	if err := s.file.Sync(); err != nil {
		return BackupInfo{}, fmt.Errorf("sync store before backup: %w", err)
	}
	stat, err := s.file.Stat()
	if err != nil || stat.Size() < headerSize || stat.Size() > maxStoreBytes {
		return BackupInfo{}, ErrCorrupt
	}

	var backupID [backupIDSize]byte
	if _, err := rand.Read(backupID[:]); err != nil {
		return BackupInfo{}, fmt.Errorf("generate backup identity: %w", err)
	}
	core := make([]byte, backupCoreSize)
	copy(core[:8], backupMagic[:])
	binary.BigEndian.PutUint16(core[8:10], backupVersion)
	copy(core[10:10+backupIDSize], backupID[:])
	copy(core[10+backupIDSize:10+backupIDSize+16], s.dbID[:])
	binary.BigEndian.PutUint64(core[10+backupIDSize+16:10+backupIDSize+24], s.sequence)
	binary.BigEndian.PutUint64(core[10+backupIDSize+24:], uint64(stat.Size()))
	macKey, err := deriveKey(masterKey, backupID[:], "nekodb/backup/v1/manifest-hmac", sha256.Size)
	if err != nil {
		return BackupInfo{}, err
	}
	mac := hmac.New(sha256.New, macKey)
	_, _ = mac.Write(core)

	temp, err := os.CreateTemp(dir, ".nekodb-backup-*")
	if err != nil {
		return BackupInfo{}, fmt.Errorf("create temporary backup: %w", err)
	}
	tempPath := temp.Name()
	defer os.Remove(tempPath)
	if err := temp.Chmod(0o600); err != nil {
		_ = temp.Close()
		return BackupInfo{}, fmt.Errorf("secure temporary backup: %w", err)
	}
	if err := writeAll(temp, core); err != nil {
		_ = temp.Close()
		return BackupInfo{}, fmt.Errorf("write backup header: %w", err)
	}
	reader := io.NewSectionReader(s.file, 0, stat.Size())
	if _, err := io.CopyN(io.MultiWriter(temp, mac), reader, stat.Size()); err != nil {
		_ = temp.Close()
		return BackupInfo{}, fmt.Errorf("copy encrypted store into backup: %w", err)
	}
	if err := writeAll(temp, mac.Sum(nil)); err != nil {
		_ = temp.Close()
		return BackupInfo{}, fmt.Errorf("write backup authentication tag: %w", err)
	}
	if err := temp.Sync(); err != nil {
		_ = temp.Close()
		return BackupInfo{}, fmt.Errorf("sync temporary backup: %w", err)
	}
	if err := temp.Close(); err != nil {
		return BackupInfo{}, fmt.Errorf("close temporary backup: %w", err)
	}
	info, err := verifyBackupByRestore(tempPath, masterKey)
	if err != nil || info.DatabaseID != hex.EncodeToString(s.dbID[:]) || info.Sequence != s.sequence {
		return BackupInfo{}, ErrBackupCorrupt
	}
	if err := publishNoReplace(tempPath, abs); err != nil {
		if errors.Is(err, os.ErrExist) {
			return BackupInfo{}, ErrBackupExists
		}
		return BackupInfo{}, err
	}
	return info, nil
}

// verifyBackupByRestore authenticates an artifact and fully replays its store
// payload before the artifact can be published. The temporary restore is kept
// outside the source and backup directories and removed before returning.
func verifyBackupByRestore(path string, masterKey []byte) (BackupInfo, error) {
	dir, err := os.MkdirTemp("", "nekodb-backup-verify-")
	if err != nil {
		return BackupInfo{}, fmt.Errorf("create private backup verification directory: %w", err)
	}
	info, restoreErr := RestoreBackup(path, filepath.Join(dir, "verified.wal"), masterKey)
	cleanupErr := os.RemoveAll(dir)
	if restoreErr != nil {
		return BackupInfo{}, restoreErr
	}
	if cleanupErr != nil {
		return BackupInfo{}, fmt.Errorf("remove private backup verification directory: %w", cleanupErr)
	}
	return info, nil
}

// VerifyBackup validates the independent manifest and its HMAC without using
// the source database path. Restore additionally opens and replays the payload.
func VerifyBackup(path string, masterKey []byte) (BackupInfo, error) {
	if len(masterKey) != 32 {
		return BackupInfo{}, ErrInvalidKey
	}
	file, err := openReadOnlyRegularFile(path)
	if err != nil {
		return BackupInfo{}, ErrBackupCorrupt
	}
	defer file.Close()
	return verifyBackupFile(file, masterKey)
}

func verifyBackupFile(file *os.File, masterKey []byte) (BackupInfo, error) {
	stat, err := file.Stat()
	if err != nil || stat.Size() < int64(backupCoreSize+backupTrailerSize) ||
		stat.Size() > int64(backupCoreSize+maxStoreBytes+backupTrailerSize) {
		return BackupInfo{}, ErrBackupCorrupt
	}
	core := make([]byte, backupCoreSize)
	if _, err := file.ReadAt(core, 0); err != nil {
		return BackupInfo{}, ErrBackupCorrupt
	}
	if !hmac.Equal(core[:8], backupMagic[:]) {
		return BackupInfo{}, ErrBackupCorrupt
	}
	if binary.BigEndian.Uint16(core[8:10]) != backupVersion {
		return BackupInfo{}, ErrBackupCorrupt
	}
	backupID := core[10 : 10+backupIDSize]
	databaseID := core[10+backupIDSize : 10+backupIDSize+16]
	sequence := binary.BigEndian.Uint64(core[10+backupIDSize+16 : 10+backupIDSize+24])
	payloadLen := binary.BigEndian.Uint64(core[10+backupIDSize+24:])
	if payloadLen < headerSize || payloadLen > maxStoreBytes || uint64(stat.Size()) != uint64(backupCoreSize+backupTrailerSize)+payloadLen {
		return BackupInfo{}, ErrBackupCorrupt
	}
	macKey, err := deriveKey(masterKey, backupID, "nekodb/backup/v1/manifest-hmac", sha256.Size)
	if err != nil {
		return BackupInfo{}, ErrBackupAuthentication
	}
	mac := hmac.New(sha256.New, macKey)
	_, _ = mac.Write(core)
	if _, err := io.CopyN(mac, io.NewSectionReader(file, backupCoreSize, int64(payloadLen)), int64(payloadLen)); err != nil {
		return BackupInfo{}, ErrBackupCorrupt
	}
	var tag [backupTagSize]byte
	if _, err := file.ReadAt(tag[:], int64(backupCoreSize)+int64(payloadLen)); err != nil {
		return BackupInfo{}, ErrBackupCorrupt
	}
	if !hmac.Equal(mac.Sum(nil), tag[:]) {
		return BackupInfo{}, ErrBackupAuthentication
	}
	return BackupInfo{BackupID: hex.EncodeToString(backupID), DatabaseID: hex.EncodeToString(databaseID),
		Sequence: sequence, PayloadBytes: int64(payloadLen)}, nil
}

// RestoreBackup restores a standalone artifact into a new path. It validates
// authentication and replays the full WAL in a private temporary file before
// publishing that file without replacing any existing destination.
func RestoreBackup(backupPath, destination string, masterKey []byte) (BackupInfo, error) {
	if len(masterKey) != 32 {
		return BackupInfo{}, ErrInvalidKey
	}
	abs, err := filepath.Abs(destination)
	if err != nil {
		return BackupInfo{}, fmt.Errorf("resolve restore path: %w", err)
	}
	dir := filepath.Dir(abs)
	if info, err := os.Stat(dir); err != nil || !info.IsDir() {
		return BackupInfo{}, errors.New("restore parent directory must already exist")
	}
	if _, err := os.Lstat(abs); err == nil {
		return BackupInfo{}, ErrBackupExists
	} else if !errors.Is(err, os.ErrNotExist) {
		return BackupInfo{}, fmt.Errorf("inspect restore destination: %w", err)
	}
	backup, err := openReadOnlyRegularFile(backupPath)
	if err != nil {
		return BackupInfo{}, ErrBackupCorrupt
	}
	defer backup.Close()
	info, err := verifyBackupFile(backup, masterKey)
	if err != nil {
		return BackupInfo{}, err
	}
	temp, err := os.CreateTemp(dir, ".nekodb-restore-*")
	if err != nil {
		return BackupInfo{}, fmt.Errorf("create temporary restore: %w", err)
	}
	tempPath := temp.Name()
	defer os.Remove(tempPath)
	if err := temp.Chmod(0o600); err != nil {
		_ = temp.Close()
		return BackupInfo{}, fmt.Errorf("secure temporary restore: %w", err)
	}
	if err := copyAuthenticatedPayload(backup, temp, info, masterKey); err != nil {
		_ = temp.Close()
		return BackupInfo{}, err
	}
	if err := temp.Sync(); err != nil {
		_ = temp.Close()
		return BackupInfo{}, fmt.Errorf("sync temporary restore: %w", err)
	}
	if err := temp.Close(); err != nil {
		return BackupInfo{}, fmt.Errorf("close temporary restore: %w", err)
	}
	restored, err := Open(tempPath, masterKey)
	if err != nil {
		return BackupInfo{}, ErrBackupCorrupt
	}
	valid := hex.EncodeToString(restored.dbID[:]) == info.DatabaseID && restored.sequence == info.Sequence
	closeErr := restored.Close()
	if !valid || closeErr != nil {
		return BackupInfo{}, ErrBackupCorrupt
	}
	if err := publishNoReplace(tempPath, abs); err != nil {
		if errors.Is(err, os.ErrExist) {
			return BackupInfo{}, ErrBackupExists
		}
		return BackupInfo{}, err
	}
	return info, nil
}

func copyAuthenticatedPayload(source *os.File, destination io.Writer, expected BackupInfo, masterKey []byte) error {
	core := make([]byte, backupCoreSize)
	if _, err := source.ReadAt(core, 0); err != nil || !hmac.Equal(core[:8], backupMagic[:]) ||
		binary.BigEndian.Uint16(core[8:10]) != backupVersion ||
		hex.EncodeToString(core[10:10+backupIDSize]) != expected.BackupID ||
		hex.EncodeToString(core[10+backupIDSize:10+backupIDSize+16]) != expected.DatabaseID ||
		binary.BigEndian.Uint64(core[10+backupIDSize+16:10+backupIDSize+24]) != expected.Sequence ||
		binary.BigEndian.Uint64(core[10+backupIDSize+24:]) != uint64(expected.PayloadBytes) {
		return ErrBackupCorrupt
	}
	backupID := core[10 : 10+backupIDSize]
	macKey, err := deriveKey(masterKey, backupID, "nekodb/backup/v1/manifest-hmac", sha256.Size)
	if err != nil {
		return ErrBackupAuthentication
	}
	mac := hmac.New(sha256.New, macKey)
	_, _ = mac.Write(core)
	if _, err := io.CopyN(io.MultiWriter(destination, mac), io.NewSectionReader(source, backupCoreSize, expected.PayloadBytes), expected.PayloadBytes); err != nil {
		return ErrBackupCorrupt
	}
	var tag [backupTagSize]byte
	if _, err := source.ReadAt(tag[:], int64(backupCoreSize)+expected.PayloadBytes); err != nil || !hmac.Equal(mac.Sum(nil), tag[:]) {
		return ErrBackupAuthentication
	}
	return nil
}
