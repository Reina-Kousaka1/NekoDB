package storage

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

const (
	minBackupGenerations = 2
	maxBackupGenerations = 32
	maxBackupSetEntries  = 4096
)

var (
	ErrBackupSetLocked      = errors.New("NekoDB backup set is already being updated")
	ErrBackupSetCorrupt     = errors.New("NekoDB backup set contains an invalid generation")
	ErrBackupSetRollback    = errors.New("NekoDB source is older than the newest verified backup")
	ErrBackupSetInterrupted = errors.New("NekoDB backup set contains an unfinished generation")
	ErrBackupSetLimit       = errors.New("NekoDB backup set limit exceeded")
)

// BackupSetInfo reports the verified generation that was added and the
// resulting bounded set. It intentionally contains no filesystem paths.
type BackupSetInfo struct {
	Created         BackupInfo
	GenerationCount int
	TotalBytes      int64
	Removed         int
}

// BackupSetStatus reports aggregate information for a fully verified managed
// backup set. It intentionally contains no filesystem paths or database data.
type BackupSetStatus struct {
	GenerationCount int
	OldestSequence  uint64
	NewestSequence  uint64
	TotalBytes      int64
}

type backupGeneration struct {
	path string
	name string
	info BackupInfo
}

// InspectBackupSet verifies every managed backup artifact and reports its
// aggregate size and sequence range. It does not create lock files, modify
// artifacts, or remove generations. A concurrent set update may cause this
// read-only inspection to fail; callers can retry after the writer finishes.
func InspectBackupSet(directory string, masterKey []byte) (BackupSetStatus, error) {
	if len(masterKey) != 32 {
		return BackupSetStatus{}, ErrInvalidKey
	}
	return inspectBackupSet(directory, func(string) ([]byte, func(), error) {
		return masterKey, func() {}, nil
	})
}

// InspectBackupSetWithKeyring selects a candidate key using each artifact's
// embedded key ID and verifies the artifact's authentication. Legacy artifacts
// without a key ID use legacyKeyID; the embedded ID is only an untrusted hint.
func InspectBackupSetWithKeyring(directory string, keyring *Keyring, legacyKeyID string) (BackupSetStatus, error) {
	if keyring == nil || (legacyKeyID != "" && !validKeyID(legacyKeyID)) {
		return BackupSetStatus{}, ErrInvalidKey
	}
	return inspectBackupSet(directory, keyringBackupSetResolver(keyring, legacyKeyID))
}

func keyringBackupSetResolver(keyring *Keyring, legacyKeyID string) backupSetKeyResolver {
	return func(path string) ([]byte, func(), error) {
		keyID, err := BackupKeyID(path)
		if err != nil {
			return nil, nil, ErrBackupSetCorrupt
		}
		if keyID == "" {
			keyID = legacyKeyID
		}
		key, err := keyring.KeyForID(keyID)
		if err != nil {
			return nil, nil, ErrBackupSetCorrupt
		}
		return key, func() { clear(key) }, nil
	}
}

type backupSetKeyResolver func(path string) ([]byte, func(), error)

func inspectBackupSet(directory string, resolveKey backupSetKeyResolver) (BackupSetStatus, error) {
	abs, err := filepath.Abs(directory)
	if err != nil {
		return BackupSetStatus{}, errors.New("unable to resolve backup directory")
	}
	dirInfo, err := os.Lstat(abs)
	if err != nil || !dirInfo.IsDir() || dirInfo.Mode()&os.ModeSymlink != 0 {
		return BackupSetStatus{}, errors.New("backup directory must be an existing non-symlink directory")
	}
	generations, err := readVerifiedGenerationsWithKeyResolver(abs, resolveKey, "")
	if err != nil {
		return BackupSetStatus{}, err
	}
	status := BackupSetStatus{GenerationCount: len(generations)}
	if len(generations) == 0 {
		return status, nil
	}
	status.OldestSequence = generations[0].info.Sequence
	status.NewestSequence = generations[len(generations)-1].info.Sequence
	maxTotalBytes := int64(maxBackupGenerations) * (int64(backupCoreSize+backupTrailerSize) + int64(maxStoreBytes))
	for _, generation := range generations {
		info, err := os.Lstat(generation.path)
		if err != nil || !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
			return BackupSetStatus{}, ErrBackupSetCorrupt
		}
		if generation.info.PayloadBytes > int64(maxStoreBytes) || info.Size() > maxTotalBytes ||
			status.TotalBytes > maxTotalBytes-info.Size() {
			return BackupSetStatus{}, ErrBackupSetLimit
		}
		status.TotalBytes += info.Size()
	}
	return status, nil
}

// CreateBackupGeneration adds a verified compact standalone artifact to a
// managed backup directory and retains between two and 32 verified
// generations. Each artifact preserves current values and all idempotency
// receipts without carrying superseded WAL frames.
// The directory must already exist and be writable only by trusted operators.
// The set lock serializes writers across processes. Recovery artifacts are
// never removed unless the new generation and every retained candidate have
// passed full restore-based verification.
func (s *Store) CreateBackupGeneration(directory string, masterKey []byte, retain int) (BackupSetInfo, error) {
	if len(masterKey) != 32 {
		return BackupSetInfo{}, ErrInvalidKey
	}
	return s.createBackupGeneration(directory, masterKey, retain, func(string) ([]byte, func(), error) {
		return masterKey, func() {}, nil
	})
}

// CreateBackupGenerationWithKeyring verifies and retains existing generations
// with their individual configured keys, while encrypting the new artifact
// with masterKey. The supplied key must match the key for the store's key ID.
func (s *Store) CreateBackupGenerationWithKeyring(directory string, masterKey []byte, keyring *Keyring, legacyKeyID string, retain int) (BackupSetInfo, error) {
	if s == nil || len(masterKey) != 32 || keyring == nil || (legacyKeyID != "" && !validKeyID(legacyKeyID)) {
		return BackupSetInfo{}, ErrInvalidKey
	}
	storeKeyID := s.KeyID()
	if storeKeyID == "" {
		storeKeyID = legacyKeyID
	}
	configuredKey, err := keyring.KeyForID(storeKeyID)
	if err != nil {
		return BackupSetInfo{}, ErrInvalidKey
	}
	keyMatches := subtle.ConstantTimeCompare(configuredKey, masterKey) == 1
	clear(configuredKey)
	if !keyMatches {
		return BackupSetInfo{}, ErrInvalidKey
	}
	return s.createBackupGeneration(directory, masterKey, retain, keyringBackupSetResolver(keyring, legacyKeyID))
}

func (s *Store) createBackupGeneration(directory string, masterKey []byte, retain int, resolveKey backupSetKeyResolver) (BackupSetInfo, error) {
	if s == nil || len(masterKey) != 32 {
		return BackupSetInfo{}, ErrInvalidKey
	}
	if retain < minBackupGenerations || retain > maxBackupGenerations {
		return BackupSetInfo{}, ErrLimit
	}
	abs, err := filepath.Abs(directory)
	if err != nil {
		return BackupSetInfo{}, fmt.Errorf("resolve backup directory: %w", err)
	}
	dirInfo, err := os.Lstat(abs)
	if err != nil || !dirInfo.IsDir() || dirInfo.Mode()&os.ModeSymlink != 0 {
		return BackupSetInfo{}, errors.New("backup directory must be an existing non-symlink directory")
	}
	lock, err := openBackupSetLock(filepath.Join(abs, ".nekodb-backup-set.lock"))
	if err != nil {
		return BackupSetInfo{}, fmt.Errorf("open backup set lock: %w", err)
	}
	defer lock.Close()
	if err := lockBackupSetFile(lock); err != nil {
		if errors.Is(err, ErrStoreLocked) {
			return BackupSetInfo{}, ErrBackupSetLocked
		}
		return BackupSetInfo{}, fmt.Errorf("lock backup set: %w", err)
	}

	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return BackupSetInfo{}, ErrClosed
	}
	if s.poisoned {
		s.mu.RUnlock()
		return BackupSetInfo{}, ErrOutcomeUnknown
	}
	databaseID := hex.EncodeToString(s.dbID[:])
	sequence := s.sequence
	s.mu.RUnlock()

	existing, err := readVerifiedGenerationsWithKeyResolver(abs, resolveKey, databaseID)
	if err != nil {
		return BackupSetInfo{}, err
	}
	if len(existing) > maxBackupGenerations {
		return BackupSetInfo{}, ErrBackupSetLimit
	}
	if len(existing) > 0 && sequence < existing[len(existing)-1].info.Sequence {
		return BackupSetInfo{}, ErrBackupSetRollback
	}

	var pendingID [16]byte
	if _, err := rand.Read(pendingID[:]); err != nil {
		return BackupSetInfo{}, fmt.Errorf("generate backup staging identity: %w", err)
	}
	pendingPath := filepath.Join(abs, ".nekodb-pending-"+hex.EncodeToString(pendingID[:])+".nekobak")
	created, err := s.CreateCompactBackup(pendingPath, masterKey)
	if err != nil {
		return BackupSetInfo{}, err
	}
	if created.DatabaseID != databaseID || (len(existing) > 0 && created.Sequence < existing[len(existing)-1].info.Sequence) {
		return BackupSetInfo{}, ErrBackupSetRollback
	}
	name := generationFilename(created.Sequence, created.BackupID)
	generationPath := filepath.Join(abs, name)
	if err := publishNoReplace(pendingPath, generationPath); err != nil {
		if errors.Is(err, os.ErrExist) {
			return BackupSetInfo{}, ErrBackupExists
		}
		return BackupSetInfo{}, fmt.Errorf("publish verified backup generation: %w", err)
	}

	all, removed, pruneErr := pruneBackupGenerationsWithKeyResolver(
		append(existing, backupGeneration{path: generationPath, name: name, info: created}),
		retain, resolveKey, os.Remove)
	result := BackupSetInfo{Created: created}
	result.Removed = removed
	result.GenerationCount = len(all)
	for _, generation := range all {
		result.TotalBytes += int64(backupCoreSize + backupTrailerSize + generation.info.PayloadBytes)
	}
	if pruneErr != nil {
		return result, pruneErr
	}
	return result, nil
}

func pruneBackupGenerations(generations []backupGeneration, retain int, masterKey []byte,
	remove func(string) error) ([]backupGeneration, int, error) {
	return pruneBackupGenerationsWithKeyResolver(generations, retain, func(string) ([]byte, func(), error) {
		return masterKey, func() {}, nil
	}, remove)
}

func pruneBackupGenerationsWithKeyResolver(generations []backupGeneration, retain int, resolveKey backupSetKeyResolver,
	remove func(string) error) ([]backupGeneration, int, error) {
	all := append([]backupGeneration(nil), generations...)
	sort.Slice(all, func(i, j int) bool {
		if all[i].info.Sequence != all[j].info.Sequence {
			return all[i].info.Sequence < all[j].info.Sequence
		}
		return all[i].name < all[j].name
	})
	removed := 0
	for len(all) > retain {
		oldest := all[0]
		key, releaseKey, err := resolveKey(oldest.path)
		if err != nil || len(key) != 32 {
			if releaseKey != nil {
				releaseKey()
			}
			return all, removed, fmt.Errorf("verified backup was published, but retention stopped safely: %w", ErrBackupSetCorrupt)
		}
		verifyErr := verifyGeneration(oldest.path, key, oldest.info)
		if releaseKey != nil {
			releaseKey()
		}
		if verifyErr != nil {
			return all, removed, fmt.Errorf("verified backup was published, but retention stopped safely: %w", verifyErr)
		}
		if err := remove(oldest.path); err != nil {
			return all, removed, fmt.Errorf("verified backup was published, but retention cleanup failed: %w", err)
		}
		removed++
		all = all[1:]
	}
	return all, removed, nil
}

func generationFilename(sequence uint64, backupID string) string {
	return fmt.Sprintf("nekodb-gen-%020d-%s.nekobak", sequence, backupID)
}

func readVerifiedGenerations(directory string, masterKey []byte, databaseID string) ([]backupGeneration, error) {
	return readVerifiedGenerationsWithKeyResolver(directory, func(string) ([]byte, func(), error) {
		return masterKey, func() {}, nil
	}, databaseID)
}

func readVerifiedGenerationsWithKeyResolver(directory string, resolveKey backupSetKeyResolver, databaseID string) ([]backupGeneration, error) {
	if resolveKey == nil {
		return nil, ErrInvalidKey
	}
	dir, err := os.Open(directory)
	if err != nil {
		return nil, fmt.Errorf("read backup directory: %w", err)
	}
	entries, readErr := dir.ReadDir(maxBackupSetEntries + 1)
	closeErr := dir.Close()
	if (readErr != nil && !(errors.Is(readErr, io.EOF) && len(entries) == 0)) || closeErr != nil {
		return nil, errors.New("unable to read backup directory safely")
	}
	if len(entries) > maxBackupSetEntries {
		return nil, ErrBackupSetLimit
	}
	generations := make([]backupGeneration, 0)
	for _, entry := range entries {
		name := entry.Name()
		if name == ".nekodb-backup-set.lock" {
			continue
		}
		if strings.HasPrefix(name, ".nekodb-pending-") || strings.HasPrefix(name, ".nekodb-backup-") {
			return nil, ErrBackupSetInterrupted
		}
		if !strings.HasPrefix(name, "nekodb-gen-") || !strings.HasSuffix(name, ".nekobak") {
			continue
		}
		sequence, backupID, ok := parseGenerationFilename(name)
		if !ok || !entry.Type().IsRegular() {
			return nil, ErrBackupSetCorrupt
		}
		path := filepath.Join(directory, name)
		key, releaseKey, err := resolveKey(path)
		if err != nil || len(key) != 32 {
			if releaseKey != nil {
				releaseKey()
			}
			return nil, ErrBackupSetCorrupt
		}
		info, err := VerifyBackup(path, key)
		if databaseID == "" {
			databaseID = info.DatabaseID
		}
		if err != nil || info.Sequence != sequence || info.BackupID != backupID || info.DatabaseID != databaseID {
			releaseKey()
			return nil, ErrBackupSetCorrupt
		}
		replayed, err := verifyBackupByRestore(path, key)
		if releaseKey != nil {
			releaseKey()
		}
		if err != nil || replayed != info {
			return nil, ErrBackupSetCorrupt
		}
		generations = append(generations, backupGeneration{path: path, name: name, info: info})
		if len(generations) > maxBackupGenerations {
			return nil, ErrBackupSetLimit
		}
	}
	sort.Slice(generations, func(i, j int) bool {
		if generations[i].info.Sequence != generations[j].info.Sequence {
			return generations[i].info.Sequence < generations[j].info.Sequence
		}
		return generations[i].name < generations[j].name
	})
	return generations, nil
}

func parseGenerationFilename(name string) (uint64, string, bool) {
	const prefix, suffix = "nekodb-gen-", ".nekobak"
	if !strings.HasPrefix(name, prefix) || !strings.HasSuffix(name, suffix) {
		return 0, "", false
	}
	body := strings.TrimSuffix(strings.TrimPrefix(name, prefix), suffix)
	parts := strings.Split(body, "-")
	if len(parts) != 2 || len(parts[0]) != 20 || len(parts[1]) != 32 {
		return 0, "", false
	}
	sequence, err := strconv.ParseUint(parts[0], 10, 64)
	decoded, decodeErr := hex.DecodeString(parts[1])
	return sequence, parts[1], err == nil && decodeErr == nil && len(decoded) == 16
}

func verifyGeneration(path string, masterKey []byte, expected BackupInfo) error {
	info, err := VerifyBackup(path, masterKey)
	if err != nil || info != expected {
		return ErrBackupSetCorrupt
	}
	replayed, err := verifyBackupByRestore(path, masterKey)
	if err != nil || replayed != expected {
		return ErrBackupSetCorrupt
	}
	return nil
}
