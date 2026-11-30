package storage

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

const (
	checkpointNonceSize  = 12
	checkpointPrefixSize = 8 + 8 + 4 + checkpointNonceSize
)

var (
	checkpointMagic                 = [8]byte{'N', 'E', 'K', 'O', 'S', 'N', 'P', '1'}
	ErrCheckpointCorrupt            = errors.New("NekoDB checkpoint is corrupt or unsupported")
	ErrCheckpointExists             = errors.New("NekoDB checkpoint destination already exists")
	ErrCheckpointPublicationUnknown = errors.New("NekoDB checkpoint publication durability is unknown")
)

type CheckpointInfo struct {
	CheckpointID string
	DatabaseID   string
	KeyID        string
	Sequence     uint64
	LiveKeys     int
	Receipts     int
	PayloadBytes int64
}

type checkpointValue struct {
	Key   string `json:"key"`
	Value []byte `json:"value"`
}

type checkpointReceipt struct {
	ID            string    `json:"id"`
	RequestDigest string    `json:"request_digest"`
	Receipt       Receipt   `json:"receipt"`
	ExpiresAt     time.Time `json:"expires_at,omitempty"`
}

type checkpointPayload struct {
	CheckpointID string              `json:"checkpoint_id"`
	DatabaseID   string              `json:"database_id"`
	Sequence     uint64              `json:"sequence"`
	Values       []checkpointValue   `json:"values"`
	Receipts     []checkpointReceipt `json:"receipts"`
}

// CreateCheckpoint writes a complete, compact, encrypted database generation
// to a new destination. It preserves every committed idempotency receipt and
// publishes only after reopening and verifying the temporary generation. The
// active store is never replaced or truncated.
func (s *Store) CreateCheckpoint(destination string, masterKey []byte) (CheckpointInfo, error) {
	return s.CreateCheckpointWithKeyIDs(destination, masterKey, masterKey, s.KeyID())
}

// CreateCheckpointWithKeys verifies the source with sourceMasterKey and
// encrypts the new compact generation with destinationMasterKey. It is used by
// offline rekeying; the source remains unchanged until an operator separately
// activates the verified destination.
func (s *Store) CreateCheckpointWithKeys(destination string, sourceMasterKey, destinationMasterKey []byte) (CheckpointInfo, error) {
	return s.CreateCheckpointWithKeyIDs(destination, sourceMasterKey, destinationMasterKey, "")
}

// CreateCheckpointWithKeyIDs verifies the active source and publishes a compact
// checkpoint encrypted with destinationMasterKey. A non-empty destinationKeyID
// is authenticated in the checkpoint header and must be present in the keyring
// used to open that generation.
func (s *Store) CreateCheckpointWithKeyIDs(destination string, sourceMasterKey, destinationMasterKey []byte, destinationKeyID string) (CheckpointInfo, error) {
	if s == nil || len(sourceMasterKey) != 32 || len(destinationMasterKey) != 32 {
		return CheckpointInfo{}, ErrInvalidKey
	}
	if destinationKeyID != "" && !validKeyID(destinationKeyID) {
		return CheckpointInfo{}, ErrInvalidKey
	}
	abs, err := filepath.Abs(destination)
	if err != nil {
		return CheckpointInfo{}, fmt.Errorf("resolve checkpoint path: %w", err)
	}
	dir := filepath.Dir(abs)
	if info, err := os.Stat(dir); err != nil || !info.IsDir() {
		return CheckpointInfo{}, errors.New("checkpoint parent directory must already exist")
	}
	if _, err := os.Lstat(abs); err == nil {
		return CheckpointInfo{}, ErrCheckpointExists
	} else if !errors.Is(err, os.ErrNotExist) {
		return CheckpointInfo{}, fmt.Errorf("inspect checkpoint destination: %w", err)
	}

	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return CheckpointInfo{}, ErrClosed
	}
	if s.poisoned {
		return CheckpointInfo{}, ErrOutcomeUnknown
	}
	if err := s.file.Sync(); err != nil {
		return CheckpointInfo{}, ErrOutcomeUnknown
	}
	if err := s.verifyDiskStateLocked(sourceMasterKey); err != nil {
		return CheckpointInfo{}, err
	}
	if len(s.receipts) > maxReceipts {
		return CheckpointInfo{}, ErrCorrupt
	}

	var checkpointID [16]byte
	if _, err := rand.Read(checkpointID[:]); err != nil {
		return CheckpointInfo{}, fmt.Errorf("generate checkpoint identity: %w", err)
	}
	payload := checkpointPayload{
		CheckpointID: hex.EncodeToString(checkpointID[:]),
		DatabaseID:   hex.EncodeToString(s.dbID[:]),
		Sequence:     s.sequence,
		Values:       make([]checkpointValue, 0, len(s.values)),
		Receipts:     make([]checkpointReceipt, 0, len(s.receipts)),
	}
	keys := make([]string, 0, len(s.values))
	for key := range s.values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		payload.Values = append(payload.Values, checkpointValue{Key: key, Value: append([]byte(nil), s.values[key]...)})
	}
	now := time.Now().UTC()
	receiptIDs := make([]string, 0, len(s.receipts))
	for id, prior := range s.receipts {
		if !receiptExpired(prior, now) {
			receiptIDs = append(receiptIDs, id)
		}
	}
	sort.Strings(receiptIDs)
	for _, id := range receiptIDs {
		prior := s.receipts[id]
		payload.Receipts = append(payload.Receipts, checkpointReceipt{
			ID: id, RequestDigest: prior.requestDigest, Receipt: prior.receipt, ExpiresAt: prior.expiresAt,
		})
	}
	plaintext, err := json.Marshal(payload)
	if err != nil {
		return CheckpointInfo{}, fmt.Errorf("encode checkpoint state: %w", err)
	}
	checkpointFormat := checkpointVersion
	if destinationKeyID != "" {
		checkpointFormat = keyIDCheckpointVersion
	}
	aead, err := newCheckpointAEAD(destinationMasterKey, s.dbID[:], checkpointFormat)
	if err != nil {
		return CheckpointInfo{}, err
	}
	headerLength := headerSize
	if destinationKeyID != "" {
		headerLength = keyIDHeaderSize
	}
	if len(plaintext) > maxStoreBytes-headerLength-checkpointPrefixSize-aead.Overhead() {
		return CheckpointInfo{}, ErrLimit
	}

	var header []byte
	if destinationKeyID != "" {
		header, err = makeStoreHeaderWithKeyID(destinationMasterKey, s.dbID, checkpointFormat, destinationKeyID)
	} else {
		header, err = makeStoreHeader(destinationMasterKey, s.dbID, checkpointFormat)
	}
	if err != nil {
		return CheckpointInfo{}, err
	}
	var prefix [checkpointPrefixSize]byte
	copy(prefix[:8], checkpointMagic[:])
	binary.BigEndian.PutUint64(prefix[8:16], s.sequence)
	ciphertextLen := len(plaintext) + aead.Overhead()
	binary.BigEndian.PutUint32(prefix[16:20], uint32(ciphertextLen))
	if _, err := rand.Read(prefix[20 : 20+checkpointNonceSize]); err != nil {
		return CheckpointInfo{}, fmt.Errorf("generate checkpoint nonce: %w", err)
	}
	aad := checkpointAAD(header, prefix[:20])
	ciphertext := aead.Seal(nil, prefix[20:], plaintext, aad)

	temp, err := os.CreateTemp(dir, ".nekodb-checkpoint-*")
	if err != nil {
		return CheckpointInfo{}, fmt.Errorf("create temporary checkpoint: %w", err)
	}
	tempPath := temp.Name()
	defer os.Remove(tempPath)
	if err := temp.Chmod(0o600); err != nil {
		_ = temp.Close()
		return CheckpointInfo{}, fmt.Errorf("secure temporary checkpoint: %w", err)
	}
	if err := writeAll(temp, header); err != nil {
		_ = temp.Close()
		return CheckpointInfo{}, fmt.Errorf("write checkpoint header: %w", err)
	}
	if err := writeAll(temp, prefix[:]); err != nil {
		_ = temp.Close()
		return CheckpointInfo{}, fmt.Errorf("write checkpoint framing: %w", err)
	}
	if err := writeAll(temp, ciphertext); err != nil {
		_ = temp.Close()
		return CheckpointInfo{}, fmt.Errorf("write encrypted checkpoint: %w", err)
	}
	if err := temp.Sync(); err != nil {
		_ = temp.Close()
		return CheckpointInfo{}, fmt.Errorf("sync temporary checkpoint: %w", err)
	}
	if err := temp.Close(); err != nil {
		return CheckpointInfo{}, fmt.Errorf("close temporary checkpoint: %w", err)
	}
	if err := verifyCheckpointAgainst(tempPath, destinationMasterKey, payload); err != nil {
		return CheckpointInfo{}, err
	}
	if err := publishNoReplace(tempPath, abs); err != nil {
		if errors.Is(err, os.ErrExist) {
			return CheckpointInfo{}, ErrCheckpointExists
		}
		return CheckpointInfo{}, ErrCheckpointPublicationUnknown
	}
	return CheckpointInfo{
		CheckpointID: payload.CheckpointID, DatabaseID: payload.DatabaseID, KeyID: destinationKeyID, Sequence: payload.Sequence,
		LiveKeys: len(payload.Values), Receipts: len(payload.Receipts), PayloadBytes: int64(len(plaintext)),
	}, nil
}

// verifyDiskStateLocked replays a private copy of the synchronized source and
// compares it with the in-memory state before a checkpoint is derived. This
// prevents compaction from silently replacing damaged or divergent source
// bytes with a checkpoint made only from memory.
func (s *Store) verifyDiskStateLocked(masterKey []byte) error {
	stat, err := s.file.Stat()
	if err != nil || stat.Size() < headerSize || stat.Size() > maxStoreBytes {
		return ErrCorrupt
	}
	dir, err := os.MkdirTemp("", "nekodb-checkpoint-source-verify-")
	if err != nil {
		return fmt.Errorf("create private checkpoint verification directory: %w", err)
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "source.wal")
	copyFile, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("create private checkpoint verification copy: %w", err)
	}
	if _, err := io.CopyN(copyFile, io.NewSectionReader(s.file, 0, stat.Size()), stat.Size()); err != nil {
		_ = copyFile.Close()
		return ErrCorrupt
	}
	if err := copyFile.Sync(); err != nil {
		_ = copyFile.Close()
		return fmt.Errorf("sync private checkpoint verification copy: %w", err)
	}
	if err := copyFile.Close(); err != nil {
		return fmt.Errorf("close private checkpoint verification copy: %w", err)
	}
	verified, err := Open(path, masterKey)
	if err != nil {
		return ErrCorrupt
	}
	now := time.Now().UTC()
	valid := verified.sequence == s.sequence && verified.dbID == s.dbID &&
		len(verified.values) == len(s.values) && sameReceiptsAt(s.receipts, verified.receipts, now)
	if valid {
		for key, value := range s.values {
			if other, ok := verified.values[key]; !ok || !bytes.Equal(other, value) {
				valid = false
				break
			}
		}
	}
	closeErr := verified.Close()
	if closeErr != nil || !valid {
		return ErrCorrupt
	}
	return nil
}

func (s *Store) recoverCheckpoint(masterKey []byte) error {
	var prefix [checkpointPrefixSize]byte
	if _, err := io.ReadFull(s.file, prefix[:]); err != nil {
		return ErrCorrupt
	}
	if !bytes.Equal(prefix[:8], checkpointMagic[:]) {
		return ErrCorrupt
	}
	sequence := binary.BigEndian.Uint64(prefix[8:16])
	ciphertextLen := binary.BigEndian.Uint32(prefix[16:20])
	if ciphertextLen < uint32(s.aead.Overhead()) || ciphertextLen > maxStoreBytes {
		return ErrCorrupt
	}
	ciphertext := make([]byte, int(ciphertextLen))
	if _, err := io.ReadFull(s.file, ciphertext); err != nil {
		return ErrCorrupt
	}
	aead, err := newCheckpointAEAD(masterKey, s.dbID[:], s.format)
	if err != nil {
		return err
	}
	plaintext, err := aead.Open(nil, prefix[20:], ciphertext, checkpointAAD(s.header, prefix[:20]))
	if err != nil {
		return ErrCorrupt
	}
	var payload checkpointPayload
	decoder := json.NewDecoder(bytes.NewReader(plaintext))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&payload) != nil || decoder.Decode(new(any)) != io.EOF ||
		payload.DatabaseID != hex.EncodeToString(s.dbID[:]) || payload.Sequence != sequence ||
		validateCheckpointPayload(payload, s.format) != nil {
		return ErrCorrupt
	}
	for _, value := range payload.Values {
		s.values[value.Key] = append([]byte(nil), value.Value...)
		s.keyVersions[value.Key] = payload.Sequence
	}
	for _, record := range payload.Receipts {
		if record.ExpiresAt.IsZero() || time.Now().UTC().Before(record.ExpiresAt) {
			s.receipts[record.ID] = priorReceipt{
				requestDigest: record.RequestDigest,
				receipt:       record.Receipt,
				expiresAt:     record.ExpiresAt,
			}
		}
	}
	s.sequence = payload.Sequence
	return nil
}

func validateCheckpointPayload(payload checkpointPayload, version uint16) error {
	checkpointID, checkpointIDErr := hex.DecodeString(payload.CheckpointID)
	dbID, err := hex.DecodeString(payload.DatabaseID)
	if checkpointIDErr != nil || len(checkpointID) != 16 || err != nil || len(dbID) != 16 ||
		len(payload.Values) > maxLiveKeys || len(payload.Receipts) > maxReceipts {
		return ErrCheckpointCorrupt
	}
	if version == legacyCheckpointVersion && (payload.Sequence > maxReceipts || len(payload.Receipts) != int(payload.Sequence)) {
		return ErrCheckpointCorrupt
	}
	previousKey := ""
	for _, value := range payload.Values {
		if value.Key == "" || len(value.Key) > maxKeyBytes || strings.TrimSpace(value.Key) != value.Key ||
			value.Key <= previousKey || len(value.Value) > maxValueBytes {
			return ErrCheckpointCorrupt
		}
		previousKey = value.Key
	}
	previousID := ""
	seenSequences := make(map[uint64]struct{}, len(payload.Receipts))
	for _, record := range payload.Receipts {
		if record.ID == "" || len(record.ID) > maxTransactionIDSize || strings.TrimSpace(record.ID) != record.ID ||
			record.ID <= previousID || record.Receipt.ID != record.ID || record.Receipt.Duplicate ||
			record.Receipt.Sequence == 0 || record.Receipt.Sequence > payload.Sequence ||
			!isDigest(record.RequestDigest) || !isDigest(record.Receipt.Digest) ||
			(version != checkpointVersion && version != keyIDCheckpointVersion && !record.ExpiresAt.IsZero()) ||
			(!record.ExpiresAt.IsZero() && record.ExpiresAt.Unix() <= 0) {
			return ErrCheckpointCorrupt
		}
		if _, exists := seenSequences[record.Receipt.Sequence]; exists {
			return ErrCheckpointCorrupt
		}
		seenSequences[record.Receipt.Sequence] = struct{}{}
		previousID = record.ID
	}
	if version == legacyCheckpointVersion {
		for sequence := uint64(1); sequence <= payload.Sequence; sequence++ {
			if _, ok := seenSequences[sequence]; !ok {
				return ErrCheckpointCorrupt
			}
		}
	}
	return nil
}

func isDigest(value string) bool {
	if len(value) != sha256.Size*2 {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil
}

func sameReceiptsAt(left, right map[string]priorReceipt, now time.Time) bool {
	leftCount, rightCount := 0, 0
	for _, receipt := range left {
		if !receiptExpired(receipt, now) {
			leftCount++
		}
	}
	for _, receipt := range right {
		if !receiptExpired(receipt, now) {
			rightCount++
		}
	}
	if leftCount != rightCount {
		return false
	}
	for id, prior := range left {
		if receiptExpired(prior, now) {
			continue
		}
		other, ok := right[id]
		if !ok || receiptExpired(other, now) || prior.requestDigest != other.requestDigest ||
			prior.receipt != other.receipt || !prior.expiresAt.Equal(other.expiresAt) {
			return false
		}
	}
	return true
}

func makeStoreHeader(masterKey []byte, dbID [16]byte, version uint16) ([]byte, error) {
	core := make([]byte, headerCoreSize)
	copy(core[:8], fileMagic[:])
	binary.BigEndian.PutUint16(core[8:10], version)
	copy(core[10:], dbID[:])
	key, err := deriveKey(masterKey, dbID[:], formatKeyInfo(version, "header-auth"), sha256.Size)
	if err != nil {
		return nil, err
	}
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write(core)
	return append(core, mac.Sum(nil)...), nil
}

func newCheckpointAEAD(masterKey, dbID []byte, version uint16) (cipher.AEAD, error) {
	key, err := deriveKey(masterKey, dbID, formatKeyInfo(version, "checkpoint-aes-256-gcm"), 32)
	if err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}

func checkpointAAD(header, prefix []byte) []byte {
	return append(append([]byte(nil), header...), prefix...)
}

func verifyCheckpointAgainst(path string, masterKey []byte, expected checkpointPayload) error {
	verified, err := Open(path, masterKey)
	if err != nil {
		return ErrCheckpointCorrupt
	}
	valid := (verified.format == checkpointVersion || verified.format == keyIDCheckpointVersion) && verified.sequence == expected.Sequence &&
		hex.EncodeToString(verified.dbID[:]) == expected.DatabaseID &&
		len(verified.values) == len(expected.Values) && len(verified.receipts) == len(expected.Receipts)
	if valid {
		for _, value := range expected.Values {
			if got, ok := verified.values[value.Key]; !ok || !bytes.Equal(got, value.Value) {
				valid = false
				break
			}
		}
	}
	if valid {
		for _, record := range expected.Receipts {
			got, ok := verified.receipts[record.ID]
			if !ok || got.requestDigest != record.RequestDigest || got.receipt != record.Receipt ||
				!got.expiresAt.Equal(record.ExpiresAt) {
				valid = false
				break
			}
		}
	}
	if err := verified.Close(); err != nil || !valid {
		return ErrCheckpointCorrupt
	}
	return nil
}
