// Package storage provides NekoDB's initial encrypted, transactional WAL store.
// It is a bounded foundation, not yet a complete database engine.
package storage

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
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
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/internal/securefile"
)

const (
	formatVersion           = uint16(1)
	legacyCheckpointVersion = uint16(2)
	checkpointVersion       = uint16(3)
	keyIDFormatVersion      = uint16(4)
	keyIDCheckpointVersion  = uint16(5)
	minReceiptTTL           = time.Second
	maxReceiptTTL           = 365 * 24 * time.Hour
	headerCoreSize          = 8 + 2 + 16
	headerSize              = headerCoreSize + sha256.Size
	maxKeyIDBytes           = 64
	keyIDHeaderCoreSize     = headerCoreSize + 1 + maxKeyIDBytes
	keyIDHeaderSize         = keyIDHeaderCoreSize + sha256.Size
	framePrefixSize         = 4
	sequenceSize            = 8
	nonceSize               = 12
	maxRecordBytes          = 8 << 20
	maxStoreBytes           = 256 << 20
	maxMutations            = 256
	maxKeyBytes             = 512
	maxValueBytes           = 1 << 20
	maxTransactionIDSize    = 128
	maxReceipts             = 100_000
	maxLiveKeys             = 250_000
	maxScanPage             = 1_000
	maxTrackedReadKeys      = 8_192
	// 256 pages cover MaxLiveKeys at the 1,000-entry scan size, with a small
	// fixed margin while keeping transaction validation memory bounded.
	maxTrackedScans       = 256
	maxTransactionRetries = 64
	maxStoreCreateRaces   = 32
	maxActiveTransactions = 64
	maxActiveTombstones   = maxLiveKeys
	maxMVCCHistoryEntries = 65_536
	maxMVCCHistoryBytes   = 16 << 20
)

// MaxLiveKeys is the maximum number of live key/value records retained by a Store.
const MaxLiveKeys = maxLiveKeys

var (
	ErrInvalidKey                         = errors.New("NekoDB requires a 32-byte master key")
	ErrCorrupt                            = errors.New("NekoDB store is corrupt or unsupported")
	ErrClosed                             = errors.New("NekoDB store is closed")
	ErrReadOnly                           = errors.New("NekoDB store was opened read-only")
	ErrOutcomeUnknown                     = errors.New("NekoDB commit outcome is unknown; reopen before retrying")
	ErrIdempotencyConflict                = errors.New("idempotency key was already used with different operations")
	ErrTransactionConflict                = errors.New("transaction read set changed before commit")
	ErrSnapshotTooOld                     = errors.New("NekoDB transaction snapshot exceeded the retained history bound")
	ErrLimit                              = errors.New("NekoDB storage limit exceeded")
	ErrInvalidMutation                    = errors.New("invalid NekoDB mutation")
	ErrStoreLocked                        = errors.New("NekoDB storage path is already open by another process")
	ErrCompactConflict                    = errors.New("NekoDB changed while active compaction was being prepared")
	ErrInvalidReceiptTTL                  = errors.New("NekoDB receipt retention must be between one second and 365 days")
	ErrReceiptRetentionRequiresCheckpoint = errors.New("NekoDB receipt retention requires a checkpoint-v3 store; compact the store first")
)

// ErrStoreLockMissing means an offline read-only open could not find the existing lock file.
var ErrStoreLockMissing = errors.New("NekoDB store lock file is missing")

var fileMagic = [8]byte{'N', 'E', 'K', 'O', 'W', 'A', 'L', '1'}

// Mutation is one ordered operation within an atomic batch. Delete ignores
// Value; Put copies Value before writing.
type Mutation struct {
	Key    string `json:"key"`
	Value  []byte `json:"value,omitempty"`
	Delete bool   `json:"delete,omitempty"`
}

// Receipt identifies a durable transaction. Sequence is monotone within one
// store. Duplicate is true only when this call reused the same idempotency key
// and the same payload.
type Receipt struct {
	ID        string `json:"id"`
	Sequence  uint64 `json:"sequence"`
	Digest    string `json:"digest"`
	Duplicate bool   `json:"duplicate"`
}

// Entry is one key/value pair returned by a bounded Scan.
type Entry struct {
	Key   string
	Value []byte
}

// Stats is a point-in-time view of bounded in-memory and WAL counters.
type Stats struct {
	Sequence                            uint64
	LiveKeys                            int
	Receipts                            int
	BaseBytes                           int64
	WALBytes                            int64
	StorageBytes                        int64
	MaxLiveKeys                         int
	MaxReceipts                         int
	MaxWALBytes                         int64
	MaxStorageBytes                     int64
	TransactionCommitAttempts           uint64
	TransactionCommitFailures           uint64
	TransactionCommitDurationNanosTotal uint64
	LastTransactionCommitAt             time.Time
	CompactionAttempts                  uint64
	CompactionFailures                  uint64
	CompactionDurationNanosTotal        uint64
	LastCompactionAt                    time.Time
	Ready                               bool
}

type transactionPayload struct {
	Mutations []Mutation `json:"mutations"`
}

type diskTransaction struct {
	ID               string     `json:"id"`
	Digest           string     `json:"digest"`
	RequestDigest    string     `json:"request_digest"`
	ReceiptExpiresAt time.Time  `json:"receipt_expires_at,omitempty"`
	Mutations        []Mutation `json:"mutations"`
}

type priorReceipt struct {
	requestDigest string
	receipt       Receipt
	expiresAt     time.Time
}

type readObservation struct {
	exists  bool
	digest  [sha256.Size]byte
	version uint64
}

type historicalValue struct {
	sequence uint64
	value    []byte
	exists   bool
}

type readTracker struct {
	mu            sync.Mutex
	startSequence uint64
	reads         map[string]readObservation
	scanPages     int
	err           error
}

// ReadTx is a read-only view valid only while Store.Transact's callback runs.
type ReadTx struct {
	values  map[string][]byte
	store   *Store
	tracker *readTracker
}

// Get returns a copy of the value visible at the transaction's start sequence.
// Transact rejects and retries the attempt if this key changed after that
// sequence, including when the value bytes later return to an earlier value.
func (tx ReadTx) Get(key string) ([]byte, bool) {
	var value []byte
	var ok bool
	if tx.store != nil {
		tx.store.mu.RLock()
		if tx.tracker != nil && tx.tracker.failure() != nil {
			tx.store.mu.RUnlock()
			return nil, false
		}
		version := uint64(0)
		var err error
		if tx.tracker != nil {
			value, ok, version, err = tx.store.readAtLocked(key, tx.tracker)
		} else {
			value, ok = tx.store.values[key]
			version = tx.store.keyVersions[key]
		}
		if err != nil && tx.tracker != nil {
			tx.tracker.fail(err)
			value, ok = nil, false
		}
		if tx.tracker != nil {
			value = append([]byte(nil), value...)
			tx.tracker.observe(key, value, ok, version)
		} else {
			value = append([]byte(nil), value...)
		}
		tx.store.mu.RUnlock()
	} else {
		value, ok = tx.values[key]
		value = append([]byte(nil), value...)
		if tx.tracker != nil {
			tx.tracker.observe(key, value, ok, 0)
		}
	}
	return value, ok
}

// ValueEquals reports whether key exists and its value equals expected without
// allocating a copy of the stored value. The comparison is observed by a
// transaction tracker just like Get, so a later conflicting write invalidates
// the transaction. expected is borrowed only for the duration of this call.
func (tx ReadTx) ValueEquals(key string, expected []byte) (equal bool, exists bool) {
	var value []byte
	var version uint64
	if tx.store != nil {
		tx.store.mu.RLock()
		if tx.tracker != nil && tx.tracker.failure() != nil {
			tx.store.mu.RUnlock()
			return false, false
		}
		var err error
		if tx.tracker != nil {
			value, exists, version, err = tx.store.readAtLocked(key, tx.tracker)
			if err != nil {
				tx.tracker.fail(err)
				value, exists = nil, false
			}
			tx.tracker.observe(key, value, exists, version)
		} else {
			value, exists = tx.store.values[key]
		}
		equal = exists && bytes.Equal(value, expected)
		tx.store.mu.RUnlock()
		return equal, exists
	}
	value, exists = tx.values[key]
	if tx.tracker != nil {
		tx.tracker.observe(key, value, exists, 0)
	}
	return exists && bytes.Equal(value, expected), exists
}

// Scan returns a sorted, bounded page observed by the transaction. A scan
// causes the transaction to conflict if any store commit occurs before commit.
// Pass the last returned key as after to continue paging.
func (tx ReadTx) Scan(prefix, after string, limit int) ([]Entry, string, bool, error) {
	if limit < 1 || limit > maxScanPage || len(prefix) > maxKeyBytes || len(after) > maxKeyBytes {
		if tx.tracker != nil {
			tx.tracker.fail(ErrLimit)
		}
		return nil, "", false, ErrLimit
	}
	values := tx.values
	if tx.store != nil {
		tx.store.mu.RLock()
		defer tx.store.mu.RUnlock()
		if tx.tracker != nil && tx.tracker.failure() != nil {
			return nil, "", false, tx.tracker.failure()
		}
		if tx.tracker != nil {
			var err error
			entries, next, more, err := tx.store.scanAtLocked(tx.tracker.startSequence, prefix, after, limit)
			if err != nil {
				tx.tracker.fail(err)
				return nil, "", false, err
			}
			tx.tracker.observeScan()
			return entries, next, more, nil
		} else {
			values = tx.store.values
		}
	}
	entries, next, more := scanValues(values, prefix, after, limit)
	if tx.tracker != nil {
		tx.tracker.observeScan()
	}
	return entries, next, more, nil
}

// ScanEach visits values under prefix without copying their byte slices. The
// callback runs synchronously while the view remains valid and must not retain
// or mutate value. Map iteration order is unspecified. This is intended for
// bounded read-only scans whose caller can consume each value immediately.
func (tx ReadTx) ScanEach(prefix string, limit int, visit func(key string, value []byte) error) (int, error) {
	if visit == nil || limit < 1 || limit > maxScanPage || len(prefix) > maxKeyBytes {
		return 0, ErrLimit
	}
	if tx.tracker != nil {
		entries, _, more, err := tx.Scan(prefix, "", limit)
		if err != nil {
			return 0, err
		}
		if more {
			return 0, ErrLimit
		}
		for _, entry := range entries {
			if err := visit(entry.Key, entry.Value); err != nil {
				return 0, err
			}
		}
		return len(entries), nil
	}
	count := 0
	for key := range tx.values {
		if strings.HasPrefix(key, prefix) {
			count++
			if count > limit {
				return 0, ErrLimit
			}
		}
	}
	for key, value := range tx.values {
		if strings.HasPrefix(key, prefix) {
			if err := visit(key, value); err != nil {
				return 0, err
			}
		}
	}
	return count, nil
}

// ValueSnapshot pins a key and its immutable value from one store view.
type ValueSnapshot struct {
	Key   string
	value []byte
}

// CopyValue copies the snapshot value into caller-owned scratch space.
func (v ValueSnapshot) CopyValue(dst []byte) []byte {
	return append(dst[:0], v.value...)
}

// SnapshotPrefix captures matching values from a Store.View without copying
// their backing buffers. Store publication replaces buffers rather than
// mutating them. Callers must bound snapshot lifetime and concurrency; the
// captured values may be copied after the callback releases the read lock.
// Optimistic transaction reads must continue using the tracked scan APIs.
func (tx ReadTx) SnapshotPrefix(ctx context.Context, prefix string, limit int) ([]ValueSnapshot, error) {
	if ctx == nil || tx.store != nil || tx.tracker != nil || tx.values == nil ||
		limit < 1 || limit > maxScanPage || len(prefix) > maxKeyBytes {
		return nil, ErrLimit
	}
	var values []ValueSnapshot
	for key, value := range tx.values {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if strings.HasPrefix(key, prefix) {
			if len(values) == limit {
				return nil, ErrLimit
			}
			values = append(values, ValueSnapshot{Key: key, value: value})
		}
	}
	return values, ctx.Err()
}

// ScanAllEach visits every value under prefix up to an explicit caller-supplied
// bound no greater than MaxLiveKeys. Store.View uses an allocation-light map
// walk. Transaction-backed scans snapshot matching keys in one pass and copy
// values in bounded pages; any concurrent store commit invalidates the attempt.
// The callback runs synchronously and must not retain or mutate values, block
// on external work, or re-enter Store. Iteration order is unspecified.
func (tx ReadTx) ScanAllEach(prefix string, maxEntries int, visit func(key string, value []byte) error) (int, error) {
	if visit == nil || len(prefix) > maxKeyBytes || maxEntries < 1 || maxEntries > MaxLiveKeys {
		if tx.tracker != nil {
			tx.tracker.fail(ErrLimit)
		}
		return 0, ErrLimit
	}
	if tx.tracker != nil {
		return tx.scanAllTracked(prefix, maxEntries, visit)
	}
	if tx.values == nil {
		return 0, ErrLimit
	}
	if prefix == "" {
		if len(tx.values) > maxEntries {
			return 0, ErrLimit
		}
		count := 0
		for key, value := range tx.values {
			if err := visit(key, value); err != nil {
				return 0, err
			}
			count++
		}
		return count, nil
	}
	count := 0
	for key := range tx.values {
		if strings.HasPrefix(key, prefix) {
			count++
			if count > maxEntries {
				return 0, ErrLimit
			}
		}
	}
	for key, value := range tx.values {
		if strings.HasPrefix(key, prefix) {
			if err := visit(key, value); err != nil {
				return 0, err
			}
		}
	}
	return count, nil
}

func (tx ReadTx) scanAllTracked(prefix string, maxEntries int, visit func(key string, value []byte) error) (int, error) {
	store, tracker := tx.store, tx.tracker
	store.mu.RLock()
	if err := tracker.failure(); err != nil {
		store.mu.RUnlock()
		return 0, err
	}
	if store.closed {
		tracker.fail(ErrClosed)
		store.mu.RUnlock()
		return 0, ErrClosed
	}
	if store.sequence != tracker.startSequence {
		tracker.fail(ErrTransactionConflict)
		store.mu.RUnlock()
		return 0, ErrTransactionConflict
	}
	keys := make([]string, 0)
	for key := range store.values {
		if !strings.HasPrefix(key, prefix) {
			continue
		}
		if len(keys) == maxEntries {
			tracker.fail(ErrLimit)
			store.mu.RUnlock()
			return 0, ErrLimit
		}
		keys = append(keys, key)
	}
	pages := max(1, (len(keys)+maxScanPage-1)/maxScanPage)
	if err := tracker.observeFullScan(pages); err != nil {
		store.mu.RUnlock()
		return 0, err
	}
	store.mu.RUnlock()

	visited := 0
	for start := 0; start < len(keys); start += maxScanPage {
		end := min(start+maxScanPage, len(keys))
		store.mu.RLock()
		if tracker.failure() != nil {
			err := tracker.failure()
			store.mu.RUnlock()
			return visited, err
		}
		if store.closed {
			tracker.fail(ErrClosed)
			store.mu.RUnlock()
			return visited, ErrClosed
		}
		if store.sequence != tracker.startSequence {
			tracker.fail(ErrTransactionConflict)
			store.mu.RUnlock()
			return visited, ErrTransactionConflict
		}
		entries := make([]Entry, 0, end-start)
		for _, key := range keys[start:end] {
			value, exists := store.values[key]
			if !exists {
				tracker.fail(ErrTransactionConflict)
				store.mu.RUnlock()
				return visited, ErrTransactionConflict
			}
			entries = append(entries, Entry{Key: key, Value: append([]byte(nil), value...)})
		}
		store.mu.RUnlock()
		for _, entry := range entries {
			if err := visit(entry.Key, entry.Value); err != nil {
				tracker.fail(err)
				return visited, err
			}
			visited++
		}
	}
	return visited, nil
}

func (tracker *readTracker) observe(key string, value []byte, exists bool, version uint64) {
	tracker.mu.Lock()
	defer tracker.mu.Unlock()
	if tracker.err != nil {
		return
	}
	if key == "" || len(key) > maxKeyBytes {
		tracker.err = ErrLimit
		return
	}
	if prior, recorded := tracker.reads[key]; recorded {
		if prior.exists != exists || prior.digest != sha256.Sum256(value) || prior.version != version {
			tracker.err = ErrTransactionConflict
		}
		return
	}
	if len(tracker.reads) >= maxTrackedReadKeys {
		tracker.err = ErrLimit
		return
	}
	tracker.reads[key] = readObservation{exists: exists, digest: sha256.Sum256(value), version: version}
}

func (tracker *readTracker) observeScan() {
	tracker.mu.Lock()
	defer tracker.mu.Unlock()
	if tracker.err != nil {
		return
	}
	if tracker.scanPages >= maxTrackedScans {
		tracker.err = ErrLimit
		return
	}
	tracker.scanPages++
}

func (tracker *readTracker) observeFullScan(pages int) error {
	tracker.mu.Lock()
	defer tracker.mu.Unlock()
	if tracker.err != nil {
		return tracker.err
	}
	if pages < 1 || pages > maxTrackedScans-tracker.scanPages {
		tracker.err = ErrLimit
		return ErrLimit
	}
	tracker.scanPages += pages
	return nil
}

func (tracker *readTracker) validate(values map[string][]byte, versions, tombstones map[string]uint64, sequence uint64) error {
	tracker.mu.Lock()
	defer tracker.mu.Unlock()
	if tracker.err != nil {
		return tracker.err
	}
	if tracker.scanPages > 0 && sequence != tracker.startSequence {
		return ErrTransactionConflict
	}
	for key, expected := range tracker.reads {
		value, exists := values[key]
		version := observedKeyVersion(key, exists, tracker.startSequence, versions, tombstones)
		if exists != expected.exists || sha256.Sum256(value) != expected.digest || version != expected.version {
			return ErrTransactionConflict
		}
	}
	return nil
}

func (tracker *readTracker) failure() error {
	tracker.mu.Lock()
	defer tracker.mu.Unlock()
	return tracker.err
}

func (tracker *readTracker) fail(err error) {
	tracker.mu.Lock()
	defer tracker.mu.Unlock()
	if tracker.err == nil {
		tracker.err = err
	}
}

func scanValues(values map[string][]byte, prefix, after string, limit int) ([]Entry, string, bool) {
	keys := make([]string, 0)
	for key := range values {
		if strings.HasPrefix(key, prefix) && key > after {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	more := len(keys) > limit
	if more {
		keys = keys[:limit]
	}
	entries := make([]Entry, len(keys))
	for i, key := range keys {
		entries[i] = Entry{Key: key, Value: append([]byte(nil), values[key]...)}
	}
	next := ""
	if len(entries) != 0 {
		next = entries[len(entries)-1].Key
	}
	return entries, next, more
}

// Store serializes durable in-process WAL appends and holds exclusive OS-level
// locks on both the WAL and its stable sidecar for its lifetime.
type Store struct {
	mu                                  sync.RWMutex
	file                                *os.File
	lockFile                            *os.File
	appendFrameForTest                  func([]byte) error
	syncFileForTest                     func() error
	path                                string
	dbID                                [16]byte
	keyID                               string
	aead                                cipher.AEAD
	header                              []byte
	values                              map[string][]byte
	keyVersions                         map[string]uint64
	tombstones                          map[string]uint64
	activeTrackers                      map[*readTracker]struct{}
	history                             map[string][]historicalValue
	compactionMetricsMu                 sync.Mutex
	compactionAttempts                  uint64
	compactionFailures                  uint64
	compactionDurationNanosTotal        uint64
	lastCompactionAt                    time.Time
	transactionMetricsMu                sync.Mutex
	transactionCommitAttempts           uint64
	transactionCommitFailures           uint64
	transactionCommitDurationNanosTotal uint64
	lastTransactionCommitAt             time.Time
	historyEntries                      int
	historyBytes                        int
	receipts                            map[string]priorReceipt
	sequence                            uint64
	baseBytes                           int64
	poisoned                            bool
	closed                              bool
	format                              uint16
	readOnly                            bool
}

func (s *Store) observationVersion(key string, exists bool, startSequence uint64) uint64 {
	return observedKeyVersion(key, exists, startSequence, s.keyVersions, s.tombstones)
}

func observedKeyVersion(key string, exists bool, startSequence uint64, versions, tombstones map[string]uint64) uint64 {
	if exists {
		return versions[key]
	}
	if version := tombstones[key]; version > startSequence {
		return version
	}
	return 0
}

func (s *Store) unregisterTracker(tracker *readTracker) {
	s.mu.Lock()
	delete(s.activeTrackers, tracker)
	if len(s.activeTrackers) == 0 {
		s.clearHistoryLocked()
	}
	for key, version := range s.tombstones {
		needed := false
		for active := range s.activeTrackers {
			if active.failure() == nil && active.startSequence < version {
				needed = true
				break
			}
		}
		if !needed {
			delete(s.tombstones, key)
		}
	}
	s.mu.Unlock()
}

func (s *Store) readAtLocked(key string, tracker *readTracker) ([]byte, bool, uint64, error) {
	value, exists, version := s.valueAtSequenceLocked(key, tracker.startSequence)
	return value, exists, version, nil
}

func (s *Store) valueAtSequenceLocked(key string, sequence uint64) ([]byte, bool, uint64) {
	currentVersion, exists := s.keyVersions[key]
	if !exists {
		currentVersion = s.tombstones[key]
	}
	if currentVersion <= sequence {
		value, found := s.values[key]
		version := uint64(0)
		if found {
			version = s.keyVersions[key]
		}
		return value, found, version
	}
	versions := s.history[key]
	index := sort.Search(len(versions), func(i int) bool { return versions[i].sequence > sequence }) - 1
	if index < 0 {
		// Before a key's first write, its value is implicitly absent.
		return nil, false, 0
	}
	previous := versions[index]
	if !previous.exists {
		return nil, false, previous.sequence
	}
	return previous.value, true, previous.sequence
}

func (s *Store) scanAtLocked(sequence uint64, prefix, after string, limit int) ([]Entry, string, bool, error) {
	keys := make(map[string]struct{}, len(s.values)+len(s.history))
	for key := range s.values {
		if strings.HasPrefix(key, prefix) && key > after {
			keys[key] = struct{}{}
		}
	}
	for key := range s.history {
		if strings.HasPrefix(key, prefix) && key > after {
			keys[key] = struct{}{}
		}
	}
	visible := make([]string, 0, len(keys))
	for key := range keys {
		_, exists, _ := s.valueAtSequenceLocked(key, sequence)
		if exists {
			visible = append(visible, key)
		}
	}
	sort.Strings(visible)
	more := len(visible) > limit
	if more {
		visible = visible[:limit]
	}
	entries := make([]Entry, len(visible))
	for index, key := range visible {
		value, _, _ := s.valueAtSequenceLocked(key, sequence)
		entries[index] = Entry{Key: key, Value: append([]byte(nil), value...)}
	}
	next := ""
	if len(entries) != 0 {
		next = entries[len(entries)-1].Key
	}
	return entries, next, more, nil
}

func (s *Store) prepareHistoryLocked(mutations []Mutation, sequence uint64) map[string]historicalValue {
	if !s.hasOlderActiveTracker(sequence) {
		return nil
	}
	pending := make(map[string]historicalValue, len(mutations))
	addedBytes := 0
	for _, mutation := range mutations {
		if _, seen := pending[mutation.Key]; seen {
			continue
		}
		value, exists := s.values[mutation.Key]
		version := s.keyVersions[mutation.Key]
		if !exists {
			version = s.tombstones[mutation.Key]
		}
		if !exists && version == 0 {
			continue
		}
		copyValue := append([]byte(nil), value...)
		pending[mutation.Key] = historicalValue{sequence: version, value: copyValue, exists: exists}
		addedBytes += len(mutation.Key) + len(copyValue) + 24
	}
	if s.historyEntries+len(pending) > maxMVCCHistoryEntries || s.historyBytes+addedBytes > maxMVCCHistoryBytes {
		for tracker := range s.activeTrackers {
			tracker.fail(ErrSnapshotTooOld)
		}
		s.clearHistoryLocked()
		return nil
	}
	return pending
}

func (s *Store) appendHistoryLocked(pending map[string]historicalValue) {
	for key, value := range pending {
		s.history[key] = append(s.history[key], value)
		s.historyEntries++
		s.historyBytes += len(key) + len(value.value) + 24
	}
}

func (s *Store) clearHistoryLocked() {
	s.history = make(map[string][]historicalValue)
	s.historyEntries = 0
	s.historyBytes = 0
}

// Open creates or opens path and replays its encrypted WAL. The master key is
// never copied into logs or persisted by this package.
func Open(path string, masterKey []byte) (*Store, error) {
	if len(masterKey) != 32 {
		return nil, ErrInvalidKey
	}
	return openStore(path, masterKey, nil)
}

// OpenWithKeyring opens a store by the authenticated key ID in its header.
// Legacy v1-v3 stores require the keyring's explicitly configured legacy key
// ID; new stores are created with the keyring's active key ID.
func OpenWithKeyring(path string, keyring *Keyring) (*Store, error) {
	if keyring == nil {
		return nil, ErrInvalidKey
	}
	return openStore(path, nil, keyring)
}

func openStore(path string, masterKey []byte, keyring *Keyring) (*Store, error) {
	if keyring == nil && len(masterKey) != 32 {
		return nil, ErrInvalidKey
	}
	if strings.TrimSpace(path) == "" {
		return nil, fmt.Errorf("store path is required")
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("resolve store path: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(abs), 0o700); err != nil {
		return nil, fmt.Errorf("create store directory: %w", err)
	}
	// Lock a stable sidecar for the Store lifetime. A lock on the WAL inode
	// alone is insufficient when maintenance atomically replaces that inode.
	lockFile, err := openBackupSetLock(abs + ".lock")
	if err != nil {
		return nil, fmt.Errorf("open store lock: %w", err)
	}
	if err := lockBackupSetFile(lockFile); err != nil {
		_ = lockFile.Close()
		return nil, err
	}
	keepLock := false
	defer func() {
		if !keepLock {
			_ = lockFile.Close()
		}
	}()
	for attempt := 0; attempt < maxStoreCreateRaces; attempt++ {
		file, err := openExistingStoreFile(abs)
		if err == nil {
			if err := lockStoreFile(file); err != nil {
				_ = file.Close()
				return nil, err
			}
			if err := secureStoreFile(file); err != nil {
				_ = file.Close()
				return nil, fmt.Errorf("secure existing store: %w", err)
			}
			s := newStore(file, abs)
			s.lockFile = lockFile
			var recoverErr error
			if keyring != nil {
				openKey, keyErr := keyring.keyForStore(file)
				if keyErr != nil {
					_ = file.Close()
					return nil, keyErr
				}
				recoverErr = s.recover(openKey)
				clear(openKey)
			} else {
				recoverErr = s.recover(masterKey)
			}
			if recoverErr != nil {
				_ = file.Close()
				return nil, recoverErr
			}
			keepLock = true
			return s, nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}

		file, err = securefile.CreatePrivateTemp(filepath.Dir(abs), ".nekodb-init-")
		if err != nil {
			return nil, fmt.Errorf("create temporary store: %w", err)
		}
		tempPath := file.Name()
		cleanupTemp := func() {
			_ = file.Close()
			_ = os.Remove(tempPath)
		}
		if err := secureStoreFile(file); err != nil {
			cleanupTemp()
			return nil, fmt.Errorf("secure temporary store: %w", err)
		}
		s := newStore(file, abs)
		if _, err := rand.Read(s.dbID[:]); err != nil {
			cleanupTemp()
			return nil, fmt.Errorf("generate database identity: %w", err)
		}
		if keyring != nil {
			s.keyID = keyring.activeID
			key := keyring.keys[keyring.activeID]
			err = s.initializeWithKeyID(key[:])
			clear(key[:])
		} else {
			err = s.initialize(masterKey)
		}
		if err != nil {
			cleanupTemp()
			return nil, err
		}
		if err := file.Close(); err != nil {
			_ = os.Remove(tempPath)
			return nil, fmt.Errorf("close initialized temporary store: %w", err)
		}
		if err := publishNoReplace(tempPath, abs); err != nil {
			cleanupTemp()
			if errors.Is(err, os.ErrExist) {
				continue
			}
			return nil, fmt.Errorf("publish initialized store: %w", err)
		}
	}
	return nil, ErrStoreLocked
}

// OpenReadOnly opens an existing store without creating files or changing file
// permissions. It takes the same exclusive sidecar and WAL locks as Open, then
// authenticates and replays the complete store into memory. The existing lock
// sidecar must be present; callers must not inspect a store concurrently with
// older binaries that do not honor the sidecar lock.
func OpenReadOnly(path string, masterKey []byte) (*Store, error) {
	if len(masterKey) != 32 {
		return nil, ErrInvalidKey
	}
	return openStoreReadOnly(path, masterKey, nil)
}

// OpenReadOnlyWithKeyring opens and authenticates an existing store using its
// header key ID. Legacy formats use the configured legacy key ID.
func OpenReadOnlyWithKeyring(path string, keyring *Keyring) (*Store, error) {
	if keyring == nil {
		return nil, ErrInvalidKey
	}
	return openStoreReadOnly(path, nil, keyring)
}

func openStoreReadOnly(path string, masterKey []byte, keyring *Keyring) (*Store, error) {
	if keyring == nil && len(masterKey) != 32 {
		return nil, ErrInvalidKey
	}
	if strings.TrimSpace(path) == "" {
		return nil, fmt.Errorf("store path is required")
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("resolve path: %w", err)
	}
	lockFile, err := openReadOnlyRegularFile(abs + ".lock")
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("%w: %w", ErrStoreLockMissing, err)
		}
		return nil, fmt.Errorf("open existing store lock: %w", err)
	}
	if err := lockStoreFile(lockFile); err != nil {
		_ = lockFile.Close()
		return nil, err
	}
	file, err := openReadOnlyRegularFile(abs)
	if err != nil {
		_ = lockFile.Close()
		return nil, fmt.Errorf("open existing store: %w", err)
	}
	if err := lockStoreFile(file); err != nil {
		_ = file.Close()
		_ = lockFile.Close()
		return nil, err
	}
	s := newStore(file, abs)
	s.lockFile = lockFile
	s.readOnly = true
	var recoverErr error
	if keyring != nil {
		openKey, keyErr := keyring.keyForStore(file)
		if keyErr != nil {
			_ = file.Close()
			_ = lockFile.Close()
			return nil, keyErr
		}
		recoverErr = s.recover(openKey)
		clear(openKey)
	} else {
		recoverErr = s.recover(masterKey)
	}
	if recoverErr != nil {
		_ = file.Close()
		_ = lockFile.Close()
		return nil, recoverErr
	}
	return s, nil
}

func newStore(file *os.File, path string) *Store {
	return &Store{
		file: file, path: path, values: make(map[string][]byte), keyVersions: make(map[string]uint64),
		tombstones: make(map[string]uint64), activeTrackers: make(map[*readTracker]struct{}),
		history:  make(map[string][]historicalValue),
		receipts: make(map[string]priorReceipt),
	}
}

func (s *Store) initialize(masterKey []byte) error {
	s.format = formatVersion
	core := make([]byte, headerCoreSize)
	copy(core[:8], fileMagic[:])
	binary.BigEndian.PutUint16(core[8:10], formatVersion)
	copy(core[10:], s.dbID[:])
	headerKey, err := deriveKey(masterKey, s.dbID[:], formatKeyInfo(s.format, "header-auth"), sha256.Size)
	if err != nil {
		return err
	}
	mac := hmac.New(sha256.New, headerKey)
	_, _ = mac.Write(core)
	s.header = append(core, mac.Sum(nil)...)
	if err := s.initializeAEAD(masterKey); err != nil {
		return err
	}
	if err := writeAll(s.file, s.header); err != nil {
		return fmt.Errorf("write store header: %w", err)
	}
	if err := s.file.Sync(); err != nil {
		s.poisoned = true
		return ErrOutcomeUnknown
	}
	s.baseBytes = int64(len(s.header))
	return nil
}

func (s *Store) initializeWithKeyID(masterKey []byte) error {
	s.format = keyIDFormatVersion
	header, err := makeStoreHeaderWithKeyID(masterKey, s.dbID, s.format, s.keyID)
	if err != nil {
		return err
	}
	s.header = header
	if err := s.initializeAEAD(masterKey); err != nil {
		return err
	}
	if err := writeAll(s.file, s.header); err != nil {
		return fmt.Errorf("write store header: %w", err)
	}
	if err := s.file.Sync(); err != nil {
		s.poisoned = true
		return ErrOutcomeUnknown
	}
	s.baseBytes = int64(len(s.header))
	return nil
}

// IncompleteWALTailError reports a short final WAL record during read-only
// replay. The header, checkpoint (if any), and preceding frames verified;
// the final record could not be authenticated. This does not establish why
// the bytes are missing or authorize dropping them.
type IncompleteWALTailError struct {
	LastVerifiedSequence uint64
}

func (e *IncompleteWALTailError) Error() string {
	return fmt.Sprintf("incomplete WAL tail after verified sequence %d", e.LastVerifiedSequence)
}

func (e *IncompleteWALTailError) Unwrap() error { return ErrCorrupt }

func (s *Store) walReadError(err error) error {
	if s.readOnly && (errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF)) {
		return &IncompleteWALTailError{LastVerifiedSequence: s.sequence}
	}
	return ErrCorrupt
}

func (s *Store) recover(masterKey []byte) error {
	if _, err := s.file.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("seek store: %w", err)
	}
	stat, err := s.file.Stat()
	if err != nil {
		return fmt.Errorf("stat store: %w", err)
	}
	if stat.Size() < headerSize || stat.Size() > maxStoreBytes {
		return ErrCorrupt
	}
	var fixedHeader [10]byte
	if _, err := io.ReadFull(s.file, fixedHeader[:]); err != nil {
		return ErrCorrupt
	}
	if !bytes.Equal(fixedHeader[:8], fileMagic[:]) {
		return ErrCorrupt
	}
	s.format = binary.BigEndian.Uint16(fixedHeader[8:10])
	coreSize := headerCoreSize
	if s.format == keyIDFormatVersion || s.format == keyIDCheckpointVersion {
		coreSize = keyIDHeaderCoreSize
	} else if s.format != formatVersion && s.format != legacyCheckpointVersion && s.format != checkpointVersion {
		return ErrCorrupt
	}
	s.header = make([]byte, coreSize+sha256.Size)
	copy(s.header, fixedHeader[:])
	if _, err := io.ReadFull(s.file, s.header[len(fixedHeader):]); err != nil {
		return ErrCorrupt
	}
	core := s.header[:coreSize]
	copy(s.dbID[:], core[10:])
	if s.format == keyIDFormatVersion || s.format == keyIDCheckpointVersion {
		keyID, err := parseKeyIDHeader(core)
		if err != nil {
			return err
		}
		s.keyID = keyID
	}
	headerKey, err := deriveKey(masterKey, s.dbID[:], formatKeyInfo(s.format, "header-auth"), sha256.Size)
	if err != nil {
		return err
	}
	mac := hmac.New(sha256.New, headerKey)
	_, _ = mac.Write(core)
	if !hmac.Equal(mac.Sum(nil), s.header[coreSize:]) {
		return ErrInvalidKey
	}
	if err := s.initializeAEAD(masterKey); err != nil {
		return err
	}
	if s.format == legacyCheckpointVersion || s.format == checkpointVersion || s.format == keyIDCheckpointVersion {
		if err := s.recoverCheckpoint(masterKey); err != nil {
			return err
		}
	}
	s.baseBytes, err = s.file.Seek(0, io.SeekCurrent)
	if err != nil || s.baseBytes < int64(len(s.header)) || s.baseBytes > stat.Size() {
		return ErrCorrupt
	}
	frame := make([]byte, 0)
	plaintext := make([]byte, 0)
	aad := make([]byte, len(s.header)+sequenceSize)
	copy(aad, s.header)
	for {
		var prefix [framePrefixSize]byte
		_, err := io.ReadFull(s.file, prefix[:])
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return s.walReadError(err)
		}
		frameLen := binary.BigEndian.Uint32(prefix[:])
		minLen := sequenceSize + nonceSize + uint32(s.aead.Overhead())
		if frameLen < minLen || frameLen > maxRecordBytes {
			return ErrCorrupt
		}
		if int(frameLen) > cap(frame) {
			frame = make([]byte, int(frameLen))
		} else {
			frame = frame[:int(frameLen)]
		}
		if _, err := io.ReadFull(s.file, frame); err != nil {
			return s.walReadError(err)
		}
		seq := binary.BigEndian.Uint64(frame[:sequenceSize])
		if seq == 0 || seq != s.sequence+1 {
			return ErrCorrupt
		}
		nonce := frame[sequenceSize : sequenceSize+nonceSize]
		ciphertext := frame[sequenceSize+nonceSize:]
		binary.BigEndian.PutUint64(aad[len(s.header):], seq)
		plaintext, err = s.aead.Open(plaintext[:0], nonce, ciphertext, aad)
		if err != nil {
			return ErrCorrupt
		}
		var tx diskTransaction
		decoder := json.NewDecoder(bytes.NewReader(plaintext))
		decoder.DisallowUnknownFields()
		if decoder.Decode(&tx) != nil || decoder.Decode(new(any)) != io.EOF || validateTransaction(tx) != nil {
			return ErrCorrupt
		}
		if !supportsReceiptTTL(s.format) && !tx.ReceiptExpiresAt.IsZero() {
			return ErrCorrupt
		}
		digest, err := digestMutations(tx.Mutations)
		if err != nil || digest != tx.Digest {
			return ErrCorrupt
		}
		now := time.Now().UTC()
		if prior, exists := s.receipts[tx.ID]; exists {
			if prior.expiresAt.IsZero() || now.Before(prior.expiresAt) {
				return ErrCorrupt
			}
			delete(s.receipts, tx.ID)
		}
		pruneExpiredReceipts(s.receipts, now)
		if len(s.receipts) >= maxReceipts || wouldExceedLiveKeyLimit(s.values, tx.Mutations) {
			return ErrCorrupt
		}
		s.apply(tx.Mutations, seq)
		if tx.ReceiptExpiresAt.IsZero() || now.Before(tx.ReceiptExpiresAt) {
			s.receipts[tx.ID] = priorReceipt{requestDigest: tx.RequestDigest,
				receipt: Receipt{ID: tx.ID, Sequence: seq, Digest: tx.Digest}, expiresAt: tx.ReceiptExpiresAt}
		}
		s.sequence = seq
	}
	return nil
}

func (s *Store) initializeAEAD(masterKey []byte) error {
	key, err := deriveKey(masterKey, s.dbID[:], formatKeyInfo(s.format, "wal-aes-256-gcm"), 32)
	if err != nil {
		return err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return fmt.Errorf("initialize AES: %w", err)
	}
	s.aead, err = cipher.NewGCM(block)
	if err != nil {
		return fmt.Errorf("initialize AEAD: %w", err)
	}
	return nil
}

func formatKeyInfo(version uint16, purpose string) string {
	return fmt.Sprintf("nekodb/v%d/%s", version, purpose)
}

func deriveKey(master, salt []byte, info string, size int) ([]byte, error) {
	return hkdf.Key(sha256.New, master, salt, info, size)
}

func (s *Store) associatedData(seq uint64) []byte {
	aad := make([]byte, len(s.header)+sequenceSize)
	copy(aad, s.header)
	binary.BigEndian.PutUint64(aad[len(s.header):], seq)
	return aad
}

// Commit atomically applies mutations and records the idempotency receipt. The
// key is scoped to this store and must be stable across retries.
func (s *Store) Commit(id string, mutations []Mutation) (Receipt, error) {
	if s == nil {
		return Receipt{}, ErrClosed
	}
	if err := validateMutationRequest(id, mutations); err != nil {
		return Receipt{}, err
	}
	owned := cloneMutations(mutations)
	digest, err := digestMutations(owned)
	if err != nil {
		return Receipt{}, ErrInvalidMutation
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.readOnly {
		return Receipt{}, ErrReadOnly
	}
	return s.commitLocked(id, owned, digest, digest, 0)
}

// Transact evaluates its callback without holding the store lock, then validates
// observed key versions before serializing the durable append. ReadTx is not an
// MVCC snapshot: a callback may observe a newer value, but the attempt is
// rejected if any read key changed after its start sequence, even if its bytes
// later return to their earlier value. Scans conflict with any store commit
// during the transaction. Conflicts retry up to a fixed bound; if they remain,
// ErrTransactionConflict is returned without committing. The callback may run
// more than once, so it must be deterministic, use only ReadTx, and perform no
// external side effects. requestDigest identifies the semantic request
// independently of mutations.
func (s *Store) Transact(id, requestDigest string, build func(ReadTx) ([]Mutation, error)) (Receipt, error) {
	return s.transact(id, requestDigest, 0, build)
}

// TransactWithReceiptTTL stores a bounded retry receipt for ttl. It is only
// available after the store has been compacted to checkpoint v3. Use this for
// idempotent operations whose effects are harmless if replayed after the
// retention window; durable business operations should use Transact instead.
func (s *Store) TransactWithReceiptTTL(id, requestDigest string, ttl time.Duration,
	build func(ReadTx) ([]Mutation, error)) (Receipt, error) {
	if ttl < minReceiptTTL || ttl > maxReceiptTTL {
		return Receipt{}, ErrInvalidReceiptTTL
	}
	if s == nil {
		return Receipt{}, ErrClosed
	}
	s.mu.RLock()
	format, closed := s.format, s.closed
	s.mu.RUnlock()
	if closed {
		return Receipt{}, ErrClosed
	}
	if !supportsReceiptTTL(format) {
		return Receipt{}, ErrReceiptRetentionRequiresCheckpoint
	}
	return s.transact(id, requestDigest, ttl, build)
}

func (s *Store) transact(id, requestDigest string, receiptTTL time.Duration,
	build func(ReadTx) ([]Mutation, error)) (Receipt, error) {
	if s == nil {
		return Receipt{}, ErrClosed
	}
	s.mu.RLock()
	readOnly, closed := s.readOnly, s.closed
	s.mu.RUnlock()
	if closed {
		return Receipt{}, ErrClosed
	}
	if readOnly {
		return Receipt{}, ErrReadOnly
	}
	var lastConflict error
	for attempt := 0; attempt < maxTransactionRetries; attempt++ {
		receipt, err := s.transactAttempt(id, requestDigest, receiptTTL, build)
		if !errors.Is(err, ErrTransactionConflict) && !errors.Is(err, ErrSnapshotTooOld) {
			return receipt, err
		}
		lastConflict = err
		runtime.Gosched()
	}
	if lastConflict != nil {
		return Receipt{}, lastConflict
	}
	return Receipt{}, ErrTransactionConflict
}

func (s *Store) transactAttempt(id, requestDigest string, receiptTTL time.Duration,
	build func(ReadTx) ([]Mutation, error)) (Receipt, error) {
	if s == nil || build == nil || id == "" || len(id) > maxTransactionIDSize || strings.TrimSpace(id) != id {
		return Receipt{}, ErrInvalidMutation
	}
	if len(requestDigest) != sha256.Size*2 {
		return Receipt{}, ErrInvalidMutation
	}
	if _, err := hex.DecodeString(requestDigest); err != nil {
		return Receipt{}, ErrInvalidMutation
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return Receipt{}, ErrClosed
	}
	if s.poisoned {
		s.mu.Unlock()
		return Receipt{}, ErrOutcomeUnknown
	}
	if prior, ok := s.receipts[id]; ok && !receiptExpired(prior, time.Now().UTC()) {
		s.mu.Unlock()
		if prior.requestDigest != requestDigest {
			return Receipt{}, ErrIdempotencyConflict
		}
		receipt := prior.receipt
		receipt.Duplicate = true
		return receipt, nil
	} else if ok {
		delete(s.receipts, id)
	}
	tracker := &readTracker{startSequence: s.sequence, reads: make(map[string]readObservation)}
	if s.activeTrackers == nil {
		s.activeTrackers = make(map[*readTracker]struct{})
	}
	if len(s.activeTrackers) >= maxActiveTransactions {
		s.mu.Unlock()
		return Receipt{}, ErrLimit
	}
	s.activeTrackers[tracker] = struct{}{}
	s.mu.Unlock()
	defer s.unregisterTracker(tracker)
	mutations, buildErr := build(ReadTx{store: s, tracker: tracker})
	if err := tracker.failure(); err != nil {
		return Receipt{}, err
	}
	if buildErr != nil {
		s.mu.RLock()
		defer s.mu.RUnlock()
		if s.closed {
			return Receipt{}, ErrClosed
		}
		if s.poisoned {
			return Receipt{}, ErrOutcomeUnknown
		}
		if prior, ok := s.receipts[id]; ok && !receiptExpired(prior, time.Now().UTC()) {
			if prior.requestDigest != requestDigest {
				return Receipt{}, ErrIdempotencyConflict
			}
			receipt := prior.receipt
			receipt.Duplicate = true
			return receipt, nil
		}
		if err := tracker.validate(s.values, s.keyVersions, s.tombstones, s.sequence); err != nil {
			return Receipt{}, err
		}
		return Receipt{}, buildErr
	}
	if err := validateMutationRequest(id, mutations); err != nil {
		return Receipt{}, err
	}
	owned := cloneMutations(mutations)
	digest, err := digestMutations(owned)
	if err != nil {
		return Receipt{}, ErrInvalidMutation
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return Receipt{}, ErrClosed
	}
	if s.poisoned {
		return Receipt{}, ErrOutcomeUnknown
	}
	if err := tracker.failure(); err != nil {
		return Receipt{}, err
	}
	if prior, ok := s.receipts[id]; ok && !receiptExpired(prior, time.Now().UTC()) {
		if prior.requestDigest != requestDigest {
			return Receipt{}, ErrIdempotencyConflict
		}
		receipt := prior.receipt
		receipt.Duplicate = true
		return receipt, nil
	}
	if err := tracker.validate(s.values, s.keyVersions, s.tombstones, s.sequence); err != nil {
		return Receipt{}, err
	}
	return s.commitLocked(id, owned, digest, requestDigest, receiptTTL)
}

// View runs read-only work against one consistent in-memory store version.
// The callback must not block on external work or call back into Store.
func (s *Store) View(read func(ReadTx) error) error {
	if s == nil || read == nil {
		return ErrClosed
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return ErrClosed
	}
	return read(ReadTx{values: s.values})
}

func (s *Store) commitLocked(id string, owned []Mutation, digest, requestDigest string, receiptTTL time.Duration) (receipt Receipt, resultErr error) {
	started := time.Now()
	defer func() { s.recordTransactionCommit(started, resultErr) }()
	if s.closed {
		return Receipt{}, ErrClosed
	}
	if s.poisoned {
		return Receipt{}, ErrOutcomeUnknown
	}
	if prior, ok := s.receipts[id]; ok && !receiptExpired(prior, time.Now().UTC()) {
		if prior.requestDigest != requestDigest {
			return Receipt{}, ErrIdempotencyConflict
		}
		receipt := prior.receipt
		receipt.Duplicate = true
		return receipt, nil
	} else if ok {
		delete(s.receipts, id)
	}
	if len(s.receipts) >= maxReceipts {
		pruneExpiredReceipts(s.receipts, time.Now().UTC())
	}
	if len(s.receipts) >= maxReceipts || wouldExceedLiveKeyLimit(s.values, owned) {
		return Receipt{}, ErrLimit
	}
	if s.sequence == ^uint64(0) {
		return Receipt{}, ErrLimit
	}
	seq := s.sequence + 1
	if s.additionalTombstones(owned, seq) > maxActiveTombstones-len(s.tombstones) {
		return Receipt{}, ErrLimit
	}
	pendingHistory := s.prepareHistoryLocked(owned, seq)
	var expiresAt time.Time
	if receiptTTL > 0 {
		if !supportsReceiptTTL(s.format) {
			return Receipt{}, ErrReceiptRetentionRequiresCheckpoint
		}
		expiresAt = time.Now().UTC().Add(receiptTTL)
	}
	tx := diskTransaction{ID: id, Digest: digest, RequestDigest: requestDigest,
		ReceiptExpiresAt: expiresAt, Mutations: owned}
	plaintext, err := json.Marshal(tx)
	if err != nil || len(plaintext)+sequenceSize+nonceSize+s.aead.Overhead() > maxRecordBytes {
		return Receipt{}, ErrLimit
	}
	stat, err := s.file.Stat()
	if err != nil {
		return Receipt{}, fmt.Errorf("stat NekoDB store before commit: %w", err)
	}
	frameSize := framePrefixSize + sequenceSize + nonceSize + len(plaintext) + s.aead.Overhead()
	if stat.Size()+int64(frameSize) > maxStoreBytes {
		return Receipt{}, ErrLimit
	}
	nonce := make([]byte, nonceSize)
	if _, err := rand.Read(nonce); err != nil {
		return Receipt{}, fmt.Errorf("generate record nonce: %w", err)
	}
	ciphertext := s.aead.Seal(nil, nonce, plaintext, s.associatedData(seq))
	frameLen := sequenceSize + nonceSize + len(ciphertext)
	frame := make([]byte, framePrefixSize+frameLen)
	binary.BigEndian.PutUint32(frame[:framePrefixSize], uint32(frameLen))
	binary.BigEndian.PutUint64(frame[framePrefixSize:framePrefixSize+sequenceSize], seq)
	copy(frame[framePrefixSize+sequenceSize:framePrefixSize+sequenceSize+nonceSize], nonce)
	copy(frame[framePrefixSize+sequenceSize+nonceSize:], ciphertext)
	if _, err := s.file.Seek(0, io.SeekEnd); err != nil {
		return Receipt{}, fmt.Errorf("seek NekoDB WAL before commit: %w", err)
	}
	var appendErr error
	if s.appendFrameForTest != nil {
		appendErr = s.appendFrameForTest(frame)
	} else {
		appendErr = writeAll(s.file, frame)
	}
	if appendErr != nil {
		s.poisoned = true
		return Receipt{}, ErrOutcomeUnknown
	}
	var syncErr error
	if s.syncFileForTest != nil {
		syncErr = s.syncFileForTest()
	} else {
		syncErr = s.file.Sync()
	}
	if syncErr != nil {
		s.poisoned = true
		return Receipt{}, ErrOutcomeUnknown
	}
	s.appendHistoryLocked(pendingHistory)
	s.apply(owned, seq)
	receipt = Receipt{ID: id, Sequence: seq, Digest: digest}
	s.receipts[id] = priorReceipt{requestDigest: requestDigest, receipt: receipt, expiresAt: expiresAt}
	s.sequence = seq
	return receipt, nil
}

func (s *Store) recordTransactionCommit(started time.Time, err error) {
	if s == nil {
		return
	}
	s.transactionMetricsMu.Lock()
	defer s.transactionMetricsMu.Unlock()
	s.transactionCommitAttempts++
	if err != nil {
		s.transactionCommitFailures++
	} else {
		s.lastTransactionCommitAt = time.Now().UTC()
	}
	s.transactionCommitDurationNanosTotal += uint64(max(int64(0), time.Since(started).Nanoseconds()))
}

// Get returns a copy of the stored value so callers cannot mutate the index.
func (s *Store) Get(key string) ([]byte, bool, error) {
	if s == nil {
		return nil, false, ErrClosed
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, false, ErrClosed
	}
	value, ok := s.values[key]
	return append([]byte(nil), value...), ok, nil
}

// Receipt returns a previously committed receipt without exposing payloads.
func (s *Store) Receipt(id string) (Receipt, bool, error) {
	if s == nil {
		return Receipt{}, false, ErrClosed
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return Receipt{}, false, ErrClosed
	}
	prior, ok := s.receipts[id]
	if ok && receiptExpired(prior, time.Now().UTC()) {
		return Receipt{}, false, nil
	}
	return prior.receipt, ok, nil
}

// Scan returns up to limit keys under prefix in lexical order. Pass the last
// returned key as after to continue. Paging is bounded but not a multi-page
// snapshot: concurrent commits may change later pages.
func (s *Store) Scan(prefix, after string, limit int) ([]Entry, string, bool, error) {
	if s == nil {
		return nil, "", false, ErrClosed
	}
	if limit < 1 || limit > maxScanPage || len(prefix) > maxKeyBytes || len(after) > maxKeyBytes {
		return nil, "", false, ErrLimit
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, "", false, ErrClosed
	}
	keys := make([]string, 0)
	for key := range s.values {
		if strings.HasPrefix(key, prefix) && key > after {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	more := len(keys) > limit
	if more {
		keys = keys[:limit]
	}
	entries := make([]Entry, len(keys))
	for i, key := range keys {
		entries[i] = Entry{Key: key, Value: append([]byte(nil), s.values[key]...)}
	}
	next := ""
	if len(entries) > 0 {
		next = entries[len(entries)-1].Key
	}
	return entries, next, more, nil
}

// Stats returns operational counters without values, keys, or secret material.
func (s *Store) Stats() (Stats, error) {
	if s == nil {
		return Stats{}, ErrClosed
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return Stats{}, ErrClosed
	}
	info, err := s.file.Stat()
	if err != nil {
		return Stats{}, fmt.Errorf("stat NekoDB store: %w", err)
	}
	if s.baseBytes < int64(len(s.header)) || s.baseBytes > info.Size() {
		return Stats{}, ErrCorrupt
	}
	storageBytes := info.Size()
	activeReceipts := 0
	for _, prior := range s.receipts {
		if !receiptExpired(prior, time.Now().UTC()) {
			activeReceipts++
		}
	}
	s.compactionMetricsMu.Lock()
	compactionAttempts := s.compactionAttempts
	compactionFailures := s.compactionFailures
	compactionDurationNanosTotal := s.compactionDurationNanosTotal
	lastCompactionAt := s.lastCompactionAt
	s.compactionMetricsMu.Unlock()
	s.transactionMetricsMu.Lock()
	transactionCommitAttempts := s.transactionCommitAttempts
	transactionCommitFailures := s.transactionCommitFailures
	transactionCommitDurationNanosTotal := s.transactionCommitDurationNanosTotal
	lastTransactionCommitAt := s.lastTransactionCommitAt
	s.transactionMetricsMu.Unlock()
	return Stats{
		Sequence: s.sequence, LiveKeys: len(s.values), Receipts: activeReceipts, BaseBytes: s.baseBytes,
		WALBytes: storageBytes - s.baseBytes, StorageBytes: storageBytes,
		MaxLiveKeys: maxLiveKeys, MaxReceipts: maxReceipts, MaxWALBytes: maxStoreBytes - s.baseBytes,
		MaxStorageBytes: maxStoreBytes, CompactionAttempts: compactionAttempts,
		TransactionCommitAttempts:           transactionCommitAttempts,
		TransactionCommitFailures:           transactionCommitFailures,
		TransactionCommitDurationNanosTotal: transactionCommitDurationNanosTotal,
		LastTransactionCommitAt:             lastTransactionCommitAt,
		CompactionFailures:                  compactionFailures,
		CompactionDurationNanosTotal:        compactionDurationNanosTotal,
		LastCompactionAt:                    lastCompactionAt, Ready: !s.poisoned,
	}, nil
}

// KeyID returns the authenticated key identifier stored in the database
// header, or an empty string for legacy formats that did not record one.
func (s *Store) KeyID() string {
	if s == nil {
		return ""
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.keyID
}

func receiptExpired(prior priorReceipt, now time.Time) bool {
	return !prior.expiresAt.IsZero() && !now.Before(prior.expiresAt)
}

func supportsReceiptTTL(format uint16) bool {
	return format == checkpointVersion || format == keyIDCheckpointVersion
}

func pruneExpiredReceipts(receipts map[string]priorReceipt, now time.Time) {
	for id, prior := range receipts {
		if receiptExpired(prior, now) {
			delete(receipts, id)
		}
	}
}

// Close syncs writable stores and closes the WAL and lock handles. Read-only
// stores are closed without syncing. Key material is held only in the AEAD
// object; Go does not promise secure zeroization of its internal state.
func (s *Store) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		if s.file != nil {
			_ = s.file.Close()
			s.file = nil
		}
		if s.lockFile != nil {
			_ = s.lockFile.Close()
			s.lockFile = nil
		}
		return nil
	}
	s.closed = true
	var closeErr error
	if s.file != nil {
		if !s.readOnly {
			if err := s.file.Sync(); err != nil {
				closeErr = fmt.Errorf("sync NekoDB store on close: %w", err)
			}
		}
		if err := s.file.Close(); err != nil && closeErr == nil {
			closeErr = err
		}
		s.file = nil
	}
	if s.lockFile != nil {
		if err := s.lockFile.Close(); err != nil && closeErr == nil {
			closeErr = err
		}
		s.lockFile = nil
	}
	return closeErr
}

func (s *Store) apply(mutations []Mutation, sequence uint64) {
	lastMutation := make(map[string]Mutation, len(mutations))
	for _, mutation := range mutations {
		lastMutation[mutation.Key] = mutation
	}
	olderTracker := s.hasOlderActiveTracker(sequence)
	for _, mutation := range lastMutation {
		if mutation.Delete {
			delete(s.values, mutation.Key)
			delete(s.keyVersions, mutation.Key)
			if _, alreadyTracked := s.tombstones[mutation.Key]; !alreadyTracked && olderTracker {
				s.tombstones[mutation.Key] = sequence
			} else if !olderTracker {
				delete(s.tombstones, mutation.Key)
			}
		} else {
			s.values[mutation.Key] = append([]byte(nil), mutation.Value...)
			s.keyVersions[mutation.Key] = sequence
			delete(s.tombstones, mutation.Key)
		}
	}
}

func (s *Store) hasOlderActiveTracker(sequence uint64) bool {
	for tracker := range s.activeTrackers {
		if tracker.failure() == nil && tracker.startSequence < sequence {
			return true
		}
	}
	return false
}

func (s *Store) additionalTombstones(mutations []Mutation, sequence uint64) int {
	if !s.hasOlderActiveTracker(sequence) {
		return 0
	}
	finalDeletes := make(map[string]bool, len(mutations))
	for _, mutation := range mutations {
		finalDeletes[mutation.Key] = mutation.Delete
	}
	count := 0
	for key, deletes := range finalDeletes {
		if !deletes {
			continue
		}
		if _, exists := s.tombstones[key]; !exists {
			count++
		}
	}
	return count
}

func validateMutationRequest(id string, mutations []Mutation) error {
	if id == "" || len(id) > maxTransactionIDSize || strings.TrimSpace(id) != id ||
		len(mutations) == 0 || len(mutations) > maxMutations {
		return ErrInvalidMutation
	}
	return validateMutations(mutations)
}

func validateTransaction(tx diskTransaction) error {
	if tx.ID == "" || len(tx.ID) > maxTransactionIDSize || strings.TrimSpace(tx.ID) != tx.ID ||
		len(tx.Digest) != sha256.Size*2 || len(tx.RequestDigest) != sha256.Size*2 {
		return ErrCorrupt
	}
	if !tx.ReceiptExpiresAt.IsZero() && tx.ReceiptExpiresAt.Unix() <= 0 {
		return ErrCorrupt
	}
	if _, err := hex.DecodeString(tx.Digest); err != nil {
		return ErrCorrupt
	}
	if _, err := hex.DecodeString(tx.RequestDigest); err != nil {
		return ErrCorrupt
	}
	return validateMutations(tx.Mutations)
}

func validateMutations(mutations []Mutation) error {
	if len(mutations) == 0 || len(mutations) > maxMutations {
		return ErrInvalidMutation
	}
	total := 0
	for _, mutation := range mutations {
		if mutation.Key == "" || len(mutation.Key) > maxKeyBytes || strings.TrimSpace(mutation.Key) != mutation.Key {
			return ErrInvalidMutation
		}
		if mutation.Delete && len(mutation.Value) != 0 {
			return ErrInvalidMutation
		}
		if !mutation.Delete && len(mutation.Value) > maxValueBytes {
			return ErrLimit
		}
		if len(mutation.Key)+len(mutation.Value) > maxRecordBytes-total {
			return ErrLimit
		}
		total += len(mutation.Key) + len(mutation.Value)
	}
	return nil
}

func digestMutations(mutations []Mutation) (string, error) {
	encoded, err := json.Marshal(transactionPayload{Mutations: mutations})
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(encoded)
	return hex.EncodeToString(digest[:]), nil
}

func cloneMutations(mutations []Mutation) []Mutation {
	cloned := make([]Mutation, len(mutations))
	for i, mutation := range mutations {
		cloned[i] = mutation
		cloned[i].Value = append([]byte(nil), mutation.Value...)
	}
	return cloned
}

func wouldExceedLiveKeyLimit(values map[string][]byte, mutations []Mutation) bool {
	state := make(map[string]bool, len(mutations))
	delta := 0
	for _, mutation := range mutations {
		present, staged := state[mutation.Key]
		if !staged {
			_, present = values[mutation.Key]
		}
		next := !mutation.Delete
		if present != next {
			if next {
				delta++
			} else {
				delta--
			}
		}
		state[mutation.Key] = next
	}
	return len(values)+delta > maxLiveKeys
}

func writeAll(w io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := w.Write(data)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}
