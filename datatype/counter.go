// Package datatype implements bounded persistent data types on NekoDB's
// transactional storage layer.
package datatype

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"math"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

var (
	// ErrInvalidName indicates that a persistent data type name is invalid.
	ErrInvalidName = errors.New("NekoDB data type name is invalid")
	// ErrCounterCorrupt indicates that a persisted counter has an invalid encoding.
	ErrCounterCorrupt = errors.New("NekoDB counter value is corrupt")
	// ErrCounterOverflow indicates that an increment exceeds the signed 64-bit range.
	ErrCounterOverflow = errors.New("NekoDB counter would overflow")
	// ErrCounterConflict indicates that a compare-and-swap observed a different value.
	ErrCounterConflict = errors.New("NekoDB counter changed before compare-and-swap")
)

const (
	counterKeyPrefix = "_datatype/counter/"
	resultKeyPrefix  = "_datatype/counter-result/"
	maxCounterName   = 192
)

// Counters provides persistent signed 64-bit counters. Names are hashed into
// reserved storage keys; callers should include their application and guild
// namespace in each name. Updates and their idempotent result are committed in
// one WAL transaction.
type Counters struct {
	store *storage.Store
}

// NewCounters creates a counter view over an already-open Store.
func NewCounters(store *storage.Store) (*Counters, error) {
	if store == nil {
		return nil, storage.ErrClosed
	}
	return &Counters{store: store}, nil
}

// Add atomically adds delta to name. Reusing transactionID with the same name
// and delta returns the original result; changing either input returns the
// storage idempotency conflict. A failed overflow does not consume the ID.
func (c *Counters) Add(transactionID, name string, delta int64) (int64, storage.Receipt, error) {
	if c == nil || c.store == nil {
		return 0, storage.Receipt{}, storage.ErrClosed
	}
	if !validName(name) {
		return 0, storage.Receipt{}, ErrInvalidName
	}
	key := counterKey(name)
	resultKey := resultKey(transactionID)
	requestDigest := addDigest(name, delta)
	receipt, err := c.store.Transact(transactionID, requestDigest, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		encoded, exists := tx.Get(key)
		var current int64
		if exists {
			if len(encoded) != 8 {
				return nil, ErrCounterCorrupt
			}
			current = int64(binary.BigEndian.Uint64(encoded))
		}
		if (delta > 0 && current > math.MaxInt64-delta) || (delta < 0 && current < math.MinInt64-delta) {
			return nil, ErrCounterOverflow
		}
		next := current + delta
		value := encode(next)
		return []storage.Mutation{{Key: key, Value: value}, {Key: resultKey, Value: value}}, nil
	})
	if err != nil {
		return 0, storage.Receipt{}, err
	}
	encoded, exists, err := c.store.Get(resultKey)
	if err != nil {
		return 0, storage.Receipt{}, err
	}
	if !exists || len(encoded) != 8 {
		return 0, storage.Receipt{}, ErrCounterCorrupt
	}
	return int64(binary.BigEndian.Uint64(encoded)), receipt, nil
}

// Get reads a counter. A counter that has not been written is absent and has
// value zero; corrupt persisted encodings fail closed.
func (c *Counters) Get(name string) (value int64, exists bool, err error) {
	if c == nil || c.store == nil {
		return 0, false, storage.ErrClosed
	}
	if !validName(name) {
		return 0, false, ErrInvalidName
	}
	encoded, exists, err := c.store.Get(counterKey(name))
	if err != nil || !exists {
		return 0, exists, err
	}
	if len(encoded) != 8 {
		return 0, false, ErrCounterCorrupt
	}
	return int64(binary.BigEndian.Uint64(encoded)), true, nil
}

// CompareAndSwap stores next only when the current existence and value match
// the expected state. A mismatch does not consume transactionID. Successful
// writes and their replay result are committed in the same WAL transaction.
func (c *Counters) CompareAndSwap(transactionID, name string, expected int64, expectedExists bool,
	next int64) (int64, storage.Receipt, error) {
	if c == nil || c.store == nil {
		return 0, storage.Receipt{}, storage.ErrClosed
	}
	if !validName(name) || !expectedExists && expected != 0 {
		return 0, storage.Receipt{}, ErrInvalidName
	}
	key := counterKey(name)
	resultKey := resultKey(transactionID)
	digest := compareAndSwapDigest(name, expected, expectedExists, next)
	receipt, err := c.store.Transact(transactionID, digest, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		encoded, exists := tx.Get(key)
		var current int64
		if exists {
			if len(encoded) != 8 {
				return nil, ErrCounterCorrupt
			}
			current = int64(binary.BigEndian.Uint64(encoded))
		}
		if exists != expectedExists || current != expected {
			return nil, ErrCounterConflict
		}
		value := encode(next)
		return []storage.Mutation{{Key: key, Value: value}, {Key: resultKey, Value: value}}, nil
	})
	if err != nil {
		return 0, storage.Receipt{}, err
	}
	encoded, exists, err := c.store.Get(resultKey)
	if err != nil {
		return 0, storage.Receipt{}, err
	}
	if !exists || len(encoded) != 8 {
		return 0, storage.Receipt{}, ErrCounterCorrupt
	}
	return int64(binary.BigEndian.Uint64(encoded)), receipt, nil
}

func validName(name string) bool {
	if name == "" || len(name) > maxCounterName || strings.TrimSpace(name) != name || !utf8.ValidString(name) {
		return false
	}
	for _, r := range name {
		if unicode.IsControl(r) {
			return false
		}
	}
	return true
}

func counterKey(name string) string {
	digest := sha256.Sum256([]byte(name))
	return counterKeyPrefix + hex.EncodeToString(digest[:])
}

func resultKey(transactionID string) string {
	digest := sha256.Sum256([]byte(transactionID))
	return resultKeyPrefix + hex.EncodeToString(digest[:])
}

func addDigest(name string, delta int64) string {
	nameDigest := sha256.Sum256([]byte(name))
	var input [len("nekodb/counter-add/v1") + 1 + sha256.Size + 8]byte
	copy(input[:], "nekodb/counter-add/v1")
	copy(input[len("nekodb/counter-add/v1")+1:], nameDigest[:])
	binary.BigEndian.PutUint64(input[len(input)-8:], uint64(delta))
	digest := sha256.Sum256(input[:])
	return hex.EncodeToString(digest[:])
}

func compareAndSwapDigest(name string, expected int64, expectedExists bool, next int64) string {
	nameDigest := sha256.Sum256([]byte(name))
	var input [len("nekodb/counter-cas/v1") + 1 + sha256.Size + 1 + 8 + 8]byte
	copy(input[:], "nekodb/counter-cas/v1")
	copy(input[len("nekodb/counter-cas/v1")+1:], nameDigest[:])
	offset := len("nekodb/counter-cas/v1") + 1 + sha256.Size
	if expectedExists {
		input[offset] = 1
	}
	binary.BigEndian.PutUint64(input[offset+1:], uint64(expected))
	binary.BigEndian.PutUint64(input[offset+9:], uint64(next))
	digest := sha256.Sum256(input[:])
	return hex.EncodeToString(digest[:])
}

func encode(value int64) []byte {
	encoded := make([]byte, 8)
	binary.BigEndian.PutUint64(encoded, uint64(value))
	return encoded
}
