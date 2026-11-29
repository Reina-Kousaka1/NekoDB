package datatype

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

var (
	// ErrInvalidHashField indicates that a hash name or field is invalid.
	ErrInvalidHashField = errors.New("NekoDB hash field is invalid")
	// ErrHashCorrupt indicates that a persisted hash record is malformed.
	ErrHashCorrupt = errors.New("NekoDB hash value is corrupt")
	// ErrHashLimit indicates that a hash exceeds its configured field or byte bound.
	ErrHashLimit = errors.New("NekoDB hash size limit exceeded")
)

const (
	hashKeyPrefix    = "_datatype/hash/"
	hashResultPrefix = "_datatype/hash-result/"
	maxHashFields    = 128
	maxHashField     = 192
	maxHashValue     = 64 << 10
	maxHashBytes     = 1 << 20
)

// Hashes provides bounded persistent field maps over an open Store. Hash names
// should include the application and guild namespace. Mutations and their
// idempotency receipts share the Store's atomic WAL transaction.
type Hashes struct {
	store *storage.Store
}

// NewHashes creates a hash view over an already-open Store.
func NewHashes(store *storage.Store) (*Hashes, error) {
	if store == nil {
		return nil, storage.ErrClosed
	}
	return &Hashes{store: store}, nil
}

// Set stores a copied value at field. Reusing transactionID with identical
// inputs returns the original receipt; changed inputs conflict.
func (h *Hashes) Set(transactionID, name, field string, value []byte) (storage.Receipt, error) {
	if h == nil || h.store == nil {
		return storage.Receipt{}, storage.ErrClosed
	}
	if !validName(name) || !validHashField(field) {
		return storage.Receipt{}, ErrInvalidHashField
	}
	if len(value) > maxHashValue {
		return storage.Receipt{}, ErrHashLimit
	}
	key := hashKey(name)
	requestDigest := hashDigest("set", name, field, value)
	ownedValue := append([]byte(nil), value...)
	return h.store.Transact(transactionID, requestDigest, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		fields, err := loadHash(tx, key)
		if err != nil {
			return nil, err
		}
		if _, exists := fields[field]; !exists && len(fields) >= maxHashFields {
			return nil, ErrHashLimit
		}
		fields[field] = ownedValue
		encoded, err := encodeHash(fields)
		if err != nil {
			return nil, err
		}
		return []storage.Mutation{{Key: key, Value: encoded}}, nil
	})
}

// Get returns a copy of one field value.
func (h *Hashes) Get(name, field string) ([]byte, bool, error) {
	if h == nil || h.store == nil {
		return nil, false, storage.ErrClosed
	}
	if !validName(name) || !validHashField(field) {
		return nil, false, ErrInvalidHashField
	}
	encoded, exists, err := h.store.Get(hashKey(name))
	if err != nil || !exists {
		return nil, false, err
	}
	fields, err := decodeHash(encoded)
	if err != nil {
		return nil, false, err
	}
	value, exists := fields[field]
	return append([]byte(nil), value...), exists, nil
}

// Entries returns a deep copy of every field in one bounded hash.
func (h *Hashes) Entries(name string) (map[string][]byte, error) {
	if h == nil || h.store == nil {
		return nil, storage.ErrClosed
	}
	if !validName(name) {
		return nil, ErrInvalidName
	}
	encoded, exists, err := h.store.Get(hashKey(name))
	if err != nil {
		return nil, err
	}
	if !exists {
		return map[string][]byte{}, nil
	}
	fields, err := decodeHash(encoded)
	if err != nil {
		return nil, err
	}
	return cloneFields(fields), nil
}

// Delete removes field and returns whether it existed at the committed
// transaction point. The result is persisted so an idempotent replay retains
// the original boolean even if the hash changes later.
func (h *Hashes) Delete(transactionID, name, field string) (bool, storage.Receipt, error) {
	if h == nil || h.store == nil {
		return false, storage.Receipt{}, storage.ErrClosed
	}
	if !validName(name) || !validHashField(field) {
		return false, storage.Receipt{}, ErrInvalidHashField
	}
	key := hashKey(name)
	resultKey := hashResultKey(transactionID)
	receipt, err := h.store.Transact(transactionID, hashDigest("delete", name, field, nil), func(tx storage.ReadTx) ([]storage.Mutation, error) {
		fields, err := loadHash(tx, key)
		if err != nil {
			return nil, err
		}
		_, existed := fields[field]
		delete(fields, field)
		mutations := make([]storage.Mutation, 0, 2)
		if len(fields) == 0 {
			mutations = append(mutations, storage.Mutation{Key: key, Delete: true})
		} else {
			encoded, encodeErr := encodeHash(fields)
			if encodeErr != nil {
				return nil, encodeErr
			}
			mutations = append(mutations, storage.Mutation{Key: key, Value: encoded})
		}
		result := byte(0)
		if existed {
			result = 1
		}
		mutations = append(mutations, storage.Mutation{Key: resultKey, Value: []byte{result}})
		return mutations, nil
	})
	if err != nil {
		return false, storage.Receipt{}, err
	}
	result, exists, err := h.store.Get(resultKey)
	if err != nil {
		return false, storage.Receipt{}, err
	}
	if !exists || len(result) != 1 || result[0] > 1 {
		return false, storage.Receipt{}, ErrHashCorrupt
	}
	return result[0] == 1, receipt, nil
}

func validHashField(field string) bool {
	return validName(field) && len(field) <= maxHashField
}

func hashKey(name string) string {
	digest := sha256.Sum256([]byte(name))
	return hashKeyPrefix + hex.EncodeToString(digest[:])
}

func hashResultKey(transactionID string) string {
	digest := sha256.Sum256([]byte(transactionID))
	return hashResultPrefix + hex.EncodeToString(digest[:])
}

func hashDigest(operation, name, field string, value []byte) string {
	hash := sha256.New()
	_, _ = io.WriteString(hash, "nekodb/hash/v1/")
	_, _ = io.WriteString(hash, operation)
	_, _ = hash.Write([]byte{0})
	for _, part := range [][]byte{[]byte(name), []byte(field), value} {
		var size [4]byte
		binary.BigEndian.PutUint32(size[:], uint32(len(part)))
		_, _ = hash.Write(size[:])
		_, _ = hash.Write(part)
	}
	return hex.EncodeToString(hash.Sum(nil))
}

func loadHash(tx storage.ReadTx, key string) (map[string][]byte, error) {
	encoded, exists := tx.Get(key)
	if !exists {
		return make(map[string][]byte), nil
	}
	return decodeHash(encoded)
}

func decodeHash(encoded []byte) (map[string][]byte, error) {
	if len(encoded) == 0 || len(encoded) > maxHashBytes {
		return nil, ErrHashCorrupt
	}
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	start, err := decoder.Token()
	delimiter, ok := start.(json.Delim)
	if err != nil || !ok || delimiter != '{' {
		return nil, ErrHashCorrupt
	}
	fields := make(map[string][]byte)
	for decoder.More() {
		keyToken, tokenErr := decoder.Token()
		field, valid := keyToken.(string)
		if tokenErr != nil || !valid || !validHashField(field) || len(fields) >= maxHashFields {
			return nil, ErrHashCorrupt
		}
		if _, duplicate := fields[field]; duplicate {
			return nil, ErrHashCorrupt
		}
		var value []byte
		if decoder.Decode(&value) != nil || len(value) > maxHashValue {
			return nil, ErrHashCorrupt
		}
		fields[field] = value
	}
	end, err := decoder.Token()
	endDelimiter, ok := end.(json.Delim)
	if err != nil || !ok || endDelimiter != '}' || decoder.Decode(new(any)) != io.EOF || len(fields) == 0 {
		return nil, ErrHashCorrupt
	}
	return fields, nil
}

func encodeHash(fields map[string][]byte) ([]byte, error) {
	if len(fields) == 0 || len(fields) > maxHashFields {
		return nil, ErrHashLimit
	}
	for field, value := range fields {
		if !validHashField(field) {
			return nil, ErrInvalidHashField
		}
		if len(value) > maxHashValue {
			return nil, ErrHashLimit
		}
	}
	encoded, err := json.Marshal(fields)
	if err != nil {
		return nil, ErrHashCorrupt
	}
	if len(encoded) > maxHashBytes {
		return nil, ErrHashLimit
	}
	return encoded, nil
}

func cloneFields(fields map[string][]byte) map[string][]byte {
	cloned := make(map[string][]byte, len(fields))
	for field, value := range fields {
		cloned[field] = append([]byte(nil), value...)
	}
	return cloned
}
