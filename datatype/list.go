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
	// ErrListCorrupt indicates that a persisted list or pop result is malformed.
	ErrListCorrupt = errors.New("NekoDB list value is corrupt")
	// ErrListLimit indicates that a list exceeds its configured item or byte bound.
	ErrListLimit = errors.New("NekoDB list size limit exceeded")
	// ErrListItemLimit indicates that a list item exceeds its configured byte bound.
	ErrListItemLimit = errors.New("NekoDB list item exceeds its byte limit")
)

const (
	listKeyPrefix      = "_datatype/list/"
	listResultPrefix   = "_datatype/list-result/"
	maxListItems       = 256
	maxListItemBytes   = 64 << 10
	maxListBytes       = 1 << 20
	maxListResultBytes = maxListItemBytes*4/3 + 256
)

// Lists provides bounded persistent byte lists over an open Store. List names
// should include application and guild scope. Pushes, pops, and their durable
// receipts are committed atomically.
type Lists struct {
	store *storage.Store
}

type listPopResult struct {
	Present bool   `json:"present"`
	Value   []byte `json:"value,omitempty"`
}

// NewLists creates a list view over an already-open Store.
func NewLists(store *storage.Store) (*Lists, error) {
	if store == nil {
		return nil, storage.ErrClosed
	}
	return &Lists{store: store}, nil
}

// PushBack appends a copied item and returns its durable transaction receipt.
func (l *Lists) PushBack(transactionID, name string, value []byte) (storage.Receipt, error) {
	return l.push(transactionID, name, value, false)
}

// PushFront prepends a copied item and returns its durable transaction receipt.
func (l *Lists) PushFront(transactionID, name string, value []byte) (storage.Receipt, error) {
	return l.push(transactionID, name, value, true)
}

// PopFront removes and returns the first item. Replaying the transaction ID
// returns the same item and presence flag even after the list has changed.
func (l *Lists) PopFront(transactionID, name string) ([]byte, bool, storage.Receipt, error) {
	return l.pop(transactionID, name, true)
}

// PopBack removes and returns the last item. Replaying the transaction ID
// returns the same item and presence flag even after the list has changed.
func (l *Lists) PopBack(transactionID, name string) ([]byte, bool, storage.Receipt, error) {
	return l.pop(transactionID, name, false)
}

// Items returns a deep copy of the current list in front-to-back order.
func (l *Lists) Items(name string) ([][]byte, error) {
	if l == nil || l.store == nil {
		return nil, storage.ErrClosed
	}
	if !validName(name) {
		return nil, ErrInvalidName
	}
	encoded, exists, err := l.store.Get(listKey(name))
	if err != nil || !exists {
		return [][]byte{}, err
	}
	return decodeList(encoded)
}

func (l *Lists) push(transactionID, name string, value []byte, front bool) (storage.Receipt, error) {
	if l == nil || l.store == nil {
		return storage.Receipt{}, storage.ErrClosed
	}
	if !validName(name) {
		return storage.Receipt{}, ErrInvalidName
	}
	if len(value) > maxListItemBytes {
		return storage.Receipt{}, ErrListItemLimit
	}
	key := listKey(name)
	operation := "push-back"
	if front {
		operation = "push-front"
	}
	requestDigest := listDigest(operation, name, value)
	ownedValue := append([]byte(nil), value...)
	return l.store.Transact(transactionID, requestDigest, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		encoded, exists := tx.Get(key)
		items := make([][]byte, 0)
		if exists {
			var err error
			items, err = decodeList(encoded)
			if err != nil {
				return nil, err
			}
		}
		if len(items) >= maxListItems {
			return nil, ErrListLimit
		}
		if front {
			items = append(items, nil)
			copy(items[1:], items[:len(items)-1])
			items[0] = ownedValue
		} else {
			items = append(items, ownedValue)
		}
		updated, err := encodeList(items)
		if err != nil {
			return nil, err
		}
		return []storage.Mutation{{Key: key, Value: updated}}, nil
	})
}

func (l *Lists) pop(transactionID, name string, front bool) ([]byte, bool, storage.Receipt, error) {
	if l == nil || l.store == nil {
		return nil, false, storage.Receipt{}, storage.ErrClosed
	}
	if !validName(name) {
		return nil, false, storage.Receipt{}, ErrInvalidName
	}
	key := listKey(name)
	resultKey := listResultKey(transactionID)
	operation := "pop-back"
	if front {
		operation = "pop-front"
	}
	var result listPopResult
	receipt, err := l.store.Transact(transactionID, listDigest(operation, name, nil), func(tx storage.ReadTx) ([]storage.Mutation, error) {
		result = listPopResult{}
		encoded, exists := tx.Get(key)
		items := make([][]byte, 0)
		if exists {
			var decodeErr error
			items, decodeErr = decodeList(encoded)
			if decodeErr != nil {
				return nil, decodeErr
			}
		}
		mutations := make([]storage.Mutation, 0, 2)
		if len(items) > 0 {
			result.Present = true
			if front {
				result.Value = append([]byte(nil), items[0]...)
				items = items[1:]
			} else {
				last := len(items) - 1
				result.Value = append([]byte(nil), items[last]...)
				items = items[:last]
			}
			if len(items) == 0 {
				mutations = append(mutations, storage.Mutation{Key: key, Delete: true})
			} else {
				updated, encodeErr := encodeList(items)
				if encodeErr != nil {
					return nil, encodeErr
				}
				mutations = append(mutations, storage.Mutation{Key: key, Value: updated})
			}
		}
		encodedResult, encodeErr := json.Marshal(result)
		if encodeErr != nil {
			return nil, ErrListCorrupt
		}
		mutations = append(mutations, storage.Mutation{Key: resultKey, Value: encodedResult})
		return mutations, nil
	})
	if err != nil {
		return nil, false, storage.Receipt{}, err
	}
	encodedResult, exists, err := l.store.Get(resultKey)
	if err != nil {
		return nil, false, storage.Receipt{}, err
	}
	if !exists || len(encodedResult) > maxListResultBytes {
		return nil, false, storage.Receipt{}, ErrListCorrupt
	}
	decoder := json.NewDecoder(bytes.NewReader(encodedResult))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&result) != nil || decoder.Decode(new(any)) != io.EOF || !result.Present && len(result.Value) != 0 || len(result.Value) > maxListItemBytes {
		return nil, false, storage.Receipt{}, ErrListCorrupt
	}
	return append([]byte(nil), result.Value...), result.Present, receipt, nil
}

func decodeList(encoded []byte) ([][]byte, error) {
	if len(encoded) == 0 || len(encoded) > maxListBytes {
		return nil, ErrListCorrupt
	}
	var items [][]byte
	if err := json.Unmarshal(encoded, &items); err != nil || len(items) == 0 || len(items) > maxListItems {
		return nil, ErrListCorrupt
	}
	for _, item := range items {
		if len(item) > maxListItemBytes {
			return nil, ErrListCorrupt
		}
	}
	return items, nil
}

func encodeList(items [][]byte) ([]byte, error) {
	if len(items) == 0 || len(items) > maxListItems {
		return nil, ErrListLimit
	}
	for _, item := range items {
		if len(item) > maxListItemBytes {
			return nil, ErrListItemLimit
		}
	}
	encoded, err := json.Marshal(items)
	if err != nil {
		return nil, ErrListCorrupt
	}
	if len(encoded) > maxListBytes {
		return nil, ErrListLimit
	}
	return encoded, nil
}

func listKey(name string) string {
	digest := sha256.Sum256([]byte(name))
	return listKeyPrefix + hex.EncodeToString(digest[:])
}

func listResultKey(transactionID string) string {
	digest := sha256.Sum256([]byte(transactionID))
	return listResultPrefix + hex.EncodeToString(digest[:])
}

func listDigest(operation, name string, value []byte) string {
	hash := sha256.New()
	_, _ = hash.Write([]byte("nekodb/list/v1/" + operation + "\x00"))
	for _, part := range [][]byte{[]byte(name), value} {
		var size [4]byte
		binary.BigEndian.PutUint32(size[:], uint32(len(part)))
		_, _ = hash.Write(size[:])
		_, _ = hash.Write(part)
	}
	return hex.EncodeToString(hash.Sum(nil))
}
