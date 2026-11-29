package datatype

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sort"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

var (
	// ErrSetCorrupt indicates that a persisted set is malformed or not canonical.
	ErrSetCorrupt = errors.New("NekoDB set value is corrupt")
	// ErrSetLimit indicates that a set exceeds its configured size bound.
	ErrSetLimit = errors.New("NekoDB set size limit exceeded")
	// ErrInvalidSetMember indicates that a set member is invalid or too long.
	ErrInvalidSetMember = errors.New("NekoDB set member is invalid")
)

const (
	setKeyPrefix    = "_datatype/set/"
	setResultPrefix = "_datatype/set-result/"
	maxSetMembers   = 256
	maxSetMember    = 192
	maxSetBytes     = 1 << 20
)

// Sets provides bounded persistent string sets over an open Store. Set names
// should include application and guild scope. Membership changes and their
// stable boolean results use one atomic WAL transaction.
type Sets struct {
	store *storage.Store
}

// NewSets creates a set view over an already-open Store.
func NewSets(store *storage.Store) (*Sets, error) {
	if store == nil {
		return nil, storage.ErrClosed
	}
	return &Sets{store: store}, nil
}

// Add inserts member and returns whether it was newly added. Replaying the same
// transaction ID preserves the original boolean result.
func (s *Sets) Add(transactionID, name, member string) (bool, storage.Receipt, error) {
	return s.change(transactionID, name, member, true)
}

// Remove removes member and returns whether it existed at the committed
// transaction point. Replaying the same transaction ID preserves that result.
func (s *Sets) Remove(transactionID, name, member string) (bool, storage.Receipt, error) {
	return s.change(transactionID, name, member, false)
}

// Members returns a sorted copy of the set's current members.
func (s *Sets) Members(name string) ([]string, error) {
	if s == nil || s.store == nil {
		return nil, storage.ErrClosed
	}
	if !validName(name) {
		return nil, ErrInvalidName
	}
	encoded, exists, err := s.store.Get(setKey(name))
	if err != nil || !exists {
		return []string{}, err
	}
	return decodeSet(encoded)
}

func (s *Sets) change(transactionID, name, member string, add bool) (bool, storage.Receipt, error) {
	if s == nil || s.store == nil {
		return false, storage.Receipt{}, storage.ErrClosed
	}
	if !validName(name) {
		return false, storage.Receipt{}, ErrInvalidName
	}
	if !validName(member) || len(member) > maxSetMember {
		return false, storage.Receipt{}, ErrInvalidSetMember
	}
	key := setKey(name)
	resultKey := setResultKey(transactionID)
	operation := "remove"
	if add {
		operation = "add"
	}
	receipt, err := s.store.Transact(transactionID, setDigest(operation, name, member), func(tx storage.ReadTx) ([]storage.Mutation, error) {
		encoded, exists := tx.Get(key)
		members := make([]string, 0)
		if exists {
			var decodeErr error
			members, decodeErr = decodeSet(encoded)
			if decodeErr != nil {
				return nil, decodeErr
			}
		}
		position := sort.SearchStrings(members, member)
		present := position < len(members) && members[position] == member
		changed := false
		if add && !present {
			if len(members) >= maxSetMembers {
				return nil, ErrSetLimit
			}
			members = append(members, "")
			copy(members[position+1:], members[position:])
			members[position] = member
			changed = true
		} else if !add && present {
			members = append(members[:position], members[position+1:]...)
			changed = true
		}
		mutations := make([]storage.Mutation, 0, 2)
		if changed {
			if len(members) == 0 {
				mutations = append(mutations, storage.Mutation{Key: key, Delete: true})
			} else {
				encodedMembers, encodeErr := json.Marshal(members)
				if encodeErr != nil || len(encodedMembers) > maxSetBytes {
					return nil, ErrSetLimit
				}
				mutations = append(mutations, storage.Mutation{Key: key, Value: encodedMembers})
			}
		}
		result := byte(0)
		if changed {
			result = 1
		}
		mutations = append(mutations, storage.Mutation{Key: resultKey, Value: []byte{result}})
		return mutations, nil
	})
	if err != nil {
		return false, storage.Receipt{}, err
	}
	result, exists, err := s.store.Get(resultKey)
	if err != nil {
		return false, storage.Receipt{}, err
	}
	if !exists || len(result) != 1 || result[0] > 1 {
		return false, storage.Receipt{}, ErrSetCorrupt
	}
	return result[0] == 1, receipt, nil
}

func decodeSet(encoded []byte) ([]string, error) {
	if len(encoded) == 0 || len(encoded) > maxSetBytes {
		return nil, ErrSetCorrupt
	}
	var members []string
	if err := json.Unmarshal(encoded, &members); err != nil || len(members) == 0 || len(members) > maxSetMembers {
		return nil, ErrSetCorrupt
	}
	for i, member := range members {
		if !validName(member) || len(member) > maxSetMember || i > 0 && members[i-1] >= member {
			return nil, ErrSetCorrupt
		}
	}
	return members, nil
}

func setKey(name string) string {
	digest := sha256.Sum256([]byte(name))
	return setKeyPrefix + hex.EncodeToString(digest[:])
}

func setResultKey(transactionID string) string {
	digest := sha256.Sum256([]byte(transactionID))
	return setResultPrefix + hex.EncodeToString(digest[:])
}

func setDigest(operation, name, member string) string {
	hash := sha256.New()
	_, _ = hash.Write([]byte("nekodb/set/v1/" + operation + "\x00"))
	for _, value := range []string{name, member} {
		var size [4]byte
		binary.BigEndian.PutUint32(size[:], uint32(len(value)))
		_, _ = hash.Write(size[:])
		_, _ = hash.Write([]byte(value))
	}
	return hex.EncodeToString(hash.Sum(nil))
}
