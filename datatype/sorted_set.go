package datatype

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"sort"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

var (
	// ErrSortedSetCorrupt indicates that a persisted sorted set is malformed.
	ErrSortedSetCorrupt = errors.New("NekoDB sorted set value is corrupt")
	// ErrSortedSetLimit indicates that a sorted set or range exceeds its bound.
	ErrSortedSetLimit = errors.New("NekoDB sorted set limit exceeded")
	// ErrInvalidSortedSetMember indicates that a sorted set member is invalid.
	ErrInvalidSortedSetMember = errors.New("NekoDB sorted set member is invalid")
	// ErrInvalidSortedSetRange indicates that score bounds are inconsistent.
	ErrInvalidSortedSetRange = errors.New("NekoDB sorted set score range is invalid")
)

const (
	sortedSetKeyPrefix    = "_datatype/sorted-set/"
	sortedSetResultPrefix = "_datatype/sorted-set-result/"
	maxSortedSetMembers   = 256
	maxSortedSetMember    = 192
	maxSortedSetBytes     = 1 << 20
)

// SortedSetEntry is one string member and its signed 64-bit score.
type SortedSetEntry struct {
	Member string `json:"member"`
	Score  int64  `json:"score"`
}

// SortedSets provides bounded persistent score-ordered sets over an open Store.
// Members sort by score and then by UTF-8 byte order. Names should include
// application and guild scope.
type SortedSets struct {
	store *storage.Store
}

// NewSortedSets creates a sorted-set view over an already-open Store.
func NewSortedSets(store *storage.Store) (*SortedSets, error) {
	if store == nil {
		return nil, storage.ErrClosed
	}
	return &SortedSets{store: store}, nil
}

// Add inserts member with score or updates its existing score. It reports
// whether membership or score changed. The operation result is stable on replay.
func (s *SortedSets) Add(transactionID, name, member string, score int64) (bool, storage.Receipt, error) {
	return s.change(transactionID, name, member, score, true)
}

// Remove deletes member and reports whether it existed at the committed
// transaction point. The operation result is stable on replay.
func (s *SortedSets) Remove(transactionID, name, member string) (bool, storage.Receipt, error) {
	return s.change(transactionID, name, member, 0, false)
}

// Score returns one member's score, or exists=false when the member is absent.
func (s *SortedSets) Score(name, member string) (score int64, exists bool, err error) {
	if s == nil || s.store == nil {
		return 0, false, storage.ErrClosed
	}
	if !validName(name) {
		return 0, false, ErrInvalidName
	}
	if !validSortedSetMember(member) {
		return 0, false, ErrInvalidSortedSetMember
	}
	entries, err := s.read(name)
	if err != nil {
		return 0, false, err
	}
	for i := range entries {
		if entries[i].Member == member {
			return entries[i].Score, true, nil
		}
	}
	return 0, false, nil
}

// Members returns every entry in ascending score and member order.
func (s *SortedSets) Members(name string) ([]SortedSetEntry, error) {
	if s == nil || s.store == nil {
		return nil, storage.ErrClosed
	}
	if !validName(name) {
		return nil, ErrInvalidName
	}
	return s.read(name)
}

// Range returns entries whose scores are inclusively within min and max.
// A nil bound is unbounded. The method returns no partial page: if more than
// limit entries match, it returns ErrSortedSetLimit.
func (s *SortedSets) Range(name string, min, max *int64, limit int) ([]SortedSetEntry, error) {
	if s == nil || s.store == nil {
		return nil, storage.ErrClosed
	}
	if !validName(name) {
		return nil, ErrInvalidName
	}
	if limit < 1 || limit > maxSortedSetMembers {
		return nil, ErrSortedSetLimit
	}
	if min != nil && max != nil && *min > *max {
		return nil, ErrInvalidSortedSetRange
	}
	entries, err := s.read(name)
	if err != nil {
		return nil, err
	}
	result := make([]SortedSetEntry, 0, len(entries))
	for _, entry := range entries {
		if min != nil && entry.Score < *min || max != nil && entry.Score > *max {
			continue
		}
		if len(result) == limit {
			return nil, ErrSortedSetLimit
		}
		result = append(result, entry)
	}
	return result, nil
}

func (s *SortedSets) change(transactionID, name, member string, score int64, add bool) (bool, storage.Receipt, error) {
	if s == nil || s.store == nil {
		return false, storage.Receipt{}, storage.ErrClosed
	}
	if !validName(name) {
		return false, storage.Receipt{}, ErrInvalidName
	}
	if !validSortedSetMember(member) {
		return false, storage.Receipt{}, ErrInvalidSortedSetMember
	}
	key := sortedSetKey(name)
	resultKey := sortedSetResultKey(transactionID)
	operation := "remove"
	if add {
		operation = "add"
	}
	receipt, err := s.store.Transact(transactionID, sortedSetDigest(operation, name, member, score), func(tx storage.ReadTx) ([]storage.Mutation, error) {
		encoded, exists := tx.Get(key)
		entries := make([]SortedSetEntry, 0)
		if exists {
			var decodeErr error
			entries, decodeErr = decodeSortedSet(encoded)
			if decodeErr != nil {
				return nil, decodeErr
			}
		}
		memberPosition := -1
		for i := range entries {
			if entries[i].Member == member {
				memberPosition = i
				break
			}
		}
		changed := false
		if add {
			if memberPosition >= 0 {
				if entries[memberPosition].Score != score {
					entries = append(entries[:memberPosition], entries[memberPosition+1:]...)
					changed = true
				}
			} else {
				if len(entries) >= maxSortedSetMembers {
					return nil, ErrSortedSetLimit
				}
				changed = true
			}
			if changed {
				entry := SortedSetEntry{Member: member, Score: score}
				position := sort.Search(len(entries), func(i int) bool { return !lessSortedSetEntry(entries[i], entry) })
				entries = append(entries, SortedSetEntry{})
				copy(entries[position+1:], entries[position:])
				entries[position] = entry
			}
		} else if memberPosition >= 0 {
			entries = append(entries[:memberPosition], entries[memberPosition+1:]...)
			changed = true
		}
		mutations := make([]storage.Mutation, 0, 2)
		if changed {
			if len(entries) == 0 {
				mutations = append(mutations, storage.Mutation{Key: key, Delete: true})
			} else {
				updated, encodeErr := json.Marshal(entries)
				if encodeErr != nil || len(updated) > maxSortedSetBytes {
					return nil, ErrSortedSetLimit
				}
				mutations = append(mutations, storage.Mutation{Key: key, Value: updated})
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
		return false, storage.Receipt{}, ErrSortedSetCorrupt
	}
	return result[0] == 1, receipt, nil
}

func (s *SortedSets) read(name string) ([]SortedSetEntry, error) {
	encoded, exists, err := s.store.Get(sortedSetKey(name))
	if err != nil || !exists {
		return []SortedSetEntry{}, err
	}
	return decodeSortedSet(encoded)
}

func validSortedSetMember(member string) bool {
	return validName(member) && len(member) <= maxSortedSetMember
}

func decodeSortedSet(encoded []byte) ([]SortedSetEntry, error) {
	if len(encoded) == 0 || len(encoded) > maxSortedSetBytes {
		return nil, ErrSortedSetCorrupt
	}
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	start, err := decoder.Token()
	if err != nil || start != json.Delim('[') {
		return nil, ErrSortedSetCorrupt
	}
	entries := make([]SortedSetEntry, 0, maxSortedSetMembers)
	seen := make(map[string]struct{}, len(entries))
	for decoder.More() {
		if len(entries) >= maxSortedSetMembers {
			return nil, ErrSortedSetCorrupt
		}
		start, err := decoder.Token()
		if err != nil || start != json.Delim('{') {
			return nil, ErrSortedSetCorrupt
		}
		entry := SortedSetEntry{}
		fields := make(map[string]struct{}, 2)
		for decoder.More() {
			token, err := decoder.Token()
			field, ok := token.(string)
			if err != nil || !ok {
				return nil, ErrSortedSetCorrupt
			}
			if _, duplicate := fields[field]; duplicate {
				return nil, ErrSortedSetCorrupt
			}
			fields[field] = struct{}{}
			switch field {
			case "member":
				if decoder.Decode(&entry.Member) != nil {
					return nil, ErrSortedSetCorrupt
				}
			case "score":
				if decoder.Decode(&entry.Score) != nil {
					return nil, ErrSortedSetCorrupt
				}
			default:
				return nil, ErrSortedSetCorrupt
			}
		}
		end, err := decoder.Token()
		if err != nil || end != json.Delim('}') || len(fields) != 2 || !validSortedSetMember(entry.Member) {
			return nil, ErrSortedSetCorrupt
		}
		if _, exists := seen[entry.Member]; exists {
			return nil, ErrSortedSetCorrupt
		}
		if len(entries) > 0 && !lessSortedSetEntry(entries[len(entries)-1], entry) {
			return nil, ErrSortedSetCorrupt
		}
		seen[entry.Member] = struct{}{}
		entries = append(entries, entry)
	}
	end, err := decoder.Token()
	if err != nil || end != json.Delim(']') || len(entries) == 0 || decoder.Decode(new(any)) != io.EOF {
		return nil, ErrSortedSetCorrupt
	}
	return entries, nil
}

func lessSortedSetEntry(a, b SortedSetEntry) bool {
	if a.Score != b.Score {
		return a.Score < b.Score
	}
	return a.Member < b.Member
}

func sortedSetKey(name string) string {
	digest := sha256.Sum256([]byte(name))
	return sortedSetKeyPrefix + hex.EncodeToString(digest[:])
}

func sortedSetResultKey(transactionID string) string {
	digest := sha256.Sum256([]byte(transactionID))
	return sortedSetResultPrefix + hex.EncodeToString(digest[:])
}

func sortedSetDigest(operation, name, member string, score int64) string {
	hash := sha256.New()
	_, _ = hash.Write([]byte("nekodb/sorted-set/v1/" + operation + "\x00"))
	for _, value := range []string{name, member} {
		var size [4]byte
		binary.BigEndian.PutUint32(size[:], uint32(len(value)))
		_, _ = hash.Write(size[:])
		_, _ = hash.Write([]byte(value))
	}
	if operation == "add" {
		var value [8]byte
		binary.BigEndian.PutUint64(value[:], uint64(score))
		_, _ = hash.Write(value[:])
	}
	return hex.EncodeToString(hash.Sum(nil))
}
