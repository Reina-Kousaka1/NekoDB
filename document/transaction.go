package document

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"sort"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

// CollectionOperation applies one document mutation to a collection as part
// of a shared atomic transaction.
type CollectionOperation struct {
	Collection *Collection
	Operation  Operation
}

type preparedCollection struct {
	collection *Collection
	operations []Operation
}

type transactionWrite struct {
	Collection string    `json:"collection"`
	Operation  Operation `json:"operation"`
}

// ApplyAcrossCollections commits bounded document mutations for multiple
// collections sharing one Store. All documents, index entries, versions, and
// TTL metadata become visible in one WAL transaction or none do.
func ApplyAcrossCollections(transactionID string, writes []CollectionOperation) (storage.Receipt, error) {
	if transactionID == "" || len(writes) == 0 || len(writes) > maxBatchOperations {
		return storage.Receipt{}, ErrInvalidCollection
	}
	var store *storage.Store
	byName := make(map[string]*preparedCollection)
	seen := make(map[string]struct{}, len(writes))
	for _, write := range writes {
		collection, operation := write.Collection, write.Operation
		if collection == nil || collection.store == nil || !identifierPattern.MatchString(collection.name) {
			return storage.Receipt{}, ErrInvalidCollection
		}
		if store == nil {
			store = collection.store
		} else if store != collection.store {
			return storage.Receipt{}, ErrInvalidCollection
		}
		if !identifierPattern.MatchString(operation.ID) ||
			(operation.Delete && (len(operation.Data) != 0 || operation.ExpiresAt != nil)) ||
			(!operation.Delete && (len(operation.Data) == 0 || len(operation.Data) > 1<<20)) {
			return storage.Receipt{}, ErrInvalidCollection
		}
		identity := collection.name + "\x00" + operation.ID
		if _, exists := seen[identity]; exists {
			return storage.Receipt{}, ErrInvalidCollection
		}
		seen[identity] = struct{}{}
		prepared := byName[collection.name]
		if prepared == nil {
			prepared = &preparedCollection{collection: collection}
			byName[collection.name] = prepared
		}
		if operation.ExpiresAt != nil {
			expiresAt := operation.ExpiresAt.UTC()
			if expiresAt.Year() < 1 || expiresAt.Year() > 9999 {
				return storage.Receipt{}, ErrInvalidCollection
			}
			operation.ExpiresAt = &expiresAt
		}
		if operation.ExpectedVersion != nil {
			expected := *operation.ExpectedVersion
			operation.ExpectedVersion = &expected
		}
		if !operation.Delete {
			fields, canonical, err := decodeObject(operation.Data)
			if err != nil {
				return storage.Receipt{}, err
			}
			if _, err := collection.indexValues(fields); err != nil {
				return storage.Receipt{}, err
			}
			operation.Data = canonical
		}
		prepared.operations = append(prepared.operations, operation)
	}

	groups := make([]*preparedCollection, 0, len(byName))
	for _, group := range byName {
		sort.Slice(group.operations, func(i, j int) bool { return group.operations[i].ID < group.operations[j].ID })
		groups = append(groups, group)
	}
	sort.Slice(groups, func(i, j int) bool { return groups[i].collection.name < groups[j].collection.name })
	canonicalWrites := make([]transactionWrite, 0, len(writes))
	for _, group := range groups {
		for _, operation := range group.operations {
			canonicalWrites = append(canonicalWrites, transactionWrite{Collection: group.collection.name, Operation: operation})
		}
	}
	request, err := json.Marshal(struct {
		Operation string             `json:"operation"`
		Writes    []transactionWrite `json:"writes"`
	}{Operation: "apply-across-collections", Writes: canonicalWrites})
	if err != nil {
		return storage.Receipt{}, ErrInvalidCollection
	}
	digest := sha256.Sum256(request)
	return store.Transact(transactionID, hex.EncodeToString(digest[:]), func(tx storage.ReadTx) ([]storage.Mutation, error) {
		mutations := make([]storage.Mutation, 0, len(writes)*4)
		now := time.Now().UTC()
		for _, group := range groups {
			next, err := group.collection.applyPrepared(tx, group.operations, now)
			if err != nil {
				return nil, err
			}
			if len(next) > maxBatchOperations-len(mutations) {
				return nil, storage.ErrLimit
			}
			mutations = append(mutations, next...)
		}
		return mutations, nil
	})
}
