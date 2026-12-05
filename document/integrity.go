package document

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"sort"
	"strings"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

// ErrIndexCorrupt indicates that persisted collection index entries do not
// match the collection's documents and declared schema.
var ErrIndexCorrupt = errors.New("NekoDB collection index is inconsistent")

// ErrIndexRebuildTooLarge means a collection's complete index replacement
// cannot fit in one bounded atomic transaction. The offline candidate is left
// unpublished; the source store remains unchanged.
var ErrIndexRebuildTooLarge = errors.New("NekoDB index rebuild exceeds the atomic transaction limit")

const collectionSchemaPrefix = "_schema/collection/"

// IndexStats reports the entries examined by VerifyIndexes. It contains no
// document identifiers or values.
type IndexStats struct {
	Documents        int
	SecondaryEntries int
	UniqueEntries    int
	RangeEntries     int
}

// IndexCatalogStats contains aggregate verification results without document
// identifiers or values.
type IndexCatalogStats struct {
	Collections      int
	Documents        int
	SecondaryEntries int
	UniqueEntries    int
	RangeEntries     int
}

// IndexRebuildStats reports work completed on an offline candidate store.
type IndexRebuildStats struct {
	Collections    int
	Documents      int
	ChangedEntries int
}

type indexRebuildPlan struct {
	mutations []storage.Mutation
	documents int
}

// RebuildIndexesOffline reconstructs every declared collection index on an
// unpublished, exclusive candidate store. It may write several bounded
// transactions; callers must never expose this Store to application readers
// or writers. Use nekodb-admin rebuild-indexes, which performs the operation
// on a verified temporary checkpoint and publishes only after verification.
func RebuildIndexesOffline(store *storage.Store) (IndexRebuildStats, error) {
	if store == nil {
		return IndexRebuildStats{}, ErrInvalidCollection
	}
	plans, err := buildIndexRebuildPlans(store)
	if err != nil {
		return IndexRebuildStats{}, err
	}
	stats := IndexRebuildStats{Collections: len(plans)}
	for _, plan := range plans {
		stats.Documents += plan.documents
		stats.ChangedEntries += len(plan.mutations)
	}
	for _, plan := range plans {
		if len(plan.mutations) == 0 {
			continue
		}
		var nonce [16]byte
		if _, err := rand.Read(nonce[:]); err != nil {
			return IndexRebuildStats{}, errors.New("unable to create an index rebuild transaction")
		}
		transactionID := "index-rebuild:" + hex.EncodeToString(nonce[:])
		if _, err := store.Commit(transactionID, plan.mutations); err != nil {
			return IndexRebuildStats{}, errors.New("index rebuild could not commit to the isolated candidate")
		}
	}
	if _, err := VerifyAllIndexes(store); err != nil {
		return IndexRebuildStats{}, errors.New("rebuilt candidate indexes did not verify")
	}
	return stats, nil
}

// VerifyAllIndexes verifies every collection whose schema is persisted in the
// store. It does not modify the store.
func VerifyAllIndexes(store *storage.Store) (IndexCatalogStats, error) {
	if store == nil {
		return IndexCatalogStats{}, ErrInvalidCollection
	}
	var total IndexCatalogStats
	err := store.View(func(tx storage.ReadTx) error {
		schemas, err := readCollectionSchemasFrom(tx)
		if err != nil {
			return err
		}
		states := make(map[string]*indexVerificationState, len(schemas))
		for _, definition := range schemas {
			collection, err := newCollectionWithSchema(store, definition.Name, definition.Indexes,
				definition.Constraints, definition.Version)
			if err != nil {
				return ErrSchemaMismatch
			}
			state := &indexVerificationState{collection: collection,
				fields: make(map[string]*indexFieldCounts, len(collection.indexes))}
			for _, index := range collection.indexes {
				state.fields[index.Field] = &indexFieldCounts{}
			}
			states[definition.Name] = state
		}

		_, err = tx.ScanAllEach("", storage.MaxLiveKeys, func(key string, value []byte) error {
			switch {
			case strings.HasPrefix(key, collectionSchemaPrefix):
				name := strings.TrimPrefix(key, collectionSchemaPrefix)
				state, exists := states[name]
				if !validIdentifier(name) || key != schemaKey(name) || !exists ||
					!bytes.Equal(value, state.collection.schemaBytes) {
					return ErrSchemaMismatch
				}
			case strings.HasPrefix(key, "_doc/"):
				return verifyCatalogDocument(tx, states, key, value)
			case strings.HasPrefix(key, "_idx/"):
				return verifyCatalogSecondaryIndex(states, key)
			case strings.HasPrefix(key, "_uniq/"):
				return verifyCatalogUniqueIndex(states, key, value)
			case strings.HasPrefix(key, "_rng/"):
				return verifyCatalogRangeIndex(states, key)
			}
			return nil
		})
		if err != nil {
			return err
		}
		for _, state := range states {
			for _, counts := range state.fields {
				if counts.expectedSecondary != counts.actualSecondary ||
					counts.expectedUnique != counts.actualUnique || counts.expectedRange != counts.actualRange {
					return ErrIndexCorrupt
				}
				state.stats.SecondaryEntries += counts.actualSecondary
				state.stats.UniqueEntries += counts.actualUnique
				state.stats.RangeEntries += counts.actualRange
			}
			total.Collections++
			total.Documents += state.stats.Documents
			total.SecondaryEntries += state.stats.SecondaryEntries
			total.UniqueEntries += state.stats.UniqueEntries
			total.RangeEntries += state.stats.RangeEntries
		}
		return nil
	})
	if err != nil {
		return IndexCatalogStats{}, err
	}
	return total, nil
}

type indexFieldCounts struct {
	expectedSecondary int
	expectedUnique    int
	expectedRange     int
	actualSecondary   int
	actualUnique      int
	actualRange       int
}

type indexVerificationState struct {
	collection *Collection
	fields     map[string]*indexFieldCounts
	stats      IndexStats
}

func catalogKeyParts(states map[string]*indexVerificationState, key, prefix string) (*indexVerificationState, string, error) {
	remainder := strings.TrimPrefix(key, prefix)
	name, suffix, found := strings.Cut(remainder, "/")
	if !found || !validIdentifier(name) {
		return nil, "", ErrIndexCorrupt
	}
	state, exists := states[name]
	if !exists {
		return nil, "", ErrSchemaMismatch
	}
	return state, suffix, nil
}

// splitIndexSuffix2 and splitIndexSuffix3 validate the separator count without
// allocating the slice produced by strings.Split. The returned fields borrow
// from value and remain valid for the duration of the caller's check.
func splitIndexSuffix2(value string) (first, second string, ok bool) {
	first, second, ok = strings.Cut(value, "/")
	return first, second, ok && !strings.Contains(second, "/")
}

func splitIndexSuffix3(value string) (first, second, third string, ok bool) {
	var rest string
	first, rest, ok = strings.Cut(value, "/")
	if !ok {
		return first, "", "", false
	}
	second, third, ok = strings.Cut(rest, "/")
	return first, second, third, ok && !strings.Contains(third, "/")
}

func verifyCatalogDocument(tx storage.ReadTx, states map[string]*indexVerificationState, key string, value []byte) error {
	state, id, err := catalogKeyParts(states, key, "_doc/")
	if err != nil {
		return err
	}
	collection := state.collection
	if !validIdentifier(id) || key != documentKey(collection.name, id) {
		return ErrIndexCorrupt
	}
	fields, _, err := decodeObject(value)
	if err != nil {
		return ErrIndexCorrupt
	}
	indexedValues, err := collection.indexValues(fields)
	if err != nil {
		return ErrIndexCorrupt
	}
	if err := validateDocumentConstraints(fields, collection.constraints); err != nil {
		return ErrConstraintViolation
	}
	for field, indexedValue := range indexedValues {
		counts := state.fields[field]
		if counts == nil {
			return ErrIndexCorrupt
		}
		indexedIDMatches, exists := tx.ValueEquals(indexPrefix(collection.name, field, indexedValue)+id, []byte(id))
		if !exists || !indexedIDMatches {
			return ErrIndexCorrupt
		}
		counts.expectedSecondary++
		index := collection.byField[field]
		if index.Unique {
			ownerMatches, exists := tx.ValueEquals(uniqueKey(collection.name, field, indexedValue), []byte(id))
			if !exists || !ownerMatches {
				return ErrIndexCorrupt
			}
			counts.expectedUnique++
		}
		if index.Range {
			ordered, err := orderedFromEncoded(indexedValue)
			if err != nil {
				return ErrIndexCorrupt
			}
			rangeIDMatches, exists := tx.ValueEquals(rangeIndexPrefix(collection.name, field)+ordered+"/"+id, []byte(id))
			if !exists || !rangeIDMatches {
				return ErrIndexCorrupt
			}
			counts.expectedRange++
		}
	}
	state.stats.Documents++
	return nil
}

func verifyCatalogSecondaryIndex(states map[string]*indexVerificationState, key string) error {
	state, suffix, err := catalogKeyParts(states, key, "_idx/")
	if err != nil {
		return err
	}
	field, encodedValue, id, validParts := splitIndexSuffix3(suffix)
	counts, indexed := state.fields[field]
	if !validParts || !indexed || encodedValue == "" || !validIdentifier(id) {
		return ErrIndexCorrupt
	}
	counts.actualSecondary++
	return nil
}

func verifyCatalogUniqueIndex(states map[string]*indexVerificationState, key string, value []byte) error {
	state, suffix, err := catalogKeyParts(states, key, "_uniq/")
	if err != nil {
		return err
	}
	field, encodedValue, validParts := splitIndexSuffix2(suffix)
	index, indexed := state.collection.byField[field]
	counts := state.fields[field]
	if !validParts || !indexed || !index.Unique || encodedValue == "" ||
		!validIdentifier(string(value)) || counts == nil {
		return ErrIndexCorrupt
	}
	counts.actualUnique++
	return nil
}

func verifyCatalogRangeIndex(states map[string]*indexVerificationState, key string) error {
	state, suffix, err := catalogKeyParts(states, key, "_rng/")
	if err != nil {
		return err
	}
	field, encodedValue, id, validParts := splitIndexSuffix3(suffix)
	index, indexed := state.collection.byField[field]
	counts := state.fields[field]
	if !validParts || !indexed || !index.Range || encodedValue == "" ||
		!validIdentifier(id) || counts == nil {
		return ErrIndexCorrupt
	}
	counts.actualRange++
	return nil
}

func buildIndexRebuildPlans(store *storage.Store) ([]indexRebuildPlan, error) {
	schemas, err := readCollectionSchemas(store)
	if err != nil {
		return nil, err
	}
	plans := make([]indexRebuildPlan, 0, len(schemas))
	err = store.View(func(tx storage.ReadTx) error {
		for _, definition := range schemas {
			collection, err := newCollectionWithSchema(store, definition.Name, definition.Indexes, definition.Constraints, definition.Version)
			if err != nil {
				return ErrSchemaMismatch
			}
			expected := make(map[string][]byte)
			plan := indexRebuildPlan{}
			if err := scanAll(tx, documentPrefix(collection.name), func(entry storage.Entry) error {
				id := strings.TrimPrefix(entry.Key, documentPrefix(collection.name))
				if !validIdentifier(id) || entry.Key != documentKey(collection.name, id) {
					return ErrIndexCorrupt
				}
				fields, _, err := decodeObject(entry.Value)
				if err != nil {
					return ErrIndexCorrupt
				}
				if err := validateDocumentConstraints(fields, collection.constraints); err != nil {
					return ErrConstraintViolation
				}
				values, err := collection.indexValues(fields)
				if err != nil {
					return ErrIndexCorrupt
				}
				for field, value := range values {
					mutations, err := collection.addIndexMutations(id, field, value)
					if err != nil {
						return ErrIndexCorrupt
					}
					for _, mutation := range mutations {
						if prior, exists := expected[mutation.Key]; exists && !bytes.Equal(prior, mutation.Value) {
							return ErrIndexCorrupt
						}
						expected[mutation.Key] = append([]byte(nil), mutation.Value...)
					}
				}
				plan.documents++
				return nil
			}); err != nil {
				return err
			}

			old := make(map[string][]byte)
			for _, prefix := range []string{"_idx/" + collection.name + "/", "_uniq/" + collection.name + "/", "_rng/" + collection.name + "/"} {
				if err := scanAll(tx, prefix, func(entry storage.Entry) error {
					old[entry.Key] = append([]byte(nil), entry.Value...)
					return nil
				}); err != nil {
					return err
				}
			}

			changes := make(map[string]storage.Mutation)
			for key := range old {
				if _, keep := expected[key]; !keep {
					changes[key] = storage.Mutation{Key: key, Delete: true}
				}
			}
			for key, value := range expected {
				if prior, exists := old[key]; !exists || !bytes.Equal(prior, value) {
					changes[key] = storage.Mutation{Key: key, Value: append([]byte(nil), value...)}
				}
			}
			if len(changes) > maxBatchOperations {
				return ErrIndexRebuildTooLarge
			}
			plan.mutations = make([]storage.Mutation, 0, len(changes))
			keys := make([]string, 0, len(changes))
			for key := range changes {
				keys = append(keys, key)
			}
			sort.Strings(keys)
			for _, key := range keys {
				plan.mutations = append(plan.mutations, changes[key])
			}
			plans = append(plans, plan)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return plans, nil
}

func readCollectionSchemas(store *storage.Store) ([]schema, error) {
	var schemas []schema
	err := store.View(func(tx storage.ReadTx) error {
		var err error
		schemas, err = readCollectionSchemasFrom(tx)
		return err
	})
	if err != nil {
		return nil, err
	}
	return schemas, nil
}

func readCollectionSchemasFrom(tx storage.ReadTx) ([]schema, error) {
	var schemas []schema
	_, err := tx.ScanAllEach("", storage.MaxLiveKeys, func(key string, value []byte) error {
		if !strings.HasPrefix(key, collectionSchemaPrefix) {
			return nil
		}
		name := strings.TrimPrefix(key, collectionSchemaPrefix)
		if !validIdentifier(name) || key != schemaKey(name) {
			return ErrSchemaMismatch
		}
		definition, err := decodeSchema(name, value)
		if err != nil {
			return ErrSchemaMismatch
		}
		schemas = append(schemas, definition)
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Slice(schemas, func(i, j int) bool { return schemas[i].Name < schemas[j].Name })
	return schemas, nil
}

// VerifyIndexes checks the persisted schema and every secondary, unique, and
// range index against its collection documents in one consistent read view.
// It does not modify the store. It checks every expected index key from each
// decoded document, validates all persisted index-key shapes, and compares
// expected and actual entry counts per field. A single bounded Store.View key
// walk examines each live key once; unrelated collection keys are ignored.
func (c *Collection) VerifyIndexes() (IndexStats, error) {
	if c == nil || c.store == nil {
		return IndexStats{}, ErrInvalidCollection
	}
	var stats IndexStats
	err := c.store.View(func(tx storage.ReadTx) error {
		persistedSchema, ok := tx.Get(schemaKey(c.name))
		if !ok || !bytes.Equal(persistedSchema, c.schemaBytes) {
			return ErrSchemaMismatch
		}
		expectedSecondary := make(map[string]int, len(c.indexes))
		expectedUnique := make(map[string]int, len(c.indexes))
		expectedRange := make(map[string]int, len(c.indexes))
		actualSecondary := make(map[string]int, len(c.indexes))
		actualUnique := make(map[string]int, len(c.indexes))
		actualRange := make(map[string]int, len(c.indexes))
		documents := documentPrefix(c.name)
		secondary := "_idx/" + c.name + "/"
		unique := "_uniq/" + c.name + "/"
		ranges := "_rng/" + c.name + "/"
		if _, err := tx.ScanAllEach("", storage.MaxLiveKeys, func(key string, value []byte) error {
			switch {
			case strings.HasPrefix(key, documents):
				id := strings.TrimPrefix(key, documents)
				if !validIdentifier(id) || key != documentKey(c.name, id) {
					return ErrIndexCorrupt
				}
				fields, _, err := decodeObject(value)
				if err != nil {
					return ErrIndexCorrupt
				}
				values, err := c.indexValues(fields)
				if err != nil {
					return ErrIndexCorrupt
				}
				if err := validateDocumentConstraints(fields, c.constraints); err != nil {
					return ErrConstraintViolation
				}
				for field, indexedValue := range values {
					indexedIDMatches, exists := tx.ValueEquals(indexPrefix(c.name, field, indexedValue)+id, []byte(id))
					if !exists || !indexedIDMatches {
						return ErrIndexCorrupt
					}
					expectedSecondary[field]++
					if c.byField[field].Unique {
						ownerMatches, exists := tx.ValueEquals(uniqueKey(c.name, field, indexedValue), []byte(id))
						if !exists || !ownerMatches {
							return ErrIndexCorrupt
						}
						expectedUnique[field]++
					}
					if c.byField[field].Range {
						ordered, err := orderedFromEncoded(indexedValue)
						if err != nil {
							return ErrIndexCorrupt
						}
						rangeIDMatches, exists := tx.ValueEquals(rangeIndexPrefix(c.name, field)+ordered+"/"+id, []byte(id))
						if !exists || !rangeIDMatches {
							return ErrIndexCorrupt
						}
						expectedRange[field]++
					}
				}
				stats.Documents++
			case strings.HasPrefix(key, secondary):
				field, encodedValue, id, validParts := splitIndexSuffix3(strings.TrimPrefix(key, secondary))
				_, indexed := c.byField[field]
				if !validParts || !indexed || encodedValue == "" || !validIdentifier(id) {
					return ErrIndexCorrupt
				}
				actualSecondary[field]++
			case strings.HasPrefix(key, unique):
				field, encodedValue, validParts := splitIndexSuffix2(strings.TrimPrefix(key, unique))
				index, indexed := c.byField[field]
				if !validParts || !indexed || !index.Unique || encodedValue == "" || !validIdentifier(string(value)) {
					return ErrIndexCorrupt
				}
				actualUnique[field]++
			case strings.HasPrefix(key, ranges):
				field, encodedValue, id, validParts := splitIndexSuffix3(strings.TrimPrefix(key, ranges))
				index, indexed := c.byField[field]
				if !validParts || !indexed || !index.Range || encodedValue == "" || !validIdentifier(id) {
					return ErrIndexCorrupt
				}
				actualRange[field]++
			}
			return nil
		}); err != nil {
			return err
		}

		for _, index := range c.indexes {
			field := index.Field
			if expectedSecondary[field] != actualSecondary[field] ||
				expectedUnique[field] != actualUnique[field] ||
				expectedRange[field] != actualRange[field] {
				return ErrIndexCorrupt
			}
			stats.SecondaryEntries += actualSecondary[field]
			stats.UniqueEntries += actualUnique[field]
			stats.RangeEntries += actualRange[field]
		}
		return nil
	})
	if err != nil {
		return IndexStats{}, err
	}
	return stats, nil
}

func scanAll(tx storage.ReadTx, prefix string, visit func(storage.Entry) error) error {
	_, err := tx.ScanAllEach(prefix, storage.MaxLiveKeys, func(key string, value []byte) error {
		return visit(storage.Entry{Key: key, Value: value})
	})
	return err
}
