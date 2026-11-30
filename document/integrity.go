package document

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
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
	schemas, err := readCollectionSchemas(store)
	if err != nil {
		return IndexCatalogStats{}, err
	}
	if err := verifyCollectionKeyOwnership(store, schemas); err != nil {
		return IndexCatalogStats{}, err
	}
	var total IndexCatalogStats
	for _, definition := range schemas {
		collection, err := newCollection(store, definition.Name, definition.Indexes)
		if err != nil {
			return IndexCatalogStats{}, ErrSchemaMismatch
		}
		stats, err := collection.VerifyIndexes()
		if err != nil {
			return IndexCatalogStats{}, err
		}
		total.Collections++
		total.Documents += stats.Documents
		total.SecondaryEntries += stats.SecondaryEntries
		total.UniqueEntries += stats.UniqueEntries
		total.RangeEntries += stats.RangeEntries
	}
	return total, nil
}

func verifyCollectionKeyOwnership(store *storage.Store, schemas []schema) error {
	known := make(map[string]struct{}, len(schemas))
	for _, definition := range schemas {
		known[definition.Name] = struct{}{}
	}
	return store.View(func(tx storage.ReadTx) error {
		for _, prefix := range []string{"_doc/", "_idx/", "_uniq/", "_rng/"} {
			if err := scanAll(tx, prefix, func(entry storage.Entry) error {
				remainder := strings.TrimPrefix(entry.Key, prefix)
				name, _, found := strings.Cut(remainder, "/")
				if !found || !identifierPattern.MatchString(name) {
					return ErrIndexCorrupt
				}
				if _, exists := known[name]; !exists {
					return ErrSchemaMismatch
				}
				return nil
			}); err != nil {
				return err
			}
		}
		return scanAll(tx, collectionSchemaPrefix, func(entry storage.Entry) error {
			name := strings.TrimPrefix(entry.Key, collectionSchemaPrefix)
			if !identifierPattern.MatchString(name) || entry.Key != schemaKey(name) {
				return ErrSchemaMismatch
			}
			if _, exists := known[name]; !exists {
				return ErrSchemaMismatch
			}
			return nil
		})
	})
}

func buildIndexRebuildPlans(store *storage.Store) ([]indexRebuildPlan, error) {
	schemas, err := readCollectionSchemas(store)
	if err != nil {
		return nil, err
	}
	plans := make([]indexRebuildPlan, 0, len(schemas))
	err = store.View(func(tx storage.ReadTx) error {
		for _, definition := range schemas {
			collection, err := newCollection(store, definition.Name, definition.Indexes)
			if err != nil {
				return ErrSchemaMismatch
			}
			expected := make(map[string][]byte)
			plan := indexRebuildPlan{}
			if err := scanAll(tx, documentPrefix(collection.name), func(entry storage.Entry) error {
				id := strings.TrimPrefix(entry.Key, documentPrefix(collection.name))
				if !identifierPattern.MatchString(id) || entry.Key != documentKey(collection.name, id) {
					return ErrIndexCorrupt
				}
				fields, _, err := decodeObject(entry.Value)
				if err != nil {
					return ErrIndexCorrupt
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
		return scanAll(tx, collectionSchemaPrefix, func(entry storage.Entry) error {
			name := strings.TrimPrefix(entry.Key, collectionSchemaPrefix)
			if !identifierPattern.MatchString(name) || entry.Key != schemaKey(name) {
				return ErrSchemaMismatch
			}
			decoder := json.NewDecoder(bytes.NewReader(entry.Value))
			decoder.DisallowUnknownFields()
			var definition schema
			if decoder.Decode(&definition) != nil || decoder.Decode(new(any)) != io.EOF ||
				definition.Version != 1 || definition.Name != name || len(definition.Indexes) > maxIndexes {
				return ErrSchemaMismatch
			}
			canonical, err := json.Marshal(definition)
			if err != nil || !bytes.Equal(canonical, entry.Value) {
				return ErrSchemaMismatch
			}
			if _, err := newCollection(store, name, definition.Indexes); err != nil {
				return ErrSchemaMismatch
			}
			schemas = append(schemas, definition)
			return nil
		})
	})
	if err != nil {
		return nil, err
	}
	return schemas, nil
}

// VerifyIndexes checks the persisted schema and every secondary, unique, and
// range index against its collection documents in one consistent read view.
// It does not repair or modify the store. The scan is bounded by page size,
// though total work is proportional to the collection and its indexes.
func (c *Collection) VerifyIndexes() (IndexStats, error) {
	if c == nil || c.store == nil {
		return IndexStats{}, ErrInvalidCollection
	}
	encodedSchema, err := json.Marshal(schema{Version: 1, Name: c.name, Indexes: c.indexes})
	if err != nil {
		return IndexStats{}, err
	}
	var stats IndexStats
	err = c.store.View(func(tx storage.ReadTx) error {
		persistedSchema, ok := tx.Get(schemaKey(c.name))
		if !ok || !bytes.Equal(persistedSchema, encodedSchema) {
			return ErrSchemaMismatch
		}

		if err := scanAll(tx, documentPrefix(c.name), func(entry storage.Entry) error {
			id := strings.TrimPrefix(entry.Key, documentPrefix(c.name))
			if !identifierPattern.MatchString(id) || entry.Key != documentKey(c.name, id) {
				return ErrIndexCorrupt
			}
			fields, _, err := decodeObject(entry.Value)
			if err != nil {
				return ErrIndexCorrupt
			}
			values, err := c.indexValues(fields)
			if err != nil {
				return ErrIndexCorrupt
			}
			for field, value := range values {
				indexedID, exists := tx.Get(indexPrefix(c.name, field, value) + id)
				if !exists || string(indexedID) != id {
					return ErrIndexCorrupt
				}
				if c.byField[field].Unique {
					owner, exists := tx.Get(uniqueKey(c.name, field, value))
					if !exists || string(owner) != id {
						return ErrIndexCorrupt
					}
				}
				if c.byField[field].Range {
					ordered, err := orderedFromEncoded(value)
					if err != nil {
						return ErrIndexCorrupt
					}
					rangeID, exists := tx.Get(rangeIndexPrefix(c.name, field) + ordered + "/" + id)
					if !exists || string(rangeID) != id {
						return ErrIndexCorrupt
					}
				}
			}
			stats.Documents++
			return nil
		}); err != nil {
			return err
		}
		if err := scanAll(tx, "_idx/"+c.name+"/", func(entry storage.Entry) error {
			parts := strings.Split(strings.TrimPrefix(entry.Key, "_idx/"+c.name+"/"), "/")
			_, indexed := c.byField[parts[0]]
			if len(parts) != 3 || !indexed || parts[1] == "" || !identifierPattern.MatchString(parts[2]) {
				return ErrIndexCorrupt
			}
			return nil
		}); err != nil {
			return err
		}
		if err := scanAll(tx, "_uniq/"+c.name+"/", func(entry storage.Entry) error {
			parts := strings.Split(strings.TrimPrefix(entry.Key, "_uniq/"+c.name+"/"), "/")
			index, indexed := c.byField[parts[0]]
			if len(parts) != 2 || !indexed || !index.Unique || parts[1] == "" || !identifierPattern.MatchString(string(entry.Value)) {
				return ErrIndexCorrupt
			}
			return nil
		}); err != nil {
			return err
		}
		if err := scanAll(tx, "_rng/"+c.name+"/", func(entry storage.Entry) error {
			parts := strings.Split(strings.TrimPrefix(entry.Key, "_rng/"+c.name+"/"), "/")
			index, indexed := c.byField[parts[0]]
			if len(parts) != 3 || !indexed || !index.Range || parts[1] == "" || !identifierPattern.MatchString(parts[2]) {
				return ErrIndexCorrupt
			}
			return nil
		}); err != nil {
			return err
		}

		for _, index := range c.indexes {
			fieldPrefix := "_idx/" + c.name + "/" + index.Field + "/"
			if err := scanAll(tx, fieldPrefix, func(entry storage.Entry) error {
				parts := strings.Split(strings.TrimPrefix(entry.Key, fieldPrefix), "/")
				if len(parts) != 2 || !identifierPattern.MatchString(parts[1]) || string(entry.Value) != parts[1] {
					return ErrIndexCorrupt
				}
				document, exists := tx.Get(documentKey(c.name, parts[1]))
				if !exists {
					return ErrIndexCorrupt
				}
				fields, _, err := decodeObject(document)
				if err != nil {
					return ErrIndexCorrupt
				}
				value, exists := fields[index.Field]
				if !exists {
					return ErrIndexCorrupt
				}
				encoded, err := scalarValue(value)
				if err != nil || encoded != parts[0] {
					return ErrIndexCorrupt
				}
				stats.SecondaryEntries++
				return nil
			}); err != nil {
				return err
			}

			if index.Unique {
				uniquePrefix := "_uniq/" + c.name + "/" + index.Field + "/"
				if err := scanAll(tx, uniquePrefix, func(entry storage.Entry) error {
					value := strings.TrimPrefix(entry.Key, uniquePrefix)
					id := string(entry.Value)
					if value == "" || !identifierPattern.MatchString(id) {
						return ErrIndexCorrupt
					}
					document, exists := tx.Get(documentKey(c.name, id))
					if !exists {
						return ErrIndexCorrupt
					}
					fields, _, err := decodeObject(document)
					if err != nil {
						return ErrIndexCorrupt
					}
					fieldValue, exists := fields[index.Field]
					encoded, encodeErr := scalarValue(fieldValue)
					if !exists || encodeErr != nil || encoded != value {
						return ErrIndexCorrupt
					}
					stats.UniqueEntries++
					return nil
				}); err != nil {
					return err
				}
			}

			if index.Range {
				rangePrefix := rangeIndexPrefix(c.name, index.Field)
				if err := scanAll(tx, rangePrefix, func(entry storage.Entry) error {
					parts := strings.Split(strings.TrimPrefix(entry.Key, rangePrefix), "/")
					id := string(entry.Value)
					if len(parts) != 2 || !identifierPattern.MatchString(id) || parts[1] != id {
						return ErrIndexCorrupt
					}
					document, exists := tx.Get(documentKey(c.name, id))
					if !exists {
						return ErrIndexCorrupt
					}
					fields, _, err := decodeObject(document)
					if err != nil {
						return ErrIndexCorrupt
					}
					value, exists := fields[index.Field]
					if !exists {
						return ErrIndexCorrupt
					}
					encoded, encodeErr := scalarValue(value)
					ordered, orderErr := orderedFromEncoded(encoded)
					if !exists || encodeErr != nil || orderErr != nil || ordered != parts[0] {
						return ErrIndexCorrupt
					}
					stats.RangeEntries++
					return nil
				}); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		return IndexStats{}, err
	}
	return stats, nil
}

func scanAll(tx storage.ReadTx, prefix string, visit func(storage.Entry) error) error {
	after := ""
	for {
		entries, next, more, err := tx.Scan(prefix, after, 1000)
		if err != nil {
			return err
		}
		for _, entry := range entries {
			if err := visit(entry); err != nil {
				return err
			}
		}
		if !more {
			return nil
		}
		if next == "" || next <= after {
			return ErrIndexCorrupt
		}
		after = next
	}
}
