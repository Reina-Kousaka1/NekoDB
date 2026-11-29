package document

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

// ErrIndexCorrupt indicates that persisted collection index entries do not
// match the collection's documents and declared schema.
var ErrIndexCorrupt = errors.New("NekoDB collection index is inconsistent")

// IndexStats reports the entries examined by VerifyIndexes. It contains no
// document identifiers or values.
type IndexStats struct {
	Documents        int
	SecondaryEntries int
	UniqueEntries    int
	RangeEntries     int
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
