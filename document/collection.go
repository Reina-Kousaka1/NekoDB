// Package document layers bounded JSON collections and atomic secondary
// indexes over NekoDB's encrypted transactional storage engine.
package document

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"sort"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

var (
	ErrInvalidCollection = errors.New("invalid collection, document, or index")
	ErrSchemaMismatch    = errors.New("collection schema differs from the persisted schema")
	ErrDuplicateValue    = errors.New("unique index value already exists")
	ErrDocumentNotFound  = errors.New("document not found")
)

const maxIndexes = 32

var identifierPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)

// Index describes an index on a top-level scalar JSON field. Unique indexes
// reject a second document with an equal JSON scalar value.
type Index struct {
	Field  string `json:"field"`
	Unique bool   `json:"unique,omitempty"`
}

// Document contains a JSON object and its caller-supplied stable identifier.
type Document struct {
	ID   string
	Data json.RawMessage
}

type schema struct {
	Version uint16  `json:"version"`
	Name    string  `json:"name"`
	Indexes []Index `json:"indexes"`
}

// Collection uses the Store's atomic WAL transaction for document and index
// changes. The schema is persisted under a reserved key on first open.
type Collection struct {
	store   *storage.Store
	name    string
	indexes []Index
	byField map[string]Index
}

// Open creates a collection or verifies that its persisted index schema
// matches the caller's declaration.
func Open(store *storage.Store, name string, indexes []Index) (*Collection, error) {
	if store == nil || !identifierPattern.MatchString(name) || len(indexes) > maxIndexes {
		return nil, ErrInvalidCollection
	}
	owned := append([]Index(nil), indexes...)
	sort.Slice(owned, func(i, j int) bool { return owned[i].Field < owned[j].Field })
	byField := make(map[string]Index, len(owned))
	for i, index := range owned {
		if !identifierPattern.MatchString(index.Field) || (i > 0 && owned[i-1].Field == index.Field) {
			return nil, ErrInvalidCollection
		}
		byField[index.Field] = index
	}
	encoded, err := json.Marshal(schema{Version: 1, Name: name, Indexes: owned})
	if err != nil {
		return nil, err
	}
	_, err = store.Commit(schemaTransactionID(name), []storage.Mutation{{Key: schemaKey(name), Value: encoded}})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return nil, ErrSchemaMismatch
	}
	if err != nil {
		return nil, err
	}
	return &Collection{store: store, name: name, indexes: owned, byField: byField}, nil
}

// Put inserts or replaces a document and updates all indexes atomically.
// transactionID must be stable for a logical request and unique across
// collection operations in the same store.
func (c *Collection) Put(transactionID, documentID string, raw json.RawMessage) (storage.Receipt, error) {
	if c == nil || !identifierPattern.MatchString(documentID) || transactionID == "" || len(raw) == 0 || len(raw) > 1<<20 {
		return storage.Receipt{}, ErrInvalidCollection
	}
	fields, canonical, err := decodeObject(raw)
	if err != nil {
		return storage.Receipt{}, err
	}
	newValues, err := c.indexValues(fields)
	if err != nil {
		return storage.Receipt{}, err
	}
	request, _ := json.Marshal(struct {
		Operation string          `json:"operation"`
		Name      string          `json:"name"`
		ID        string          `json:"id"`
		Document  json.RawMessage `json:"document"`
	}{"put", c.name, documentID, canonical})
	digest := sha256.Sum256(request)
	return c.store.Transact(transactionID, hex.EncodeToString(digest[:]), func(tx storage.ReadTx) ([]storage.Mutation, error) {
		mutations := make([]storage.Mutation, 0, 1+len(c.indexes)*4)
		if old, ok := tx.Get(documentKey(c.name, documentID)); ok {
			oldFields, _, err := decodeObject(old)
			if err != nil {
				return nil, storage.ErrCorrupt
			}
			oldValues, err := c.indexValues(oldFields)
			if err != nil {
				return nil, storage.ErrCorrupt
			}
			mutations = append(mutations, c.removeIndexMutations(documentID, oldValues)...)
		}
		for field, value := range newValues {
			index := c.byField[field]
			if index.Unique {
				owner, exists := tx.Get(uniqueKey(c.name, field, value))
				if exists && string(owner) != documentID {
					return nil, ErrDuplicateValue
				}
			}
			mutations = append(mutations, c.addIndexMutations(documentID, field, value)...)
		}
		mutations = append(mutations, storage.Mutation{Key: documentKey(c.name, documentID), Value: canonical})
		return mutations, nil
	})
}

// Delete removes a document and all index references in one durable commit.
func (c *Collection) Delete(transactionID, documentID string) (storage.Receipt, error) {
	if c == nil || !identifierPattern.MatchString(documentID) || transactionID == "" {
		return storage.Receipt{}, ErrInvalidCollection
	}
	request, _ := json.Marshal(struct{ Operation, Name, ID string }{"delete", c.name, documentID})
	digest := sha256.Sum256(request)
	return c.store.Transact(transactionID, hex.EncodeToString(digest[:]), func(tx storage.ReadTx) ([]storage.Mutation, error) {
		old, ok := tx.Get(documentKey(c.name, documentID))
		if !ok {
			return nil, ErrDocumentNotFound
		}
		fields, _, err := decodeObject(old)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		values, err := c.indexValues(fields)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		mutations := c.removeIndexMutations(documentID, values)
		mutations = append(mutations, storage.Mutation{Key: documentKey(c.name, documentID), Delete: true})
		return mutations, nil
	})
}

// Get returns a defensive copy of a document.
func (c *Collection) Get(documentID string) (Document, bool, error) {
	if c == nil || !identifierPattern.MatchString(documentID) {
		return Document{}, false, ErrInvalidCollection
	}
	value, ok, err := c.store.Get(documentKey(c.name, documentID))
	return Document{ID: documentID, Data: json.RawMessage(value)}, ok, err
}

// Find returns documents matching an indexed scalar field in one consistent
// read view. Results are ordered by document ID and capped at maxScanPage.
func (c *Collection) Find(field string, value any) ([]Document, error) {
	if c == nil {
		return nil, ErrInvalidCollection
	}
	index, ok := c.byField[field]
	if !ok {
		return nil, ErrInvalidCollection
	}
	encodedValue, err := scalarValue(value)
	if err != nil {
		return nil, err
	}
	var result []Document
	err = c.store.View(func(tx storage.ReadTx) error {
		ids := make([]string, 0)
		if index.Unique {
			if id, exists := tx.Get(uniqueKey(c.name, field, encodedValue)); exists {
				ids = append(ids, string(id))
			}
		} else {
			entries, _, more, err := tx.Scan(indexPrefix(c.name, field, encodedValue), "", 1000)
			if err != nil {
				return err
			}
			if more {
				return storage.ErrLimit
			}
			for _, entry := range entries {
				ids = append(ids, string(entry.Value))
			}
		}
		result = make([]Document, 0, len(ids))
		for _, id := range ids {
			data, exists := tx.Get(documentKey(c.name, id))
			if !exists {
				return storage.ErrCorrupt
			}
			result = append(result, Document{ID: id, Data: json.RawMessage(data)})
		}
		return nil
	})
	return result, err
}

func (c *Collection) indexValues(fields map[string]any) (map[string]string, error) {
	values := make(map[string]string, len(c.indexes))
	for _, index := range c.indexes {
		value, exists := fields[index.Field]
		if !exists {
			continue
		}
		encoded, err := scalarValue(value)
		if err != nil {
			return nil, fmt.Errorf("indexed field %q: %w", index.Field, err)
		}
		values[index.Field] = encoded
	}
	return values, nil
}

func (c *Collection) addIndexMutations(id, field, value string) []storage.Mutation {
	mutations := []storage.Mutation{{Key: indexPrefix(c.name, field, value) + id, Value: []byte(id)}}
	if c.byField[field].Unique {
		mutations = append(mutations, storage.Mutation{Key: uniqueKey(c.name, field, value), Value: []byte(id)})
	}
	return mutations
}

func (c *Collection) removeIndexMutations(id string, values map[string]string) []storage.Mutation {
	mutations := make([]storage.Mutation, 0, len(values)*2)
	for field, value := range values {
		mutations = append(mutations, storage.Mutation{Key: indexPrefix(c.name, field, value) + id, Delete: true})
		if c.byField[field].Unique {
			mutations = append(mutations, storage.Mutation{Key: uniqueKey(c.name, field, value), Delete: true})
		}
	}
	return mutations
}

func decodeObject(raw []byte) (map[string]any, []byte, error) {
	if err := validateJSONWithoutDuplicateKeys(raw); err != nil {
		return nil, nil, ErrInvalidCollection
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var fields map[string]any
	if err := decoder.Decode(&fields); err != nil || fields == nil {
		return nil, nil, ErrInvalidCollection
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return nil, nil, ErrInvalidCollection
	}
	canonical, err := json.Marshal(fields)
	if err != nil || len(canonical) > 1<<20 {
		return nil, nil, ErrInvalidCollection
	}
	return fields, canonical, nil
}

func validateJSONWithoutDuplicateKeys(raw []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := consumeJSONValue(decoder, 0); err != nil {
		return err
	}
	if _, err := decoder.Token(); err != io.EOF {
		return ErrInvalidCollection
	}
	return nil
}

func consumeJSONValue(decoder *json.Decoder, depth int) error {
	if depth > 128 {
		return ErrInvalidCollection
	}
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	delimiter, isDelimiter := token.(json.Delim)
	if !isDelimiter {
		return nil
	}
	switch delimiter {
	case '{':
		seen := make(map[string]struct{})
		for decoder.More() {
			key, err := decoder.Token()
			if err != nil {
				return err
			}
			name, ok := key.(string)
			if !ok {
				return ErrInvalidCollection
			}
			if _, duplicate := seen[name]; duplicate {
				return ErrInvalidCollection
			}
			seen[name] = struct{}{}
			if err := consumeJSONValue(decoder, depth+1); err != nil {
				return err
			}
		}
		close, err := decoder.Token()
		if err != nil || close != json.Delim('}') {
			return ErrInvalidCollection
		}
	case '[':
		for decoder.More() {
			if err := consumeJSONValue(decoder, depth+1); err != nil {
				return err
			}
		}
		close, err := decoder.Token()
		if err != nil || close != json.Delim(']') {
			return ErrInvalidCollection
		}
	default:
		return ErrInvalidCollection
	}
	return nil
}

func scalarValue(value any) (string, error) {
	var encoded []byte
	switch value.(type) {
	case string, json.Number, bool:
		var err error
		encoded, err = json.Marshal(value)
		if err != nil {
			return "", ErrInvalidCollection
		}
	default:
		return "", ErrInvalidCollection
	}
	if len(encoded) > 128 {
		return "", storage.ErrLimit
	}
	return hex.EncodeToString(encoded), nil
}

func schemaKey(name string) string { return "_schema/collection/" + name }
func schemaTransactionID(name string) string {
	digest := sha256.Sum256([]byte(name))
	return "collection-schema:" + hex.EncodeToString(digest[:])
}
func documentKey(name, id string) string { return "_doc/" + name + "/" + id }
func indexPrefix(name, field, value string) string {
	return "_idx/" + name + "/" + field + "/" + value + "/"
}
func uniqueKey(name, field, value string) string {
	return "_uniq/" + name + "/" + field + "/" + value
}
