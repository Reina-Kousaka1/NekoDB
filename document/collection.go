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
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

var (
	ErrInvalidCollection   = errors.New("invalid collection, document, or index")
	ErrSchemaMismatch      = errors.New("collection schema differs from the persisted schema")
	ErrConstraintViolation = errors.New("document does not satisfy the collection schema")
	ErrDuplicateValue      = errors.New("unique index value already exists")
	ErrDocumentNotFound    = errors.New("document not found")
	// ErrVersionConflict means the expected document version is stale.
	ErrVersionConflict = errors.New("document version does not match")
	// ErrVersionOverflow means a document version reached its maximum value.
	ErrVersionOverflow = errors.New("document version limit exceeded")
)

const maxIndexes = 32
const maxFieldConstraints = 64
const maxSchemaBytes = 16 << 10
const maxBatchOperations = 256
const maxCollectionPage = 1_000

func validIdentifier(value string) bool {
	if len(value) == 0 || len(value) > 64 || !isASCIILetterOrDigit(value[0]) {
		return false
	}
	for i := 1; i < len(value); i++ {
		character := value[i]
		if !isASCIILetterOrDigit(character) && character != '.' && character != '_' && character != '-' {
			return false
		}
	}
	return true
}

func isASCIILetterOrDigit(character byte) bool {
	return (character >= 'A' && character <= 'Z') ||
		(character >= 'a' && character <= 'z') ||
		(character >= '0' && character <= '9')
}

// Index describes an index on a top-level scalar JSON field. Unique indexes
// reject a second document with an equal JSON scalar value.
type Index struct {
	Field  string `json:"field"`
	Unique bool   `json:"unique,omitempty"`
	Range  bool   `json:"range,omitempty"`
}

// FieldType is the JSON type required for a constrained top-level field.
type FieldType string

const (
	FieldString  FieldType = "string"
	FieldNumber  FieldType = "number"
	FieldBoolean FieldType = "boolean"
	FieldObject  FieldType = "object"
	FieldArray   FieldType = "array"
	FieldNull    FieldType = "null"
)

// FieldConstraint declares whether a field is required and, when present,
// which JSON type it must have. Constraints are persisted with the collection
// schema and enforced by every Collection handle opened through this package.
type FieldConstraint struct {
	Field    string    `json:"field"`
	Type     FieldType `json:"type"`
	Required bool      `json:"required,omitempty"`
	// Minimum and Maximum apply only to signed 64-bit integer JSON numbers.
	// They are optional and inclusive. Bounded number fields reject fractional
	// values and values outside int64 instead of rounding them.
	Minimum *int64 `json:"minimum,omitempty"`
	Maximum *int64 `json:"maximum,omitempty"`
}

// RangeBound is an inclusive or exclusive scalar endpoint for FindRange.
// A nil endpoint is unbounded.
type RangeBound struct {
	Value     any
	Inclusive bool
}

// Document contains a JSON object, its stable identifier, and its durable
// monotone version. A document predating version metadata is read as version 1.
type Document struct {
	ID        string
	Data      json.RawMessage
	Version   uint64
	ExpiresAt *time.Time
}

// Operation is one insert, replacement, or deletion in an atomic collection
// batch. A deletion sets Delete and leaves Data empty. When ExpectedVersion is
// non-nil, it must match the current document version; zero represents an ID
// that has never existed.
type Operation struct {
	ID              string
	Data            json.RawMessage
	Delete          bool
	ExpectedVersion *uint64
	ExpiresAt       *time.Time
}

type schema struct {
	Version     uint16            `json:"version"`
	Name        string            `json:"name"`
	Indexes     []Index           `json:"indexes"`
	Constraints []FieldConstraint `json:"constraints,omitempty"`
}

// Collection uses the Store's atomic WAL transaction for document and index
// changes. The schema is persisted under a reserved key on first open.
type Collection struct {
	store         *storage.Store
	name          string
	indexes       []Index
	byField       map[string]Index
	constraints   []FieldConstraint
	schemaVersion uint16
	schemaBytes   []byte
}

// Open creates a collection or verifies that its persisted index schema
// matches the caller's declaration.
func Open(store *storage.Store, name string, indexes []Index) (*Collection, error) {
	collection, err := newCollection(store, name, indexes)
	if err != nil {
		return nil, err
	}
	encoded := collection.schemaBytes
	var persisted []byte
	if err := store.View(func(tx storage.ReadTx) error {
		persisted, _ = tx.Get(schemaKey(name))
		return nil
	}); err != nil {
		return nil, err
	}
	if persisted != nil {
		definition, parseErr := decodeSchema(name, persisted)
		if parseErr != nil || len(definition.Constraints) != 0 {
			return nil, ErrSchemaMismatch
		}
		if definition.Version == 1 {
			if !bytes.Equal(persisted, encoded) {
				return nil, ErrSchemaMismatch
			}
			return collection, nil
		}
		versioned, versionErr := newCollectionWithSchema(store, name, indexes, nil, definition.Version)
		if versionErr != nil || !bytes.Equal(persisted, versioned.schemaBytes) {
			return nil, ErrSchemaMismatch
		}
		if err := store.View(func(tx storage.ReadTx) error {
			return validateCollectionDocuments(tx, versioned)
		}); err != nil {
			return nil, err
		}
		return versioned, nil
	}
	requestDigest := sha256.Sum256(encoded)
	_, err = store.Transact(schemaTransactionIDAtomic(name), hex.EncodeToString(requestDigest[:]), func(tx storage.ReadTx) ([]storage.Mutation, error) {
		if existing, ok := tx.Get(schemaKey(name)); ok {
			if !bytes.Equal(existing, encoded) {
				return nil, ErrSchemaMismatch
			}
		}
		return []storage.Mutation{{Key: schemaKey(name), Value: encoded}}, nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return nil, ErrSchemaMismatch
	}
	if err != nil {
		return nil, err
	}
	var verified []byte
	if err := store.View(func(tx storage.ReadTx) error {
		verified, _ = tx.Get(schemaKey(name))
		return nil
	}); err != nil || !bytes.Equal(verified, collection.schemaBytes) {
		return nil, ErrSchemaMismatch
	}
	return collection, nil
}

// OpenWithConstraints opens a collection with durable top-level field rules.
// It validates existing documents and publishes a new schema atomically. An
// existing schema must match exactly; use MigrateSchema for an explicit,
// validated schema revision.
func OpenWithConstraints(store *storage.Store, name string, indexes []Index, constraints []FieldConstraint) (*Collection, error) {
	if store == nil {
		return nil, ErrInvalidCollection
	}
	collection, err := newCollectionWithSchema(store, name, indexes, constraints, schemaVersionWithConstraints(constraints))
	if err != nil {
		return nil, err
	}
	var persisted []byte
	if err := store.View(func(tx storage.ReadTx) error {
		persisted, _ = tx.Get(schemaKey(name))
		return nil
	}); err != nil {
		return nil, err
	}
	if persisted != nil {
		definition, parseErr := decodeSchema(name, persisted)
		if parseErr != nil {
			return nil, ErrSchemaMismatch
		}
		existing, existingErr := newCollectionWithSchema(store, name, indexes, constraints, definition.Version)
		if existingErr != nil || !bytes.Equal(persisted, existing.schemaBytes) {
			return nil, ErrSchemaMismatch
		}
		if err := store.View(func(tx storage.ReadTx) error {
			currentSchema, ok := tx.Get(schemaKey(name))
			if !ok || !bytes.Equal(currentSchema, existing.schemaBytes) {
				return ErrSchemaMismatch
			}
			return validateCollectionDocuments(tx, existing)
		}); err != nil {
			return nil, err
		}
		return existing, nil
	}
	if len(constraints) == 0 {
		return Open(store, name, indexes)
	}
	requestDigest := sha256.Sum256(collection.schemaBytes)
	_, err = store.Transact(schemaTransactionIDV2(name), hex.EncodeToString(requestDigest[:]), func(tx storage.ReadTx) ([]storage.Mutation, error) {
		if existing, ok := tx.Get(schemaKey(name)); ok {
			if !bytes.Equal(existing, collection.schemaBytes) {
				return nil, ErrSchemaMismatch
			}
			if err := validateCollectionDocuments(tx, collection); err != nil {
				return nil, err
			}
			// Another opener may have published this exact schema after our
			// initial read. Reuse the deterministic bootstrap transaction so
			// concurrent callers can safely open the same collection.
			return []storage.Mutation{{Key: schemaKey(name), Value: collection.schemaBytes}}, nil
		}
		if err := validateCollectionDocuments(tx, collection); err != nil {
			return nil, err
		}
		return []storage.Mutation{{Key: schemaKey(name), Value: collection.schemaBytes}}, nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return nil, ErrSchemaMismatch
	}
	if err != nil {
		return nil, err
	}
	var verified []byte
	if err := store.View(func(tx storage.ReadTx) error {
		verified, _ = tx.Get(schemaKey(name))
		return nil
	}); err != nil || !bytes.Equal(verified, collection.schemaBytes) {
		return nil, ErrSchemaMismatch
	}
	return collection, nil
}

// MigrateSchema explicitly advances an existing collection's schema after
// validating every current document against the proposed constraints. The
// schema record and validation observation commit atomically; stale Collection
// handles fail closed on their next write.
func (c *Collection) MigrateSchema(transactionID string, constraints []FieldConstraint) (*Collection, error) {
	if c == nil || c.store == nil || transactionID == "" {
		return nil, ErrInvalidCollection
	}
	nextVersion := c.schemaVersion + 1
	if nextVersion <= c.schemaVersion {
		return nil, ErrInvalidCollection
	}
	version := max(nextVersion, schemaVersionWithConstraints(constraints))
	updated, err := newCollectionWithSchema(c.store, c.name, c.indexes, constraints, version)
	if err != nil {
		return nil, err
	}
	requestDigest := sha256.Sum256(updated.schemaBytes)
	_, err = c.store.Transact(transactionID, hex.EncodeToString(requestDigest[:]), func(tx storage.ReadTx) ([]storage.Mutation, error) {
		persisted, ok := tx.Get(schemaKey(c.name))
		if !ok || !bytes.Equal(persisted, c.schemaBytes) {
			return nil, ErrSchemaMismatch
		}
		if err := validateCollectionDocuments(tx, updated); err != nil {
			return nil, err
		}
		return []storage.Mutation{{Key: schemaKey(c.name), Value: updated.schemaBytes}}, nil
	})
	if err != nil {
		return nil, err
	}
	var verified []byte
	if err := c.store.View(func(tx storage.ReadTx) error {
		verified, _ = tx.Get(schemaKey(c.name))
		return nil
	}); err != nil || !bytes.Equal(verified, updated.schemaBytes) {
		return nil, ErrSchemaMismatch
	}
	return updated, nil
}

func newCollection(store *storage.Store, name string, indexes []Index) (*Collection, error) {
	if store == nil {
		return nil, ErrInvalidCollection
	}
	return newCollectionWithSchema(store, name, indexes, nil, 1)
}

func newCollectionWithSchema(store *storage.Store, name string, indexes []Index, constraints []FieldConstraint, version uint16) (*Collection, error) {
	if !validIdentifier(name) || len(indexes) > maxIndexes || version == 0 {
		return nil, ErrInvalidCollection
	}
	owned := append([]Index(nil), indexes...)
	sort.Slice(owned, func(i, j int) bool { return owned[i].Field < owned[j].Field })
	byField := make(map[string]Index, len(owned))
	for i, index := range owned {
		if !validIdentifier(index.Field) || (i > 0 && owned[i-1].Field == index.Field) {
			return nil, ErrInvalidCollection
		}
		byField[index.Field] = index
	}
	ownedConstraints, err := normalizeConstraints(constraints)
	if err != nil || (version == 1 && len(ownedConstraints) != 0) {
		return nil, ErrInvalidCollection
	}
	if version < 3 {
		for _, constraint := range ownedConstraints {
			if constraint.Minimum != nil || constraint.Maximum != nil {
				return nil, ErrInvalidCollection
			}
		}
	}
	for _, constraint := range ownedConstraints {
		if index, ok := byField[constraint.Field]; ok &&
			(constraint.Type == FieldObject || constraint.Type == FieldArray || constraint.Type == FieldNull) && index.Field != "" {
			return nil, ErrInvalidCollection
		}
	}
	definition := schema{Version: version, Name: name, Indexes: owned, Constraints: ownedConstraints}
	encoded, err := json.Marshal(definition)
	if err != nil {
		return nil, err
	}
	if len(encoded) > maxSchemaBytes {
		return nil, ErrInvalidCollection
	}
	return &Collection{store: store, name: name, indexes: owned, byField: byField,
		constraints: ownedConstraints, schemaVersion: version, schemaBytes: encoded}, nil
}

func schemaVersionWithConstraints(constraints []FieldConstraint) uint16 {
	if len(constraints) == 0 {
		return 1
	}
	for _, constraint := range constraints {
		if constraint.Minimum != nil || constraint.Maximum != nil {
			return 3
		}
	}
	return 2
}

func normalizeConstraints(constraints []FieldConstraint) ([]FieldConstraint, error) {
	if len(constraints) > maxFieldConstraints {
		return nil, ErrInvalidCollection
	}
	owned := append([]FieldConstraint(nil), constraints...)
	sort.Slice(owned, func(i, j int) bool { return owned[i].Field < owned[j].Field })
	for i := range owned {
		constraint := &owned[i]
		if !validIdentifier(constraint.Field) ||
			(i > 0 && owned[i-1].Field == constraint.Field) {
			return nil, ErrInvalidCollection
		}
		switch constraint.Type {
		case FieldString, FieldNumber, FieldBoolean, FieldObject, FieldArray, FieldNull:
		default:
			return nil, ErrInvalidCollection
		}
		if (constraint.Minimum != nil || constraint.Maximum != nil) && constraint.Type != FieldNumber {
			return nil, ErrInvalidCollection
		}
		if constraint.Minimum != nil && constraint.Maximum != nil && *constraint.Minimum > *constraint.Maximum {
			return nil, ErrInvalidCollection
		}
		if constraint.Minimum != nil {
			value := *constraint.Minimum
			constraint.Minimum = &value
		}
		if constraint.Maximum != nil {
			value := *constraint.Maximum
			constraint.Maximum = &value
		}
	}
	return owned, nil
}

func validateDocumentConstraints(fields map[string]any, constraints []FieldConstraint) error {
	for _, constraint := range constraints {
		value, exists := fields[constraint.Field]
		if !exists {
			if constraint.Required {
				return ErrConstraintViolation
			}
			continue
		}
		valid := false
		switch constraint.Type {
		case FieldString:
			_, valid = value.(string)
		case FieldNumber:
			// decodeObject has already validated JSON syntax and retained numbers
			// as json.Number. Avoid float64 conversion here: valid JSON numbers can
			// exceed float64's range or precision without becoming invalid JSON.
			number, isNumber := value.(json.Number)
			valid = isNumber
			if valid && (constraint.Minimum != nil || constraint.Maximum != nil) {
				integer, err := number.Int64()
				valid = err == nil &&
					(constraint.Minimum == nil || integer >= *constraint.Minimum) &&
					(constraint.Maximum == nil || integer <= *constraint.Maximum)
			}
		case FieldBoolean:
			_, valid = value.(bool)
		case FieldObject:
			_, valid = value.(map[string]any)
		case FieldArray:
			_, valid = value.([]any)
		case FieldNull:
			valid = value == nil
		}
		if !valid {
			return ErrConstraintViolation
		}
	}
	return nil
}

func validateCollectionDocuments(tx storage.ReadTx, collection *Collection) error {
	uniqueValues := make(map[string]string)
	prefix := documentPrefix(collection.name)
	_, err := tx.ScanAllEach(prefix, storage.MaxLiveKeys, func(key string, value []byte) error {
		id := strings.TrimPrefix(key, prefix)
		if !validIdentifier(id) || key != documentKey(collection.name, id) {
			return storage.ErrCorrupt
		}
		fields, _, err := decodeObject(value)
		if err != nil {
			return storage.ErrCorrupt
		}
		if err := validateDocumentConstraints(fields, collection.constraints); err != nil {
			return err
		}
		values, err := collection.indexValues(fields)
		if err != nil {
			return storage.ErrCorrupt
		}
		for field, value := range values {
			if !collection.byField[field].Unique {
				continue
			}
			uniqueKey := field + "/" + value
			if owner, exists := uniqueValues[uniqueKey]; exists && owner != id {
				return storage.ErrCorrupt
			}
			uniqueValues[uniqueKey] = id
		}
		return nil
	})
	return err
}

// Put inserts or replaces a document and updates all indexes atomically.
// transactionID must be stable for a logical request and unique across
// collection operations in the same store.
func (c *Collection) Put(transactionID, documentID string, raw json.RawMessage) (storage.Receipt, error) {
	return c.Apply(transactionID, []Operation{{ID: documentID, Data: raw}})
}

// PutWithTTL atomically stores a document and its expiration metadata. The
// document becomes invisible at ExpiresAt; DeleteExpired performs physical
// cleanup without discarding its monotone version tombstone.
func (c *Collection) PutWithTTL(transactionID, documentID string, raw json.RawMessage, expiresAt time.Time) (storage.Receipt, error) {
	expiresAt = expiresAt.UTC()
	return c.Apply(transactionID, []Operation{{ID: documentID, Data: raw, ExpiresAt: &expiresAt}})
}

// Delete removes a document and all index references in one durable commit.
func (c *Collection) Delete(transactionID, documentID string) (storage.Receipt, error) {
	return c.Apply(transactionID, []Operation{{ID: documentID, Delete: true}})
}

// DeleteExpired removes at most two expired documents in one bounded atomic
// transaction. The small cap guarantees the generated index/document/TTL
// mutations stay below the WAL's 256-mutation transaction limit even when all
// 32 declared indexes apply. A concurrent document update is rejected by its
// expected version and can be retried with a new transaction ID.
func (c *Collection) DeleteExpired(transactionID string, limit int) (int, error) {
	return c.deleteExpiredAt(transactionID, time.Now().UTC(), limit)
}

func (c *Collection) deleteExpiredAt(transactionID string, now time.Time, limit int) (int, error) {
	if c == nil || transactionID == "" || now.IsZero() || limit < 1 || limit > 2 {
		return 0, ErrInvalidCollection
	}
	now = now.UTC()
	operations := make([]Operation, 0, limit)
	err := c.store.View(func(tx storage.ReadTx) error {
		prefix, after := expirationPrefix(c.name), ""
		for len(operations) < limit {
			entries, next, more, err := tx.Scan(prefix, after, 1000)
			if err != nil {
				return err
			}
			for _, entry := range entries {
				rest := strings.TrimPrefix(entry.Key, prefix)
				if !validIdentifier(rest) {
					return storage.ErrCorrupt
				}
				if _, exists := tx.Get(documentKey(c.name, rest)); !exists {
					return storage.ErrCorrupt
				}
				expiresAt, err := parseExpiration(entry.Value)
				if err != nil {
					return err
				}
				if expiresAt.After(now) {
					continue
				}
				version, err := readVersion(tx, c.name, rest)
				if err != nil {
					return err
				}
				expected := version
				operations = append(operations, Operation{ID: rest, Delete: true, ExpectedVersion: &expected})
				if len(operations) == limit {
					return nil
				}
			}
			if !more {
				return nil
			}
			if next == "" || next <= after {
				return storage.ErrCorrupt
			}
			after = next
		}
		return nil
	})
	if err != nil || len(operations) == 0 {
		return 0, err
	}
	if _, err := c.Apply(transactionID, operations); err != nil {
		return 0, err
	}
	return len(operations), nil
}

// Apply atomically inserts, replaces, and deletes up to maxBatchOperations
// documents. Unique indexes are validated against the final batch state,
// allowing safe swaps of unique values within one commit.
func (c *Collection) Apply(transactionID string, operations []Operation) (storage.Receipt, error) {
	if c == nil || transactionID == "" || len(operations) == 0 || len(operations) > maxBatchOperations {
		return storage.Receipt{}, ErrInvalidCollection
	}
	owned := make([]Operation, len(operations))
	seenIDs := make(map[string]struct{}, len(operations))
	for i, operation := range operations {
		if !validIdentifier(operation.ID) || (operation.Delete && (len(operation.Data) != 0 || operation.ExpiresAt != nil)) || (!operation.Delete && (len(operation.Data) == 0 || len(operation.Data) > 1<<20)) {
			return storage.Receipt{}, ErrInvalidCollection
		}
		if _, duplicate := seenIDs[operation.ID]; duplicate {
			return storage.Receipt{}, ErrInvalidCollection
		}
		seenIDs[operation.ID] = struct{}{}
		owned[i] = operation
		if operation.ExpectedVersion != nil {
			expected := *operation.ExpectedVersion
			owned[i].ExpectedVersion = &expected
		}
		if operation.ExpiresAt != nil {
			expiresAt := operation.ExpiresAt.UTC()
			if expiresAt.Year() < 1 || expiresAt.Year() > 9999 {
				return storage.Receipt{}, ErrInvalidCollection
			}
			owned[i].ExpiresAt = &expiresAt
		}
		if !operation.Delete {
			fields, canonical, err := decodeObject(operation.Data)
			if err != nil {
				return storage.Receipt{}, err
			}
			if _, err := c.indexValues(fields); err != nil {
				return storage.Receipt{}, err
			}
			owned[i].Data = canonical
		}
	}
	sort.Slice(owned, func(i, j int) bool { return owned[i].ID < owned[j].ID })
	request, _ := json.Marshal(struct {
		Operation string      `json:"operation"`
		Name      string      `json:"name"`
		Writes    []Operation `json:"writes"`
	}{"apply", c.name, owned})
	digest := sha256.Sum256(request)
	return c.store.Transact(transactionID, hex.EncodeToString(digest[:]), func(tx storage.ReadTx) ([]storage.Mutation, error) {
		return c.applyPrepared(tx, owned, time.Now().UTC())
	})
}

func (c *Collection) applyPrepared(tx storage.ReadTx, owned []Operation, now time.Time) ([]storage.Mutation, error) {
	persistedSchema, exists := tx.Get(schemaKey(c.name))
	if !exists || !bytes.Equal(persistedSchema, c.schemaBytes) {
		return nil, ErrSchemaMismatch
	}
	type staged struct {
		operation Operation
		oldValues map[string]string
		newValues map[string]string
		version   uint64
		exists    bool
	}
	stagedWrites := make([]staged, 0, len(owned))
	affected := make(map[string]struct{}, len(owned))
	newUnique := make(map[string]string)
	for _, operation := range owned {
		if operation.ExpiresAt != nil && !operation.ExpiresAt.After(now) {
			return nil, ErrInvalidCollection
		}
		affected[operation.ID] = struct{}{}
		item := staged{operation: operation}
		if old, exists := tx.Get(documentKey(c.name, operation.ID)); exists {
			item.exists = true
			if _, _, err := readExpiration(tx, c.name, operation.ID); err != nil {
				return nil, err
			}
			version, err := readVersion(tx, c.name, operation.ID)
			if err != nil {
				return nil, err
			}
			if operation.ExpectedVersion != nil && *operation.ExpectedVersion != version {
				return nil, ErrVersionConflict
			}
			if version == ^uint64(0) {
				return nil, ErrVersionOverflow
			}
			item.version = version
			oldFields, _, err := decodeObject(old)
			if err != nil {
				return nil, storage.ErrCorrupt
			}
			item.oldValues, err = c.indexValues(oldFields)
			if err != nil {
				return nil, storage.ErrCorrupt
			}
		} else {
			if _, staleExpiration := tx.Get(expirationKey(c.name, operation.ID)); staleExpiration {
				return nil, storage.ErrCorrupt
			}
			version, err := readTombstoneVersion(tx, c.name, operation.ID)
			if err != nil {
				return nil, err
			}
			item.version = version
			if operation.Delete {
				return nil, ErrDocumentNotFound
			}
			if operation.ExpectedVersion != nil && *operation.ExpectedVersion != item.version {
				return nil, ErrVersionConflict
			}
			if item.version == ^uint64(0) {
				return nil, ErrVersionOverflow
			}
		}
		if !operation.Delete {
			fields, _, _ := decodeObject(operation.Data)
			if err := validateDocumentConstraints(fields, c.constraints); err != nil {
				return nil, err
			}
			var err error
			item.newValues, err = c.indexValues(fields)
			if err != nil {
				return nil, err
			}
			for field, value := range item.newValues {
				if !c.byField[field].Unique {
					continue
				}
				uniqueID := field + "/" + value
				if owner, exists := newUnique[uniqueID]; exists && owner != operation.ID {
					return nil, ErrDuplicateValue
				}
				newUnique[uniqueID] = operation.ID
			}
		}
		stagedWrites = append(stagedWrites, item)
	}
	for _, item := range stagedWrites {
		for field, value := range item.newValues {
			if !c.byField[field].Unique {
				continue
			}
			owner, exists := tx.Get(uniqueKey(c.name, field, value))
			if !exists || string(owner) == item.operation.ID {
				continue
			}
			ownerExpired, err := isExpiredAt(tx, c.name, string(owner), now)
			if err != nil {
				return nil, err
			}
			if ownerExpired {
				continue
			}
			if _, willChangeOwner := affected[string(owner)]; !willChangeOwner {
				return nil, ErrDuplicateValue
			}
		}
	}
	mutations := make([]storage.Mutation, 0, len(stagedWrites)*(1+len(c.indexes)*4))
	for _, item := range stagedWrites {
		if !item.exists {
			continue
		}
		removed, err := c.removeIndexMutations(tx, item.operation.ID, item.oldValues, now)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		mutations = append(mutations, removed...)
		mutations = append(mutations, storage.Mutation{Key: documentKey(c.name, item.operation.ID), Delete: true})
		mutations = append(mutations, storage.Mutation{Key: versionKey(c.name, item.operation.ID), Value: []byte(strconv.FormatUint(item.version+1, 10))})
	}
	for _, item := range stagedWrites {
		if item.operation.Delete {
			continue
		}
		for field, value := range item.newValues {
			added, err := c.addIndexMutations(item.operation.ID, field, value)
			if err != nil {
				return nil, err
			}
			mutations = append(mutations, added...)
		}
		mutations = append(mutations, storage.Mutation{Key: documentKey(c.name, item.operation.ID), Value: item.operation.Data})
		version := item.version + 1
		mutations = append(mutations, storage.Mutation{Key: versionKey(c.name, item.operation.ID), Value: []byte(strconv.FormatUint(version, 10))})
	}
	for _, item := range stagedWrites {
		key := expirationKey(c.name, item.operation.ID)
		if item.operation.ExpiresAt == nil {
			if _, exists := tx.Get(key); exists {
				mutations = append(mutations, storage.Mutation{Key: key, Delete: true})
			}
			continue
		}
		mutations = append(mutations, storage.Mutation{Key: key, Value: []byte(item.operation.ExpiresAt.Format(time.RFC3339Nano))})
	}
	if len(mutations) > maxBatchOperations {
		return nil, storage.ErrLimit
	}
	return mutations, nil
}

// Get returns a defensive copy of a document.
func (c *Collection) Get(documentID string) (Document, bool, error) {
	return c.getAt(documentID, time.Now().UTC())
}

func (c *Collection) getAt(documentID string, now time.Time) (Document, bool, error) {
	if c == nil || !validIdentifier(documentID) {
		return Document{}, false, ErrInvalidCollection
	}
	var document Document
	err := c.store.View(func(tx storage.ReadTx) error {
		value, ok := tx.Get(documentKey(c.name, documentID))
		if !ok {
			return nil
		}
		expiresAt, hasExpiration, err := readExpiration(tx, c.name, documentID)
		if err != nil {
			return err
		}
		if hasExpiration && !expiresAt.After(now) {
			return nil
		}
		version, err := readVersion(tx, c.name, documentID)
		if err != nil {
			return err
		}
		document = Document{ID: documentID, Data: json.RawMessage(value), Version: version}
		if hasExpiration {
			document.ExpiresAt = &expiresAt
		}
		return nil
	})
	return document, document.Data != nil, err
}

// CompareAndSwap replaces a document only when its current version equals
// expectedVersion. Version zero means the document must not exist. The
// document, version, and indexes share one durable transaction.
func (c *Collection) CompareAndSwap(transactionID, documentID string, expectedVersion uint64, raw json.RawMessage) (storage.Receipt, error) {
	return c.Apply(transactionID, []Operation{{ID: documentID, Data: raw, ExpectedVersion: &expectedVersion}})
}

// Find returns documents matching an indexed scalar field in one consistent
// read view. Results are ordered by document ID and capped at maxCollectionPage.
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
	now := time.Now().UTC()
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
			expiresAt, hasExpiration, err := readExpiration(tx, c.name, id)
			if err != nil {
				return err
			}
			if hasExpiration && !expiresAt.After(now) {
				continue
			}
			version, err := readVersion(tx, c.name, id)
			if err != nil {
				return err
			}
			document := Document{ID: id, Data: json.RawMessage(data), Version: version}
			if hasExpiration {
				document.ExpiresAt = &expiresAt
			}
			result = append(result, document)
		}
		return nil
	})
	return result, err
}

// FindRange returns documents ordered by the selected range-index value and
// then document ID. Results are read from one consistent view and bounded to
// 1,000 matching documents; larger result sets fail instead of being partial.
func (c *Collection) FindRange(field string, lower, upper *RangeBound) ([]Document, error) {
	if c == nil {
		return nil, ErrInvalidCollection
	}
	index, ok := c.byField[field]
	if !ok || !index.Range {
		return nil, ErrInvalidCollection
	}
	var lowerKey, upperKey string
	var err error
	if lower != nil {
		lowerKey, err = orderedScalar(lower.Value)
		if err != nil {
			return nil, err
		}
	}
	if upper != nil {
		upperKey, err = orderedScalar(upper.Value)
		if err != nil {
			return nil, err
		}
	}
	if lower != nil && upper != nil && lowerKey > upperKey {
		return nil, ErrInvalidCollection
	}
	var result []Document
	now := time.Now().UTC()
	err = c.store.View(func(tx storage.ReadTx) error {
		result = make([]Document, 0)
		prefix, after := rangeIndexPrefix(c.name, field), ""
		for {
			entries, next, more, err := tx.Scan(prefix, after, 1000)
			if err != nil {
				return err
			}
			for _, entry := range entries {
				rest := strings.TrimPrefix(entry.Key, prefix)
				separator := strings.LastIndexByte(rest, '/')
				if separator <= 0 || separator == len(rest)-1 {
					return storage.ErrCorrupt
				}
				valueKey, id := rest[:separator], rest[separator+1:]
				if !validIdentifier(id) || string(entry.Value) != id {
					return storage.ErrCorrupt
				}
				if lower != nil && (valueKey < lowerKey || (!lower.Inclusive && valueKey == lowerKey)) {
					continue
				}
				if upper != nil && (valueKey > upperKey || (!upper.Inclusive && valueKey == upperKey)) {
					continue
				}
				data, exists := tx.Get(documentKey(c.name, id))
				if !exists {
					return storage.ErrCorrupt
				}
				expiresAt, hasExpiration, err := readExpiration(tx, c.name, id)
				if err != nil {
					return err
				}
				if hasExpiration && !expiresAt.After(now) {
					continue
				}
				fields, _, err := decodeObject(data)
				if err != nil {
					return storage.ErrCorrupt
				}
				fieldValue, exists := fields[field]
				if !exists {
					return storage.ErrCorrupt
				}
				actualKey, err := orderedScalar(fieldValue)
				if err != nil || actualKey != valueKey {
					return storage.ErrCorrupt
				}
				version, err := readVersion(tx, c.name, id)
				if err != nil {
					return err
				}
				document := Document{ID: id, Data: json.RawMessage(data), Version: version}
				if hasExpiration {
					document.ExpiresAt = &expiresAt
				}
				result = append(result, document)
				if len(result) > 1000 {
					return storage.ErrLimit
				}
			}
			if !more {
				return nil
			}
			if next == "" || next <= after {
				return storage.ErrCorrupt
			}
			after = next
		}
	})
	if err != nil {
		return nil, err
	}
	return result, nil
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
		if index.Range {
			if _, err := orderedScalar(value); err != nil {
				return nil, fmt.Errorf("range index field %q: %w", index.Field, err)
			}
		}
		values[index.Field] = encoded
	}
	return values, nil
}

func (c *Collection) addIndexMutations(id, field, value string) ([]storage.Mutation, error) {
	mutations := []storage.Mutation{{Key: indexPrefix(c.name, field, value) + id, Value: []byte(id)}}
	if c.byField[field].Unique {
		mutations = append(mutations, storage.Mutation{Key: uniqueKey(c.name, field, value), Value: []byte(id)})
	}
	if c.byField[field].Range {
		ordered, err := orderedFromEncoded(value)
		if err != nil {
			return nil, err
		}
		mutations = append(mutations, storage.Mutation{Key: rangeIndexPrefix(c.name, field) + ordered + "/" + id, Value: []byte(id)})
	}
	return mutations, nil
}

func (c *Collection) removeIndexMutations(tx storage.ReadTx, id string, values map[string]string, now time.Time) ([]storage.Mutation, error) {
	mutations := make([]storage.Mutation, 0, len(values)*2)
	for field, value := range values {
		mutations = append(mutations, storage.Mutation{Key: indexPrefix(c.name, field, value) + id, Delete: true})
		if c.byField[field].Unique {
			key := uniqueKey(c.name, field, value)
			owner, exists := tx.Get(key)
			if exists && string(owner) == id {
				mutations = append(mutations, storage.Mutation{Key: key, Delete: true})
			} else {
				expired, err := isExpiredAt(tx, c.name, id, now)
				if err != nil || !expired {
					return nil, storage.ErrCorrupt
				}
			}
		}
		if c.byField[field].Range {
			ordered, err := orderedFromEncoded(value)
			if err != nil {
				return nil, err
			}
			mutations = append(mutations, storage.Mutation{Key: rangeIndexPrefix(c.name, field) + ordered + "/" + id, Delete: true})
		}
	}
	return mutations, nil
}

func decodeObject(raw []byte) (map[string]any, []byte, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	value, err := decodeJSONValue(decoder, 0)
	if err != nil {
		return nil, nil, ErrInvalidCollection
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return nil, nil, ErrInvalidCollection
	}
	fields, ok := value.(map[string]any)
	if !ok || fields == nil {
		return nil, nil, ErrInvalidCollection
	}
	canonical, err := json.Marshal(fields)
	if err != nil || len(canonical) > 1<<20 {
		return nil, nil, ErrInvalidCollection
	}
	return fields, canonical, nil
}

func decodeJSONValue(decoder *json.Decoder, depth int) (any, error) {
	if depth > 128 {
		return nil, ErrInvalidCollection
	}
	token, err := decoder.Token()
	if err != nil {
		return nil, err
	}
	delimiter, isDelimiter := token.(json.Delim)
	if !isDelimiter {
		return token, nil
	}
	switch delimiter {
	case '{':
		object := make(map[string]any)
		for decoder.More() {
			key, err := decoder.Token()
			if err != nil {
				return nil, err
			}
			name, ok := key.(string)
			if !ok {
				return nil, ErrInvalidCollection
			}
			if _, duplicate := object[name]; duplicate {
				return nil, ErrInvalidCollection
			}
			value, err := decodeJSONValue(decoder, depth+1)
			if err != nil {
				return nil, err
			}
			object[name] = value
		}
		close, err := decoder.Token()
		if err != nil || close != json.Delim('}') {
			return nil, ErrInvalidCollection
		}
		return object, nil
	case '[':
		array := make([]any, 0)
		for decoder.More() {
			value, err := decodeJSONValue(decoder, depth+1)
			if err != nil {
				return nil, err
			}
			array = append(array, value)
		}
		close, err := decoder.Token()
		if err != nil || close != json.Delim(']') {
			return nil, ErrInvalidCollection
		}
		return array, nil
	default:
		return nil, ErrInvalidCollection
	}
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

func orderedFromEncoded(encoded string) (string, error) {
	raw, err := hex.DecodeString(encoded)
	if err != nil {
		return "", ErrInvalidCollection
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value any
	if decoder.Decode(&value) != nil || decoder.Decode(new(any)) != io.EOF {
		return "", ErrInvalidCollection
	}
	return orderedScalar(value)
}

// orderedScalar produces lexically sortable keys. Cross-type ordering is
// boolean < integer < string; integers are signed int64; strings use UTF-8 byte
// ordering. Floating-point and out-of-range JSON numbers are rejected.
func orderedScalar(value any) (string, error) {
	switch typed := value.(type) {
	case bool:
		if typed {
			return "1", nil
		}
		return "0", nil
	case json.Number:
		integer, err := typed.Int64()
		if err != nil {
			return "", ErrInvalidCollection
		}
		return "2" + fmt.Sprintf("%016x", uint64(integer)^(uint64(1)<<63)), nil
	case string:
		return "3" + hex.EncodeToString([]byte(typed)) + "!", nil
	default:
		return "", ErrInvalidCollection
	}
}

func schemaKey(name string) string { return "_schema/collection/" + name }
func schemaTransactionIDAtomic(name string) string {
	digest := sha256.Sum256([]byte(name))
	return "collection-schema-atomic:" + hex.EncodeToString(digest[:])
}
func schemaTransactionIDV2(name string) string {
	digest := sha256.Sum256([]byte(name))
	return "collection-schema-v2:" + hex.EncodeToString(digest[:])
}

func decodeSchema(name string, encoded []byte) (schema, error) {
	if len(encoded) == 0 || len(encoded) > maxSchemaBytes {
		return schema{}, ErrSchemaMismatch
	}
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.DisallowUnknownFields()
	var definition schema
	if decoder.Decode(&definition) != nil || decoder.Decode(new(any)) != io.EOF ||
		definition.Version == 0 || definition.Name != name || len(definition.Indexes) > maxIndexes {
		return schema{}, ErrSchemaMismatch
	}
	collection, err := newCollectionWithSchema(nil, name, definition.Indexes, definition.Constraints, definition.Version)
	if err != nil || !bytes.Equal(collection.schemaBytes, encoded) {
		return schema{}, ErrSchemaMismatch
	}
	return definition, nil
}

func documentKey(name, id string) string { return "_doc/" + name + "/" + id }
func indexPrefix(name, field, value string) string {
	return "_idx/" + name + "/" + field + "/" + value + "/"
}
func rangeIndexPrefix(name, field string) string { return "_rng/" + name + "/" + field + "/" }
func uniqueKey(name, field, value string) string {
	return "_uniq/" + name + "/" + field + "/" + value
}

func versionKey(name, id string) string    { return "_ver/" + name + "/" + id }
func expirationKey(name, id string) string { return "_ttl/" + name + "/" + id }
func expirationPrefix(name string) string  { return "_ttl/" + name + "/" }

func isExpiredAt(tx storage.ReadTx, name, id string, now time.Time) (bool, error) {
	expiresAt, exists, err := readExpiration(tx, name, id)
	if err != nil {
		return false, err
	}
	return exists && !expiresAt.After(now), nil
}

func readExpiration(tx storage.ReadTx, name, id string) (time.Time, bool, error) {
	encoded, exists := tx.Get(expirationKey(name, id))
	if !exists {
		return time.Time{}, false, nil
	}
	expiresAt, err := parseExpiration(encoded)
	return expiresAt, true, err
}

func parseExpiration(encoded []byte) (time.Time, error) {
	expiresAt, err := time.Parse(time.RFC3339Nano, string(encoded))
	if err != nil || expiresAt.Year() < 1 || expiresAt.Year() > 9999 {
		return time.Time{}, storage.ErrCorrupt
	}
	return expiresAt.UTC(), nil
}

func readVersion(tx storage.ReadTx, name, id string) (uint64, error) {
	encoded, exists := tx.Get(versionKey(name, id))
	if !exists {
		// Documents written before version metadata was introduced read as v1.
		return 1, nil
	}
	return parseVersion(encoded)
}

func readTombstoneVersion(tx storage.ReadTx, name, id string) (uint64, error) {
	encoded, exists := tx.Get(versionKey(name, id))
	if !exists {
		return 0, nil
	}
	return parseVersion(encoded)
}

func parseVersion(encoded []byte) (uint64, error) {
	version, err := strconv.ParseUint(string(encoded), 10, 64)
	if err != nil || version == 0 {
		return 0, storage.ErrCorrupt
	}
	return version, nil
}
