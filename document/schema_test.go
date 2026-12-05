package document

import (
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

func TestConstrainedSchemaPersistsEnforcesAndFailsClosedForLegacyOpen(t *testing.T) {
	store, path := openTestStore(t)
	indexes := []Index{{Field: "name", Unique: true}}
	constraints := []FieldConstraint{{Field: "name", Type: FieldString, Required: true},
		{Field: "score", Type: FieldNumber}}
	users, err := OpenWithConstraints(store, "users", indexes, constraints)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := users.Put("valid", "u1", json.RawMessage(`{"name":"Alice","score":2.5}`)); err != nil {
		t.Fatalf("valid document: %v", err)
	}
	for i, value := range []string{`{"score":2}`, `{"name":7}`, `{"name":"Bob","score":true}`} {
		if _, err := users.Put(fmt.Sprintf("invalid-%d", i), "bad", json.RawMessage(value)); !errors.Is(err, ErrConstraintViolation) {
			t.Errorf("document %s error=%v, want constraint violation", value, err)
		}
	}
	if _, err := users.Put("valid-wide-number", "wide-number", json.RawMessage(`{"name":"Eve","score":1e9999}`)); err != nil {
		t.Fatalf("valid JSON number outside float64 range rejected: %v", err)
	}
	if _, found, err := users.Get("bad"); err != nil || found {
		t.Fatalf("invalid document was persisted: found=%v err=%v", found, err)
	}
	if _, err := Open(store, "users", indexes); !errors.Is(err, ErrSchemaMismatch) {
		t.Fatalf("unconstrained open error=%v, want schema mismatch", err)
	}
	if stats, err := VerifyAllIndexes(store); err != nil || stats.Collections != 1 || stats.Documents != 2 {
		t.Fatalf("constrained integrity stats=%+v err=%v", stats, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := storage.Open(path, testDocumentKey())
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	users, err = OpenWithConstraints(reopened, "users", indexes, constraints)
	if err != nil {
		t.Fatalf("reopen constrained collection: %v", err)
	}
	if _, err := users.Put("after-reopen-invalid", "u2", json.RawMessage(`{"name":false}`)); !errors.Is(err, ErrConstraintViolation) {
		t.Fatalf("reopened constraint error=%v", err)
	}
}

func TestSchemaMigrationValidatesExistingDataAtomicallyAndInvalidatesStaleHandles(t *testing.T) {
	store, path := openTestStore(t)
	indexes := []Index{{Field: "name", Unique: true}}
	legacy, err := Open(store, "users", indexes)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := legacy.Put("old-record", "u1", json.RawMessage(`{"name":"Alice"}`)); err != nil {
		t.Fatal(err)
	}
	constraints := []FieldConstraint{{Field: "name", Type: FieldString, Required: true},
		{Field: "email", Type: FieldString, Required: true}}
	if _, err := legacy.MigrateSchema("schema-upgrade-failed", constraints); !errors.Is(err, ErrConstraintViolation) {
		t.Fatalf("migration over incompatible existing document error=%v", err)
	}
	if _, err := legacy.Put("legacy-still-open", "u2", json.RawMessage(`{"name":"Bob"}`)); err != nil {
		t.Fatalf("failed migration changed schema: %v", err)
	}
	if _, err := legacy.Put("add-required-field", "u1", json.RawMessage(`{"name":"Alice","email":"alice@example.test"}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := legacy.Put("add-required-field-2", "u2", json.RawMessage(`{"name":"Bob","email":"bob@example.test"}`)); err != nil {
		t.Fatal(err)
	}
	constrained, err := legacy.MigrateSchema("schema-upgrade", constraints)
	if err != nil {
		t.Fatalf("validated migration: %v", err)
	}
	if _, err := legacy.MigrateSchema("schema-upgrade", constraints); err != nil {
		t.Fatalf("same migration retry: %v", err)
	}
	if _, err := legacy.Put("stale-handle-write", "u3", json.RawMessage(`{"name":"Carol"}`)); !errors.Is(err, ErrSchemaMismatch) {
		t.Fatalf("stale collection handle write error=%v, want schema mismatch", err)
	}
	if _, err := constrained.Put("missing-email", "u3", json.RawMessage(`{"name":"Carol"}`)); !errors.Is(err, ErrConstraintViolation) {
		t.Fatalf("new schema validation error=%v", err)
	}
	current, err := OpenWithConstraints(store, "users", indexes, constraints)
	if err != nil {
		t.Fatalf("open migrated schema: %v", err)
	}
	nextConstraints := append(append([]FieldConstraint(nil), constraints...),
		FieldConstraint{Field: "active", Type: FieldBoolean, Required: true})
	if _, err := current.MigrateSchema("schema-upgrade-v3-failed", nextConstraints); !errors.Is(err, ErrConstraintViolation) {
		t.Fatalf("second migration over incompatible data error=%v", err)
	}
	if _, err := current.Put("complete-v3-data", "u1", json.RawMessage(`{"name":"Alice","email":"alice@example.test","active":true}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := current.Put("complete-v3-data-2", "u2", json.RawMessage(`{"name":"Bob","email":"bob@example.test","active":false}`)); err != nil {
		t.Fatal(err)
	}
	third, err := current.MigrateSchema("schema-upgrade-v3", nextConstraints)
	if err != nil {
		t.Fatalf("second validated migration: %v", err)
	}
	if _, err := OpenWithConstraints(store, "users", indexes, nextConstraints); err != nil {
		t.Fatalf("open second schema revision: %v", err)
	}
	if _, err := current.MigrateSchema("schema-upgrade-v3", constraints); !errors.Is(err, storage.ErrIdempotencyConflict) {
		t.Fatalf("reusing migration id with different schema error=%v", err)
	}
	if _, err := third.Put("schema-v3-invalid", "u3", json.RawMessage(`{"name":"Carol","email":"carol@example.test","active":"yes"}`)); !errors.Is(err, ErrConstraintViolation) {
		t.Fatalf("second schema revision constraint error=%v", err)
	}
	if _, err := VerifyAllIndexes(store); err != nil {
		t.Fatalf("verify migrated schema and indexes: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := storage.Open(path, testDocumentKey())
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	restored, err := OpenWithConstraints(reopened, "users", indexes, nextConstraints)
	if err != nil {
		t.Fatalf("reopen migrated schema after restart: %v", err)
	}
	if _, found, err := restored.Get("u1"); err != nil || !found {
		t.Fatalf("migrated document after restart: found=%v err=%v", found, err)
	}
	if _, err := restored.Put("restart-invalid", "u4", json.RawMessage(`{"name":"Dora","email":"dora@example.test","active":1}`)); !errors.Is(err, ErrConstraintViolation) {
		t.Fatalf("constraint after restart error=%v", err)
	}
}

func TestConstrainedSchemaRejectsInvalidDeclarationsAndUnregisteredBadData(t *testing.T) {
	store, _ := openTestStore(t)
	invalid := [][]FieldConstraint{
		{{Field: "bad field", Type: FieldString}},
		{{Field: "name", Type: "unknown"}},
		{{Field: "name", Type: FieldString}, {Field: "name", Type: FieldString}},
	}
	for i, constraints := range invalid {
		if _, err := OpenWithConstraints(store, "users", nil, constraints); !errors.Is(err, ErrInvalidCollection) {
			t.Errorf("invalid declaration %d error=%v", i, err)
		}
	}
	if _, err := store.Commit("seed-invalid-document", []storage.Mutation{{Key: documentKey("users", "u1"), Value: []byte(`{"name":7}`)}}); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenWithConstraints(store, "users", nil,
		[]FieldConstraint{{Field: "name", Type: FieldString, Required: true}}); !errors.Is(err, ErrConstraintViolation) {
		t.Fatalf("schema publication over invalid existing record error=%v", err)
	}
	var persisted []byte
	if err := store.View(func(tx storage.ReadTx) error {
		persisted, _ = tx.Get(schemaKey("users"))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if persisted != nil {
		t.Fatal("failed schema publication left a schema record")
	}
}

func TestNumericSchemaBoundsAreExactVersionedAndDefensivelyCopied(t *testing.T) {
	store, path := openTestStore(t)
	minimum, maximum := int64(0), int64(1_000_000)
	constraints := []FieldConstraint{{
		Field: "balance", Type: FieldNumber, Required: true,
		Minimum: &minimum, Maximum: &maximum,
	}}
	accounts, err := OpenWithConstraints(store, "accounts", nil, constraints)
	if err != nil {
		t.Fatal("open bounded account schema:", err)
	}
	if accounts.schemaVersion != 3 {
		t.Fatalf("numeric-bound schema version=%d, want 3", accounts.schemaVersion)
	}

	// Mutating caller-owned integers must not change the persisted/in-memory rule.
	minimum = -10
	if _, err := accounts.Put("reject-negative", "negative", json.RawMessage(`{"balance":-1}`)); !errors.Is(err, ErrConstraintViolation) {
		t.Fatalf("negative balance error=%v, want constraint violation", err)
	}
	maximum = 2_000_000
	if _, err := accounts.Put("reject-raised-maximum", "raised-maximum", json.RawMessage(`{"balance":1000001}`)); !errors.Is(err, ErrConstraintViolation) {
		t.Fatalf("mutated caller maximum error=%v, want constraint violation", err)
	}
	minimum = 0
	maximum = 1_000_000
	for _, value := range []string{"0", "1000000"} {
		if _, err := accounts.Put("valid-"+value, "valid-"+value, json.RawMessage(`{"balance":`+value+`}`)); err != nil {
			t.Errorf("inclusive boundary %s rejected: %v", value, err)
		}
	}
	for i, value := range []string{"-1", "1000001", "1.5", "1e9999", "9223372036854775808"} {
		if _, err := accounts.Put(fmt.Sprintf("reject-%d", i), fmt.Sprintf("invalid-%d", i), json.RawMessage(`{"balance":`+value+`}`)); !errors.Is(err, ErrConstraintViolation) {
			t.Errorf("out-of-range balance %s error=%v, want constraint violation", value, err)
		}
	}

	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := storage.Open(path, testDocumentKey())
	if err != nil {
		t.Fatal("reopen bounded account store:", err)
	}
	defer reopened.Close()
	accounts, err = OpenWithConstraints(reopened, "accounts", nil, constraints)
	if err != nil {
		t.Fatal("reopen versioned bounds:", err)
	}
	if _, err := accounts.Put("after-restart-invalid", "after-restart", json.RawMessage(`{"balance":-2}`)); !errors.Is(err, ErrConstraintViolation) {
		t.Fatalf("reopened numeric-bound error=%v, want constraint violation", err)
	}
}

func TestNumericSchemaBoundsRequireValidVersionAndMigration(t *testing.T) {
	store, _ := openTestStore(t)
	minimum, maximum := int64(0), int64(50)
	validBounds := []FieldConstraint{{Field: "balance", Type: FieldNumber, Minimum: &minimum, Maximum: &maximum}}
	if _, err := newCollectionWithSchema(store, "accounts", nil, validBounds, 2); !errors.Is(err, ErrInvalidCollection) {
		t.Fatalf("version-2 numeric bounds error=%v, want invalid collection", err)
	}
	maxVersion, err := newCollectionWithSchema(store, "versioned", nil, nil, ^uint16(0))
	if err != nil {
		t.Fatal("construct maximum supported schema version:", err)
	}
	if _, err := maxVersion.MigrateSchema("schema-version-overflow", validBounds); !errors.Is(err, ErrInvalidCollection) {
		t.Fatalf("schema version overflow error=%v, want invalid collection", err)
	}
	invalid := [][]FieldConstraint{
		{{Field: "name", Type: FieldString, Minimum: &minimum}},
		{{Field: "balance", Type: FieldNumber, Minimum: &maximum, Maximum: &minimum}},
	}
	for i, constraints := range invalid {
		if _, err := OpenWithConstraints(store, "accounts", nil, constraints); !errors.Is(err, ErrInvalidCollection) {
			t.Errorf("invalid numeric-bound declaration %d error=%v", i, err)
		}
	}

	legacy, err := OpenWithConstraints(store, "accounts", nil,
		[]FieldConstraint{{Field: "balance", Type: FieldNumber, Required: true}})
	if err != nil {
		t.Fatal("open version-2 numeric schema:", err)
	}
	if _, err := legacy.Put("seed-balance", "wallet", json.RawMessage(`{"balance":25}`)); err != nil {
		t.Fatal("seed in-range balance:", err)
	}
	bounded, err := legacy.MigrateSchema("bound-existing-balance", validBounds)
	if err != nil {
		t.Fatal("migrate schema to numeric bounds:", err)
	}
	if bounded.schemaVersion != 3 {
		t.Fatalf("migrated numeric-bound schema version=%d, want 3", bounded.schemaVersion)
	}
	if _, err := bounded.Put("reject-after-migration", "negative-wallet", json.RawMessage(`{"balance":-1}`)); !errors.Is(err, ErrConstraintViolation) {
		t.Fatalf("migrated bound error=%v, want constraint violation", err)
	}
}

func TestCollectionOpenRejectsOversizedPersistedSchema(t *testing.T) {
	store, _ := openTestStore(t)
	if _, err := store.Commit("seed-oversized-schema", []storage.Mutation{{
		Key: schemaKey("users"), Value: make([]byte, maxSchemaBytes+1),
	}}); err != nil {
		t.Fatal("seed oversized schema record:", err)
	}
	if _, err := Open(store, "users", nil); !errors.Is(err, ErrSchemaMismatch) {
		t.Fatalf("open oversized persisted schema error=%v, want schema mismatch", err)
	}
}

func TestDecodeObjectSinglePassPreservesNestedValuesAndRejectsDuplicateKeys(t *testing.T) {
	fields, _, err := decodeObject([]byte(`{"number":1e9999,"nested":{"items":[true,null,"value"]}}`))
	if err != nil {
		t.Fatalf("decode valid nested object: %v", err)
	}
	if number, ok := fields["number"].(json.Number); !ok || number != "1e9999" {
		t.Fatalf("large JSON number=%v (%T), want original json.Number", fields["number"], fields["number"])
	}
	nested, ok := fields["nested"].(map[string]any)
	if !ok {
		t.Fatalf("nested value=%T, want map", fields["nested"])
	}
	items, ok := nested["items"].([]any)
	if !ok || len(items) != 3 || items[0] != true || items[1] != nil || items[2] != "value" {
		t.Fatalf("nested array=%#v, want [true, nil, value]", nested["items"])
	}

	for _, encoded := range []string{
		`{"duplicate":1,"duplicate":2}`,
		`{"outer":{"duplicate":1,"duplicate":2}}`,
		`{"a":1,"\u0061":2}`,
		`[]`,
		`{"valid":true} false`,
	} {
		if _, _, err := decodeObject([]byte(encoded)); !errors.Is(err, ErrInvalidCollection) {
			t.Errorf("decode invalid object %s error=%v, want ErrInvalidCollection", encoded, err)
		}
	}
	maximumDepth := `{"nested":` + strings.Repeat("[", 127) + "0" + strings.Repeat("]", 127) + "}"
	if _, _, err := decodeObject([]byte(maximumDepth)); err != nil {
		t.Fatalf("maximum supported JSON nesting rejected: %v", err)
	}
	excessiveDepth := `{"nested":` + strings.Repeat("[", 128) + "0" + strings.Repeat("]", 128) + "}"
	if _, _, err := decodeObject([]byte(excessiveDepth)); !errors.Is(err, ErrInvalidCollection) {
		t.Fatalf("excessive JSON nesting error=%v, want ErrInvalidCollection", err)
	}
}

func TestSchemaMigrationCanRemoveAllConstraintsAndReopenAfterRestart(t *testing.T) {
	store, path := openTestStore(t)
	collection, err := OpenWithConstraints(store, "entries", nil,
		[]FieldConstraint{{Field: "label", Type: FieldString, Required: true}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := collection.Put("seed", "e1", json.RawMessage(`{"label":"kept"}`)); err != nil {
		t.Fatal(err)
	}
	unconstrained, err := collection.MigrateSchema("remove-all-field-constraints", nil)
	if err != nil {
		t.Fatalf("remove all constraints: %v", err)
	}
	if _, err := unconstrained.Put("optional-label", "e2", json.RawMessage(`{"other":true}`)); err != nil {
		t.Fatalf("write under empty constraint set: %v", err)
	}
	if _, err := OpenWithConstraints(store, "entries", nil, nil); err != nil {
		t.Fatalf("reopen versioned empty constraint set: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := storage.Open(path, testDocumentKey())
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if _, err := OpenWithConstraints(reopened, "entries", nil, nil); err != nil {
		t.Fatalf("reopen empty constraint set after restart: %v", err)
	}
	legacyEntryPoint, err := Open(reopened, "entries", nil)
	if err != nil {
		t.Fatalf("legacy open of unconstrained migrated schema: %v", err)
	}
	if _, found, err := legacyEntryPoint.Get("e2"); err != nil || !found {
		t.Fatalf("restored document: found=%v err=%v", found, err)
	}
}

func TestConstrainedSchemaRegistrationMapsConcurrentIdempotencyConflict(t *testing.T) {
	store, _ := openTestStore(t)
	name := "users"
	// A competing initializer with a different schema can win this reserved
	// transaction ID after both callers observed the collection as absent.
	// Seed that durable receipt directly to deterministically exercise the
	// loser’s response without relying on scheduler timing.
	if _, err := store.Commit(schemaTransactionIDV2(name), []storage.Mutation{{
		Key: "synthetic/competing-schema", Value: []byte("other schema"),
	}}); err != nil {
		t.Fatal("seed competing schema receipt:", err)
	}
	_, err := OpenWithConstraints(store, name, nil,
		[]FieldConstraint{{Field: "name", Type: FieldString, Required: true}})
	if !errors.Is(err, ErrSchemaMismatch) {
		t.Fatalf("conflicting initial schema error=%v, want ErrSchemaMismatch", err)
	}
	var persisted []byte
	if err := store.View(func(tx storage.ReadTx) error {
		persisted, _ = tx.Get(schemaKey(name))
		return nil
	}); err != nil {
		t.Fatal("read schema after rejected registration:", err)
	}
	if persisted != nil {
		t.Fatal("conflicting schema registration published a schema")
	}
}

func TestConstrainedSchemaValidationSpansMoreThan64ScanPages(t *testing.T) {
	store, _ := openTestStore(t)
	const documentCount = 65_001 // 65 pages; the previous tracker cap was 64.
	const batchSize = 256
	for start, batch := 0, 0; start < documentCount; batch++ {
		end := min(start+batchSize, documentCount)
		mutations := make([]storage.Mutation, 0, end-start)
		for index := start; index < end; index++ {
			id := fmt.Sprintf("record-%05d", index)
			mutations = append(mutations, storage.Mutation{
				Key: documentKey("users", id), Value: []byte(`{"name":"Alice"}`),
			})
		}
		if _, err := store.Commit(fmt.Sprintf("seed-schema-page-%04d", batch), mutations); err != nil {
			t.Fatalf("seed records %d-%d: %v", start, end, err)
		}
		start = end
	}

	collection, err := OpenWithConstraints(store, "users", nil,
		[]FieldConstraint{{Field: "name", Type: FieldString, Required: true}})
	if err != nil {
		t.Fatalf("validate and publish schema across %d documents: %v", documentCount, err)
	}
	if stats, err := VerifyAllIndexes(store); err != nil || stats.Documents != documentCount {
		t.Fatalf("large collection integrity stats=%+v err=%v", stats, err)
	}
	if _, err := collection.Put("after-large-schema", "record-new", json.RawMessage(`{"name":"Bob"}`)); err != nil {
		t.Fatalf("write under published schema: %v", err)
	}
}

func TestConstrainedSchemaSurvivesStandaloneBackupAndRestore(t *testing.T) {
	store, _ := openTestStore(t)
	indexes := []Index{{Field: "account", Unique: true}}
	constraints := []FieldConstraint{
		{Field: "account", Type: FieldString, Required: true},
		{Field: "balance", Type: FieldNumber, Required: true},
	}
	accounts, err := OpenWithConstraints(store, "accounts", indexes, constraints)
	if err != nil {
		t.Fatal(err)
	}
	for i, payload := range []string{
		`{"account":"a-1","balance":12.5}`,
		`{"account":"a-2","balance":0}`,
	} {
		if _, err := accounts.Put(fmt.Sprintf("account-%d", i), fmt.Sprintf("a-%d", i+1), json.RawMessage(payload)); err != nil {
			t.Fatal(err)
		}
	}
	backupPath := filepath.Join(t.TempDir(), "accounts.backup")
	if _, err := store.CreateBackup(backupPath, testDocumentKey()); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	restoredPath := filepath.Join(t.TempDir(), "restored.wal")
	if _, err := storage.RestoreBackup(backupPath, restoredPath, testDocumentKey()); err != nil {
		t.Fatal(err)
	}
	restoredStore, err := storage.Open(restoredPath, testDocumentKey())
	if err != nil {
		t.Fatal(err)
	}
	defer restoredStore.Close()
	restored, err := OpenWithConstraints(restoredStore, "accounts", indexes, constraints)
	if err != nil {
		t.Fatalf("open restored constrained collection: %v", err)
	}
	if stats, err := VerifyAllIndexes(restoredStore); err != nil || stats.Collections != 1 || stats.Documents != 2 {
		t.Fatalf("restored schema verification stats=%+v err=%v", stats, err)
	}
	if _, found, err := restored.Get("a-1"); err != nil || !found {
		t.Fatalf("restored account: found=%v err=%v", found, err)
	}
	if _, err := restored.Put("bad-after-restore", "a-3", json.RawMessage(`{"account":"a-3","balance":"12"}`)); !errors.Is(err, ErrConstraintViolation) {
		t.Fatalf("restored constraint error=%v", err)
	}
}

func TestSchemaRegistrationRejectsPersistedDocumentsInvalidForIndexes(t *testing.T) {
	store, _ := openTestStore(t)
	if _, err := store.Commit("seed-invalid-range-document", []storage.Mutation{{
		Key: documentKey("items", "item-1"), Value: []byte(`{"score":1.5}`),
	}}); err != nil {
		t.Fatal(err)
	}
	_, err := OpenWithConstraints(store, "items", []Index{{Field: "score", Range: true}},
		[]FieldConstraint{{Field: "score", Type: FieldNumber, Required: true}})
	if !errors.Is(err, storage.ErrCorrupt) {
		t.Fatalf("range-index-incompatible persisted value error=%v", err)
	}
	var persisted []byte
	if err := store.View(func(tx storage.ReadTx) error {
		persisted, _ = tx.Get(schemaKey("items"))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if persisted != nil {
		t.Fatal("incompatible persisted record left a schema published")
	}
}

func FuzzDecodeSchema(f *testing.F) {
	valid, err := json.Marshal(schema{Version: 1, Name: "items", Indexes: []Index{{Field: "sku", Unique: true}}})
	if err != nil {
		f.Fatal(err)
	}
	f.Add(valid)
	f.Add([]byte(`{"version":2,"name":"items","indexes":[],"constraints":[{"field":"active","type":"boolean","required":true}]}`))
	f.Add([]byte(`{"version":1,"name":"items","indexes":[],"unknown":true}`))
	f.Add([]byte(`{"version":1,"name":"items","indexes":[]} {}`))
	f.Add([]byte{0xff, 0x00, '{', '}'})
	f.Fuzz(func(t *testing.T, encoded []byte) {
		if len(encoded) > 64<<10 {
			t.Skip()
		}
		_, _ = decodeSchema("items", encoded)
	})
}

func FuzzDecodeObject(f *testing.F) {
	for _, seed := range []string{
		`{}`,
		`{"name":"Alice","score":2.5}`,
		`{"duplicate":1,"duplicate":2}`,
		`{"nested":{"array":[true,null,"value"]}}`,
		`{"number":1e9999}`,
		`[]`,
		`{"trailing":true} false`,
	} {
		f.Add([]byte(seed))
	}
	f.Add([]byte{0xff, 0xfe, 0x00})
	f.Fuzz(func(t *testing.T, encoded []byte) {
		if len(encoded) > 1<<20 {
			t.Skip()
		}
		_, _, _ = decodeObject(encoded)
	})
}

func TestSchemaMigrationRacingLegacyWriteCannotPublishInvalidDocument(t *testing.T) {
	store, _ := openTestStore(t)
	legacy, err := Open(store, "users", nil)
	if err != nil {
		t.Fatal(err)
	}
	constraints := []FieldConstraint{{Field: "name", Type: FieldString, Required: true}}
	start := make(chan struct{})
	var wait sync.WaitGroup
	wait.Add(2)
	var writeErr, migrateErr error
	go func() {
		defer wait.Done()
		<-start
		_, writeErr = legacy.Put("schema-race-write", "u1", json.RawMessage(`{"other":true}`))
	}()
	go func() {
		defer wait.Done()
		<-start
		_, migrateErr = legacy.MigrateSchema("schema-race-migration", constraints)
	}()
	close(start)
	wait.Wait()
	if writeErr != nil && !errors.Is(writeErr, ErrSchemaMismatch) {
		t.Fatalf("racing write error=%v", writeErr)
	}
	if migrateErr != nil && !errors.Is(migrateErr, ErrConstraintViolation) {
		t.Fatalf("racing migration error=%v", migrateErr)
	}
	if writeErr == nil && migrateErr == nil {
		t.Fatal("legacy write and required-field migration both succeeded")
	}
	current, err := Open(store, "users", nil)
	if migrateErr == nil {
		if !errors.Is(err, ErrSchemaMismatch) {
			t.Fatalf("legacy open after successful migration error=%v", err)
		}
		current, err = OpenWithConstraints(store, "users", nil, constraints)
		if err != nil {
			t.Fatal(err)
		}
		if _, found, err := current.Get("u1"); err != nil || found {
			t.Fatalf("invalid racing document persisted after migration: found=%v err=%v", found, err)
		}
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	if writeErr != nil {
		t.Fatal("migration failed but its racing write did not commit")
	}
	if _, found, err := current.Get("u1"); err != nil || !found {
		t.Fatalf("legacy write result missing: found=%v err=%v", found, err)
	}
}

func TestConcurrentInitialOpensCannotDowngradeConstrainedSchema(t *testing.T) {
	store, _ := openTestStore(t)
	constraints := []FieldConstraint{{Field: "name", Type: FieldString, Required: true}}
	start := make(chan struct{})
	type result struct {
		collection *Collection
		err        error
	}
	results := make(chan result, 2)
	var wait sync.WaitGroup
	wait.Add(2)
	go func() {
		defer wait.Done()
		<-start
		collection, err := Open(store, "users", nil)
		results <- result{collection: collection, err: err}
	}()
	go func() {
		defer wait.Done()
		<-start
		collection, err := OpenWithConstraints(store, "users", nil, constraints)
		results <- result{collection: collection, err: err}
	}()
	close(start)
	wait.Wait()
	close(results)
	var legacyOpened, constrainedOpened bool
	for result := range results {
		if result.err == nil {
			if result.collection.schemaVersion == 1 {
				legacyOpened = true
			} else {
				constrainedOpened = true
			}
		} else if !errors.Is(result.err, ErrSchemaMismatch) {
			t.Fatalf("concurrent open error=%v", result.err)
		}
	}
	if legacyOpened == constrainedOpened {
		t.Fatalf("expected exactly one schema version to win: legacy=%t constrained=%t", legacyOpened, constrainedOpened)
	}
	var persisted []byte
	if err := store.View(func(tx storage.ReadTx) error {
		persisted, _ = tx.Get(schemaKey("users"))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	definition, err := decodeSchema("users", persisted)
	if err != nil {
		t.Fatal(err)
	}
	if (definition.Version == 1) != legacyOpened {
		t.Fatalf("persisted schema version %d disagrees with winning opener", definition.Version)
	}
}

func TestConcurrentInitialConstrainedOpensShareIdenticalSchema(t *testing.T) {
	store, _ := openTestStore(t)
	constraints := []FieldConstraint{{Field: "name", Type: FieldString, Required: true}}
	for iteration := 0; iteration < 64; iteration++ {
		name := fmt.Sprintf("shared_schema_%d", iteration)
		start := make(chan struct{})
		type result struct {
			collection *Collection
			err        error
		}
		results := make(chan result, 2)
		var wait sync.WaitGroup
		wait.Add(2)
		for range 2 {
			go func() {
				defer wait.Done()
				<-start
				collection, err := OpenWithConstraints(store, name, nil, constraints)
				results <- result{collection: collection, err: err}
			}()
		}
		close(start)
		wait.Wait()
		close(results)
		for result := range results {
			if result.err != nil {
				t.Fatalf("iteration %d concurrent open error=%v", iteration, result.err)
			}
			if result.collection == nil || result.collection.schemaVersion < 2 {
				t.Fatalf("iteration %d returned an invalid constrained collection", iteration)
			}
		}
	}
}
