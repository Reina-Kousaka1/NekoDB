// Package vectordb stores bounded dense vectors in NekoDB's encrypted
// transactional store and provides exact similarity search.
package vectordb

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"regexp"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

const (
	// MaxDimensions is the largest supported dense vector dimension.
	MaxDimensions = 2048
	// MaxCollectionVectors bounds the number of records in one collection.
	MaxCollectionVectors = 1000
	// MaxTopK bounds exact search result counts.
	MaxTopK            = 100
	maxVectorIDBytes   = 64
	maxVectorMagnitude = 1e12
	maxScanPage        = 1000
	formatVersion      = 1
)

var (
	// ErrInvalidRequest reports invalid scope, identifiers, or operation options.
	ErrInvalidRequest = errors.New("NekoDB vector request is invalid")
	// ErrInvalidVector reports non-finite, zero, oversized, or empty vectors.
	ErrInvalidVector = errors.New("NekoDB vector contains invalid values")
	// ErrNotFound reports a missing vector collection or vector.
	ErrNotFound = errors.New("NekoDB vector collection or vector was not found")
	// ErrCollectionExists reports an attempt to recreate a collection.
	ErrCollectionExists = errors.New("NekoDB vector collection already exists")
	// ErrDimensionMismatch reports a vector whose length differs from its collection.
	ErrDimensionMismatch = errors.New("NekoDB vector dimensions do not match the collection")
	// ErrCorrupt reports invalid persisted metadata, vectors, or checksums.
	ErrCorrupt = errors.New("NekoDB vector data is corrupt")
	// ErrLimit reports an exceeded vector or underlying storage limit.
	ErrLimit = errors.New("NekoDB vector resource limit was reached")
)

var namePattern = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,31}$`)
var idPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}$`)

// Collection describes a namespace- and guild-scoped vector collection.
type Collection struct {
	Name       string `json:"name"`
	GuildID    string `json:"guild_id"`
	Dimensions int    `json:"dimensions"`
	Count      int    `json:"count"`
}

// Record contains one persisted vector. Values are copied at API boundaries.
type Record struct {
	ID        string    `json:"id"`
	Values    []float32 `json:"values"`
	UpdatedAt time.Time `json:"updated_at"`
}

// Metric selects an exact vector distance or similarity function.
type Metric string

const (
	// CosineSimilarity ranks vectors by cosine similarity, highest first.
	CosineSimilarity Metric = "cosine"
	// DotProduct ranks vectors by dot product, highest first.
	DotProduct Metric = "dot"
	// L2Distance ranks vectors by Euclidean distance, lowest first.
	L2Distance Metric = "l2"
)

// Result contains a vector identifier and its exact score. Cosine and dot
// product results sort from highest to lowest; L2 results sort lowest first.
type Result struct {
	ID    string  `json:"id"`
	Score float64 `json:"score"`
}

type collectionRecord struct {
	Version    int    `json:"version"`
	Dimensions int    `json:"dimensions"`
	Count      int    `json:"count"`
	Checksum   string `json:"checksum"`
}

type persistedRecord struct {
	Version   int       `json:"version"`
	ID        string    `json:"id"`
	Values    []float32 `json:"values"`
	UpdatedAt time.Time `json:"updated_at"`
	Checksum  string    `json:"checksum"`
}

type mutationResult struct {
	Kind       string     `json:"kind"`
	Collection Collection `json:"collection,omitempty"`
	Record     Record     `json:"record,omitempty"`
	Deleted    bool       `json:"deleted,omitempty"`
}

// Engine provides exact vector operations over the existing encrypted Store.
// Application and namespace are fixed at construction; every operation also
// requires a guild ID. Writes and idempotency results share one WAL commit.
type Engine struct {
	store *storage.Store
	scope string
	now   func() time.Time
}

// New creates a vector engine scoped to one application and NekoDB namespace.
func New(store *storage.Store, applicationID, namespace string) (*Engine, error) {
	if store == nil || !validScopePart(applicationID) || !validScopePart(namespace) {
		return nil, ErrInvalidRequest
	}
	return &Engine{store: store, scope: applicationID + "\x00" + namespace, now: func() time.Time { return time.Now().UTC() }}, nil
}

// CreateCollection fixes a collection's dimensions. Collection definitions
// are immutable; use a new name to change dimensions. requestID is a durable
// idempotency key and must remain stable when resolving an unknown outcome.
func (e *Engine) CreateCollection(guildID, name string, dimensions int, requestID string) (Collection, storage.Receipt, error) {
	if !e.validBase(guildID, name) || dimensions < 1 || dimensions > MaxDimensions || !validRequestID(requestID) {
		return Collection{}, storage.Receipt{}, ErrInvalidRequest
	}
	key := collectionKey(e.scope, guildID, name)
	resultKey := resultKey(e.scope, guildID, requestID, "create")
	digest := digestRequest("create", e.scope, guildID, name, dimensions, "", nil, "", 0)
	var created Collection
	receipt, err := e.store.Transact(transactionID(e.scope, guildID, requestID, "create"), digest, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		if _, exists := tx.Get(key); exists {
			return nil, ErrCollectionExists
		}
		created = Collection{Name: name, GuildID: guildID, Dimensions: dimensions}
		metadata, marshalErr := marshalCollection(dimensions, 0)
		if marshalErr != nil {
			return nil, marshalErr
		}
		result, marshalErr := json.Marshal(mutationResult{Kind: "create", Collection: created})
		if marshalErr != nil {
			return nil, marshalErr
		}
		return []storage.Mutation{{Key: key, Value: metadata}, {Key: resultKey, Value: result}}, nil
	})
	if err != nil {
		return Collection{}, storage.Receipt{}, mapStorageError(err)
	}
	result, resultErr := e.readMutationResult(resultKey, "create")
	if resultErr != nil || result.Collection.Name != name || result.Collection.GuildID != guildID ||
		result.Collection.Dimensions != dimensions || result.Collection.Count != 0 {
		if resultErr == nil {
			resultErr = ErrCorrupt
		}
		return Collection{}, storage.Receipt{}, resultErr
	}
	return result.Collection, receipt, nil
}

// Collection reads a collection definition and verifies its stored checksum.
func (e *Engine) Collection(guildID, name string) (Collection, error) {
	if !e.validBase(guildID, name) {
		return Collection{}, ErrInvalidRequest
	}
	var collection Collection
	err := e.store.View(func(tx storage.ReadTx) error {
		encoded, exists := tx.Get(collectionKey(e.scope, guildID, name))
		if !exists {
			return ErrNotFound
		}
		meta, decodeErr := unmarshalCollection(encoded)
		if decodeErr != nil {
			return decodeErr
		}
		collection = Collection{Name: name, GuildID: guildID, Dimensions: meta.Dimensions, Count: meta.Count}
		return nil
	})
	if err != nil {
		return Collection{}, mapStorageError(err)
	}
	return collection, nil
}

// Upsert inserts or replaces one vector. The update, collection count and
// replay result are committed in the same encrypted WAL transaction.
func (e *Engine) Upsert(guildID, collectionName, id string, values []float32, requestID string) (Record, storage.Receipt, error) {
	if !e.validBase(guildID, collectionName) || !validID(id) || !validRequestID(requestID) {
		return Record{}, storage.Receipt{}, ErrInvalidRequest
	}
	if validateVector(values) != nil {
		return Record{}, storage.Receipt{}, ErrInvalidVector
	}
	collectionID := collectionKey(e.scope, guildID, collectionName)
	itemKey := vectorKey(e.scope, guildID, collectionName, id)
	resultKey := resultKey(e.scope, guildID, requestID, "upsert")
	requestValues := append([]float32(nil), values...)
	updatedAt := e.now().UTC()
	var record Record
	digest := digestRequest("upsert", e.scope, guildID, collectionName, len(requestValues), id, requestValues, "", 0)
	receipt, err := e.store.Transact(transactionID(e.scope, guildID, requestID, "upsert"), digest, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		encodedMeta, exists := tx.Get(collectionID)
		if !exists {
			return nil, ErrNotFound
		}
		meta, decodeErr := unmarshalCollection(encodedMeta)
		if decodeErr != nil {
			return nil, decodeErr
		}
		if meta.Dimensions != len(requestValues) {
			return nil, ErrDimensionMismatch
		}
		encoded, exists := tx.Get(itemKey)
		if exists {
			if _, decodeErr = unmarshalRecord(encoded, meta.Dimensions, id); decodeErr != nil {
				return nil, decodeErr
			}
		} else {
			if meta.Count >= MaxCollectionVectors {
				return nil, ErrLimit
			}
			meta.Count++
		}
		record = Record{ID: id, Values: append([]float32(nil), requestValues...), UpdatedAt: updatedAt}
		encodedRecord, marshalErr := marshalRecord(record)
		if marshalErr != nil {
			return nil, marshalErr
		}
		encodedMeta, marshalErr = marshalCollection(meta.Dimensions, meta.Count)
		if marshalErr != nil {
			return nil, marshalErr
		}
		encodedResult, marshalErr := json.Marshal(mutationResult{Kind: "upsert", Record: record})
		if marshalErr != nil {
			return nil, marshalErr
		}
		return []storage.Mutation{{Key: collectionID, Value: encodedMeta}, {Key: itemKey, Value: encodedRecord}, {Key: resultKey, Value: encodedResult}}, nil
	})
	if err != nil {
		return Record{}, storage.Receipt{}, mapStorageError(err)
	}
	result, resultErr := e.readMutationResult(resultKey, "upsert")
	if resultErr != nil || result.Record.ID != id || len(result.Record.Values) != len(requestValues) || result.Record.UpdatedAt.IsZero() {
		if resultErr == nil {
			resultErr = ErrCorrupt
		}
		return Record{}, storage.Receipt{}, resultErr
	}
	for i, value := range result.Record.Values {
		if value != requestValues[i] {
			return Record{}, storage.Receipt{}, ErrCorrupt
		}
	}
	return result.Record, receipt, nil
}

// Get reads one vector and verifies the collection definition and vector
// checksum before returning a copy of the values.
func (e *Engine) Get(guildID, collectionName, id string) (Record, bool, error) {
	if !e.validBase(guildID, collectionName) || !validID(id) {
		return Record{}, false, ErrInvalidRequest
	}
	var record Record
	found := false
	err := e.store.View(func(tx storage.ReadTx) error {
		metaBytes, exists := tx.Get(collectionKey(e.scope, guildID, collectionName))
		if !exists {
			return ErrNotFound
		}
		meta, decodeErr := unmarshalCollection(metaBytes)
		if decodeErr != nil {
			return decodeErr
		}
		encoded, exists := tx.Get(vectorKey(e.scope, guildID, collectionName, id))
		if !exists {
			return nil
		}
		record, decodeErr = unmarshalRecord(encoded, meta.Dimensions, id)
		if decodeErr != nil {
			return decodeErr
		}
		found = true
		return nil
	})
	if err != nil {
		return Record{}, false, mapStorageError(err)
	}
	return record, found, nil
}

// Delete removes a vector and atomically adjusts the collection count. Its
// durable result makes retries return the original deleted flag.
func (e *Engine) Delete(guildID, collectionName, id, requestID string) (bool, storage.Receipt, error) {
	if !e.validBase(guildID, collectionName) || !validID(id) || !validRequestID(requestID) {
		return false, storage.Receipt{}, ErrInvalidRequest
	}
	collectionID := collectionKey(e.scope, guildID, collectionName)
	itemKey := vectorKey(e.scope, guildID, collectionName, id)
	resultKey := resultKey(e.scope, guildID, requestID, "delete")
	digest := digestRequest("delete", e.scope, guildID, collectionName, 0, id, nil, "", 0)
	receipt, err := e.store.Transact(transactionID(e.scope, guildID, requestID, "delete"), digest, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		encodedMeta, exists := tx.Get(collectionID)
		if !exists {
			return nil, ErrNotFound
		}
		meta, decodeErr := unmarshalCollection(encodedMeta)
		if decodeErr != nil {
			return nil, decodeErr
		}
		encoded, found := tx.Get(itemKey)
		mutations := make([]storage.Mutation, 0, 3)
		if found {
			if _, decodeErr = unmarshalRecord(encoded, meta.Dimensions, id); decodeErr != nil || meta.Count <= 0 {
				return nil, ErrCorrupt
			}
			meta.Count--
			encodedMeta, decodeErr = marshalCollection(meta.Dimensions, meta.Count)
			if decodeErr != nil {
				return nil, decodeErr
			}
			mutations = append(mutations, storage.Mutation{Key: collectionID, Value: encodedMeta}, storage.Mutation{Key: itemKey, Delete: true})
		}
		result, marshalErr := json.Marshal(mutationResult{Kind: "delete", Deleted: found})
		if marshalErr != nil {
			return nil, marshalErr
		}
		mutations = append(mutations, storage.Mutation{Key: resultKey, Value: result})
		return mutations, nil
	})
	if err != nil {
		return false, storage.Receipt{}, mapStorageError(err)
	}
	result, resultErr := e.readMutationResult(resultKey, "delete")
	if resultErr != nil {
		return false, storage.Receipt{}, resultErr
	}
	return result.Deleted, receipt, nil
}

// Search computes an exact top-k result over a consistent Store view. No
// approximate index is maintained; each query scans at most 1,000 records.
func (e *Engine) Search(guildID, collectionName string, query []float32, metric Metric, topK int) ([]Result, error) {
	if !e.validBase(guildID, collectionName) || topK < 1 || topK > MaxTopK ||
		(metric != CosineSimilarity && metric != DotProduct && metric != L2Distance) {
		return nil, ErrInvalidRequest
	}
	if validateVector(query) != nil {
		return nil, ErrInvalidVector
	}
	results := make([]Result, 0, topK)
	err := e.store.View(func(tx storage.ReadTx) error {
		metaBytes, exists := tx.Get(collectionKey(e.scope, guildID, collectionName))
		if !exists {
			return ErrNotFound
		}
		meta, decodeErr := unmarshalCollection(metaBytes)
		if decodeErr != nil {
			return decodeErr
		}
		if meta.Dimensions != len(query) {
			return ErrDimensionMismatch
		}
		prefix := vectorPrefix(e.scope, guildID, collectionName)
		entries, _, more, scanErr := tx.Scan(prefix, "", maxScanPage)
		if scanErr != nil || more || len(entries) != meta.Count {
			return ErrCorrupt
		}
		results = make([]Result, 0, min(topK, len(entries)))
		for _, entry := range entries {
			id, idErr := idFromVectorKey(prefix, entry.Key, entry.Value)
			if idErr != nil {
				return ErrCorrupt
			}
			record, recordErr := unmarshalRecord(entry.Value, meta.Dimensions, id)
			if recordErr != nil {
				return recordErr
			}
			score, scoreErr := scoreVector(metric, query, record.Values)
			if scoreErr != nil {
				return scoreErr
			}
			results = append(results, Result{ID: id, Score: score})
		}
		sort.Slice(results, func(i, j int) bool {
			if results[i].Score != results[j].Score {
				if metric == L2Distance {
					return results[i].Score < results[j].Score
				}
				return results[i].Score > results[j].Score
			}
			return results[i].ID < results[j].ID
		})
		if len(results) > topK {
			results = results[:topK]
		}
		return nil
	})
	if err != nil {
		return nil, mapStorageError(err)
	}
	return results, nil
}

func (e *Engine) validBase(guildID, collection string) bool {
	return e != nil && e.store != nil && validScopePart(guildID) && validCollectionName(collection)
}

func (e *Engine) readMutationResult(key, kind string) (mutationResult, error) {
	encoded, found, err := e.store.Get(key)
	if err != nil {
		return mutationResult{}, mapStorageError(err)
	}
	if !found {
		return mutationResult{}, ErrCorrupt
	}
	var result mutationResult
	if json.Unmarshal(encoded, &result) != nil || result.Kind != kind {
		return mutationResult{}, ErrCorrupt
	}
	return result, nil
}

func validScopePart(value string) bool {
	return value != "" && len(value) <= 64 && utf8.ValidString(value) && idPattern.MatchString(value)
}

func validCollectionName(value string) bool { return namePattern.MatchString(value) }
func validID(value string) bool {
	return len(value) <= maxVectorIDBytes && idPattern.MatchString(value)
}
func validRequestID(value string) bool {
	return value != "" && len(value) <= 128 && strings.TrimSpace(value) == value
}

func validateVector(values []float32) error {
	if len(values) == 0 || len(values) > MaxDimensions {
		return ErrInvalidVector
	}
	var norm float64
	for _, value := range values {
		v := float64(value)
		if math.IsNaN(v) || math.IsInf(v, 0) || math.Abs(v) > maxVectorMagnitude {
			return ErrInvalidVector
		}
		norm += v * v
	}
	if math.IsNaN(norm) || math.IsInf(norm, 0) || norm == 0 {
		return ErrInvalidVector
	}
	return nil
}

func scoreVector(metric Metric, query, values []float32) (float64, error) {
	var dot, queryNorm, valueNorm, squaredDistance float64
	for i, queryValue := range query {
		a, b := float64(queryValue), float64(values[i])
		dot += a * b
		queryNorm += a * a
		valueNorm += b * b
		delta := a - b
		squaredDistance += delta * delta
	}
	var score float64
	switch metric {
	case CosineSimilarity:
		if queryNorm == 0 || valueNorm == 0 {
			return 0, ErrInvalidVector
		}
		score = dot / (math.Sqrt(queryNorm) * math.Sqrt(valueNorm))
	case DotProduct:
		score = dot
	case L2Distance:
		score = math.Sqrt(squaredDistance)
	default:
		return 0, ErrInvalidRequest
	}
	if math.IsNaN(score) || math.IsInf(score, 0) {
		return 0, ErrInvalidVector
	}
	return score, nil
}

func marshalCollection(dimensions, count int) ([]byte, error) {
	record := collectionRecord{Version: formatVersion, Dimensions: dimensions, Count: count}
	record.Checksum = collectionChecksum(record)
	return json.Marshal(record)
}

func unmarshalCollection(encoded []byte) (collectionRecord, error) {
	var record collectionRecord
	if json.Unmarshal(encoded, &record) != nil || record.Version != formatVersion || record.Dimensions < 1 ||
		record.Dimensions > MaxDimensions || record.Count < 0 || record.Count > MaxCollectionVectors ||
		record.Checksum != collectionChecksum(record) {
		return collectionRecord{}, ErrCorrupt
	}
	return record, nil
}

func collectionChecksum(record collectionRecord) string {
	h := sha256.Sum256([]byte("nekodb/vector-collection/v1\x00" + itoa(record.Version) + "\x00" +
		itoa(record.Dimensions) + "\x00" + itoa(record.Count)))
	return hex.EncodeToString(h[:])
}

func marshalRecord(record Record) ([]byte, error) {
	persisted := persistedRecord{Version: formatVersion, ID: record.ID, Values: record.Values, UpdatedAt: record.UpdatedAt}
	persisted.Checksum = vectorChecksum(persisted.ID, persisted.Values)
	return json.Marshal(persisted)
}

func unmarshalRecord(encoded []byte, dimensions int, expectedID string) (Record, error) {
	var persisted persistedRecord
	if json.Unmarshal(encoded, &persisted) != nil || persisted.Version != formatVersion || persisted.ID != expectedID ||
		len(persisted.Values) != dimensions || persisted.UpdatedAt.IsZero() || validateVector(persisted.Values) != nil ||
		persisted.Checksum != vectorChecksum(persisted.ID, persisted.Values) {
		return Record{}, ErrCorrupt
	}
	return Record{ID: persisted.ID, Values: append([]float32(nil), persisted.Values...), UpdatedAt: persisted.UpdatedAt}, nil
}

func vectorChecksum(id string, values []float32) string {
	h := sha256.New()
	_, _ = h.Write([]byte("nekodb/vector-record/v1\x00" + id + "\x00"))
	var encoded [4]byte
	for _, value := range values {
		binary.BigEndian.PutUint32(encoded[:], math.Float32bits(value))
		_, _ = h.Write(encoded[:])
	}
	return hex.EncodeToString(h.Sum(nil))
}

func collectionKey(scope, guild, collection string) string {
	return "_vector/collection/" + digestParts(scope, guild, collection)
}

func vectorPrefix(scope, guild, collection string) string {
	return "_vector/item/" + digestParts(scope, guild, collection) + "/"
}

func vectorKey(scope, guild, collection, id string) string {
	return vectorPrefix(scope, guild, collection) + digestParts(id)
}

func resultKey(scope, guild, requestID, operation string) string {
	return "_vector/result/" + digestParts(scope, guild, operation, requestID)
}

func transactionID(scope, guild, requestID, operation string) string {
	return "vector-" + operation + ":" + digestParts(scope, guild, requestID)
}

func digestRequest(operation, scope, guild, collection string, dimensions int, id string, values []float32, metric string, topK int) string {
	request := struct {
		Operation, Scope, Guild, Collection string
		Dimensions                          int
		ID, Metric                          string
		TopK                                int
		Values                              []float32
	}{operation, scope, guild, collection, dimensions, id, metric, topK, values}
	encoded, _ := json.Marshal(request)
	h := sha256.Sum256(encoded)
	return hex.EncodeToString(h[:])
}

func digestParts(parts ...string) string {
	h := sha256.New()
	for _, part := range parts {
		var size [8]byte
		binary.BigEndian.PutUint64(size[:], uint64(len(part)))
		_, _ = h.Write(size[:])
		_, _ = h.Write([]byte(part))
	}
	return hex.EncodeToString(h.Sum(nil))
}

func idFromVectorKey(prefix, key string, encoded []byte) (string, error) {
	if !strings.HasPrefix(key, prefix) || len(strings.TrimPrefix(key, prefix)) != sha256.Size*2 {
		return "", ErrCorrupt
	}
	keyDigest := strings.TrimPrefix(key, prefix)
	if _, err := hex.DecodeString(keyDigest); err != nil {
		return "", ErrCorrupt
	}
	var persisted persistedRecord
	if json.Unmarshal(encoded, &persisted) != nil || !validID(persisted.ID) || digestParts(persisted.ID) != keyDigest {
		return "", ErrCorrupt
	}
	return persisted.ID, nil
}

func mapStorageError(err error) error {
	switch {
	case errors.Is(err, ErrInvalidRequest), errors.Is(err, ErrInvalidVector), errors.Is(err, ErrDimensionMismatch),
		errors.Is(err, ErrCollectionExists), errors.Is(err, ErrNotFound), errors.Is(err, ErrLimit), errors.Is(err, ErrCorrupt):
		return err
	case errors.Is(err, storage.ErrIdempotencyConflict):
		return storage.ErrIdempotencyConflict
	case errors.Is(err, storage.ErrCorrupt):
		return ErrCorrupt
	case errors.Is(err, storage.ErrLimit):
		return ErrLimit
	default:
		return err
	}
}

func itoa(value int) string {
	if value == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for value > 0 {
		i--
		buf[i] = byte('0' + value%10)
		value /= 10
	}
	return string(buf[i:])
}
