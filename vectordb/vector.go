// Package vectordb stores bounded dense vectors in NekoDB's encrypted
// transactional store and provides exact similarity search.
package vectordb

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"regexp"
	"sort"
	"strings"
	"sync/atomic"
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
	MaxTopK               = 100
	maxVectorIDBytes      = 64
	maxVectorMagnitude    = 1e12
	maxScanPage           = 1000
	formatVersion         = 1
	maxConcurrentSearch   = 8
	maxMetadataEntries    = 32
	maxMetadataKeyBytes   = 64
	maxMetadataValueBytes = 512
	maxMetadataBytes      = 4 << 10
)

var (
	// ErrInvalidRequest reports invalid scope, identifiers, or operation options.
	ErrInvalidRequest = errors.New("NekoDB vector request is invalid")
	// ErrInvalidVector reports non-finite, zero, oversized, or empty vectors.
	ErrInvalidVector = errors.New("NekoDB vector contains invalid values")
	// ErrInvalidMetadata reports malformed or oversized vector metadata.
	ErrInvalidMetadata = errors.New("NekoDB vector metadata is invalid")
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
var searchSlots = make(chan struct{}, maxConcurrentSearch)
var queryCounters struct {
	total    atomic.Uint64
	failed   atomic.Uint64
	active   atomic.Int64
	duration atomic.Uint64
	buckets  [16]atomic.Uint64
}

var queryLatencyBounds = [...]uint64{100_000, 500_000, 1_000_000, 2_000_000, 5_000_000, 10_000_000,
	25_000_000, 50_000_000, 100_000_000, 250_000_000, 500_000_000, 1_000_000_000,
	2_000_000_000, 5_000_000_000, 15_000_000_000}

// Collection describes a namespace- and guild-scoped vector collection.
type Collection struct {
	Name       string `json:"name"`
	GuildID    string `json:"guild_id"`
	Dimensions int    `json:"dimensions"`
	Count      int    `json:"count"`
}

// Record contains one persisted vector. Values are copied at API boundaries.
type Record struct {
	ID        string            `json:"id"`
	Values    []float32         `json:"values"`
	Metadata  map[string]string `json:"metadata,omitempty"`
	UpdatedAt time.Time         `json:"updated_at"`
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

// SearchOptions filters exact search results without changing the stored
// vectors. MinScore applies to cosine and dot product; MaxDistance applies to
// L2. Time bounds are exclusive and compare the record's UpdatedAt timestamp.
type SearchOptions struct {
	MinScore      *float64
	MaxDistance   *float64
	UpdatedAfter  *time.Time
	UpdatedBefore *time.Time
	Metadata      map[string]string
}

// QueryMetrics is a process-wide aggregate of vector search activity. Percentile
// values use fixed latency buckets and are approximate; no query data is kept.
type QueryMetrics struct {
	TotalQueries       uint64
	FailedQueries      uint64
	ActiveQueries      uint64
	DurationNanosTotal uint64
	P50Milliseconds    float64
	P95Milliseconds    float64
	P99Milliseconds    float64
}

type collectionRecord struct {
	Version    int    `json:"version"`
	Dimensions int    `json:"dimensions"`
	Count      int    `json:"count"`
	Checksum   string `json:"checksum"`
}

type persistedRecord struct {
	Version          int               `json:"version"`
	ID               string            `json:"id"`
	Values           []float32         `json:"values"`
	Metadata         map[string]string `json:"metadata,omitempty"`
	MetadataChecksum string            `json:"metadata_checksum,omitempty"`
	UpdatedAt        time.Time         `json:"updated_at"`
	Checksum         string            `json:"checksum"`
	Norm             float64           `json:"-"`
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
	return e.UpsertWithMetadata(guildID, collectionName, id, values, nil, requestID)
}

// UpsertWithMetadata stores a vector and bounded generic string metadata in
// the same durable transaction. Callers must exclude secrets and personal data.
func (e *Engine) UpsertWithMetadata(guildID, collectionName, id string, values []float32,
	metadata map[string]string, requestID string) (Record, storage.Receipt, error) {
	if !e.validBase(guildID, collectionName) || !validID(id) || !validRequestID(requestID) {
		return Record{}, storage.Receipt{}, ErrInvalidRequest
	}
	if validateVector(values) != nil {
		return Record{}, storage.Receipt{}, ErrInvalidVector
	}
	if validateMetadata(metadata) != nil {
		return Record{}, storage.Receipt{}, ErrInvalidMetadata
	}
	collectionID := collectionKey(e.scope, guildID, collectionName)
	itemKey := vectorKey(e.scope, guildID, collectionName, id)
	resultKey := resultKey(e.scope, guildID, requestID, "upsert")
	requestValues := append([]float32(nil), values...)
	requestMetadata := cloneMetadata(metadata)
	updatedAt := e.now().UTC()
	var record Record
	digest := digestUpsertRequest(e.scope, guildID, collectionName, id, requestValues, requestMetadata)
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
		record = Record{ID: id, Values: append([]float32(nil), requestValues...), Metadata: cloneMetadata(requestMetadata), UpdatedAt: updatedAt}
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
	if !equalMetadata(result.Record.Metadata, requestMetadata) {
		return Record{}, storage.Receipt{}, ErrCorrupt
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
	return e.SearchContext(context.Background(), guildID, collectionName, query, metric, topK, SearchOptions{})
}

// SearchContext performs exact top-k search with bounded concurrency,
// cancellation, optional score/distance thresholds, and timestamp filters.
func (e *Engine) SearchContext(ctx context.Context, guildID, collectionName string, query []float32, metric Metric,
	topK int, options SearchOptions) ([]Result, error) {
	if !e.validBase(guildID, collectionName) || topK < 1 || topK > MaxTopK ||
		(metric != CosineSimilarity && metric != DotProduct && metric != L2Distance) {
		return nil, ErrInvalidRequest
	}
	if ctx == nil || !validSearchOptions(metric, options) {
		return nil, ErrInvalidRequest
	}
	if validateVector(query) != nil {
		return nil, ErrInvalidVector
	}
	select {
	case searchSlots <- struct{}{}:
		defer func() { <-searchSlots }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	started := time.Now()
	queryCounters.active.Add(1)
	queryCounters.total.Add(1)
	querySucceeded := false
	defer func() {
		duration := time.Since(started)
		if duration <= 0 {
			duration = time.Nanosecond
		}
		elapsed := uint64(duration.Nanoseconds())
		queryCounters.duration.Add(elapsed)
		if !querySucceeded {
			queryCounters.failed.Add(1)
		}
		bucket := len(queryLatencyBounds)
		for i, bound := range queryLatencyBounds {
			if elapsed <= bound {
				bucket = i
				break
			}
		}
		queryCounters.buckets[bucket].Add(1)
		queryCounters.active.Add(-1)
	}()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	results := make([]Result, 0, topK)
	queryNorm := 0.0
	if metric == CosineSimilarity {
		queryNorm = vectorNorm(query)
	}
	prefix := vectorPrefix(e.scope, guildID, collectionName)
	var snapshot []storage.ValueSnapshot
	err := e.store.View(func(tx storage.ReadTx) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		metaBytes, exists := tx.Get(collectionKey(e.scope, guildID, collectionName))
		if !exists {
			return ErrNotFound
		}
		meta, err := unmarshalCollection(metaBytes)
		if err != nil {
			return err
		}
		if meta.Dimensions != len(query) {
			return ErrDimensionMismatch
		}
		snapshot, err = tx.SnapshotPrefix(ctx, prefix, maxScanPage)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return err
			}
			return ErrCorrupt
		}
		if len(snapshot) != meta.Count {
			return ErrCorrupt
		}
		return nil
	})
	if err != nil {
		return nil, mapStorageError(err)
	}
	// The collection and its metadata are from one view. Decode and score
	// outside the store lock so durable writes can proceed during searches.
	var recordDecoder searchRecordDecoder
	var encoded []byte
	for _, entry := range snapshot {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		encoded = entry.CopyValue(encoded)
		record, err := recordDecoder.decode(prefix, entry.Key, encoded, len(query))
		if err != nil {
			return nil, err
		}
		if (options.UpdatedAfter != nil && !record.UpdatedAt.After(*options.UpdatedAfter)) ||
			(options.UpdatedBefore != nil && !record.UpdatedAt.Before(*options.UpdatedBefore)) ||
			!metadataMatches(record.Metadata, options.Metadata) {
			continue
		}
		score, err := scoreVectorWithNorm(metric, query, record.Values, queryNorm, record.Norm)
		if err != nil {
			return nil, err
		}
		if options.MinScore != nil && score < *options.MinScore || options.MaxDistance != nil && score > *options.MaxDistance {
			continue
		}
		candidate := Result{ID: record.ID, Score: score}
		if len(results) < topK {
			results = append(results, candidate)
			worstHeapUp(results, len(results)-1, metric)
		} else if resultLess(candidate, results[0], metric) {
			results[0] = candidate
			worstHeapDown(results, 0, metric)
		}
	}
	sort.Slice(results, func(i, j int) bool { return resultLess(results[i], results[j], metric) })
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	querySucceeded = true
	return results, nil
}

// Metrics returns process-wide vector query counters without collection,
// guild, namespace, vector, or metadata identifiers.
func Metrics() QueryMetrics {
	total := queryCounters.total.Load()
	active := uint64(max(int64(0), queryCounters.active.Load()))
	completed := total
	if active >= completed {
		completed = 0
	} else {
		completed -= active
	}
	quantile := func(fraction float64) float64 {
		if completed == 0 {
			return 0
		}
		target := uint64(math.Ceil(float64(completed) * fraction))
		var cumulative uint64
		for i := range queryLatencyBounds {
			cumulative += queryCounters.buckets[i].Load()
			if cumulative >= target {
				return float64(queryLatencyBounds[i]) / 1e6
			}
		}
		return 30000
	}
	return QueryMetrics{TotalQueries: total, FailedQueries: queryCounters.failed.Load(), ActiveQueries: active,
		DurationNanosTotal: queryCounters.duration.Load(), P50Milliseconds: quantile(0.50),
		P95Milliseconds: quantile(0.95), P99Milliseconds: quantile(0.99)}
}

func validSearchOptions(metric Metric, options SearchOptions) bool {
	if validateMetadata(options.Metadata) != nil {
		return false
	}
	if options.MinScore != nil && (metric == L2Distance || math.IsNaN(*options.MinScore) || math.IsInf(*options.MinScore, 0)) {
		return false
	}
	if options.MaxDistance != nil && (metric != L2Distance || *options.MaxDistance < 0 ||
		math.IsNaN(*options.MaxDistance) || math.IsInf(*options.MaxDistance, 0)) {
		return false
	}
	if options.UpdatedAfter != nil && options.UpdatedAfter.IsZero() || options.UpdatedBefore != nil && options.UpdatedBefore.IsZero() {
		return false
	}
	return options.UpdatedAfter == nil || options.UpdatedBefore == nil || options.UpdatedAfter.Before(*options.UpdatedBefore)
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
	_, err := validateVectorNorm(values)
	return err
}

func validateVectorNorm(values []float32) (float64, error) {
	if len(values) == 0 || len(values) > MaxDimensions {
		return 0, ErrInvalidVector
	}
	var norm float64
	for _, value := range values {
		v := float64(value)
		if math.IsNaN(v) || math.IsInf(v, 0) || math.Abs(v) > maxVectorMagnitude {
			return 0, ErrInvalidVector
		}
		norm += v * v
	}
	if math.IsNaN(norm) || math.IsInf(norm, 0) || norm == 0 {
		return 0, ErrInvalidVector
	}
	return norm, nil
}

func scoreVector(metric Metric, query, values []float32) (float64, error) {
	return scoreVectorWithNorm(metric, query, values, vectorNorm(query), vectorNorm(values))
}

func scoreVectorWithNorm(metric Metric, query, values []float32, queryNorm, valueNorm float64) (float64, error) {
	var dot, squaredDistance float64
	for i, queryValue := range query {
		a, b := float64(queryValue), float64(values[i])
		dot += a * b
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

func vectorNorm(values []float32) float64 {
	var norm float64
	for _, value := range values {
		v := float64(value)
		norm += v * v
	}
	return norm
}

// resultLess orders results in their public, deterministic order.
func resultLess(a, b Result, metric Metric) bool {
	if a.Score != b.Score {
		if metric == L2Distance {
			return a.Score < b.Score
		}
		return a.Score > b.Score
	}
	return a.ID < b.ID
}

// worstHeapUp and worstHeapDown keep the least desirable result at index 0.
// This bounds selection work to O(N log K) while preserving exact top-K.
func worstHeapUp(results []Result, index int, metric Metric) {
	for index > 0 {
		parent := (index - 1) / 2
		if !resultLess(results[parent], results[index], metric) {
			return
		}
		results[parent], results[index] = results[index], results[parent]
		index = parent
	}
}

func worstHeapDown(results []Result, index int, metric Metric) {
	for {
		left := index*2 + 1
		if left >= len(results) {
			return
		}
		worst := left
		right := left + 1
		if right < len(results) && resultLess(results[left], results[right], metric) {
			worst = right
		}
		if !resultLess(results[index], results[worst], metric) {
			return
		}
		results[index], results[worst] = results[worst], results[index]
		index = worst
	}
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
	persisted := persistedRecord{Version: formatVersion, ID: record.ID, Values: record.Values,
		Metadata: cloneMetadata(record.Metadata), UpdatedAt: record.UpdatedAt}
	persisted.Checksum = vectorChecksum(persisted.ID, persisted.Values)
	persisted.MetadataChecksum = metadataChecksum(persisted.Metadata)
	return json.Marshal(persisted)
}

func unmarshalRecord(encoded []byte, dimensions int, expectedID string) (Record, error) {
	var persisted persistedRecord
	if json.Unmarshal(encoded, &persisted) != nil || persisted.Version != formatVersion || persisted.ID != expectedID ||
		len(persisted.Values) != dimensions || persisted.UpdatedAt.IsZero() || validateVector(persisted.Values) != nil ||
		persisted.Checksum != vectorChecksum(persisted.ID, persisted.Values) || validateMetadata(persisted.Metadata) != nil ||
		(persisted.MetadataChecksum != "" && persisted.MetadataChecksum != metadataChecksum(persisted.Metadata)) ||
		(persisted.MetadataChecksum == "" && len(persisted.Metadata) != 0) {
		return Record{}, ErrCorrupt
	}
	return Record{ID: persisted.ID, Values: append([]float32(nil), persisted.Values...),
		Metadata: cloneMetadata(persisted.Metadata), UpdatedAt: persisted.UpdatedAt}, nil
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

func digestUpsertRequest(scope, guild, collection, id string, values []float32, metadata map[string]string) string {
	if len(metadata) == 0 {
		// Preserve the original request digest for clients that use the legacy
		// Upsert method and for retries of pre-metadata requests.
		return digestRequest("upsert", scope, guild, collection, len(values), id, values, "", 0)
	}
	request := struct {
		Operation, Scope, Guild, Collection string
		Dimensions                          int
		ID, Metric                          string
		TopK                                int
		Values                              []float32
		Metadata                            map[string]string
	}{"upsert", scope, guild, collection, len(values), id, "", 0, values, metadata}
	encoded, _ := json.Marshal(request)
	h := sha256.Sum256(encoded)
	return hex.EncodeToString(h[:])
}

func validateMetadata(metadata map[string]string) error {
	if len(metadata) > maxMetadataEntries {
		return ErrInvalidMetadata
	}
	total := 0
	for key, value := range metadata {
		if key == "" || len(key) > maxMetadataKeyBytes || !utf8.ValidString(key) ||
			len(value) > maxMetadataValueBytes || !utf8.ValidString(value) {
			return ErrInvalidMetadata
		}
		total += len(key) + len(value)
		if total > maxMetadataBytes {
			return ErrInvalidMetadata
		}
	}
	return nil
}

func cloneMetadata(metadata map[string]string) map[string]string {
	if len(metadata) == 0 {
		return nil
	}
	clone := make(map[string]string, len(metadata))
	for key, value := range metadata {
		clone[key] = value
	}
	return clone
}

func equalMetadata(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for key, value := range a {
		if b[key] != value {
			return false
		}
	}
	return true
}

func metadataMatches(record, filter map[string]string) bool {
	for key, want := range filter {
		if got, exists := record[key]; !exists || got != want {
			return false
		}
	}
	return true
}

func metadataChecksum(metadata map[string]string) string {
	encoded, _ := json.Marshal(metadata)
	h := sha256.Sum256(append([]byte("nekodb/vector-metadata/v1\x00"), encoded...))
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

func matchesSinglePartDigest(part, candidate string) bool {
	if len(part) > maxVectorIDBytes || len(candidate) != sha256.Size*2 {
		return false
	}
	var framed [8 + maxVectorIDBytes]byte
	binary.BigEndian.PutUint64(framed[:8], uint64(len(part)))
	copy(framed[8:], part)
	digest := sha256.Sum256(framed[:8+len(part)])
	var encoded [sha256.Size * 2]byte
	hex.Encode(encoded[:], digest[:])
	for index, value := range encoded {
		if candidate[index] != value {
			return false
		}
	}
	return true
}

func decodeSearchRecord(prefix, key string, encoded []byte, dimensions int) (persistedRecord, error) {
	var decoder searchRecordDecoder
	return decoder.decode(prefix, key, encoded, dimensions)
}

// searchRecordDecoder reuses the bounded vector buffer while one exact-search
// scan consumes records synchronously. Callers must not retain the returned
// record after decoding the next one.
type searchRecordDecoder struct {
	record persistedRecord
}

func (d *searchRecordDecoder) decode(prefix, key string, encoded []byte, dimensions int) (persistedRecord, error) {
	if !strings.HasPrefix(key, prefix) || len(key)-len(prefix) != sha256.Size*2 {
		return persistedRecord{}, ErrCorrupt
	}
	keyDigest := key[len(prefix):]
	values := d.record.Values[:0]
	d.record = persistedRecord{Values: values}
	if json.Unmarshal(encoded, &d.record) != nil || d.record.Version != formatVersion || !validID(d.record.ID) ||
		!matchesSinglePartDigest(d.record.ID, keyDigest) || len(d.record.Values) != dimensions || d.record.UpdatedAt.IsZero() {
		return persistedRecord{}, ErrCorrupt
	}
	norm, err := validateVectorNorm(d.record.Values)
	if err != nil || d.record.Checksum != vectorChecksum(d.record.ID, d.record.Values) || validateMetadata(d.record.Metadata) != nil ||
		(d.record.MetadataChecksum != "" && d.record.MetadataChecksum != metadataChecksum(d.record.Metadata)) ||
		(d.record.MetadataChecksum == "" && len(d.record.Metadata) != 0) {
		return persistedRecord{}, ErrCorrupt
	}
	d.record.Norm = norm
	return d.record, nil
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
