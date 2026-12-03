package client

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/protocol/v1"
)

// CreateVectorCollection creates an immutable-dimension collection scoped to
// the authenticated application, namespace, and guild. Reuse idempotencyKey
// to resolve a response lost after commit.
func (c *Client) CreateVectorCollection(ctx context.Context, namespace, guildID, name string, dimensions int,
	requestID, idempotencyKey string) (v1.VectorCollection, bool, v1.Receipt, error) {
	if namespace == "" || guildID == "" || name == "" || dimensions < 1 || dimensions > v1.MaxVectorDimensions || requestID == "" || idempotencyKey == "" {
		return v1.VectorCollection{}, false, v1.Receipt{}, v1.ErrInvalidFrame
	}
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID, Operation: "vector-collection-create",
		Namespace: namespace, GuildID: guildID, VectorCollection: name, VectorDimensions: dimensions, IdempotencyKey: idempotencyKey})
	if err != nil {
		return v1.VectorCollection{}, false, v1.Receipt{}, err
	}
	if !response.OK || response.VectorCollection == nil || response.VectorRecord != nil || len(response.VectorResults) != 0 || response.Receipt == nil {
		return v1.VectorCollection{}, response.Duplicate, v1.Receipt{}, fmt.Errorf("NekoDB vector collection creation was rejected: %s", response.Code)
	}
	collection := *response.VectorCollection
	if collection.Name != name || collection.GuildID != guildID || collection.Dimensions != dimensions || collection.Count != 0 {
		return v1.VectorCollection{}, response.Duplicate, v1.Receipt{}, v1.ErrInvalidFrame
	}
	return collection, response.Duplicate, *response.Receipt, nil
}

// UpsertVector stores one dense vector atomically and returns its durable
// receipt. The idempotency key must be reused after an unknown outcome.
func (c *Client) UpsertVector(ctx context.Context, namespace, guildID, collection, id string, values []float32,
	requestID, idempotencyKey string) (v1.VectorRecord, bool, v1.Receipt, error) {
	return c.UpsertVectorWithMetadata(ctx, namespace, guildID, collection, id, values, nil, requestID, idempotencyKey)
}

// UpsertVectorWithMetadata stores a vector with bounded generic filter fields.
func (c *Client) UpsertVectorWithMetadata(ctx context.Context, namespace, guildID, collection, id string,
	values []float32, metadata map[string]string, requestID, idempotencyKey string) (v1.VectorRecord, bool, v1.Receipt, error) {
	if namespace == "" || guildID == "" || collection == "" || id == "" || len(values) < 1 || len(values) > v1.MaxVectorDimensions || requestID == "" || idempotencyKey == "" {
		return v1.VectorRecord{}, false, v1.Receipt{}, v1.ErrInvalidFrame
	}
	requestValues := append([]float32(nil), values...)
	operation := "vector-upsert"
	if len(metadata) != 0 {
		operation = "vector-upsert-metadata"
	}
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID, Operation: operation,
		Namespace: namespace, GuildID: guildID, VectorCollection: collection, VectorID: id,
		Vector: requestValues, VectorMetadata: cloneVectorMetadata(metadata), IdempotencyKey: idempotencyKey})
	if err != nil {
		return v1.VectorRecord{}, false, v1.Receipt{}, err
	}
	if !response.OK || response.VectorRecord == nil || response.VectorCollection != nil || len(response.VectorResults) != 0 || response.Receipt == nil {
		return v1.VectorRecord{}, response.Duplicate, v1.Receipt{}, fmt.Errorf("NekoDB vector upsert was rejected: %s", response.Code)
	}
	record := *response.VectorRecord
	if record.ID != id || len(record.Values) != len(requestValues) || record.UpdatedAt.IsZero() || !equalVectorMetadata(record.Metadata, metadata) {
		return v1.VectorRecord{}, response.Duplicate, v1.Receipt{}, v1.ErrInvalidFrame
	}
	for i, value := range record.Values {
		if math.IsNaN(float64(value)) || math.IsInf(float64(value), 0) || value != requestValues[i] {
			return v1.VectorRecord{}, response.Duplicate, v1.Receipt{}, v1.ErrInvalidFrame
		}
	}
	record.Values = append([]float32(nil), record.Values...)
	record.Metadata = cloneVectorMetadata(record.Metadata)
	return record, response.Duplicate, *response.Receipt, nil
}

// GetVector reads and verifies one vector. The server authorizes this
// operation independently from vector writes.
func (c *Client) GetVector(ctx context.Context, namespace, guildID, collection, id, requestID string) (v1.VectorRecord, error) {
	if namespace == "" || guildID == "" || collection == "" || id == "" || requestID == "" {
		return v1.VectorRecord{}, v1.ErrInvalidFrame
	}
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID, Operation: "vector-get",
		Namespace: namespace, GuildID: guildID, VectorCollection: collection, VectorID: id})
	if err != nil {
		return v1.VectorRecord{}, err
	}
	if !response.OK || response.VectorRecord == nil || response.VectorCollection != nil || response.Receipt != nil || len(response.VectorResults) != 0 {
		return v1.VectorRecord{}, fmt.Errorf("NekoDB vector read was rejected: %s", response.Code)
	}
	record := *response.VectorRecord
	if record.ID != id || len(record.Values) == 0 || len(record.Values) > v1.MaxVectorDimensions || record.UpdatedAt.IsZero() {
		return v1.VectorRecord{}, v1.ErrInvalidFrame
	}
	for _, value := range record.Values {
		if math.IsNaN(float64(value)) || math.IsInf(float64(value), 0) {
			return v1.VectorRecord{}, v1.ErrInvalidFrame
		}
	}
	record.Values = append([]float32(nil), record.Values...)
	record.Metadata = cloneVectorMetadata(record.Metadata)
	return record, nil
}

// DeleteVector atomically removes one vector and returns whether it existed.
// Deletion retries require the same idempotencyKey.
func (c *Client) DeleteVector(ctx context.Context, namespace, guildID, collection, id, requestID,
	idempotencyKey string) (deleted, duplicate bool, receipt v1.Receipt, err error) {
	if namespace == "" || guildID == "" || collection == "" || id == "" || requestID == "" || idempotencyKey == "" {
		return false, false, v1.Receipt{}, v1.ErrInvalidFrame
	}
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID, Operation: "vector-delete",
		Namespace: namespace, GuildID: guildID, VectorCollection: collection, VectorID: id, IdempotencyKey: idempotencyKey})
	if err != nil {
		return false, false, v1.Receipt{}, err
	}
	if !response.OK || response.VectorCollection != nil || response.VectorRecord != nil || len(response.VectorResults) != 0 || response.Receipt == nil {
		return false, response.Duplicate, v1.Receipt{}, fmt.Errorf("NekoDB vector deletion was rejected: %s", response.Code)
	}
	return response.Found, response.Duplicate, *response.Receipt, nil
}

// SearchVectors performs exact top-k search. Cosine and dot-product results
// are descending; L2 results are ascending; ties sort by vector ID.
func (c *Client) SearchVectors(ctx context.Context, namespace, guildID, collection string, query []float32,
	metric string, topK int, requestID string) ([]v1.VectorResult, error) {
	return c.SearchVectorsWithOptions(ctx, namespace, guildID, collection, query, metric, topK, requestID, nil, nil, nil, nil, nil)
}

// SearchVectorsWithOptions adds score/distance thresholds and exclusive
// UpdatedAt time bounds to exact vector search.
func (c *Client) SearchVectorsWithOptions(ctx context.Context, namespace, guildID, collection string, query []float32,
	metric string, topK int, requestID string, minScore, maxDistance *float64,
	updatedAfter, updatedBefore *time.Time, metadataFilter map[string]string) ([]v1.VectorResult, error) {
	if namespace == "" || guildID == "" || collection == "" || len(query) < 1 || len(query) > v1.MaxVectorDimensions ||
		(topK < 1 || topK > v1.MaxVectorTopK) || requestID == "" ||
		(metric != "cosine" && metric != "dot" && metric != "l2") ||
		minScore != nil && (metric == "l2" || math.IsNaN(*minScore) || math.IsInf(*minScore, 0)) ||
		maxDistance != nil && (metric != "l2" || *maxDistance < 0 || math.IsNaN(*maxDistance) || math.IsInf(*maxDistance, 0)) ||
		updatedAfter != nil && updatedAfter.IsZero() || updatedBefore != nil && updatedBefore.IsZero() ||
		updatedAfter != nil && updatedBefore != nil && !updatedAfter.Before(*updatedBefore) {
		return nil, v1.ErrInvalidFrame
	}
	operation := "vector-search"
	if minScore != nil || maxDistance != nil || updatedAfter != nil || updatedBefore != nil || len(metadataFilter) != 0 {
		operation = "vector-search-filtered"
	}
	response, err := c.Do(ctx, v1.Request{Version: v1.Version, RequestID: requestID, Operation: operation,
		Namespace: namespace, GuildID: guildID, VectorCollection: collection,
		Vector: append([]float32(nil), query...), VectorMetric: metric, VectorTopK: topK,
		VectorMinScore: minScore, VectorMaxDistance: maxDistance,
		VectorUpdatedAfter: updatedAfter, VectorUpdatedBefore: updatedBefore, VectorMetadataFilter: cloneVectorMetadata(metadataFilter)})
	if err != nil {
		return nil, err
	}
	if !response.OK || response.VectorCollection != nil || response.VectorRecord != nil || response.Receipt != nil || len(response.VectorResults) > topK {
		return nil, fmt.Errorf("NekoDB vector search was rejected: %s", response.Code)
	}
	seen := make(map[string]struct{}, len(response.VectorResults))
	for i, result := range response.VectorResults {
		if result.ID == "" || math.IsNaN(result.Score) || math.IsInf(result.Score, 0) {
			return nil, v1.ErrInvalidFrame
		}
		if _, ok := seen[result.ID]; ok {
			return nil, v1.ErrInvalidFrame
		}
		seen[result.ID] = struct{}{}
		if i == 0 {
			continue
		}
		previous := response.VectorResults[i-1]
		if metric == "l2" {
			if result.Score < previous.Score || (result.Score == previous.Score && result.ID < previous.ID) {
				return nil, v1.ErrInvalidFrame
			}
		} else if result.Score > previous.Score || (result.Score == previous.Score && result.ID < previous.ID) {
			return nil, v1.ErrInvalidFrame
		}
	}
	return append([]v1.VectorResult(nil), response.VectorResults...), nil
}

func cloneVectorMetadata(metadata map[string]string) map[string]string {
	if len(metadata) == 0 {
		return nil
	}
	clone := make(map[string]string, len(metadata))
	for key, value := range metadata {
		clone[key] = value
	}
	return clone
}

func equalVectorMetadata(a, b map[string]string) bool {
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
