package vectordb

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"path/filepath"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

func openTestEngine(t *testing.T, path string) (*storage.Store, *Engine) {
	t.Helper()
	key := make([]byte, 32)
	store, err := storage.Open(path, key)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	engine, err := New(store, "nekotori", "default")
	if err != nil {
		t.Fatalf("create engine: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store, engine
}

func TestExactSearchMetricsAndDeterministicOrdering(t *testing.T) {
	_, engine := openTestEngine(t, filepath.Join(t.TempDir(), "vectors.wal"))
	if _, _, err := engine.CreateCollection("123", "embeddings", 2, "create"); err != nil {
		t.Fatal(err)
	}
	for _, item := range []struct {
		id     string
		values []float32
	}{{"z", []float32{1, 0}}, {"a", []float32{1, 0}}, {"b", []float32{0.8, 0.6}}, {"c", []float32{-1, 0}}} {
		if _, _, err := engine.Upsert("123", "embeddings", item.id, item.values, "upsert-"+item.id); err != nil {
			t.Fatal(err)
		}
	}
	for _, test := range []struct {
		metric Metric
		want   []string
		scores []float64
	}{
		{CosineSimilarity, []string{"a", "z", "b", "c"}, []float64{1, 1, 0.8, -1}},
		{DotProduct, []string{"a", "z", "b", "c"}, []float64{1, 1, 0.8, -1}},
		{L2Distance, []string{"a", "z", "b", "c"}, []float64{0, 0, math.Sqrt(0.4), 2}},
	} {
		got, err := engine.Search("123", "embeddings", []float32{1, 0}, test.metric, MaxTopK)
		if err != nil {
			t.Fatalf("search %s: %v", test.metric, err)
		}
		if len(got) != len(test.want) {
			t.Fatalf("search %s returned %d results", test.metric, len(got))
		}
		for i, result := range got {
			if result.ID != test.want[i] || math.Abs(result.Score-test.scores[i]) > 1e-6 {
				t.Errorf("search %s result[%d]=%+v, want id=%s score=%g", test.metric, i, result, test.want[i], test.scores[i])
			}
		}
	}
	got, err := engine.Search("123", "embeddings", []float32{1, 0}, CosineSimilarity, 2)
	if err != nil || len(got) != 2 || got[0].ID != "a" || got[1].ID != "z" {
		t.Fatalf("top-k tie order got=%+v err=%v", got, err)
	}
}

func TestExactTopKMatchesFullSort(t *testing.T) {
	_, engine := openTestEngine(t, filepath.Join(t.TempDir(), "vectors.wal"))
	const dimensions = 17
	if _, _, err := engine.CreateCollection("heap-guild", "heap", dimensions, "create"); err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewSource(42))
	records := make([]Record, 96)
	for i := range records {
		values := make([]float32, dimensions)
		for j := range values {
			values[j] = rng.Float32()*2 - 1
		}
		records[i] = Record{ID: fmt.Sprintf("v-%03d", i), Values: values}
		if _, _, err := engine.Upsert("heap-guild", "heap", records[i].ID, values, fmt.Sprintf("upsert-%03d", i)); err != nil {
			t.Fatal(err)
		}
	}
	query := make([]float32, dimensions)
	for i := range query {
		query[i] = rng.Float32()*2 - 1
	}
	for _, metric := range []Metric{CosineSimilarity, DotProduct, L2Distance} {
		want := make([]Result, 0, len(records))
		for _, record := range records {
			score, err := scoreVector(metric, query, record.Values)
			if err != nil {
				t.Fatal(err)
			}
			want = append(want, Result{ID: record.ID, Score: score})
		}
		sort.Slice(want, func(i, j int) bool { return resultLess(want[i], want[j], metric) })
		for _, k := range []int{1, 10, 50, MaxTopK} {
			got, err := engine.Search("heap-guild", "heap", query, metric, k)
			if err != nil {
				t.Fatalf("search metric=%s k=%d: %v", metric, k, err)
			}
			limit := min(k, len(want))
			if len(got) != limit {
				t.Fatalf("metric=%s k=%d got %d results, want %d", metric, k, len(got), limit)
			}
			for i := range got {
				if got[i] != want[i] {
					t.Fatalf("metric=%s k=%d result[%d]=%+v, want %+v", metric, k, i, got[i], want[i])
				}
			}
		}
	}
}

func TestSearchContextThresholdAndTimeFilters(t *testing.T) {
	_, engine := openTestEngine(t, filepath.Join(t.TempDir(), "filtered.wal"))
	metricsBefore := Metrics()
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	engine.now = func() time.Time { return base }
	if _, _, err := engine.CreateCollection("filter-guild", "items", 2, "create"); err != nil {
		t.Fatal(err)
	}
	for i, item := range []struct {
		id     string
		values []float32
	}{{"old", []float32{1, 0}}, {"recent", []float32{0.8, 0.6}}, {"weak", []float32{-1, 0}}} {
		engine.now = func() time.Time { return base.Add(time.Duration(i) * time.Hour) }
		if _, _, err := engine.Upsert("filter-guild", "items", item.id, item.values, "put-"+item.id); err != nil {
			t.Fatal(err)
		}
	}
	threshold := 0.75
	after := base.Add(30 * time.Minute)
	got, err := engine.SearchContext(context.Background(), "filter-guild", "items", []float32{1, 0}, CosineSimilarity, 10,
		SearchOptions{MinScore: &threshold, UpdatedAfter: &after})
	if err != nil || len(got) != 1 || got[0].ID != "recent" {
		t.Fatalf("filtered search got=%+v err=%v", got, err)
	}
	maxDistance := 0.5
	got, err = engine.SearchContext(context.Background(), "filter-guild", "items", []float32{1, 0}, L2Distance, 10,
		SearchOptions{MaxDistance: &maxDistance})
	if err != nil || len(got) != 1 || got[0].ID != "old" {
		t.Fatalf("distance threshold search got=%+v err=%v", got, err)
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := engine.SearchContext(canceled, "filter-guild", "items", []float32{1, 0}, CosineSimilarity, 1, SearchOptions{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled search error=%v", err)
	}
	if _, err := engine.SearchContext(context.Background(), "filter-guild", "items", []float32{1, 0}, L2Distance, 1,
		SearchOptions{MinScore: &threshold}); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("invalid threshold error=%v", err)
	}
	metricsAfter := Metrics()
	if metricsAfter.TotalQueries < metricsBefore.TotalQueries+2 || metricsAfter.ActiveQueries != metricsBefore.ActiveQueries ||
		metricsAfter.DurationNanosTotal <= metricsBefore.DurationNanosTotal || metricsAfter.P99Milliseconds < 0 {
		t.Fatalf("vector query metrics before=%+v after=%+v", metricsBefore, metricsAfter)
	}
}

func TestMetadataFiltersAndIdempotencySurviveRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "metadata.wal")
	key := make([]byte, 32)
	store, err := storage.Open(path, key)
	if err != nil {
		t.Fatal(err)
	}
	engine, err := New(store, "error-memory", "default")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := engine.CreateCollection("guild-1", "errors", 3, "create"); err != nil {
		t.Fatal(err)
	}
	metadata := map[string]string{"module": "storage", "severity": "high", "fixed": "true"}
	_, firstReceipt, err := engine.UpsertWithMetadata("guild-1", "errors", "error-1", []float32{1, 2, 3}, metadata, "error-upsert")
	if err != nil || firstReceipt.Duplicate {
		t.Fatalf("initial metadata upsert receipt=%+v err=%v", firstReceipt, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = storage.Open(path, key)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	engine, err = New(store, "error-memory", "default")
	if err != nil {
		t.Fatal(err)
	}
	record, found, err := engine.Get("guild-1", "errors", "error-1")
	if err != nil || !found || !equalMetadata(record.Metadata, metadata) {
		t.Fatalf("restored metadata record=%+v found=%v err=%v", record, found, err)
	}
	if _, receipt, err := engine.UpsertWithMetadata("guild-1", "errors", "error-1", []float32{1, 2, 3}, metadata, "error-upsert"); err != nil || !receipt.Duplicate {
		t.Fatalf("restored idempotent retry receipt=%+v err=%v", receipt, err)
	}
	filter := map[string]string{"module": "storage", "fixed": "true"}
	results, err := engine.SearchContext(context.Background(), "guild-1", "errors", []float32{1, 2, 3}, CosineSimilarity, 10,
		SearchOptions{Metadata: filter})
	if err != nil || len(results) != 1 || results[0].ID != "error-1" {
		t.Fatalf("metadata-filtered search results=%+v err=%v", results, err)
	}
	changed := map[string]string{"module": "database"}
	if _, _, err := engine.UpsertWithMetadata("guild-1", "errors", "error-1", []float32{1, 2, 3}, changed, "error-upsert"); !errors.Is(err, storage.ErrIdempotencyConflict) {
		t.Fatalf("conflicting metadata retry error=%v", err)
	}
}

func TestConcurrentSearchesRemainExactAndBounded(t *testing.T) {
	_, engine := openTestEngine(t, filepath.Join(t.TempDir(), "concurrent-search.wal"))
	if _, _, err := engine.CreateCollection("concurrent", "items", 3, "create"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 80; i++ {
		values := []float32{float32(i + 1), 2, 3}
		if _, _, err := engine.Upsert("concurrent", "items", fmt.Sprintf("v-%03d", i), values, fmt.Sprintf("put-%03d", i)); err != nil {
			t.Fatal(err)
		}
	}
	const workers = 24
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results, err := engine.Search("concurrent", "items", []float32{1, 2, 3}, CosineSimilarity, 10)
			if err != nil {
				errs <- err
				return
			}
			if len(results) != 10 {
				errs <- fmt.Errorf("search returned %d results", len(results))
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}

func TestLegacyVectorRecordWithoutMetadataRemainsReadable(t *testing.T) {
	record := Record{ID: "legacy", Values: []float32{1, 2}, UpdatedAt: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	encoded, err := marshalRecord(record)
	if err != nil {
		t.Fatal(err)
	}
	var persisted map[string]any
	if err := json.Unmarshal(encoded, &persisted); err != nil {
		t.Fatal(err)
	}
	delete(persisted, "metadata_checksum")
	encoded, err = json.Marshal(persisted)
	if err != nil {
		t.Fatal(err)
	}
	got, err := unmarshalRecord(encoded, 2, "legacy")
	if err != nil || got.ID != record.ID || len(got.Metadata) != 0 {
		t.Fatalf("legacy record=%+v err=%v", got, err)
	}
}

func TestVectorMetadataChecksumDetectsModification(t *testing.T) {
	record := Record{ID: "error-1", Values: []float32{1, 2}, Metadata: map[string]string{"module": "storage"},
		UpdatedAt: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	encoded, err := marshalRecord(record)
	if err != nil {
		t.Fatal(err)
	}
	var persisted persistedRecord
	if err := json.Unmarshal(encoded, &persisted); err != nil {
		t.Fatal(err)
	}
	persisted.Metadata["module"] = "protocol"
	encoded, err = json.Marshal(persisted)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := unmarshalRecord(encoded, 2, record.ID); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("modified metadata error=%v", err)
	}
}

func TestValidationAndDimensionLimits(t *testing.T) {
	_, engine := openTestEngine(t, filepath.Join(t.TempDir(), "vectors.wal"))
	for _, test := range []struct {
		name string
		fn   func() error
	}{
		{"zero dimensions", func() error { _, _, err := engine.CreateCollection("1", "bad", 0, "c0"); return err }},
		{"too many dimensions", func() error { _, _, err := engine.CreateCollection("1", "bad", MaxDimensions+1, "c1"); return err }},
		{"nan", func() error {
			_, _, err := engine.Upsert("1", "bad", "x", []float32{float32(math.NaN())}, "nan")
			return err
		}},
		{"infinity", func() error {
			_, _, err := engine.Upsert("1", "bad", "x", []float32{float32(math.Inf(1))}, "inf")
			return err
		}},
		{"zero vector", func() error { _, _, err := engine.Upsert("1", "bad", "x", []float32{0}, "zero"); return err }},
	} {
		t.Run(test.name, func(t *testing.T) {
			if err := test.fn(); !errors.Is(err, ErrInvalidRequest) && !errors.Is(err, ErrInvalidVector) {
				t.Fatalf("error=%v, want validation error", err)
			}
		})
	}
	if _, _, err := engine.CreateCollection("1", "items", 2, "create"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := engine.Upsert("1", "items", "id", []float32{1}, "short"); !errors.Is(err, ErrDimensionMismatch) {
		t.Fatalf("upsert dimension error=%v", err)
	}
	if _, err := engine.Search("1", "items", []float32{1}, CosineSimilarity, 1); !errors.Is(err, ErrDimensionMismatch) {
		t.Fatalf("search dimension error=%v", err)
	}
	if _, err := engine.Search("1", "items", []float32{1, 0}, CosineSimilarity, MaxTopK+1); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("top-k limit error=%v", err)
	}
}

func FuzzValidateVector(f *testing.F) {
	f.Add([]byte{0, 0, 128, 63, 0, 0, 0, 64})
	f.Add([]byte{0, 0, 0, 0})
	f.Add([]byte{0, 0, 192, 127})
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) == 0 || len(data) > MaxDimensions*4 || len(data)%4 != 0 {
			return
		}
		values := make([]float32, len(data)/4)
		for i := range values {
			values[i] = math.Float32frombits(binary.LittleEndian.Uint32(data[i*4 : i*4+4]))
		}
		_ = validateVector(values)
	})
}

func TestGuildApplicationAndNamespaceIsolation(t *testing.T) {
	store, first := openTestEngine(t, filepath.Join(t.TempDir(), "vectors.wal"))
	if _, _, err := first.CreateCollection("guild-a", "shared", 2, "create-a"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := first.Upsert("guild-a", "shared", "one", []float32{1, 2}, "put-a"); err != nil {
		t.Fatal(err)
	}
	if _, err := first.Collection("guild-b", "shared"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("cross-guild collection read error=%v", err)
	}
	otherApp, err := New(store, "kitty", "default")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := otherApp.Collection("guild-a", "shared"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("cross-application read error=%v", err)
	}
	otherNamespace, err := New(store, "nekotori", "sandbox")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := otherNamespace.Collection("guild-a", "shared"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("cross-namespace read error=%v", err)
	}
}

func TestConcurrentIdempotentWritesAndConflict(t *testing.T) {
	_, engine := openTestEngine(t, filepath.Join(t.TempDir(), "vectors.wal"))
	if _, _, err := engine.CreateCollection("1", "items", 3, "create"); err != nil {
		t.Fatal(err)
	}
	const workers = 24
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _, err := engine.Upsert("1", "items", "same", []float32{1, 2, 3}, "same-operation")
			if err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("concurrent write: %v", err)
	}
	collection, err := engine.Collection("1", "items")
	if err != nil || collection.Count != 1 {
		t.Fatalf("collection after duplicate writes=%+v err=%v", collection, err)
	}
	if _, _, err := engine.Upsert("1", "items", "different", []float32{3, 2, 1}, "same-operation"); !errors.Is(err, storage.ErrIdempotencyConflict) {
		t.Fatalf("reused idempotency key error=%v", err)
	}
}

func TestPersistenceAndIdempotencyAfterReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "vectors.wal")
	store, engine := openTestEngine(t, path)
	if _, _, err := engine.CreateCollection("42", "semantic", 2, "create"); err != nil {
		t.Fatal(err)
	}
	original, receipt, err := engine.Upsert("42", "semantic", "doc-1", []float32{0.25, 0.75}, "write-1")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	key := make([]byte, 32)
	reopened, err := storage.Open(path, key)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	restored, err := New(reopened, "nekotori", "default")
	if err != nil {
		t.Fatal(err)
	}
	got, found, err := restored.Get("42", "semantic", "doc-1")
	if err != nil || !found || got.UpdatedAt != original.UpdatedAt || got.Values[0] != 0.25 || got.Values[1] != 0.75 {
		t.Fatalf("restored vector=%+v found=%v err=%v", got, found, err)
	}
	replayed, duplicateReceipt, err := restored.Upsert("42", "semantic", "doc-1", []float32{0.25, 0.75}, "write-1")
	if err != nil || !duplicateReceipt.Duplicate || duplicateReceipt.Sequence != receipt.Sequence || replayed.UpdatedAt != original.UpdatedAt {
		t.Fatalf("replayed vector=%+v receipt=%+v err=%v", replayed, duplicateReceipt, err)
	}
}

func TestConcurrentGuildOperations(t *testing.T) {
	_, engine := openTestEngine(t, filepath.Join(t.TempDir(), "vectors.wal"))
	for _, guild := range []string{"1", "2", "3", "4"} {
		if _, _, err := engine.CreateCollection(guild, "items", 2, "create-"+guild); err != nil {
			t.Fatal(err)
		}
	}
	var wg sync.WaitGroup
	errs := make(chan error, 80)
	for guildIndex := 1; guildIndex <= 4; guildIndex++ {
		guild := fmt.Sprint(guildIndex)
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				id := fmt.Sprintf("v-%02d", i)
				if _, _, err := engine.Upsert(guild, "items", id, []float32{float32(i + 1), 1}, "put-"+guild+"-"+id); err != nil {
					errs <- err
				}
			}(i)
		}
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("guild write: %v", err)
	}
	for _, guild := range []string{"1", "2", "3", "4"} {
		collection, err := engine.Collection(guild, "items")
		if err != nil || collection.Count != 8 {
			t.Errorf("guild %s collection=%+v err=%v", guild, collection, err)
		}
	}
}

func BenchmarkExactVectorSearch1000(b *testing.B) {
	path := filepath.Join(b.TempDir(), "vectors.wal")
	key := make([]byte, 32)
	store, err := storage.Open(path, key)
	if err != nil {
		b.Fatal(err)
	}
	defer store.Close()
	engine, err := New(store, "benchmark", "default")
	if err != nil {
		b.Fatal(err)
	}
	if _, _, err := engine.CreateCollection("1", "items", 128, "create"); err != nil {
		b.Fatal(err)
	}
	for i := 0; i < MaxCollectionVectors; i++ {
		values := make([]float32, 128)
		for d := range values {
			values[d] = float32((i+1)*(d+1)%997+1) / 997
		}
		if _, _, err := engine.Upsert("1", "items", fmt.Sprintf("v-%04d", i), values, fmt.Sprintf("put-%04d", i)); err != nil {
			b.Fatal(err)
		}
	}
	query := make([]float32, 128)
	for i := range query {
		query[i] = float32(i+1) / 128
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := engine.Search("1", "items", query, CosineSimilarity, 10); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkExactVectorSearchMatrix(b *testing.B) {
	for _, dimensions := range []int{32, 128, 384, 768, 1536, 2048} {
		for _, count := range []int{32, 128, MaxCollectionVectors} {
			name := fmt.Sprintf("d%d/n%d", dimensions, count)
			b.Run(name, func(b *testing.B) {
				b.StopTimer()
				path := filepath.Join(b.TempDir(), "vectors.wal")
				store, err := storage.Open(path, make([]byte, 32))
				if err != nil {
					b.Fatal(err)
				}
				defer store.Close()
				engine, err := New(store, "matrix", "default")
				if err != nil {
					b.Fatal(err)
				}
				if _, _, err := engine.CreateCollection("1", "items", dimensions, "create"); err != nil {
					b.Fatal(err)
				}
				for i := 0; i < count; i++ {
					values := make([]float32, dimensions)
					for d := range values {
						values[d] = float32((i+1)*(d+3)%997+1) / 997
					}
					if _, _, err := engine.Upsert("1", "items", fmt.Sprintf("v-%04d", i), values, fmt.Sprintf("put-%04d", i)); err != nil {
						b.Fatal(err)
					}
				}
				query := make([]float32, dimensions)
				for d := range query {
					query[d] = float32(d+1) / float32(dimensions)
				}
				for _, metric := range []Metric{CosineSimilarity, DotProduct, L2Distance} {
					for _, topK := range []int{1, 10, 50, MaxTopK} {
						b.Run(fmt.Sprintf("%s/k%d", metric, topK), func(b *testing.B) {
							b.ReportAllocs()
							b.ResetTimer()
							for i := 0; i < b.N; i++ {
								if _, err := engine.Search("1", "items", query, metric, topK); err != nil {
									b.Fatal(err)
								}
							}
						})
					}
				}
			})
		}
	}
}
