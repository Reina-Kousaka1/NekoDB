package vectordb

import (
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"sync"
	"testing"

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
