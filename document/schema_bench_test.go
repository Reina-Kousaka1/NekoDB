package document

import (
	"fmt"
	"path/filepath"
	"testing"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

func BenchmarkOpenWithConstraints(b *testing.B) {
	for _, documentCount := range []int{100, 1_000, 10_000} {
		b.Run(fmt.Sprintf("documents-%d", documentCount), func(b *testing.B) {
			b.StopTimer()
			store, indexes, constraints, _ := seedConstraintBenchmark(b, documentCount)
			b.ReportAllocs()
			b.ResetTimer()
			b.StartTimer()
			for i := 0; i < b.N; i++ {
				if _, err := OpenWithConstraints(store, "records", indexes, constraints); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkMigrateSchema(b *testing.B) {
	for _, documentCount := range []int{100, 1_000, 10_000} {
		b.Run(fmt.Sprintf("documents-%d", documentCount), func(b *testing.B) {
			b.StopTimer()
			_, _, constraints, collection := seedConstraintBenchmark(b, documentCount)
			b.ReportAllocs()
			b.ResetTimer()
			b.StartTimer()
			for i := 0; i < b.N; i++ {
				updated, err := collection.MigrateSchema(fmt.Sprintf("schema-migration-%d", i), constraints)
				if err != nil {
					b.Fatalf("migrate schema at iteration %d: %v", i, err)
				}
				collection = updated
			}
		})
	}
}

func BenchmarkVerifyIndexes(b *testing.B) {
	for _, documentCount := range []int{100, 1_000, 10_000} {
		b.Run(fmt.Sprintf("documents-%d", documentCount), func(b *testing.B) {
			b.StopTimer()
			_, _, _, collection := seedConstraintBenchmark(b, documentCount)
			b.ReportAllocs()
			b.ResetTimer()
			b.StartTimer()
			for i := 0; i < b.N; i++ {
				stats, err := collection.VerifyIndexes()
				if err != nil || stats.Documents != documentCount {
					b.Fatalf("integrity check documents=%d err=%v", stats.Documents, err)
				}
			}
		})
	}
}

func BenchmarkVerifyAllIndexesAcrossCollections(b *testing.B) {
	for _, collectionCount := range []int{1, 8, 32} {
		b.Run(fmt.Sprintf("collections-%d", collectionCount), func(b *testing.B) {
			b.StopTimer()
			store, err := storage.Open(filepath.Join(b.TempDir(), "schema-catalog-benchmark.wal"), testDocumentKey())
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { _ = store.Close() })
			const documentCount = 64
			for collectionIndex := 0; collectionIndex < collectionCount; collectionIndex++ {
				name := fmt.Sprintf("records-%02d", collectionIndex)
				collection, err := OpenWithConstraints(store, name, []Index{{Field: "name", Unique: true}},
					[]FieldConstraint{{Field: "name", Type: FieldString, Required: true}})
				if err != nil {
					b.Fatal(err)
				}
				operations := make([]Operation, 0, documentCount)
				for index := 0; index < documentCount; index++ {
					id := fmt.Sprintf("record-%04d", index)
					operations = append(operations, Operation{ID: id,
						Data: []byte(fmt.Sprintf(`{"name":%q}`, id))})
				}
				if _, err := collection.Apply(fmt.Sprintf("seed-%02d", collectionIndex), operations); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			b.StartTimer()
			for i := 0; i < b.N; i++ {
				stats, err := VerifyAllIndexes(store)
				if err != nil || stats.Collections != collectionCount || stats.Documents != collectionCount*documentCount {
					b.Fatalf("catalog verification stats=%+v err=%v", stats, err)
				}
			}
		})
	}
}

func seedConstraintBenchmark(tb testing.TB, documentCount int) (*storage.Store, []Index, []FieldConstraint, *Collection) {
	tb.Helper()
	store, err := storage.Open(filepath.Join(tb.TempDir(), "schema-benchmark.wal"), testDocumentKey())
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = store.Close() })
	indexes := []Index{{Field: "name", Unique: true}}
	constraints := []FieldConstraint{{Field: "name", Type: FieldString, Required: true}}
	collection, err := OpenWithConstraints(store, "records", indexes, constraints)
	if err != nil {
		tb.Fatal(err)
	}
	const batchSize = 48
	for offset := 0; offset < documentCount; offset += batchSize {
		end := min(offset+batchSize, documentCount)
		operations := make([]Operation, 0, end-offset)
		for i := offset; i < end; i++ {
			id := fmt.Sprintf("record-%06d", i)
			operations = append(operations, Operation{ID: id, Data: []byte(fmt.Sprintf(`{"name":%q}`, id))})
		}
		if _, err := collection.Apply(fmt.Sprintf("seed-%06d", offset), operations); err != nil {
			tb.Fatal(err)
		}
	}
	return store, indexes, constraints, collection
}
