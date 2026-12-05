package storage

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

const benchmarkBatchSize = 1_000

func BenchmarkStoreCommit(b *testing.B) {
	root := b.TempDir()
	storeDir, store := openBenchmarkStore(b, root)
	defer func() {
		_ = store.Close()
		_ = removeBenchmarkStore(storeDir)
	}()

	ids := make([]string, benchmarkBatchSize)
	for i := range ids {
		ids[i] = fmt.Sprintf("commit-%04d", i)
	}
	value := make([]byte, 128)
	mutation := []Mutation{{Key: "benchmark/value", Value: value}}
	b.SetBytes(int64(len(value)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if i > 0 && i%benchmarkBatchSize == 0 {
			b.StopTimer()
			if err := store.Close(); err != nil {
				b.Fatal(err)
			}
			if err := removeBenchmarkStore(storeDir); err != nil {
				b.Fatal(err)
			}
			storeDir, store = openBenchmarkStore(b, root)
			b.StartTimer()
		}
		if _, err := store.Commit(ids[i%benchmarkBatchSize], mutation); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkStoreGetParallel(b *testing.B) {
	storeDir, store := openBenchmarkStore(b, b.TempDir())
	defer func() {
		_ = store.Close()
		_ = removeBenchmarkStore(storeDir)
	}()

	keys := make([]string, 512)
	mutations := make([]Mutation, 0, 256)
	for i := range keys {
		keys[i] = fmt.Sprintf("benchmark/read/%04d", i)
		mutations = append(mutations, Mutation{Key: keys[i], Value: []byte("synthetic benchmark value")})
		if len(mutations) == cap(mutations) || i == len(keys)-1 {
			if _, err := store.Commit(fmt.Sprintf("seed-%d", i), mutations); err != nil {
				b.Fatal(err)
			}
			mutations = mutations[:0]
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		next := uint64(0)
		for pb.Next() {
			key := keys[next%uint64(len(keys))]
			next++
			if _, found, err := store.Get(key); err != nil || !found {
				b.Errorf("read %s: found=%t err=%v", key, found, err)
				return
			}
		}
	})
}

func BenchmarkStoreOpenReplay(b *testing.B) {
	storeDir, store := openBenchmarkStore(b, b.TempDir())
	mutations := make([]Mutation, 0, 256)
	for i := 0; i < 1_024; i++ {
		mutations = append(mutations, Mutation{Key: fmt.Sprintf("benchmark/replay/%04d", i), Value: []byte("synthetic replay value")})
		if len(mutations) == cap(mutations) || i == 1_023 {
			if _, err := store.Commit(fmt.Sprintf("replay-seed-%d", i), mutations); err != nil {
				b.Fatal(err)
			}
			mutations = mutations[:0]
		}
	}
	if err := store.Close(); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		opened, err := Open(filepath.Join(storeDir, "nekodb.wal"), testKey())
		if err != nil {
			b.Fatal(err)
		}
		if err := opened.Close(); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkStoreOpenReadOnlyReplay measures authenticated WAL recovery through
// a fixed read-only handle. Unlike OpenReplay, closing this handle does not
// perform the writable store's final sync, so the benchmark separates replay
// cost from the extra close-time flush.
func BenchmarkStoreOpenReadOnlyReplay(b *testing.B) {
	storeDir, store := openBenchmarkStore(b, b.TempDir())
	mutations := make([]Mutation, 0, 256)
	for i := 0; i < 1_024; i++ {
		mutations = append(mutations, Mutation{Key: fmt.Sprintf("benchmark/replay/%04d", i), Value: []byte("synthetic replay value")})
		if len(mutations) == cap(mutations) || i == 1_023 {
			if _, err := store.Commit(fmt.Sprintf("replay-seed-%d", i), mutations); err != nil {
				b.Fatal(err)
			}
			mutations = mutations[:0]
		}
	}
	if err := store.Close(); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		opened, err := OpenReadOnly(filepath.Join(storeDir, "nekodb.wal"), testKey())
		if err != nil {
			b.Fatal(err)
		}
		if err := opened.Close(); err != nil {
			b.Fatal(err)
		}
	}
}

func openBenchmarkStore(b *testing.B, root string) (string, *Store) {
	b.Helper()
	storeDir, err := os.MkdirTemp(root, "nekodb-bench-")
	if err != nil {
		b.Fatal(err)
	}
	store, err := Open(filepath.Join(storeDir, "nekodb.wal"), testKey())
	if err != nil {
		b.Fatal(err)
	}
	return storeDir, store
}

func removeBenchmarkStore(storeDir string) error {
	return os.RemoveAll(storeDir)
}
