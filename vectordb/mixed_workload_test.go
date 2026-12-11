package vectordb

import (
	"context"
	"fmt"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

// Run explicitly: go test ./vectordb -run '^TestMixedWorkloadSample$' -v -count=3
// This reports an in-process comparison, not a latency SLA or a protocol test.
func TestMixedWorkloadSample(t *testing.T) {
	if testing.Short() {
		t.Skip("mixed workload sample")
	}
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "mixed.wal"))
	defer store.Close()
	const dimensions, records, samples = 256, 512, 120
	if _, _, err := engine.CreateCollection("1", "items", dimensions, "create"); err != nil {
		t.Fatal(err)
	}
	query := make([]float32, dimensions)
	for d := range query {
		query[d] = float32(d+1) / dimensions
	}
	for i := range records {
		values := make([]float32, dimensions)
		for d := range values {
			values[d] = float32((i+1)*(d+1)%997+1) / 997
		}
		if _, _, err := engine.Upsert("1", "items", fmt.Sprint(i), values, fmt.Sprintf("put-%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	for _, workers := range []int{0, 4} {
		t.Run(fmt.Sprintf("search-workers-%d", workers), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			var wg sync.WaitGroup
			var searches atomic.Int64
			started := make(chan struct{}, workers)
			for range workers {
				wg.Go(func() {
					first := true
					for ctx.Err() == nil {
						result, err := engine.SearchContext(ctx, "1", "items", query, CosineSimilarity, 10, SearchOptions{})
						if err != nil || len(result) != 10 {
							if ctx.Err() == nil {
								t.Errorf("vector search: %d results, %v", len(result), err)
							}
							return
						}
						searches.Add(1)
						if first {
							started <- struct{}{}
							first = false
						}
						// A small pause models repeated normal requests.
						select {
						case <-ctx.Done():
							return
						case <-time.After(5 * time.Millisecond):
						}
					}
				})
			}
			defer func() { cancel(); wg.Wait() }()
			for range workers {
				select {
				case <-started:
				case <-ctx.Done():
					t.Fatal("search workers did not finish their warmup")
				}
			}
			before := searches.Load()
			reads, writes := make([]time.Duration, 0, samples), make([]time.Duration, 0, samples)
			value := []byte("fixture")
			for i := range samples {
				if ctx.Err() != nil {
					t.Fatal("sample window timed out")
				}
				id := fmt.Sprintf("sample-%d-%d", workers, i)
				start := time.Now()
				_, err := store.Commit(id, []storage.Mutation{{Key: "cheap/value", Value: value}})
				writes = append(writes, time.Since(start))
				if err != nil {
					t.Fatal(err)
				}
				start = time.Now()
				got, ok, err := store.Get("cheap/value")
				reads = append(reads, time.Since(start))
				if err != nil || !ok || string(got) != "fixture" {
					t.Fatalf("read returned %q, %t, %v", got, ok, err)
				}
				time.Sleep(2 * time.Millisecond)
			}
			overlap := searches.Load() - before
			if workers > 0 && overlap < int64(workers) {
				t.Fatalf("insufficient search overlap: %d completed", overlap)
			}
			sort.Slice(reads, func(i, j int) bool { return reads[i] < reads[j] })
			sort.Slice(writes, func(i, j int) bool { return writes[i] < writes[j] })
			t.Logf("%d reads and writes each; searches=%d; get p50=%v p95=%v; commit p50=%v p95=%v",
				samples, overlap, reads[59], reads[113], writes[59], writes[113])
		})
	}
}
