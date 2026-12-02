package economy

import (
	"fmt"
	"path/filepath"
	"runtime"
	"sort"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

const portfolioBenchmarkMembers = 64

func BenchmarkFinancialPortfolios(b *testing.B) {
	companyConfig := CompanyPortfolioConfig{DefinitionVersion: 1, Assets: []CompanyAssetDefinition{{
		ID: "tea-shop", Name: "Tea Shop", FoundingCost: 10, DailyRevenue: 2,
		UpgradeBaseCost: 5, RevenuePerLevel: 1, MaxLevel: 1,
	}}}
	propertyConfig := PropertyPortfolioConfig{DefinitionVersion: 1, Assets: []PropertyAssetDefinition{{
		ID: "cottage", Name: "Moon Cottage", PurchaseCost: 10, DailyIncome: 2,
	}}}
	benchmarks := []struct {
		name      string
		setup     string
		repeated  bool
		operation func(*Engine, string, int) error
	}{
		{name: "BalanceRead", repeated: true, operation: func(e *Engine, owner string, _ int) error {
			_, err := e.Balance("guild-0", owner)
			return err
		}},
		{name: "WalletUpdateAndLedger", operation: func(e *Engine, owner string, i int) error {
			_, err := e.AdjustWallet("guild-0", owner, "operator", 1, "synthetic benchmark wallet update", fmt.Sprintf("bench-wallet-%d", i))
			return err
		}},
		{name: "CompanyFound", operation: func(e *Engine, owner string, i int) error {
			_, err := e.CompanyPortfolio("found", "guild-0", owner, "tea-shop", "Benchmark Tea", fmt.Sprintf("bench-company-found-%d", i), companyConfig)
			return err
		}},
		{name: "CompanyStatus", setup: "company", repeated: true, operation: func(e *Engine, owner string, _ int) error {
			_, err := e.CompanyPortfolio("status", "guild-0", owner, "tea-shop", "", "", companyConfig)
			return err
		}},
		{name: "CompanyCollect", setup: "company", operation: func(e *Engine, owner string, i int) error {
			_, err := e.CompanyPortfolio("collect", "guild-0", owner, "tea-shop", "", fmt.Sprintf("bench-company-collect-%d", i), companyConfig)
			return err
		}},
		{name: "CompanyUpgrade", setup: "company", operation: func(e *Engine, owner string, i int) error {
			_, err := e.CompanyPortfolio("upgrade", "guild-0", owner, "tea-shop", "", fmt.Sprintf("bench-company-upgrade-%d", i), companyConfig)
			return err
		}},
		{name: "PropertyBuy", operation: func(e *Engine, owner string, i int) error {
			_, err := e.PropertyPortfolio("buy", "guild-0", owner, "cottage", fmt.Sprintf("bench-property-buy-%d", i), propertyConfig)
			return err
		}},
		{name: "PropertyStatus", setup: "property", repeated: true, operation: func(e *Engine, owner string, _ int) error {
			_, err := e.PropertyPortfolio("status", "guild-0", owner, "cottage", "", propertyConfig)
			return err
		}},
		{name: "PropertyCollect", setup: "property", operation: func(e *Engine, owner string, i int) error {
			_, err := e.PropertyPortfolio("collect", "guild-0", owner, "cottage", fmt.Sprintf("bench-property-collect-%d", i), propertyConfig)
			return err
		}},
	}
	for _, benchmark := range benchmarks {
		b.Run(benchmark.name, func(b *testing.B) {
			if b.N > portfolioBenchmarkMembers {
				b.Fatalf("run with -benchtime=%dx; benchmark seeds one distinct member per operation", portfolioBenchmarkMembers)
			}
			now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
			store, engine := openPortfolioBenchmarkEngine(b, filepath.Join(b.TempDir(), "benchmark.wal"), &now)
			defer store.Close()
			for i := 0; i < portfolioBenchmarkMembers; i++ {
				owner := fmt.Sprintf("member-%02d", i)
				if _, err := engine.AdjustWallet("guild-0", owner, "operator", 1_000,
					"synthetic benchmark funding", fmt.Sprintf("bench-fund-%d", i)); err != nil {
					b.Fatal(err)
				}
				if benchmark.setup == "company" {
					if _, err := engine.CompanyPortfolio("found", "guild-0", owner, "tea-shop", "Benchmark Tea", fmt.Sprintf("bench-seed-company-%d", i), companyConfig); err != nil {
						b.Fatal(err)
					}
				}
				if benchmark.setup == "property" {
					if _, err := engine.PropertyPortfolio("buy", "guild-0", owner, "cottage", fmt.Sprintf("bench-seed-property-%d", i), propertyConfig); err != nil {
						b.Fatal(err)
					}
				}
			}
			samples := make([]int64, b.N)
			repetitions := 1
			if benchmark.repeated {
				repetitions = 1_024
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				operationStarted := time.Now()
				for repetition := 0; repetition < repetitions; repetition++ {
					if err := benchmark.operation(engine, fmt.Sprintf("member-%02d", i), i); err != nil {
						b.Fatal(err)
					}
				}
				samples[i] = time.Since(operationStarted).Nanoseconds() / int64(repetitions)
			}
			elapsed := b.Elapsed()
			b.StopTimer()
			reportLatencyQuantiles(b, samples)
			operationCount := float64(b.N * repetitions)
			b.ReportMetric(operationCount/elapsed.Seconds(), "ops/s")
			b.ReportMetric(float64(elapsed.Nanoseconds())/operationCount, "mean-ns/op")
		})
	}
}

func BenchmarkConcurrentTransactionsAcrossGuilds(b *testing.B) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	store, engine := openPortfolioBenchmarkEngine(b, filepath.Join(b.TempDir(), "parallel-benchmark.wal"), &now)
	defer store.Close()
	var next atomic.Uint64
	samples := make([]int64, b.N)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			index := int(next.Add(1) - 1)
			id := uint64(index + 1)
			guild := fmt.Sprintf("guild-%02d", id%16)
			owner := fmt.Sprintf("member-%d", id)
			started := time.Now()
			if _, err := engine.AdjustWallet(guild, owner, "operator", 1, "synthetic parallel benchmark", fmt.Sprintf("bench-parallel-%d", id)); err != nil {
				b.Errorf("parallel transaction: %v", err)
				return
			}
			samples[index] = time.Since(started).Nanoseconds()
		}
	})
	elapsed := b.Elapsed()
	b.StopTimer()
	reportLatencyQuantiles(b, samples)
	b.ReportMetric(float64(b.N)/elapsed.Seconds(), "ops/s")
}

func TestPortfolioResidentMemorySample(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "memory-benchmark.wal"), &now)
	defer store.Close()
	config := CompanyPortfolioConfig{DefinitionVersion: 1, Assets: []CompanyAssetDefinition{{
		ID: "tea-shop", Name: "Tea Shop", FoundingCost: 10, DailyRevenue: 2,
	}}}
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	for i := 0; i < portfolioBenchmarkMembers; i++ {
		owner := fmt.Sprintf("member-%02d", i)
		if _, err := engine.AdjustWallet("guild-0", owner, "operator", 100,
			"synthetic resident-memory funding", fmt.Sprintf("memory-fund-%d", i)); err != nil {
			t.Fatal(err)
		}
		if _, err := engine.CompanyPortfolio("found", "guild-0", owner, "tea-shop", "Benchmark Tea", fmt.Sprintf("memory-found-%d", i), config); err != nil {
			t.Fatal(err)
		}
	}
	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	t.Logf("synthetic 64-member company portfolio retained heap: %d bytes across %d Go heap objects",
		after.HeapAlloc-before.HeapAlloc, after.HeapObjects-before.HeapObjects)
}

func openPortfolioBenchmarkEngine(b *testing.B, path string, now *time.Time) (*storage.Store, *Engine) {
	b.Helper()
	store, err := storage.Open(path, []byte("0123456789abcdef0123456789abcdef"))
	if err != nil {
		b.Fatal(err)
	}
	engine, err := New(store, DailyConfig{Reward: 1, Cooldown: 24 * time.Hour})
	if err != nil {
		_ = store.Close()
		b.Fatal(err)
	}
	engine.now = func() time.Time { return *now }
	return store, engine
}

func reportLatencyQuantiles(b *testing.B, samples []int64) {
	b.Helper()
	if len(samples) == 0 {
		return
	}
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	for label, percentile := range map[string]int{"p50-ns": 50, "p95-ns": 95, "p99-ns": 99} {
		index := (percentile*len(samples) + 99) / 100
		if index > 0 {
			index--
		}
		b.ReportMetric(float64(samples[index]), label)
	}
}
