package command

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

const dailyCommandBenchmarkBatchSize = 128

func BenchmarkDailyCommandExecute(b *testing.B) {
	root := b.TempDir()
	storeDir, store, engine := openDailyCommandBenchmarkStore(b, root)
	defer func() {
		_ = store.Close()
		_ = os.RemoveAll(storeDir)
	}()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if i > 0 && i%dailyCommandBenchmarkBatchSize == 0 {
			b.StopTimer()
			if err := store.Close(); err != nil {
				b.Fatal(err)
			}
			if err := os.RemoveAll(storeDir); err != nil {
				b.Fatal(err)
			}
			storeDir, store, engine = openDailyCommandBenchmarkStore(b, root)
			b.StartTimer()
		}

		invocation := Invocation{
			ApplicationID:  "nekotori",
			Namespace:      "economy",
			Name:           "daily",
			GuildID:        "benchmark-guild",
			UserID:         fmt.Sprintf("member-%06d", i%dailyCommandBenchmarkBatchSize),
			IdempotencyKey: fmt.Sprintf("daily-%06d", i%dailyCommandBenchmarkBatchSize),
		}
		if _, err := engine.Execute(invocation); err != nil {
			b.Fatal(err)
		}
	}
}

func openDailyCommandBenchmarkStore(b *testing.B, root string) (string, *storage.Store, *Engine) {
	b.Helper()
	storeDir, err := os.MkdirTemp(root, "nekodb-daily-bench-")
	if err != nil {
		b.Fatal(err)
	}
	store, err := storage.Open(filepath.Join(storeDir, "nekodb.wal"), []byte("0123456789abcdef0123456789abcdef"))
	if err != nil {
		b.Fatal(err)
	}
	engine, err := New(store)
	if err != nil {
		_ = store.Close()
		_ = os.RemoveAll(storeDir)
		b.Fatal(err)
	}
	if _, err := engine.PutDefinition("nekotori", "economy", Definition{
		Name: "daily", Version: 1, Kind: KindDaily, Enabled: true,
		DailyReward: 100, CooldownMS: int64(24 * time.Hour / time.Millisecond),
	}); err != nil {
		_ = store.Close()
		_ = os.RemoveAll(storeDir)
		b.Fatal(err)
	}
	return storeDir, store, engine
}
