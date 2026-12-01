package command

import (
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestConcurrentDailyCommandReplayAcrossEngineInstances(t *testing.T) {
	store := openCommandStore(t, filepath.Join(t.TempDir(), "daily-command.wal"))
	defer store.Close()

	first, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	second, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := first.PutDefinition("nekotori", "economy", Definition{
		Name: "daily", Version: 1, Kind: KindDaily, Enabled: true,
		DailyReward: 100, CooldownMS: int64(24 * time.Hour / time.Millisecond),
	}); err != nil {
		t.Fatal(err)
	}

	const workers = 64
	start := make(chan struct{})
	results := make([]Result, workers)
	errorsByWorker := make([]error, workers)
	var wait sync.WaitGroup
	wait.Add(workers)
	for i := 0; i < workers; i++ {
		go func(index int) {
			defer wait.Done()
			<-start
			engine := first
			if index%2 != 0 {
				engine = second
			}
			results[index], errorsByWorker[index] = engine.Execute(Invocation{
				ApplicationID: "nekotori", Namespace: "economy", Name: "daily",
				GuildID: "guild-1", UserID: "member-1", IdempotencyKey: "daily-request-1",
			})
		}(i)
	}
	close(start)
	wait.Wait()

	originalClaims := 0
	for index, result := range results {
		if err := errorsByWorker[index]; err != nil {
			t.Errorf("worker %d failed: %v", index, err)
			continue
		}
		if result.Daily == nil || result.Kind != KindDaily {
			t.Errorf("worker %d returned an invalid result: %+v", index, result)
			continue
		}
		if !result.Duplicate {
			originalClaims++
		}
	}
	if originalClaims != 1 {
		t.Fatalf("original daily claims=%d, want exactly one", originalClaims)
	}

	if _, err := first.PutDefinition("nekotori", "economy", Definition{
		Name: "balance", Version: 1, Kind: KindBalance, Enabled: true,
	}); err != nil {
		t.Fatal(err)
	}
	result, err := second.Execute(Invocation{
		ApplicationID: "nekotori", Namespace: "economy", Name: "balance",
		GuildID: "guild-1", UserID: "member-1",
	})
	if err != nil || result.Balance == nil || *result.Balance != 100 {
		t.Fatalf("balance after concurrent retries=%+v err=%v, want 100", result.Balance, err)
	}
}

func TestConcurrentDailyCommandsKeepGuildBalancesAndReceiptsIsolated(t *testing.T) {
	store := openCommandStore(t, filepath.Join(t.TempDir(), "guild-daily-command.wal"))
	defer store.Close()

	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	for _, definition := range []Definition{
		{Name: "daily", Version: 1, Kind: KindDaily, Enabled: true,
			DailyReward: 100, CooldownMS: int64(24 * time.Hour / time.Millisecond)},
		{Name: "balance", Version: 1, Kind: KindBalance, Enabled: true},
	} {
		if _, err := engine.PutDefinition("nekotori", "economy", definition); err != nil {
			t.Fatal(err)
		}
	}

	const guilds = 32
	start := make(chan struct{})
	results := make([]Result, guilds)
	errorsByGuild := make([]error, guilds)
	var wait sync.WaitGroup
	wait.Add(guilds)
	for i := 0; i < guilds; i++ {
		go func(index int) {
			defer wait.Done()
			<-start
			guildID := fmt.Sprintf("guild-%d", index)
			results[index], errorsByGuild[index] = engine.Execute(Invocation{
				ApplicationID: "nekotori", Namespace: "economy", Name: "daily",
				GuildID: guildID, UserID: "member-1", IdempotencyKey: "same-request-key",
			})
		}(i)
	}
	close(start)
	wait.Wait()

	for index, result := range results {
		guildID := fmt.Sprintf("guild-%d", index)
		if err := errorsByGuild[index]; err != nil {
			t.Errorf("guild %s daily claim failed: %v", guildID, err)
			continue
		}
		if result.Daily == nil || result.Duplicate {
			t.Errorf("guild %s did not receive an independent first claim: %+v", guildID, result)
			continue
		}
		balance, err := engine.Execute(Invocation{
			ApplicationID: "nekotori", Namespace: "economy", Name: "balance",
			GuildID: guildID, UserID: "member-1",
		})
		if err != nil || balance.Balance == nil || *balance.Balance != 100 {
			t.Errorf("guild %s balance=%v err=%v, want 100", guildID, balance.Balance, err)
		}
	}
}
