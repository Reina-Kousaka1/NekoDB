package economy

import (
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

func TestGiveawayEscrowDrawReplayAndGuildIsolation(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	path := filepath.Join(t.TempDir(), "giveaway.wal")
	store, engine := openTestEngine(t, path, &now)
	config := GiveawayConfig{MaxReward: 500, DefinitionVersion: 1}
	if _, err := engine.AdjustWallet("guild-a", "host", "operator", 500, "synthetic giveaway funding", "seed-giveaway"); err != nil {
		t.Fatal(err)
	}
	created, err := engine.Giveaway("create", "guild-a", "host", "", "A small community prize", 250, config, "create-1")
	if err != nil || created.State != "open" || created.WalletBalance != 250 {
		t.Fatalf("created=%+v err=%v", created, err)
	}
	if _, err := engine.Giveaway("enter", "guild-a", "alice", created.GiveawayID, "", 0, config, "enter-a"); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Giveaway("enter", "guild-a", "bob", created.GiveawayID, "", 0, config, "enter-b"); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Giveaway("enter", "guild-b", "alice", created.GiveawayID, "", 0, config, "enter-other-guild"); !errors.Is(err, ErrGiveawayNotFound) {
		t.Fatalf("cross-guild entry err=%v", err)
	}
	ended, err := engine.Giveaway("end", "guild-a", "host", created.GiveawayID, "", 0, config, "end-1")
	if err != nil || ended.State != "complete" || ended.Participants != 2 || (ended.WinnerID != "alice" && ended.WinnerID != "bob") {
		t.Fatalf("ended=%+v err=%v", ended, err)
	}
	replay, err := engine.Giveaway("end", "guild-a", "host", created.GiveawayID, "", 0, config, "end-1")
	if err != nil || !replay.Duplicate || replay.WinnerID != ended.WinnerID {
		t.Fatalf("replay=%+v err=%v", replay, err)
	}
	if _, err := engine.Giveaway("end", "guild-a", "host", created.GiveawayID, "", 0, config, "end-2"); !errors.Is(err, ErrGiveawayNotOpen) {
		t.Fatalf("second end err=%v", err)
	}
	winnerBalance, err := engine.Balance("guild-a", ended.WinnerID)
	if err != nil || winnerBalance != 250 {
		t.Fatalf("winner balance=%d err=%v", winnerBalance, err)
	}
	if _, err := engine.Giveaway("create", "guild-a", "host", "", "A small community prize", 250, config, "create-1"); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Giveaway("create", "guild-a", "host", "", "A different payload", 250, config, "create-1"); !errors.Is(err, ErrIdempotency) {
		t.Fatalf("conflicting replay err=%v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := storage.Open(path, make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	reopenedEngine, err := New(reopened, DailyConfig{Reward: 1, Cooldown: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	status, err := reopenedEngine.GiveawayStatus("guild-a", created.GiveawayID)
	if err != nil || status.State != "complete" || status.WinnerID != ended.WinnerID {
		t.Fatalf("reopened status=%+v err=%v", status, err)
	}
	replay, err = reopenedEngine.Giveaway("end", "guild-a", "host", created.GiveawayID, "", 0, config, "end-1")
	if err != nil || !replay.Duplicate || replay.WinnerID != ended.WinnerID {
		t.Fatalf("reopened replay=%+v err=%v", replay, err)
	}
	if balance, err := reopenedEngine.Balance("guild-a", ended.WinnerID); err != nil || balance != 250 {
		t.Fatalf("reopened winner balance=%d err=%v", balance, err)
	}
}

func TestGiveawayConcurrentEntriesAreUniqueAndCancelRefunds(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, t.TempDir()+"/giveaway-race.wal", &now)
	defer store.Close()
	config := GiveawayConfig{MaxReward: 500, DefinitionVersion: 1}
	if _, err := engine.AdjustWallet("guild", "host", "operator", 500, "synthetic giveaway funding", "seed-race"); err != nil {
		t.Fatal(err)
	}
	created, err := engine.Giveaway("create", "guild", "host", "", "A small community prize", 200, config, "create-race")
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	var failures []error
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, err := engine.Giveaway("enter", "guild", fmt.Sprintf("member-%02d", i), created.GiveawayID, "", 0, config, fmt.Sprintf("entry-%02d", i))
			if err != nil {
				mu.Lock()
				failures = append(failures, err)
				mu.Unlock()
			}
		}(i)
	}
	wg.Wait()
	if len(failures) != 0 {
		t.Fatalf("entry failures=%v", failures)
	}
	status, err := engine.GiveawayStatus("guild", created.GiveawayID)
	if err != nil || status.Participants != 32 {
		t.Fatalf("status=%+v err=%v", status, err)
	}
	cancelled, err := engine.Giveaway("cancel", "guild", "host", created.GiveawayID, "", 0, config, "cancel-1")
	if err != nil || cancelled.State != "cancelled" || cancelled.WalletBalance != 500 {
		t.Fatalf("cancelled=%+v err=%v", cancelled, err)
	}
	if balance, err := engine.Balance("guild", "host"); err != nil || balance != 500 {
		t.Fatalf("host balance=%d err=%v", balance, err)
	}
}
