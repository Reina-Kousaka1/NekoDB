package suggestion

import (
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

func openTestOutbox(t *testing.T, now *time.Time) (*Outbox, *storage.Store) {
	t.Helper()
	root := t.TempDir()
	key := []byte("0123456789abcdef0123456789abcdef")
	source, err := storage.Open(filepath.Join(root, "source.wal"), key)
	if err != nil {
		t.Fatal(err)
	}
	checkpoint := filepath.Join(root, "checkpoint.wal")
	if _, err = source.CreateCheckpoint(checkpoint, key); err != nil {
		_ = source.Close()
		t.Fatal(err)
	}
	if err = source.Close(); err != nil {
		t.Fatal(err)
	}
	store, err := storage.Open(checkpoint, key)
	if err != nil {
		t.Fatal(err)
	}
	outbox, err := New(store, "test-app\x00suggestions", func() time.Time { return *now }, 48*time.Hour)
	if err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return outbox, store
}

func TestOutboxPersistsIdempotentlyAndErasesDeliveredContent(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	outbox, _ := openTestOutbox(t, &now)
	message := Message{GuildID: "100", RequestID: "200", UserID: "300", ChannelID: "400", Content: "A useful feature suggestion", CreatedAt: now}
	duplicate, err := outbox.Enqueue(message)
	if err != nil || duplicate {
		t.Fatalf("enqueue duplicate=%v err=%v", duplicate, err)
	}
	duplicate, err = outbox.Enqueue(message)
	if err != nil || !duplicate {
		t.Fatalf("replay duplicate=%v err=%v", duplicate, err)
	}
	changed := message
	changed.Content = "A different feature request"
	if _, err = outbox.Enqueue(changed); !errors.Is(err, ErrConflict) {
		t.Fatalf("changed payload err=%v", err)
	}
	item, found, err := outbox.ClaimNext("100", "claim-1")
	if err != nil || !found || item.Message.Content != message.Content {
		t.Fatalf("claim=%+v found=%v err=%v", item, found, err)
	}
	if _, found, err = outbox.ClaimNext("101", "claim-2"); err != nil || found {
		t.Fatalf("cross-guild claim found=%v err=%v", found, err)
	}
	if err = outbox.Complete("100", "200", "claim-1", "500"); err != nil {
		t.Fatal(err)
	}
	item, found, err = outbox.Get("100", "200")
	if err != nil || !found || item.State != "delivered" || item.Message.Content != "" || item.DiscordMessageID != "500" {
		t.Fatalf("delivered=%+v found=%v err=%v", item, found, err)
	}
}

func TestOutboxAbandonedClaimsBecomeUnknownNotPending(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	outbox, _ := openTestOutbox(t, &now)
	message := Message{GuildID: "100", RequestID: "200", UserID: "300", ChannelID: "400", Content: "A useful feature suggestion", CreatedAt: now}
	if _, err := outbox.Enqueue(message); err != nil {
		t.Fatal(err)
	}
	if _, found, err := outbox.ClaimNext("100", "claim-1"); err != nil || !found {
		t.Fatalf("claim found=%v err=%v", found, err)
	}
	now = now.Add(ClaimLease + time.Second)
	if affected, err := outbox.RecoverExpiredClaims("100", "recover-1", 16); err != nil || affected != 1 {
		t.Fatalf("recovered=%d err=%v", affected, err)
	}
	item, found, err := outbox.Get("100", "200")
	if err != nil || !found || item.State != "unknown" {
		t.Fatalf("recovered item=%+v found=%v err=%v", item, found, err)
	}
	if _, found, err := outbox.ClaimNext("100", "claim-2"); err != nil || found {
		t.Fatalf("unknown suggestion was replayed; found=%v err=%v", found, err)
	}
}

func TestConcurrentEnqueueAndClaimsAreAtomic(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	outbox, _ := openTestOutbox(t, &now)
	message := Message{GuildID: "100", RequestID: "200", UserID: "300", ChannelID: "400", Content: "A useful concurrent suggestion", CreatedAt: now}
	var wg sync.WaitGroup
	var mu sync.Mutex
	duplicates, failures := 0, 0
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			duplicate, err := outbox.Enqueue(message)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				failures++
			} else if duplicate {
				duplicates++
			}
		}()
	}
	wg.Wait()
	if failures != 0 || duplicates != 15 {
		t.Fatalf("concurrent enqueue failures=%d duplicates=%d", failures, duplicates)
	}

	claims := make(chan bool, 8)
	for i := 0; i < cap(claims); i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, found, err := outbox.ClaimNext("100", fmt.Sprintf("worker-%d", i))
			if err != nil {
				t.Errorf("claim %d: %v", i, err)
				return
			}
			claims <- found
		}(i)
	}
	wg.Wait()
	close(claims)
	claimed := 0
	for found := range claims {
		if found {
			claimed++
		}
	}
	if claimed != 1 {
		t.Fatalf("concurrent claims got=%d items, want exactly one", claimed)
	}
}

func TestUnknownReceiptSurvivesStoreRestartWithoutAutomaticRedelivery(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "suggestions.wal")
	key := []byte("0123456789abcdef0123456789abcdef")
	store, err := storage.Open(path, key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = store.Compact(key); err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	outbox, err := New(store, "nekotori\x00suggestions", func() time.Time { return now }, 48*time.Hour)
	if err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	message := Message{GuildID: "100", RequestID: "200", UserID: "300", ChannelID: "400", Content: "A durable suggestion after a restart", CreatedAt: now}
	if _, err = outbox.Enqueue(message); err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	if _, found, err := outbox.ClaimNext("100", "claim-1"); err != nil || !found {
		_ = store.Close()
		t.Fatalf("claim found=%v err=%v", found, err)
	}
	if err = outbox.MarkUnknown("100", "200", "claim-1"); err != nil {
		_ = store.Close()
		t.Fatal(err)
	}
	if err = store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = storage.Open(path, key)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	outbox, err = New(store, "nekotori\x00suggestions", func() time.Time { return now.Add(time.Hour) }, 48*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	item, found, err := outbox.Get("100", "200")
	if err != nil || !found || item.State != "unknown" || item.Message.Content != message.Content {
		t.Fatalf("reopened receipt=%+v found=%v err=%v", item, found, err)
	}
	duplicate, err := outbox.Enqueue(message)
	if err != nil || !duplicate {
		t.Fatalf("restart replay duplicate=%v err=%v", duplicate, err)
	}
	if _, found, err = outbox.ClaimNext("100", "claim-2"); err != nil || found {
		t.Fatalf("unknown item was automatically retried after restart; found=%v err=%v", found, err)
	}
}
