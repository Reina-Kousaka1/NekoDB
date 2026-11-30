package modmail

import (
	"encoding/json"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

func openOutboxTestStore(t *testing.T) (*storage.Store, []byte, string) {
	t.Helper()
	root := t.TempDir()
	key := []byte("0123456789abcdef0123456789abcdef")
	source, err := storage.Open(filepath.Join(root, "source.wal"), key)
	if err != nil {
		t.Fatal(err)
	}
	checkpointPath := filepath.Join(root, "checkpoint.wal")
	if _, err := source.CreateCheckpoint(checkpointPath, key); err != nil {
		_ = source.Close()
		t.Fatal(err)
	}
	if err := source.Close(); err != nil {
		t.Fatal(err)
	}
	store, err := storage.Open(checkpointPath, key)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store, key, checkpointPath
}

func TestOutboxEnqueueClaimReleaseAndCompleteAreDurable(t *testing.T) {
	store, key, path := openOutboxTestStore(t)
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	outbox, err := NewOutbox(store, "nekotori", func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	message := DeliveryMessage{GuildID: "100", MessageID: "200", MemberID: "300", Username: "Neko",
		Content: "A private message", Timestamp: now, Attachments: []DeliveryAttachment{{Name: "note.txt", URL: "https://cdn.discordapp.com/attachments/1/2/note.txt"}}}
	if duplicate, err := outbox.Enqueue(message); err != nil || duplicate {
		t.Fatalf("enqueue duplicate=%t err=%v", duplicate, err)
	}
	if duplicate, err := outbox.Enqueue(message); err != nil || !duplicate {
		t.Fatalf("repeated enqueue duplicate=%t err=%v", duplicate, err)
	}
	changed := message
	changed.Content = "Different private text"
	if _, err := outbox.Enqueue(changed); !errors.Is(err, ErrOutboxConflict) {
		t.Fatalf("changed source message error=%v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = storage.Open(path, key)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	outbox, err = NewOutbox(store, "nekotori", func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	claimed, found, err := outbox.ClaimNext(message.GuildID, "claim-1")
	if err != nil || !found || claimed.State != "claimed" || claimed.Message.Content != message.Content || claimed.ClaimID != "claim-1" {
		t.Fatalf("claim=%+v found=%t err=%v", claimed, found, err)
	}
	// A retry using the claim ID recovers the same private payload.
	retry, found, err := outbox.ClaimNext(message.GuildID, "claim-1")
	if err != nil || !found || retry.Message.MessageID != message.MessageID || retry.Message.Content != message.Content {
		t.Fatalf("claim retry=%+v found=%t err=%v", retry, found, err)
	}
	if err := outbox.Release(message.GuildID, message.MessageID, "claim-1"); err != nil {
		t.Fatalf("release known non-send: %v", err)
	}
	claimed, found, err = outbox.ClaimNext(message.GuildID, "claim-2")
	if err != nil || !found || claimed.Message.MessageID != message.MessageID {
		t.Fatalf("reclaimed=%+v found=%t err=%v", claimed, found, err)
	}
	if err := outbox.Complete(message.GuildID, message.MessageID, "claim-2", "400", "500"); err != nil {
		t.Fatalf("complete confirmed delivery: %v", err)
	}
	if duplicate, err := outbox.Enqueue(message); err != nil || !duplicate {
		t.Fatalf("delivered message replay duplicate=%t err=%v", duplicate, err)
	}
	itemBytes, found, err := store.Get(outbox.itemKey(message.GuildID, message.MessageID))
	if err != nil || !found {
		t.Fatalf("read completed record found=%t err=%v", found, err)
	}
	var item DeliveryItem
	if err := json.Unmarshal(itemBytes, &item); err != nil || item.State != "delivered" || item.Message.Content != "" || len(item.Message.Attachments) != 0 || item.ChannelMessageID != "500" {
		t.Fatalf("completed record=%+v decode error=%v", item, err)
	}
}

func TestOutboxClaimsAreAtomicAndGuildScoped(t *testing.T) {
	store, _, _ := openOutboxTestStore(t)
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	outbox, _ := NewOutbox(store, "nekotori", func() time.Time { return now })
	for _, message := range []DeliveryMessage{
		{GuildID: "100", MessageID: "201", MemberID: "301", Username: "A", Content: "one", Timestamp: now},
		{GuildID: "100", MessageID: "202", MemberID: "302", Username: "B", Content: "two", Timestamp: now},
		{GuildID: "101", MessageID: "203", MemberID: "303", Username: "C", Content: "three", Timestamp: now},
	} {
		if _, err := outbox.Enqueue(message); err != nil {
			t.Fatal(err)
		}
	}
	if _, found, err := outbox.ClaimNext("101", "other-guild-claim"); err != nil || !found {
		t.Fatalf("other guild claim found=%t err=%v", found, err)
	}
	var wg sync.WaitGroup
	claimed := make(chan string, 2)
	errs := make(chan error, 2)
	for _, claimID := range []string{"parallel-a", "parallel-b"} {
		wg.Add(1)
		go func(claimID string) {
			defer wg.Done()
			item, found, err := outbox.ClaimNext("100", claimID)
			if err != nil {
				errs <- err
				return
			}
			if found {
				claimed <- item.Message.MessageID
			}
		}(claimID)
	}
	wg.Wait()
	close(claimed)
	close(errs)
	for err := range errs {
		t.Fatalf("parallel claim: %v", err)
	}
	seen := map[string]bool{}
	for id := range claimed {
		if seen[id] {
			t.Fatalf("message %s was claimed twice", id)
		}
		seen[id] = true
	}
	if len(seen) != 2 || !seen["201"] || !seen["202"] {
		t.Fatalf("guild claims=%v", seen)
	}
}

func TestOutboxConcurrentSingleMessageClaimHasOneWinner(t *testing.T) {
	store, _, _ := openOutboxTestStore(t)
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	outbox, err := NewOutbox(store, "nekotori", func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	message := DeliveryMessage{GuildID: "100", MessageID: "201", MemberID: "301", Username: "A", Content: "one", Timestamp: now}
	if _, err := outbox.Enqueue(message); err != nil {
		t.Fatal(err)
	}
	type claimResult struct {
		found bool
		err   error
	}
	results := make(chan claimResult, 2)
	var wg sync.WaitGroup
	for _, claimID := range []string{"single-a", "single-b"} {
		wg.Add(1)
		go func(claimID string) {
			defer wg.Done()
			_, found, err := outbox.ClaimNext("100", claimID)
			results <- claimResult{found: found, err: err}
		}(claimID)
	}
	wg.Wait()
	close(results)
	winners := 0
	for result := range results {
		if result.err != nil {
			t.Fatalf("concurrent single-item claim: %v", result.err)
		}
		if result.found {
			winners++
		}
	}
	if winners != 1 {
		t.Fatalf("claim winners=%d, want exactly one", winners)
	}
}

func TestOutboxExpiredClaimsBecomeUnknownAndExpiredPayloadsArePruned(t *testing.T) {
	store, _, _ := openOutboxTestStore(t)
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	retention := 48 * time.Hour
	outbox, err := NewOutboxWithRetention(store, "nekotori", func() time.Time { return now }, retention)
	if err != nil {
		t.Fatal("custom retention was rejected:", err)
	}
	message := DeliveryMessage{GuildID: "100", MessageID: "200", MemberID: "300", Username: "Neko", Content: "Private", Timestamp: now}
	if _, err := outbox.Enqueue(message); err != nil {
		t.Fatal(err)
	}
	if _, found, err := outbox.ClaimNext("100", "claim-1"); err != nil || !found {
		t.Fatalf("initial claim found=%t err=%v", found, err)
	}
	now = now.Add(DeliveryClaimLease + time.Second)
	if count, err := outbox.RecoverExpiredClaims("100", "recover-1", 8); err != nil || count != 1 {
		t.Fatalf("recover stale claims count=%d err=%v", count, err)
	}
	if _, found, err := outbox.ClaimNext("100", "claim-2"); err != nil || found {
		t.Fatalf("unknown message was automatically retried found=%t err=%v", found, err)
	}
	now = now.Add(retention)
	if count, err := outbox.PruneExpired("100", "prune-1", 8); err != nil || count != 1 {
		t.Fatalf("prune expired payload count=%d err=%v", count, err)
	}
	if _, found, err := store.Get(outbox.itemKey("100", "200")); err != nil || found {
		t.Fatalf("expired outbox item remains found=%t err=%v", found, err)
	}
}

func TestOutboxRequiresCheckpointV3ForBoundedIdempotency(t *testing.T) {
	store, err := storage.Open(filepath.Join(t.TempDir(), "legacy.wal"), []byte("0123456789abcdef0123456789abcdef"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	outbox, _ := NewOutbox(store, "nekotori", time.Now)
	message := DeliveryMessage{GuildID: "100", MessageID: "200", MemberID: "300", Username: "Neko", Content: "Private", Timestamp: time.Now().UTC()}
	if _, err := outbox.Enqueue(message); !errors.Is(err, storage.ErrReceiptRetentionRequiresCheckpoint) {
		t.Fatalf("legacy store enqueue error=%v", err)
	}
}

func TestOutboxRetentionMustStayWithinDocumentedBounds(t *testing.T) {
	store, _, _ := openOutboxTestStore(t)
	for _, retention := range []time.Duration{MinOutboxRetention, DefaultOutboxRetention, MaxOutboxRetention} {
		if _, err := NewOutboxWithRetention(store, "nekotori", time.Now, retention); err != nil {
			t.Fatalf("valid retention %s rejected: %v", retention, err)
		}
	}
	for _, retention := range []time.Duration{MinOutboxRetention - time.Millisecond, MaxOutboxRetention + time.Millisecond} {
		if _, err := NewOutboxWithRetention(store, "nekotori", time.Now, retention); !errors.Is(err, ErrInvalidRequest) {
			t.Fatalf("out-of-range retention %s error=%v", retention, err)
		}
	}
}
