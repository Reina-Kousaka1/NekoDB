package reminder

import (
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

func openTestQueue(t *testing.T, now *time.Time) (*Queue, string) {
	t.Helper()
	root := t.TempDir()
	key := []byte("0123456789abcdef0123456789abcdef")
	source, err := storage.Open(filepath.Join(root, "source.wal"), key)
	if err != nil {
		t.Fatal(err)
	}
	checkpoint := filepath.Join(root, "checkpoint.wal")
	if _, err := source.CreateCheckpoint(checkpoint, key); err != nil {
		_ = source.Close()
		t.Fatal(err)
	}
	if err := source.Close(); err != nil {
		t.Fatal(err)
	}
	store, err := storage.Open(checkpoint, key)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	queue, err := New(store, "nekotori", func() time.Time { return *now })
	if err != nil {
		t.Fatal(err)
	}
	return queue, checkpoint
}

func TestReminderCreateIsGuildScopedIdempotentAndPersistent(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	queue, checkpoint := openTestQueue(t, &now)
	due := now.Add(5 * time.Minute)
	duplicate, err := queue.Create("guild-1", "user-1", "interaction-1", "feed the cat", due)
	if err != nil || duplicate {
		t.Fatalf("create duplicate=%v err=%v", duplicate, err)
	}
	duplicate, err = queue.Create("guild-1", "user-1", "interaction-1", "feed the cat", due)
	if err != nil || !duplicate {
		t.Fatalf("idempotent create duplicate=%v err=%v", duplicate, err)
	}
	if _, err := queue.Create("guild-1", "user-1", "interaction-1", "different text", due); !errors.Is(err, ErrConflict) {
		t.Fatalf("reused ID with changed body error=%v", err)
	}
	if items, err := queue.List("guild-1", "user-1", 20); err != nil || len(items) != 1 || items[0].Text != "feed the cat" {
		t.Fatalf("owner list=%+v err=%v", items, err)
	}
	if items, err := queue.List("guild-2", "user-1", 20); err != nil || len(items) != 0 {
		t.Fatalf("cross-guild list=%+v err=%v", items, err)
	}
	if _, err := queue.List("guild-1", "user-2", 20); err != nil {
		t.Fatalf("cross-user list error=%v", err)
	}
	if err := queue.store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := storage.Open(checkpoint, []byte("0123456789abcdef0123456789abcdef"))
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	restored, err := New(reopened, "nekotori", func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	items, err := restored.List("guild-1", "user-1", 20)
	if err != nil || len(items) != 1 || items[0].ID != "interaction-1" {
		t.Fatalf("restored list=%+v err=%v", items, err)
	}
}

func TestReminderClaimReleaseCompleteAndAmbiguousRecovery(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	queue, _ := openTestQueue(t, &now)
	if _, err := queue.Create("guild-1", "user-1", "due-1", "first reminder", now.Add(MinDelay)); err != nil {
		t.Fatal(err)
	}
	if _, err := queue.Create("guild-1", "user-2", "due-2", "second reminder", now.Add(3*MinDelay)); err != nil {
		t.Fatal(err)
	}
	if item, found, err := queue.ClaimDue("claim-before-due"); err != nil || found || item.ID != "" {
		t.Fatalf("premature claim item=%+v found=%v err=%v", item, found, err)
	}
	now = now.Add(2 * time.Minute)
	claimed, found, err := queue.ClaimDue("claim-1")
	if err != nil || !found || claimed.ID != "due-1" || claimed.State != "claimed" {
		t.Fatalf("claim item=%+v found=%v err=%v", claimed, found, err)
	}
	replayed, found, err := queue.ClaimDue("claim-1")
	if err != nil || !found || replayed.ID != claimed.ID {
		t.Fatalf("claim replay item=%+v found=%v err=%v", replayed, found, err)
	}
	if err := queue.Release(claimed.GuildID, claimed.UserID, claimed.ID, claimed.ClaimID); err != nil {
		t.Fatal(err)
	}
	claimed, found, err = queue.ClaimDue("claim-2")
	if err != nil || !found || claimed.ID != "due-1" {
		t.Fatalf("released claim item=%+v found=%v err=%v", claimed, found, err)
	}
	if err := queue.Complete(claimed.GuildID, claimed.UserID, claimed.ID, claimed.ClaimID, now); err != nil {
		t.Fatal(err)
	}
	items, err := queue.List("guild-1", "user-1", 20)
	if err != nil || len(items) != 1 || items[0].State != "delivered" || items[0].Text != "" {
		t.Fatalf("completed item=%+v err=%v", items, err)
	}
	if duplicate, err := queue.Create("guild-1", "user-1", "due-1", "first reminder", now.Add(-time.Minute)); err != nil || !duplicate {
		t.Fatalf("completed create replay duplicate=%v err=%v", duplicate, err)
	}
	now = now.Add(2 * time.Minute)
	second, found, err := queue.ClaimDue("claim-3")
	if err != nil || !found || second.ID != "due-2" {
		t.Fatalf("second claim item=%+v found=%v err=%v", second, found, err)
	}
	now = now.Add(ClaimLease + time.Second)
	recovered, err := queue.RecoverExpiredClaims("recover-1", 64)
	if err != nil || recovered != 1 {
		t.Fatalf("recovered=%d err=%v", recovered, err)
	}
	items, err = queue.List("guild-1", "user-2", 20)
	if err != nil || len(items) != 1 || items[0].State != "unknown" || items[0].Text != "second reminder" {
		t.Fatalf("ambiguous reminder=%+v err=%v", items, err)
	}
	if _, found, err := queue.ClaimDue("claim-4"); err != nil || found {
		t.Fatalf("ambiguous delivery was requeued found=%v err=%v", found, err)
	}
}

func TestReminderCancelAndRetentionPruning(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	queue, _ := openTestQueue(t, &now)
	due := now.Add(3 * time.Minute)
	if _, err := queue.Create("guild-1", "user-1", "cancel-me", "old reminder", due); err != nil {
		t.Fatal(err)
	}
	if changed, err := queue.Cancel("guild-1", "user-2", "cancel-me", "cancel-foreign"); err == nil || changed {
		t.Fatalf("foreign cancellation changed=%v err=%v", changed, err)
	}
	if changed, err := queue.Cancel("guild-1", "user-1", "cancel-me", "cancel-owner"); err != nil || !changed {
		t.Fatalf("owner cancellation changed=%v err=%v", changed, err)
	}
	items, err := queue.List("guild-1", "user-1", 20)
	if err != nil || len(items) != 1 || items[0].State != "cancelled" || items[0].Text != "" {
		t.Fatalf("cancelled item=%+v err=%v", items, err)
	}
	now = due.Add(MaxRetainedAge + time.Second)
	pruned, err := queue.PruneExpired("prune-1", 64)
	if err != nil || pruned != 1 {
		t.Fatalf("pruned=%d err=%v", pruned, err)
	}
	items, err = queue.List("guild-1", "user-1", 20)
	if err != nil || len(items) != 0 {
		t.Fatalf("post-prune list=%+v err=%v", items, err)
	}
}

func TestReminderRejectsUnsafeBounds(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	queue, _ := openTestQueue(t, &now)
	for _, test := range []struct {
		guild, user, id, text string
		due                   time.Time
	}{{"", "user", "id", "text", now.Add(time.Hour)}, {"guild", "user", "id", "   ", now.Add(time.Hour)},
		{"guild", "user", "bad/id", "text", now.Add(time.Hour)}, {"guild", "user", "id", "text", now.Add(time.Second)},
		{"guild", "user", "id", strings.Repeat("x", MaxTextBytes+1), now.Add(time.Hour)}} {
		if _, err := queue.Create(test.guild, test.user, test.id, test.text, test.due); !errors.Is(err, ErrInvalidRequest) {
			t.Errorf("invalid reminder %+v error=%v", test, err)
		}
	}
}
