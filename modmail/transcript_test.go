package modmail

import (
	"errors"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestTranscriptAppendReadIdempotencyAndRestore(t *testing.T) {
	path := filepath.Join(t.TempDir(), "transcript.wal")
	store := openSessionStore(t, path)
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	sessions, err := NewScopedWithClock(store, "nekotori", func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	transcripts, err := NewTranscriptEngine(store, "nekotori", func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := sessions.Transition("100", "300", "300", ActionReceive, "500"); err != nil {
		t.Fatal(err)
	}

	member := "I need help with a moderation issue."
	duplicate, err := transcripts.Append("100", "300", 1, "501", "300", "member", member, 48*time.Hour, "501")
	if err != nil || duplicate {
		t.Fatalf("append member duplicate=%v err=%v", duplicate, err)
	}
	duplicate, err = transcripts.Append("100", "300", 1, "501", "300", "member", member, 48*time.Hour, "501")
	if err != nil || !duplicate {
		t.Fatalf("replay member duplicate=%v err=%v", duplicate, err)
	}
	if _, err := transcripts.Append("100", "300", 1, "501", "300", "member", "changed payload", 48*time.Hour, "501"); !errors.Is(err, ErrIdempotency) {
		t.Fatalf("changed request replay was accepted: %v", err)
	}
	if _, err := transcripts.Append("100", "300", 1, "501", "300", "member", "changed payload", 48*time.Hour, "502"); !errors.Is(err, ErrIdempotency) {
		t.Fatalf("same message with changed content was accepted: %v", err)
	}
	if _, err := transcripts.Append("100", "300", 1, "502", "900", "staff", "We will review this.", 48*time.Hour, "502"); err != nil {
		t.Fatal(err)
	}

	page, err := transcripts.Read("100", "300", 1, "", 1)
	if err != nil || len(page.Entries) != 1 || page.Entries[0].MessageID != "501" || !page.More || page.Cursor == "" {
		t.Fatalf("first transcript page=%+v err=%v", page, err)
	}
	page, err = transcripts.Read("100", "300", 1, page.Cursor, 1)
	if err != nil || len(page.Entries) != 1 || page.Entries[0].MessageID != "502" || page.More {
		t.Fatalf("second transcript page=%+v err=%v", page, err)
	}

	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store = openSessionStore(t, path)
	transcripts, err = NewTranscriptEngine(store, "nekotori", func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	page, err = transcripts.Read("100", "300", 1, "", 1)
	if err != nil || len(page.Entries) != 1 || page.Entries[0].Content != member {
		t.Fatalf("restored transcript page=%+v err=%v", page, err)
	}
	duplicate, err = transcripts.Append("100", "300", 1, "501", "300", "member", member, 48*time.Hour, "501")
	if err != nil || !duplicate {
		t.Fatalf("replayed message after reopen duplicate=%v err=%v", duplicate, err)
	}
}

func TestTranscriptGuildMemberAndGenerationIsolation(t *testing.T) {
	store := openSessionStore(t, filepath.Join(t.TempDir(), "transcript-isolation.wal"))
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	sessions, _ := NewScopedWithClock(store, "nekotori", func() time.Time { return now })
	transcripts, _ := NewTranscriptEngine(store, "nekotori", func() time.Time { return now })
	for _, item := range []struct{ guild, member, receive string }{{"100", "300", "500"}, {"101", "300", "501"}, {"100", "301", "502"}} {
		if _, _, err := sessions.Transition(item.guild, item.member, item.member, ActionReceive, item.receive); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := transcripts.Append("100", "300", 1, "510", "300", "member", "guild one", 48*time.Hour, "510"); err != nil {
		t.Fatal(err)
	}
	if _, err := transcripts.Append("101", "300", 1, "511", "300", "member", "guild two", 48*time.Hour, "511"); err != nil {
		t.Fatal(err)
	}
	if _, err := transcripts.Append("100", "301", 1, "512", "301", "member", "other member", 48*time.Hour, "512"); err != nil {
		t.Fatal(err)
	}
	for _, query := range []struct{ guild, member string }{{"100", "301"}, {"101", "300"}} {
		page, err := transcripts.Read(query.guild, query.member, 1, "", 8)
		if err != nil || len(page.Entries) != 1 {
			t.Fatalf("isolated transcript %s/%s page=%+v err=%v", query.guild, query.member, page, err)
		}
	}
	if _, err := transcripts.Read("100", "300", 2, "", 8); err != nil {
		t.Fatal(err)
	}
	page, err := transcripts.Read("100", "300", 2, "", 8)
	if err != nil || len(page.Entries) != 0 {
		t.Fatalf("new generation inherited old transcript: page=%+v err=%v", page, err)
	}
	if _, err := transcripts.Append("100", "300", 2, "513", "300", "member", "stale session", 48*time.Hour, "513"); !errors.Is(err, ErrTranscriptUnavailable) {
		t.Fatalf("append to nonexistent generation was accepted: %v", err)
	}
}

func TestTranscriptRetentionAndBoundedPruning(t *testing.T) {
	path := filepath.Join(t.TempDir(), "transcript-prune.wal")
	store := openSessionStore(t, path)
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	sessions, _ := NewScopedWithClock(store, "nekotori", func() time.Time { return now })
	transcripts, _ := NewTranscriptEngine(store, "nekotori", func() time.Time { return now })
	if _, _, err := sessions.Transition("100", "300", "300", ActionReceive, "500"); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"501", "502", "503"} {
		if _, err := transcripts.Append("100", "300", 1, id, "300", "member", "synthetic", 24*time.Hour, id); err != nil {
			t.Fatal(err)
		}
	}
	now = now.Add(25 * time.Hour)
	page, err := transcripts.Read("100", "300", 1, "", 8)
	if err != nil || len(page.Entries) != 0 {
		t.Fatalf("expired messages remained visible: page=%+v err=%v", page, err)
	}
	before, err := store.Stats()
	if err != nil {
		t.Fatal(err)
	}
	cursor := ""
	removed := 0
	for pageCount := 0; pageCount < 4; pageCount++ {
		prunedPage, count, pruneErr := transcripts.Prune("100", cursor, strconv.Itoa(600+pageCount), 1)
		if pruneErr != nil {
			t.Fatal(pruneErr)
		}
		removed += count
		cursor = prunedPage.Cursor
		if !prunedPage.More {
			break
		}
	}
	if removed != 3 {
		t.Fatalf("pruned %d entries; want 3", removed)
	}
	after, err := store.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if after.LiveKeys >= before.LiveKeys {
		t.Fatalf("pruning did not reduce live keys: before=%+v after=%+v", before, after)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store = openSessionStore(t, path)
	transcripts, _ = NewTranscriptEngine(store, "nekotori", func() time.Time { return now })
	page, err = transcripts.Read("100", "300", 1, "", 8)
	if err != nil || len(page.Entries) != 0 {
		t.Fatalf("pruned transcript returned after reopen: page=%+v err=%v", page, err)
	}
}

func TestTranscriptRejectsInvalidContentRetentionAndClosedSessions(t *testing.T) {
	store := openSessionStore(t, filepath.Join(t.TempDir(), "transcript-invalid.wal"))
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	sessions, _ := NewScopedWithClock(store, "nekotori", func() time.Time { return now })
	transcripts, _ := NewTranscriptEngine(store, "nekotori", func() time.Time { return now })
	if _, _, err := sessions.Transition("100", "300", "300", ActionReceive, "500"); err != nil {
		t.Fatal(err)
	}
	for _, item := range []struct {
		content   string
		retention time.Duration
	}{
		{"", 48 * time.Hour},
		{"message\x00private", 48 * time.Hour},
		{strings.Repeat("x", maxTranscriptContentBytes+1), 48 * time.Hour},
		{"message", MinTranscriptRetention - time.Second},
		{"message", MaxTranscriptRetention + time.Second},
	} {
		if _, err := transcripts.Append("100", "300", 1, "501", "300", "member", item.content, item.retention, "501"); !errors.Is(err, ErrInvalidRequest) {
			t.Fatalf("invalid transcript input was accepted (size=%d retention=%s): %v", len(item.content), item.retention, err)
		}
	}
	if _, _, err := sessions.Transition("100", "900", "300", ActionClose, "502"); err != nil {
		t.Fatal(err)
	}
	if _, err := transcripts.Append("100", "300", 1, "503", "300", "member", "late message", 48*time.Hour, "503"); !errors.Is(err, ErrTranscriptUnavailable) {
		t.Fatalf("closed session accepted transcript content: %v", err)
	}
}

func TestTranscriptReadRejectsCursorFromAnotherSession(t *testing.T) {
	store := openSessionStore(t, filepath.Join(t.TempDir(), "transcript-cursor.wal"))
	transcripts, err := NewTranscriptEngine(store, "nekotori", time.Now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := transcripts.Read("100", "300", 1, "modmail/v1/transcript/foreign/100/300/1/501", 8); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("foreign cursor was accepted: %v", err)
	}
}
