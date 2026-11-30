package command

import (
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/modmail"
)

func TestModmailTranscriptCommandPersistsScopesAndPrunes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "transcript-command.wal")
	store := openCommandStore(t, path)
	defer store.Close()
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	engine.now = func() time.Time { return now }
	definition := Definition{Name: "modmail-transcript", Version: 1, Kind: KindModmailTranscript, Enabled: true,
		TranscriptRetentionMS: int64(48 * time.Hour / time.Millisecond)}
	if _, err := engine.PutDefinition("nekotori", "nekotori", definition); err != nil {
		t.Fatal(err)
	}
	if err := ValidateDefinition(Definition{Name: "modmail-transcript", Version: 1, Kind: KindModmailTranscript, Enabled: true}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("transcript definition without retention was accepted: %v", err)
	}
	if err := ValidateDefinition(Definition{Name: "daily", Version: 1, Kind: KindDaily, Enabled: true,
		DailyReward: 1, CooldownMS: 1, TranscriptRetentionMS: 24 * 60 * 60 * 1000}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("non-transcript definition accepted transcript retention: %v", err)
	}
	for _, retention := range []int64{0, int64(modmail.MinOutboxRetention / time.Millisecond), int64(modmail.MaxOutboxRetention / time.Millisecond)} {
		definition := Definition{Name: "modmail-outbox", Version: 1, Kind: KindModmailOutbox, Enabled: true,
			DeliveryRetentionMS: retention}
		if err := ValidateDefinition(definition); err != nil {
			t.Fatalf("valid outbox retention %d rejected: %v", retention, err)
		}
	}
	for _, retention := range []int64{1, int64(modmail.MinOutboxRetention/time.Millisecond) - 1,
		int64(modmail.MaxOutboxRetention/time.Millisecond) + 1} {
		definition := Definition{Name: "modmail-outbox", Version: 1, Kind: KindModmailOutbox, Enabled: true,
			DeliveryRetentionMS: retention}
		if err := ValidateDefinition(definition); !errors.Is(err, ErrInvalid) {
			t.Fatalf("invalid outbox retention %d accepted: %v", retention, err)
		}
	}
	sessionEngine, err := modmail.NewScopedWithClock(store, "nekotori\x00nekotori", func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := sessionEngine.Transition("100", "300", "300", modmail.ActionReceive, "500"); err != nil {
		t.Fatal(err)
	}
	appendRequest := Invocation{ApplicationID: "nekotori", Namespace: "nekotori", Name: "modmail-transcript",
		GuildID: "100", UserID: "300", RecipientID: "300", ModmailAction: "append", ModmailMessageID: "501",
		ModmailDirection: "member", ModmailContent: "private synthetic report", ModmailGeneration: 1,
		TranscriptLimit: 32, IdempotencyKey: "501"}
	appended, err := engine.Execute(appendRequest)
	if err != nil || appended.Duplicate || appended.ModmailTranscript != nil {
		t.Fatalf("append result=%+v err=%v", appended, err)
	}
	appended, err = engine.Execute(appendRequest)
	if err != nil || !appended.Duplicate {
		t.Fatalf("append replay result=%+v err=%v", appended, err)
	}
	readRequest := Invocation{ApplicationID: "nekotori", Namespace: "nekotori", Name: "modmail-transcript",
		GuildID: "100", UserID: "900", RecipientID: "300", ModmailAction: "read", ModmailGeneration: 1, TranscriptLimit: 8}
	read, err := engine.Execute(readRequest)
	if err != nil || read.ModmailTranscript == nil || len(read.ModmailTranscript.Entries) != 1 ||
		read.ModmailTranscript.Entries[0].Content != appendRequest.ModmailContent {
		t.Fatalf("read result=%+v err=%v", read, err)
	}
	readRequest.UserID = readRequest.RecipientID
	if _, err := engine.Execute(readRequest); !errors.Is(err, ErrInvalid) {
		t.Fatalf("member transcript read was accepted: %v", err)
	}
	now = now.Add(49 * time.Hour)
	readRequest.UserID = "900"
	read, err = engine.Execute(readRequest)
	if err != nil || read.ModmailTranscript == nil || len(read.ModmailTranscript.Entries) != 0 {
		t.Fatalf("expired transcript was returned: result=%+v err=%v", read, err)
	}
	pruneRequest := Invocation{ApplicationID: "nekotori", Namespace: "nekotori", Name: "modmail-transcript",
		GuildID: "100", UserID: "900", ModmailAction: "prune", TranscriptLimit: 10, IdempotencyKey: "600"}
	pruned, err := engine.Execute(pruneRequest)
	if err != nil || pruned.TranscriptPruned != 1 || pruned.ModmailTranscript == nil {
		t.Fatalf("prune result=%+v err=%v", pruned, err)
	}
	prunedAgain, err := engine.Execute(pruneRequest)
	if err != nil || prunedAgain.TranscriptPruned != 0 {
		t.Fatalf("prune replay result=%+v err=%v", prunedAgain, err)
	}
}
