package command

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/suggestion"
)

func TestSuggestionOutboxIsTypedGuildScopedAndIdempotent(t *testing.T) {
	root := t.TempDir()
	source := openCommandStore(t, filepath.Join(root, "source.wal"))
	checkpoint := filepath.Join(root, "checkpoint.wal")
	key := []byte("0123456789abcdef0123456789abcdef")
	if _, err := source.CreateCheckpoint(checkpoint, key); err != nil {
		_ = source.Close()
		t.Fatal(err)
	}
	if err := source.Close(); err != nil {
		t.Fatal(err)
	}
	store := openCommandStore(t, checkpoint)
	t.Cleanup(func() { _ = store.Close() })
	engine, err := New(store)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	engine.now = func() time.Time { return now }
	definition := Definition{Name: "suggestion-outbox", Version: 1, Kind: KindSuggestionOutbox, Enabled: true, DeliveryRetentionMS: int64(48 * time.Hour / time.Millisecond)}
	if _, err = engine.PutDefinition("nekotori", "community", definition); err != nil {
		t.Fatal(err)
	}
	message := &suggestion.Message{GuildID: "100", RequestID: "200", UserID: "300", ChannelID: "400", Content: "A clear and useful idea", CreatedAt: now}
	base := Invocation{ApplicationID: "nekotori", Namespace: "community", Name: definition.Name, GuildID: "100", UserID: "300", SuggestionAction: "enqueue", SuggestionDelivery: message}
	first, err := engine.Execute(base)
	if err != nil || first.Duplicate {
		t.Fatalf("enqueue duplicate=%v err=%v", first.Duplicate, err)
	}
	now = now.Add(time.Minute)
	replayMessage := *message
	replayMessage.CreatedAt = now
	base.SuggestionDelivery = &replayMessage
	replay, err := engine.Execute(base)
	if err != nil || !replay.Duplicate {
		t.Fatalf("idempotent replay duplicate=%v err=%v", replay.Duplicate, err)
	}
	changed := replayMessage
	changed.Content = "A different request with the same interaction"
	base.SuggestionDelivery = &changed
	if _, err := engine.Execute(base); err != suggestion.ErrConflict {
		t.Fatalf("changed payload err=%v", err)
	}
	claim, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "community", Name: definition.Name, GuildID: "100", UserID: "worker",
		SuggestionAction: "claim", SuggestionClaimID: "worker-claim-1"})
	if err != nil || claim.SuggestionDelivery == nil || claim.SuggestionDelivery.Message.Content != message.Content {
		t.Fatalf("claim=%+v err=%v", claim.SuggestionDelivery, err)
	}
	wrongGuild, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "community", Name: definition.Name, GuildID: "101", UserID: "worker", SuggestionAction: "claim", SuggestionClaimID: "worker-claim-2"})
	if err != nil || wrongGuild.SuggestionDelivery != nil {
		t.Fatalf("cross-guild claim=%+v err=%v", wrongGuild.SuggestionDelivery, err)
	}
	completed, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "community", Name: definition.Name, GuildID: "100", UserID: "worker", SuggestionAction: "delivered",
		SuggestionMessageID: "200", SuggestionClaimID: "worker-claim-1", SuggestionDiscordMessageID: "500"})
	if err != nil || completed.SuggestionDelivery != nil {
		t.Fatalf("complete=%+v err=%v", completed.SuggestionDelivery, err)
	}
	got, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "community", Name: definition.Name, GuildID: "100", UserID: "300", SuggestionAction: "get", SuggestionMessageID: "200"})
	if err != nil || got.SuggestionDelivery == nil || got.SuggestionDelivery.State != "delivered" || got.SuggestionDelivery.Message.Content != "" || got.SuggestionDelivery.DiscordMessageID != "500" {
		t.Fatalf("receipt=%+v err=%v", got.SuggestionDelivery, err)
	}
}
