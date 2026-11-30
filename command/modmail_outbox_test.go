package command

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/modmail"
)

func TestModmailOutboxCommandIsTypedGuildScopedAndIdempotent(t *testing.T) {
	root := t.TempDir()
	key := []byte("0123456789abcdef0123456789abcdef")
	source := openCommandStore(t, filepath.Join(root, "source.wal"))
	checkpoint := filepath.Join(root, "checkpoint.wal")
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
	now := time.Date(2026, 11, 30, 14, 0, 0, 0, time.UTC)
	engine.now = func() time.Time { return now }
	definition := Definition{Name: "modmail-outbox", Version: 1, Kind: KindModmailOutbox, Enabled: true,
		DeliveryRetentionMS: int64(48 * time.Hour / time.Millisecond)}
	if _, err := engine.PutDefinition("nekotori", "dm", definition); err != nil {
		t.Fatal(err)
	}
	message := &modmail.DeliveryMessage{GuildID: "100", MessageID: "200", MemberID: "300", Username: "Neko",
		Content: "Private request", Timestamp: now}
	invocation := Invocation{ApplicationID: "nekotori", Namespace: "dm", Name: definition.Name, GuildID: "100", UserID: "300",
		ModmailAction: "enqueue", ModmailDelivery: message}
	first, err := engine.Execute(invocation)
	if err != nil || first.Duplicate {
		t.Fatalf("first enqueue duplicate=%t err=%v", first.Duplicate, err)
	}
	replay, err := engine.Execute(invocation)
	if err != nil || !replay.Duplicate {
		t.Fatalf("replayed enqueue duplicate=%t err=%v", replay.Duplicate, err)
	}
	read, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "dm", Name: definition.Name,
		GuildID: "100", UserID: "300", ModmailAction: "get", ModmailMessageID: "200"})
	if err != nil || read.ModmailDelivery == nil || read.ModmailDelivery.State != "pending" || read.ModmailDelivery.Message.Content != message.Content {
		t.Fatalf("read pending delivery=%+v err=%v", read.ModmailDelivery, err)
	}
	if got := read.ModmailDelivery.ExpiresAt.Sub(read.ModmailDelivery.EnqueuedAt); got != 48*time.Hour {
		t.Fatalf("delivery retention=%s, want 48h", got)
	}
	claim, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "dm", Name: definition.Name,
		GuildID: "100", UserID: "900", ModmailAction: "claim", ModmailClaimID: "claim-1"})
	if err != nil || claim.ModmailDelivery == nil || claim.ModmailDelivery.Message.Content != message.Content {
		t.Fatalf("delivery claim=%+v err=%v", claim.ModmailDelivery, err)
	}
	wrongGuild, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "dm", Name: definition.Name,
		GuildID: "101", UserID: "900", ModmailAction: "claim", ModmailClaimID: "claim-2"})
	if err != nil || wrongGuild.ModmailDelivery != nil {
		t.Fatalf("cross-guild claim=%+v err=%v", wrongGuild.ModmailDelivery, err)
	}
	complete, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "dm", Name: definition.Name,
		GuildID: "100", UserID: "900", ModmailAction: "delivered", ModmailMessageID: "200", ModmailClaimID: "claim-1",
		ModmailChannelID: "400", ModmailChannelMessageID: "500"})
	if err != nil || complete.ModmailDelivery != nil {
		t.Fatalf("complete result=%+v err=%v", complete.ModmailDelivery, err)
	}
	read, err = engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "dm", Name: definition.Name,
		GuildID: "100", UserID: "300", ModmailAction: "get", ModmailMessageID: "200"})
	if err != nil || read.ModmailDelivery == nil || read.ModmailDelivery.State != "delivered" || read.ModmailDelivery.Message.Content != "" ||
		read.ModmailDelivery.ChannelMessageID != "500" {
		t.Fatalf("read delivered receipt=%+v err=%v", read.ModmailDelivery, err)
	}
	if _, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "dm", Name: definition.Name,
		GuildID: "100", UserID: "900", ModmailAction: "claim", ModmailClaimID: "claim-2"}); err != nil {
		t.Fatalf("empty claim should be a successful no-op: %v", err)
	}
}
