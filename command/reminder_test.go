package command

import (
	"path/filepath"
	"testing"
	"time"
)

func TestReminderCommandSchedulesListsClaimsAndResolvesDurably(t *testing.T) {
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
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	engine.now = func() time.Time { return now }
	definition := Definition{Name: "reminder", Version: 1, Kind: KindReminder, Enabled: true}
	if _, err := engine.PutDefinition("nekotori", "default", definition); err != nil {
		t.Fatal(err)
	}
	create := Invocation{ApplicationID: "nekotori", Namespace: "default", Name: "reminder", GuildID: "guild-1", UserID: "user-1",
		ReminderAction: "create", ReminderID: "interaction-1", ReminderText: "drink some water", ReminderDueAt: now.Add(5 * time.Minute)}
	created, err := engine.Execute(create)
	if err != nil || created.Duplicate {
		t.Fatalf("create duplicate=%v err=%v", created.Duplicate, err)
	}
	replayed, err := engine.Execute(create)
	if err != nil || !replayed.Duplicate {
		t.Fatalf("create replay duplicate=%v err=%v", replayed.Duplicate, err)
	}
	listed, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "default", Name: "reminder", GuildID: "guild-1", UserID: "user-1",
		ReminderAction: "list", ReminderLimit: 20})
	if err != nil || len(listed.Reminders) != 1 || listed.Reminders[0].Text != "drink some water" {
		t.Fatalf("list=%+v err=%v", listed.Reminders, err)
	}
	if foreign, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "default", Name: "reminder", GuildID: "guild-2", UserID: "user-1",
		ReminderAction: "list", ReminderLimit: 20}); err != nil || len(foreign.Reminders) != 0 {
		t.Fatalf("cross-guild list=%+v err=%v", foreign.Reminders, err)
	}
	now = now.Add(6 * time.Minute)
	claimed, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "default", Name: "reminder", GuildID: "system", UserID: "nekotori-worker",
		ReminderAction: "claim", ReminderClaimID: "worker-claim-1"})
	if err != nil || claimed.Reminder == nil || claimed.Reminder.ID != "interaction-1" || claimed.Reminder.Text != "drink some water" {
		t.Fatalf("claimed=%+v err=%v", claimed.Reminder, err)
	}
	resolved, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "default", Name: "reminder", GuildID: "guild-1", UserID: "user-1",
		ReminderAction: "delivered", ReminderID: claimed.Reminder.ID, ReminderClaimID: claimed.Reminder.ClaimID})
	if err != nil || resolved.Reminder != nil {
		t.Fatalf("resolve=%+v err=%v", resolved, err)
	}
	items, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "default", Name: "reminder", GuildID: "guild-1", UserID: "user-1",
		ReminderAction: "list", ReminderLimit: 20})
	if err != nil || len(items.Reminders) != 1 || items.Reminders[0].State != "delivered" || items.Reminders[0].Text != "" {
		t.Fatalf("resolved list=%+v err=%v", items.Reminders, err)
	}
	if _, err := engine.Execute(Invocation{ApplicationID: "nekotori", Namespace: "default", Name: "reminder", GuildID: "guild-1", UserID: "user-1",
		ReminderAction: "create", ReminderID: "invalid", ReminderText: "missing due"}); err == nil {
		t.Fatal("create without a due time succeeded")
	}
}
