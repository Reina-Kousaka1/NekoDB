package moderation

import (
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

func TestAutoModConfigurationIsVersionedGuildScopedAndIdempotent(t *testing.T) {
	store := openModerationStore(t, filepath.Join(t.TempDir(), "automod-config.wal"))
	engine, err := NewScoped(store, "nekotori")
	if err != nil {
		t.Fatal(err)
	}

	initial, err := engine.GetAutoModConfig("guild-1")
	if err != nil || initial.Enabled || initial.Version != 0 {
		t.Fatalf("default config=%+v err=%v", initial, err)
	}
	desired := AutoModConfig{GuildID: "guild-1", Enabled: true, Rules: []AutoModRule{
		{ID: AutoModRuleMentionBurst, Enabled: true, Threshold: 5},
		{ID: AutoModRuleRepeatedMessage, Enabled: true, Threshold: 3, WindowMS: 30_000},
	}}
	created, duplicate, err := engine.ConfigureAutoMod(desired, 0, "config-1")
	if err != nil || duplicate || created.Version != 1 || len(created.Rules) != 2 {
		t.Fatalf("created config=%+v duplicate=%v err=%v", created, duplicate, err)
	}
	replayed, duplicate, err := engine.ConfigureAutoMod(desired, 0, "config-1")
	if err != nil || !duplicate || replayed.Version != 1 {
		t.Fatalf("replayed config=%+v duplicate=%v err=%v", replayed, duplicate, err)
	}
	if _, _, err := engine.ConfigureAutoMod(desired, 0, "config-stale"); !errors.Is(err, ErrAutoModConfigConflict) {
		t.Fatalf("stale config update error=%v", err)
	}
	other, err := engine.GetAutoModConfig("guild-2")
	if err != nil || other.Enabled || other.Version != 0 {
		t.Fatalf("other guild config=%+v err=%v", other, err)
	}
}

func TestAutoModDetectionIsOptInBoundedAndIdempotent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "automod-events.wal")
	store := openModerationStore(t, path)
	engine, err := NewScoped(store, "nekotori")
	if err != nil {
		t.Fatal(err)
	}
	event := AutoModEvent{GuildID: "guild-1", MessageID: "message-1", ChannelID: "channel-1", UserID: "user-1",
		RuleID: AutoModRuleMentionBurst, ObservedAt: time.Now().UTC()}
	if _, _, err := engine.RecordAutoModDetection(event); !errors.Is(err, storage.ErrReceiptRetentionRequiresCheckpoint) {
		t.Fatalf("unupgraded store event error=%v", err)
	}
	if _, _, err := engine.ConfigureAutoMod(AutoModConfig{GuildID: "guild-1", Enabled: false,
		Rules: []AutoModRule{{ID: AutoModRuleMentionBurst, Enabled: false, Threshold: 5}}}, 0, "config-1"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Compact(make([]byte, 32)); err != nil {
		t.Fatalf("upgrade to checkpoint-v3: %v", err)
	}
	if _, _, err := engine.RecordAutoModDetection(event); !errors.Is(err, ErrAutoModRuleDisabled) {
		t.Fatalf("detection before explicit rule enable error=%v", err)
	}
	if _, _, err := engine.ConfigureAutoMod(AutoModConfig{GuildID: "guild-1", Enabled: true,
		Rules: []AutoModRule{{ID: AutoModRuleMentionBurst, Enabled: true, Threshold: 5}}}, 1, "config-2"); err != nil {
		t.Fatal(err)
	}
	first, duplicate, err := engine.RecordAutoModDetection(event)
	if err != nil || duplicate || first.Ordinal != 1 {
		t.Fatalf("first event=%+v duplicate=%v err=%v", first, duplicate, err)
	}
	replay, duplicate, err := engine.RecordAutoModDetection(event)
	if err != nil || !duplicate || replay.Ordinal != first.Ordinal {
		t.Fatalf("event replay=%+v duplicate=%v err=%v", replay, duplicate, err)
	}
	changed := event
	changed.UserID = "user-2"
	if _, _, err := engine.RecordAutoModDetection(changed); !errors.Is(err, ErrIdempotency) {
		t.Fatalf("changed detection payload error=%v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := storage.Open(path, make([]byte, 32))
	if err != nil {
		t.Fatalf("reopen detection store: %v", err)
	}
	defer reopened.Close()
	reopenedEngine, err := NewScoped(reopened, "nekotori")
	if err != nil {
		t.Fatal(err)
	}
	items, err := reopenedEngine.RecentAutoModDetections("guild-1", 10)
	if err != nil || len(items) != 1 || items[0].MessageID != event.MessageID {
		t.Fatalf("recent detections=%+v err=%v", items, err)
	}
}

func TestAutoModConfigRejectsUnknownOrUnboundedRules(t *testing.T) {
	store := openModerationStore(t, filepath.Join(t.TempDir(), "automod-invalid.wal"))
	engine, err := NewScoped(store, "nekotori")
	if err != nil {
		t.Fatal(err)
	}
	for _, config := range []AutoModConfig{
		{GuildID: "guild-1", Enabled: true, Rules: []AutoModRule{{ID: "ban-everyone", Enabled: true, Threshold: 1}}},
		{GuildID: "guild-1", Enabled: true, Rules: []AutoModRule{{ID: AutoModRuleRepeatedMessage, Enabled: true, Threshold: 2, WindowMS: 1}}},
		{GuildID: "guild-1", Enabled: true, Rules: []AutoModRule{
			{ID: AutoModRuleInviteLink, Enabled: true, Threshold: 1}, {ID: AutoModRuleInviteLink, Enabled: true, Threshold: 1}}},
	} {
		if _, _, err := engine.ConfigureAutoMod(config, 0, "bad-config"); !errors.Is(err, ErrInvalidRequest) {
			t.Errorf("invalid config %+v error=%v", config, err)
		}
	}
}
