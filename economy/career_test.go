package economy

import (
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

func careerTestConfig() CareerConfig {
	return CareerConfig{DefinitionVersion: 1, SwitchCooldown: 24 * time.Hour, Tracks: []CareerTrackConfig{
		{Code: "ballet", Name: "Ballet", Actions: []CareerActionConfig{{Code: "class", Name: "Ballet class", Experience: 10, Reward: 20, Cooldown: time.Hour}}},
		{Code: "volleyball", Name: "Volleyball", Actions: []CareerActionConfig{{Code: "practice", Name: "Court practice", Experience: 12, Reward: 15, Cooldown: time.Hour}}},
		{Code: "cheer", Name: "Cheer", Actions: []CareerActionConfig{{Code: "practice", Name: "Squad practice", Experience: 8, Reward: 10, Cooldown: time.Hour}}},
	}}
}

func TestCareerSelectionPracticeReplayGuildIsolationAndRestore(t *testing.T) {
	path := filepath.Join(t.TempDir(), "career.wal")
	key := []byte("0123456789abcdef0123456789abcdef")
	store, err := storage.Open(path, key)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	engine, err := NewScopedWithClock(store, DailyConfig{Reward: 1, Cooldown: time.Minute}, "nekotori\x00economy", clock)
	if err != nil {
		t.Fatal(err)
	}
	cfg := careerTestConfig()
	selected, err := engine.SelectCareer("guild-1", "member-1", "ballet", "select-1", cfg)
	if err != nil || selected.CareerCode != "ballet" || selected.DefinitionVersion != 1 {
		t.Fatalf("select career=%+v err=%v", selected, err)
	}
	replayedSelection, err := engine.SelectCareer("guild-1", "member-1", "ballet", "select-1", cfg)
	if err != nil || !replayedSelection.Duplicate || replayedSelection.CompletedAt != selected.CompletedAt {
		t.Fatalf("selection replay=%+v err=%v", replayedSelection, err)
	}
	first, err := engine.PracticeCareer("guild-1", "member-1", "class", "practice-1", cfg)
	if err != nil || first.ExperienceTotal != 10 || first.Reward != 20 || first.Balance != 20 || first.Level != 1 {
		t.Fatalf("practice result=%+v err=%v", first, err)
	}
	replay, err := engine.PracticeCareer("guild-1", "member-1", "class", "practice-1", cfg)
	if err != nil || !replay.Duplicate || replay.Balance != first.Balance || replay.ExperienceTotal != first.ExperienceTotal {
		t.Fatalf("practice replay=%+v err=%v", replay, err)
	}
	if _, err := engine.PracticeCareer("guild-1", "member-1", "class", "practice-2", cfg); !errors.Is(err, ErrCooldown) {
		t.Fatalf("practice cooldown=%v", err)
	}
	if _, err := engine.SelectCareer("guild-1", "member-1", "cheer", "select-2", cfg); !errors.Is(err, ErrCooldown) {
		t.Fatalf("career switch cooldown=%v", err)
	}
	profile, err := engine.CareerSnapshot("guild-1", "member-1", cfg)
	if err != nil || profile.SelectedCode != "ballet" || len(profile.Careers) != 3 || profile.Careers[0].Experience != 10 ||
		profile.Careers[0].Actions[0].CooldownRemaining.Round(time.Second) != time.Hour {
		t.Fatalf("career profile=%+v err=%v", profile, err)
	}
	otherGuild, err := engine.CareerSnapshot("guild-2", "member-1", cfg)
	if err != nil || otherGuild.SelectedCode != "" || otherGuild.Careers[0].Experience != 0 {
		t.Fatalf("cross-guild profile=%+v err=%v", otherGuild, err)
	}
	if report, err := engine.ReconcileWallet("guild-1", "member-1"); err != nil || !report.Consistent || report.LedgerEntries != 1 {
		t.Fatalf("career wallet ledger=%+v err=%v", report, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = storage.Open(path, key)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	engine, err = NewScopedWithClock(store, DailyConfig{Reward: 1, Cooldown: time.Minute}, "nekotori\x00economy", clock)
	if err != nil {
		t.Fatal(err)
	}
	restored, err := engine.CareerSnapshot("guild-1", "member-1", cfg)
	if err != nil || restored.SelectedCode != "ballet" || restored.Careers[0].Experience != 10 ||
		restored.Careers[0].Actions[0].CooldownRemaining != profile.Careers[0].Actions[0].CooldownRemaining {
		t.Fatalf("restored career state=%+v err=%v", restored, err)
	}
	now = now.Add(24 * time.Hour)
	switched, err := engine.SelectCareer("guild-1", "member-1", "volleyball", "select-3", cfg)
	if err != nil || switched.CareerCode != "volleyball" {
		t.Fatalf("career switch after cooldown=%+v err=%v", switched, err)
	}
}

func TestConcurrentCareerPracticeWithSameIdempotencyKeyCreditsOnce(t *testing.T) {
	store, err := storage.Open(filepath.Join(t.TempDir(), "career-concurrent.wal"), []byte("0123456789abcdef0123456789abcdef"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	engine, err := NewScopedWithClock(store, DailyConfig{Reward: 1, Cooldown: time.Minute}, "nekotori\x00economy", func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	cfg := careerTestConfig()
	if _, err := engine.SelectCareer("guild-1", "member-1", "ballet", "select-concurrent", cfg); err != nil {
		t.Fatal(err)
	}
	const attempts = 16
	results := make(chan CareerResult, attempts)
	errs := make(chan error, attempts)
	var wait sync.WaitGroup
	for i := 0; i < attempts; i++ {
		wait.Add(1)
		go func() {
			defer wait.Done()
			result, practiceErr := engine.PracticeCareer("guild-1", "member-1", "class", "same-practice", cfg)
			results <- result
			errs <- practiceErr
		}()
	}
	wait.Wait()
	close(results)
	close(errs)
	newClaims := 0
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent career practice: %v", err)
		}
	}
	for result := range results {
		if result.Reward != 20 || result.ExperienceTotal != 10 || result.Balance != 20 {
			t.Fatalf("concurrent result=%+v", result)
		}
		if !result.Duplicate {
			newClaims++
		}
	}
	if newClaims != 1 {
		t.Fatalf("new career claims=%d, want exactly one", newClaims)
	}
	profile, err := engine.CareerSnapshot("guild-1", "member-1", cfg)
	if err != nil || profile.Careers[0].Experience != 10 {
		t.Fatalf("concurrent profile=%+v err=%v", profile, err)
	}
}

func TestCareerPrerequisiteGraphAcrossTracksIsAtomicAndPersistent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "career-prerequisites.wal")
	key := []byte("0123456789abcdef0123456789abcdef")
	store, err := storage.Open(path, key)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	engine, err := NewScopedWithClock(store, DailyConfig{Reward: 1, Cooldown: time.Minute}, "nekotori\x00economy",
		func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	config := careerTestConfig()
	config.SwitchCooldown = time.Minute
	config.Tracks[0].Actions[0].Prerequisites = []CareerPrerequisite{{CareerCode: "volleyball", ActionCode: "practice"}}
	if err := ValidateCareerConfig(config); err != nil {
		t.Fatalf("valid cross-career prerequisite rejected: %v", err)
	}
	if _, err := engine.SelectCareer("guild", "member", "ballet", "select-ballet", config); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.PracticeCareer("guild", "member", "class", "locked-practice", config); !errors.Is(err, ErrCareerActionLocked) {
		t.Fatalf("practice before prerequisite=%v", err)
	}
	profile, err := engine.CareerSnapshot("guild", "member", config)
	if err != nil {
		t.Fatal(err)
	}
	locked := profile.Careers[0].Actions[0]
	if locked.Unlocked || locked.Available || locked.PrerequisitesMet || len(locked.MissingPrerequisites) != 1 ||
		locked.MissingPrerequisites[0] != (CareerPrerequisite{CareerCode: "volleyball", ActionCode: "practice"}) {
		t.Fatalf("locked profile does not expose missing prerequisite: %+v", locked)
	}

	now = now.Add(time.Minute)
	if _, err := engine.SelectCareer("guild", "member", "volleyball", "select-volleyball", config); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.PracticeCareer("guild", "member", "practice", "practice-volleyball", config); err != nil {
		t.Fatalf("complete prerequisite: %v", err)
	}
	now = now.Add(time.Minute)
	if _, err := engine.SelectCareer("guild", "member", "ballet", "select-ballet-again", config); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.PracticeCareer("guild", "member", "class", "practice-ballet", config); err != nil {
		t.Fatalf("practice after prerequisite: %v", err)
	}
	profile, err = engine.CareerSnapshot("guild", "member", config)
	if err != nil || !profile.Careers[0].Actions[0].PrerequisitesMet || len(profile.Careers[0].Actions[0].MissingPrerequisites) != 0 {
		t.Fatalf("unlocked profile=%+v err=%v", profile, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = storage.Open(path, key)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	engine, err = NewScopedWithClock(store, DailyConfig{Reward: 1, Cooldown: time.Minute}, "nekotori\x00economy",
		func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	profile, err = engine.CareerSnapshot("guild", "member", config)
	if err != nil || !profile.Careers[0].Actions[0].PrerequisitesMet {
		t.Fatalf("prerequisite state after reopen=%+v err=%v", profile, err)
	}
	if report, err := engine.ReconcileWallet("guild", "member"); err != nil || !report.Consistent || report.LedgerEntries != 2 {
		t.Fatalf("ledger after prerequisite actions=%+v err=%v", report, err)
	}
}

func TestCareerPrerequisiteGraphRejectsMissingReferencesAndCycles(t *testing.T) {
	config := careerTestConfig()
	config.Tracks[0].Actions[0].Prerequisites = []CareerPrerequisite{{CareerCode: "missing", ActionCode: "action"}}
	if err := ValidateCareerConfig(config); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("missing prerequisite reference accepted: %v", err)
	}
	config = careerTestConfig()
	config.Tracks[0].Actions[0].Prerequisites = []CareerPrerequisite{{CareerCode: "volleyball", ActionCode: "practice"}}
	config.Tracks[1].Actions[0].Prerequisites = []CareerPrerequisite{{CareerCode: "ballet", ActionCode: "class"}}
	if err := ValidateCareerConfig(config); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("cyclic prerequisite graph accepted: %v", err)
	}
}

func TestCareerConfigurationRejectsUnsafeAndUnboundedValues(t *testing.T) {
	config := careerTestConfig()
	if err := ValidateCareerConfig(config); err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}
	invalid := careerTestConfig()
	invalid.Tracks[0].Name = "@everyone"
	if err := ValidateCareerConfig(invalid); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("unsafe career mention accepted: %v", err)
	}
	invalid = careerTestConfig()
	invalid.Tracks[0].Actions[0].Cooldown = 30 * time.Second
	if err := ValidateCareerConfig(invalid); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("unbounded practice rate accepted: %v", err)
	}
	invalid = careerTestConfig()
	invalid.Tracks[1].Code = invalid.Tracks[0].Code
	if err := ValidateCareerConfig(invalid); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("duplicate career code accepted: %v", err)
	}
	invalid = careerTestConfig()
	invalid.Tracks[0].Actions[0].RequiredLevel = 1_000_001
	if err := ValidateCareerConfig(invalid); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("unbounded required level accepted: %v", err)
	}
	invalid = careerTestConfig()
	invalid.Tracks[0].Actions[0].RequiredItemID = "invalid/item"
	if err := ValidateCareerConfig(invalid); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("unsafe required item ID accepted: %v", err)
	}
}

func TestCareerActionsUnlockAtConfiguredLevel(t *testing.T) {
	store, err := storage.Open(filepath.Join(t.TempDir(), "career-unlock.wal"), []byte("0123456789abcdef0123456789abcdef"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	engine, err := NewScopedWithClock(store, DailyConfig{Reward: 1, Cooldown: time.Minute}, "nekotori\x00economy", func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}
	config := CareerConfig{DefinitionVersion: 1, Tracks: []CareerTrackConfig{{Code: "ballet", Name: "Ballet", Actions: []CareerActionConfig{
		{Code: "class", Name: "Ballet class", Experience: 100, Reward: 50, Cooldown: time.Minute},
		{Code: "showcase", Name: "Royal showcase", Experience: 10, Reward: 5, Cooldown: time.Minute,
			RequiredLevel: 2, RequiredItemID: "moon-bow"},
	}}}}
	if _, err := engine.SelectCareer("guild-1", "member-1", "ballet", "unlock-select", config); err != nil {
		t.Fatal(err)
	}
	profile, err := engine.CareerSnapshot("guild-1", "member-1", config)
	if err != nil || profile.Careers[0].Actions[1].Available || profile.Careers[0].Actions[1].Unlocked ||
		profile.Careers[0].Actions[1].RequiredLevel != 2 || profile.Careers[0].Actions[1].ItemEquipped ||
		profile.Careers[0].Actions[1].RequiredItemID != "moon-bow" {
		t.Fatalf("locked career profile=%+v err=%v", profile, err)
	}
	if _, err := engine.PracticeCareer("guild-1", "member-1", "showcase", "locked-practice", config); !errors.Is(err, ErrCareerActionLocked) {
		t.Fatalf("locked action practice error=%v", err)
	}
	if _, err := engine.PracticeCareer("guild-1", "member-1", "class", "unlock-practice", config); err != nil {
		t.Fatal(err)
	}
	profile, err = engine.CareerSnapshot("guild-1", "member-1", config)
	if err != nil || profile.Careers[0].Level != 2 || profile.Careers[0].Actions[1].Available || profile.Careers[0].Actions[1].Unlocked {
		t.Fatalf("unlocked career profile=%+v err=%v", profile, err)
	}
	if _, err := engine.Purchase("guild-1", "member-1", "buy-career-item", PurchaseConfig{ItemID: "moon-bow", Name: "Moon Bow",
		Price: 35, DefinitionVersion: 1}); err != nil {
		t.Fatalf("purchase required career item: %v", err)
	}
	if _, err := engine.SetWardrobeSlot("guild-1", "member-1", "head", "moon-bow", "Moon Bow", "equip-career-item", 1); err != nil {
		t.Fatalf("equip required career item: %v", err)
	}
	profile, err = engine.CareerSnapshot("guild-1", "member-1", config)
	if err != nil || !profile.Careers[0].Actions[1].ItemEquipped || !profile.Careers[0].Actions[1].Unlocked || !profile.Careers[0].Actions[1].Available {
		t.Fatalf("item-unlocked career profile=%+v err=%v", profile, err)
	}
	result, err := engine.PracticeCareer("guild-1", "member-1", "showcase", "unlocked-practice", config)
	if err != nil || result.ActionCode != "showcase" || result.Level != 2 {
		t.Fatalf("unlocked action result=%+v err=%v", result, err)
	}
	if _, err := engine.SelectCareer("guild-2", "member-1", "ballet", "guild-two-select", config); err != nil {
		t.Fatal(err)
	}
	otherGuild, err := engine.CareerSnapshot("guild-2", "member-1", config)
	if err != nil || otherGuild.Careers[0].Level != 1 || otherGuild.Careers[0].Actions[1].ItemEquipped ||
		otherGuild.Careers[0].Actions[1].Unlocked {
		t.Fatalf("career item leaked across guilds: profile=%+v err=%v", otherGuild, err)
	}
	if _, err := engine.PracticeCareer("guild-2", "member-1", "showcase", "guild-two-locked-practice", config); !errors.Is(err, ErrCareerActionLocked) {
		t.Fatalf("guild-one equipment unlocked guild-two action: %v", err)
	}
}
