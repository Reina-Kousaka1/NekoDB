package economy

import (
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestAchievementClaimIsAtomicIdempotentGuildScopedAndDurable(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	path := filepath.Join(t.TempDir(), "achievements.wal")
	store, engine := openTestEngine(t, path, &now)
	initialStore := store
	t.Cleanup(func() { _ = initialStore.Close() })
	definitions := []AchievementDefinition{
		{ID: "first-steps", Name: "First Steps", RequiredExperience: 100, RewardNekoCoins: 50},
		{ID: "coin-keeper", Name: "Coin Keeper", RequiredWalletBalance: 500, RequiredLevel: 3, RewardNekoCoins: 75},
	}
	if _, err := engine.AdjustWallet("guild-a", "member", "operator", 1_000, "synthetic achievement funding", "fund-achievements"); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.AwardExperience("guild-a", "member", "xp-achievements", RewardConfig{Amount: 100, Cooldown: time.Minute, DefinitionVersion: 1}); err != nil {
		t.Fatal(err)
	}
	list, err := engine.Achievements("guild-a", "member", definitions, 3)
	if err != nil || len(list.Items) != 2 || list.Items[0].ID != "coin-keeper" || list.Items[0].Unlocked ||
		list.Items[1].ID != "first-steps" || !list.Items[1].Unlocked || list.Items[1].Claimed {
		t.Fatalf("initial achievement list=%+v err=%v", list, err)
	}
	claimed, err := engine.ClaimAchievement("guild-a", "member", "first-steps", "achievement-request-1", definitions, 3)
	if err != nil || claimed.RewardNekoCoins != 50 || claimed.Balance != 1_050 || claimed.Duplicate {
		t.Fatalf("claim=%+v err=%v", claimed, err)
	}
	replay, err := engine.ClaimAchievement("guild-a", "member", "first-steps", "achievement-request-1", definitions, 3)
	if err != nil || !replay.Duplicate || replay.Balance != 1_050 {
		t.Fatalf("claim replay=%+v err=%v", replay, err)
	}
	if _, err := engine.ClaimAchievement("guild-a", "member", "first-steps", "achievement-request-2", definitions, 3); !errors.Is(err, ErrAchievementClaimed) {
		t.Fatalf("claim with a new request ID=%v, want already claimed", err)
	}
	list, err = engine.Achievements("guild-a", "member", definitions, 3)
	if err != nil || !list.Items[1].Claimed || list.Balance != 1_050 {
		t.Fatalf("claimed list=%+v err=%v", list, err)
	}
	otherGuild, err := engine.Achievements("guild-b", "member", definitions, 3)
	if err != nil || otherGuild.Balance != 0 || otherGuild.Items[1].Claimed {
		t.Fatalf("guild isolation=%+v err=%v", otherGuild, err)
	}
	ledger, _, more, err := engine.LedgerPage("guild-a", "member", "", 10)
	if err != nil || more || len(ledger) != 2 || ledger[0].Kind != "achievement-reward" || ledger[0].WalletDelta != 50 || ledger[0].WalletBalance != 1_050 {
		t.Fatalf("achievement reward ledger=%+v err=%v", ledger, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, engine = openTestEngine(t, path, &now)
	t.Cleanup(func() { _ = store.Close() })
	list, err = engine.Achievements("guild-a", "member", definitions, 3)
	if err != nil || !list.Items[1].Claimed || list.Balance != 1_050 {
		t.Fatalf("reopened achievement list=%+v err=%v", list, err)
	}
	if _, err := engine.ClaimAchievement("guild-a", "member", "first-steps", "achievement-request-1", definitions, 3); err != nil {
		t.Fatalf("post-restart idempotent retry err=%v", err)
	}
}

func TestAchievementConcurrentClaimsCreditAtMostOnce(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "achievement-race.wal"), &now)
	defer store.Close()
	if _, err := engine.AwardExperience("guild", "member", "xp-race", RewardConfig{Amount: 100, Cooldown: time.Minute, DefinitionVersion: 1}); err != nil {
		t.Fatal(err)
	}
	definitions := []AchievementDefinition{{ID: "first", Name: "First Steps", RequiredExperience: 100, RewardNekoCoins: 25}}
	const workers = 12
	var wait sync.WaitGroup
	var mu sync.Mutex
	credits, duplicates, alreadyClaimed := 0, 0, 0
	errs := make([]error, workers)
	for index := 0; index < workers; index++ {
		wait.Add(1)
		go func(index int) {
			defer wait.Done()
			result, err := engine.ClaimAchievement("guild", "member", "first", "claim-race-"+string(rune('a'+index)), definitions, 1)
			mu.Lock()
			defer mu.Unlock()
			if errors.Is(err, ErrAchievementClaimed) {
				alreadyClaimed++
				return
			}
			if err != nil {
				errs[index] = err
			} else if result.Duplicate {
				duplicates++
			} else {
				credits++
			}
		}(index)
	}
	wait.Wait()
	for index, err := range errs {
		if err != nil {
			t.Errorf("claim %d: %v", index, err)
		}
	}
	if credits != 1 || duplicates != 0 || credits+duplicates+alreadyClaimed != workers {
		t.Fatalf("credit/duplicate/already-claimed counts=%d/%d/%d", credits, duplicates, alreadyClaimed)
	}
	profile, err := engine.GetProfile("guild", "member")
	if err != nil || profile.Balance != 25 {
		t.Fatalf("post-race profile=%+v err=%v", profile, err)
	}
}

func TestAchievementDefinitionAndEligibilityValidation(t *testing.T) {
	for name, definitions := range map[string][]AchievementDefinition{
		"no criteria": {{ID: "first", Name: "First", RewardNekoCoins: 10}},
		"zero reward": {{ID: "first", Name: "First", RequiredExperience: 1}},
		"duplicate ID": {{ID: "first", Name: "First", RequiredExperience: 1, RewardNekoCoins: 1},
			{ID: "first", Name: "Second", RequiredLevel: 2, RewardNekoCoins: 2}},
		"unsafe name": {{ID: "first", Name: "@everyone", RequiredExperience: 1, RewardNekoCoins: 1}},
	} {
		if ValidateAchievementDefinitions(definitions) {
			t.Errorf("%s definitions unexpectedly accepted", name)
		}
	}
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "achievement-lock.wal"), &now)
	defer store.Close()
	definitions := []AchievementDefinition{{ID: "level-five", Name: "Level Five", RequiredLevel: 5, RewardNekoCoins: 10}}
	if _, err := engine.ClaimAchievement("guild", "member", "level-five", "locked-claim", definitions, 1); !errors.Is(err, ErrAchievementLocked) {
		t.Fatalf("locked achievement claim=%v", err)
	}
}
