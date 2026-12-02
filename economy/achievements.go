package economy

import (
	"encoding/json"
	"errors"
	"math"
	"regexp"
	"sort"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

const maxAchievements = 16

var (
	ErrAchievementLocked  = errors.New("achievement requirements are not met")
	ErrAchievementClaimed = errors.New("achievement was already claimed")
	achievementIDPattern  = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,31}$`)
)

// AchievementDefinition sets one server-owned milestone and its NekoCoin
// reward. Every configured requirement must be met before the reward is claimable.
type AchievementDefinition struct {
	ID                    string `json:"id"`
	Name                  string `json:"name"`
	RequiredExperience    int64  `json:"required_experience,omitempty"`
	RequiredDailyStreak   uint64 `json:"required_daily_streak,omitempty"`
	RequiredWalletBalance int64  `json:"required_wallet_balance,omitempty"`
	RequiredLevel         uint64 `json:"required_level,omitempty"`
	RewardNekoCoins       int64  `json:"reward_nekocoins"`
}

// AchievementItem is a guild-scoped status row for one configured milestone.
type AchievementItem struct {
	ID              string `json:"id"`
	Name            string `json:"name"`
	RewardNekoCoins int64  `json:"reward_nekocoins"`
	Unlocked        bool   `json:"unlocked"`
	Claimed         bool   `json:"claimed"`
}

// AchievementResult contains either the bounded status list or one durable
// reward claim. The claim receipt and wallet ledger entry commit atomically.
type AchievementResult struct {
	Action            string            `json:"action"`
	GuildID           string            `json:"guild_id"`
	UserID            string            `json:"user_id"`
	AchievementID     string            `json:"achievement_id,omitempty"`
	RewardNekoCoins   int64             `json:"reward_nekocoins,omitempty"`
	Balance           int64             `json:"balance"`
	ClaimedAt         time.Time         `json:"claimed_at,omitempty"`
	Items             []AchievementItem `json:"items,omitempty"`
	DefinitionVersion uint64            `json:"definition_version,omitempty"`
	Duplicate         bool              `json:"-"`
}

type persistedAchievementClaim struct {
	Fingerprint string            `json:"fingerprint"`
	Result      AchievementResult `json:"result"`
}

type achievementClaimRecord struct {
	GuildID         string    `json:"guild_id"`
	UserID          string    `json:"user_id"`
	AchievementID   string    `json:"achievement_id"`
	RewardNekoCoins int64     `json:"reward_nekocoins"`
	ClaimedAt       time.Time `json:"claimed_at"`
}

// ValidateAchievementDefinitions validates a small, stable set of configured
// milestone rules. At least one progress threshold is required per item.
func ValidateAchievementDefinitions(definitions []AchievementDefinition) bool {
	if len(definitions) == 0 || len(definitions) > maxAchievements {
		return false
	}
	seen := make(map[string]struct{}, len(definitions))
	for _, definition := range definitions {
		if !achievementIDPattern.MatchString(definition.ID) || !validProductName(definition.Name) ||
			definition.RewardNekoCoins < 1 || definition.RewardNekoCoins > 1_000_000_000 ||
			definition.RequiredExperience < 0 || definition.RequiredExperience > 1_000_000_000_000 ||
			definition.RequiredDailyStreak > 1_000_000 || definition.RequiredWalletBalance < 0 || definition.RequiredWalletBalance > 1_000_000_000 ||
			definition.RequiredLevel > 1_000_000 || definition.RequiredExperience == 0 && definition.RequiredDailyStreak == 0 &&
			definition.RequiredWalletBalance == 0 && definition.RequiredLevel == 0 {
			return false
		}
		if _, exists := seen[definition.ID]; exists {
			return false
		}
		seen[definition.ID] = struct{}{}
	}
	return true
}

// Achievements reads a consistent progress and claimed-state snapshot without
// creating transaction receipts or changing the profile.
func (e *Engine) Achievements(guildID, userID string, definitions []AchievementDefinition, version uint64) (AchievementResult, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(userID) ||
		version == 0 || !ValidateAchievementDefinitions(definitions) {
		return AchievementResult{}, ErrInvalidRequest
	}
	definitions = append([]AchievementDefinition(nil), definitions...)
	sort.Slice(definitions, func(i, j int) bool { return definitions[i].ID < definitions[j].ID })
	result := AchievementResult{Action: "list", GuildID: guildID, UserID: userID, DefinitionVersion: version}
	err := e.store.View(func(tx storage.ReadTx) error {
		var current account
		if encoded, exists := tx.Get(e.key("account:" + guildID + ":" + userID)); exists && json.Unmarshal(encoded, &current) != nil {
			return storage.ErrCorrupt
		}
		if invalidAccount(current) {
			return storage.ErrCorrupt
		}
		result.Balance = current.Balance
		for _, definition := range definitions {
			claimKey := e.achievementClaimKey(guildID, userID, definition.ID)
			item := AchievementItem{ID: definition.ID, Name: definition.Name, RewardNekoCoins: definition.RewardNekoCoins,
				Unlocked: achievementRequirementsMet(current, definition)}
			if encoded, exists := tx.Get(claimKey); exists {
				var claim achievementClaimRecord
				if json.Unmarshal(encoded, &claim) != nil || claim.GuildID != guildID || claim.UserID != userID ||
					claim.AchievementID != definition.ID || claim.RewardNekoCoins < 1 || claim.ClaimedAt.IsZero() {
					return storage.ErrCorrupt
				}
				item.Claimed = true
			}
			result.Items = append(result.Items, item)
		}
		return nil
	})
	if err != nil {
		return AchievementResult{}, err
	}
	return result, nil
}

// ClaimAchievement credits a configured reward once. The progress check,
// claim marker, wallet balance, ledger row, and retry receipt are one commit.
func (e *Engine) ClaimAchievement(guildID, userID, achievementID, requestID string, definitions []AchievementDefinition,
	version uint64) (AchievementResult, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(userID) ||
		!achievementIDPattern.MatchString(achievementID) || !safeID.MatchString(requestID) || version == 0 ||
		!ValidateAchievementDefinitions(definitions) {
		return AchievementResult{}, ErrInvalidRequest
	}
	definitions = append([]AchievementDefinition(nil), definitions...)
	var selected AchievementDefinition
	foundDefinition := false
	for _, definition := range definitions {
		if definition.ID == achievementID {
			selected, foundDefinition = definition, true
			break
		}
	}
	if !foundDefinition {
		return AchievementResult{}, ErrInvalidRequest
	}
	now := e.now().UTC().Truncate(time.Millisecond)
	if now.UnixMilli() <= 0 {
		return AchievementResult{}, ErrInvalidRequest
	}
	txID := "achievement-claim:" + hashID(e.scope+"\x00"+guildID+"\x00"+userID+"\x00"+requestID)
	fingerprint := requestFingerprintScoped(e.scope, guildID, userID, "achievement-claim:v1:"+achievementID+":"+jsonFingerprint(selected)+":"+jsonFingerprint(version))
	receiptKey := e.key("achievement-receipt:" + hashID(txID))
	claimKey := e.achievementClaimKey(guildID, userID, achievementID)
	accountKey := e.key("account:" + guildID + ":" + userID)
	var result AchievementResult
	receipt, err := e.store.Transact(txID, fingerprint, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		if encoded, exists := tx.Get(claimKey); exists {
			var prior achievementClaimRecord
			if json.Unmarshal(encoded, &prior) != nil || prior.GuildID != guildID || prior.UserID != userID ||
				prior.AchievementID != achievementID || prior.RewardNekoCoins < 1 || prior.ClaimedAt.IsZero() {
				return nil, storage.ErrCorrupt
			}
			return nil, ErrAchievementClaimed
		}
		var current account
		if encoded, exists := tx.Get(accountKey); exists && json.Unmarshal(encoded, &current) != nil {
			return nil, storage.ErrCorrupt
		}
		if invalidAccount(current) {
			return nil, storage.ErrCorrupt
		}
		if !achievementRequirementsMet(current, selected) {
			return nil, ErrAchievementLocked
		}
		if current.Balance > math.MaxInt64-selected.RewardNekoCoins {
			return nil, ErrOverflow
		}
		current.Balance += selected.RewardNekoCoins
		result = AchievementResult{Action: "claim", GuildID: guildID, UserID: userID, AchievementID: achievementID,
			RewardNekoCoins: selected.RewardNekoCoins, Balance: current.Balance, ClaimedAt: now, DefinitionVersion: version}
		claim := achievementClaimRecord{GuildID: guildID, UserID: userID, AchievementID: achievementID,
			RewardNekoCoins: selected.RewardNekoCoins, ClaimedAt: now}
		claimBytes, marshalErr := json.Marshal(claim)
		if marshalErr != nil {
			return nil, storage.ErrCorrupt
		}
		accountBytes, marshalErr := json.Marshal(current)
		if marshalErr != nil {
			return nil, storage.ErrCorrupt
		}
		receiptBytes, marshalErr := json.Marshal(persistedAchievementClaim{Fingerprint: fingerprint, Result: result})
		if marshalErr != nil {
			return nil, storage.ErrCorrupt
		}
		ledger, ledgerErr := e.ledgerMutations(tx, LedgerEntry{ID: hashID(txID), GuildID: guildID, UserID: userID,
			Kind: "achievement-reward", WalletDelta: selected.RewardNekoCoins, WalletBalance: current.Balance,
			BankBalance: current.BankBalance, Reference: hashID(txID), OccurredAt: now})
		if ledgerErr != nil {
			return nil, ledgerErr
		}
		return append([]storage.Mutation{{Key: accountKey, Value: accountBytes}, {Key: claimKey, Value: claimBytes},
			{Key: receiptKey, Value: receiptBytes}}, ledger...), nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return AchievementResult{}, ErrIdempotency
	}
	if err != nil {
		return AchievementResult{}, err
	}
	if receipt.Duplicate {
		encoded, exists, readErr := e.store.Get(receiptKey)
		if readErr != nil || !exists {
			if readErr != nil {
				return AchievementResult{}, readErr
			}
			return AchievementResult{}, storage.ErrCorrupt
		}
		var prior persistedAchievementClaim
		if json.Unmarshal(encoded, &prior) != nil || prior.Fingerprint != fingerprint || prior.Result.AchievementID != achievementID ||
			prior.Result.GuildID != guildID || prior.Result.UserID != userID || prior.Result.RewardNekoCoins != selected.RewardNekoCoins {
			return AchievementResult{}, storage.ErrCorrupt
		}
		prior.Result.Duplicate = true
		return prior.Result, nil
	}
	return result, nil
}

func (e *Engine) achievementClaimKey(guildID, userID, achievementID string) string {
	return e.key("achievement-claim:" + guildID + ":" + userID + ":" + hashID(achievementID))
}

func achievementRequirementsMet(current account, definition AchievementDefinition) bool {
	return (definition.RequiredExperience == 0 || current.Experience >= definition.RequiredExperience) &&
		(definition.RequiredDailyStreak == 0 || current.DailyStreak >= definition.RequiredDailyStreak) &&
		(definition.RequiredWalletBalance == 0 || current.Balance >= definition.RequiredWalletBalance) &&
		(definition.RequiredLevel == 0 || ExperienceLevel(current.Experience) >= definition.RequiredLevel)
}
