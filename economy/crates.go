package economy

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

const maxCrateBatch int64 = 10

// CrateOutcome is one configured weighted item reward. Count is granted per
// opened crate; Weight is relative to the other outcomes.
type CrateOutcome struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	Count  int64  `json:"count"`
	Weight uint16 `json:"weight"`
}

// CratesConfig contains bounded, data-only crate rules. SelectOutcome is
// invoked only for a new transaction and its result is persisted atomically.
type CratesConfig struct {
	CrateID           string
	CrateName         string
	Cooldown          time.Duration
	DefinitionVersion uint64
	Outcomes          []CrateOutcome
	SelectOutcome     func() (CrateOutcome, error)
}

// CrateReward is the aggregated amount awarded for one item ID.
type CrateReward struct {
	ID    string `json:"id"`
	Name  string `json:"name"`
	Count int64  `json:"count"`
}

// OpenCratesResult is the durable, guild-scoped result of one crate opening.
type OpenCratesResult struct {
	GuildID           string        `json:"guild_id"`
	UserID            string        `json:"user_id"`
	CrateID           string        `json:"crate_id"`
	CrateName         string        `json:"crate_name"`
	Opened            int64         `json:"opened"`
	Rewards           []CrateReward `json:"rewards"`
	OpenedAt          time.Time     `json:"opened_at"`
	DefinitionVersion uint64        `json:"definition_version"`
	Duplicate         bool          `json:"-"`
}

type persistedCrateOpen struct {
	Fingerprint string           `json:"fingerprint"`
	Result      OpenCratesResult `json:"result"`
}

func validateCratesConfig(config CratesConfig) (map[string]CrateOutcome, error) {
	if !safeID.MatchString(config.CrateID) || !validProductName(config.CrateName) ||
		config.Cooldown < time.Second || config.Cooldown > maxCooldown || config.DefinitionVersion == 0 ||
		config.SelectOutcome == nil || len(config.Outcomes) == 0 || len(config.Outcomes) > 32 {
		return nil, ErrInvalidRequest
	}
	byID := make(map[string]CrateOutcome, len(config.Outcomes))
	var total uint32
	for _, outcome := range config.Outcomes {
		if !safeID.MatchString(outcome.ID) || !validRewardOutcomeName(outcome.Name) || outcome.Count < 1 ||
			outcome.Count > 10_000 || outcome.Weight == 0 {
			return nil, ErrInvalidRequest
		}
		if outcome.ID == config.CrateID {
			return nil, ErrInvalidRequest
		}
		if _, exists := byID[outcome.ID]; exists {
			return nil, ErrInvalidRequest
		}
		byID[outcome.ID] = outcome
		total += uint32(outcome.Weight)
		if total > 65_535 {
			return nil, ErrInvalidRequest
		}
	}
	return byID, nil
}

// ValidateCratesConfig checks that the configured crate operation is bounded.
func ValidateCratesConfig(config CratesConfig) error {
	_, err := validateCratesConfig(config)
	return err
}

// OpenCrates atomically consumes up to ten crates, grants the selected items,
// writes history and a durable idempotency receipt. An identical replay returns
// the original rewards without consuming inventory again.
func (e *Engine) OpenCrates(guildID, userID, requestID string, amount int64, config CratesConfig) (OpenCratesResult, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(userID) ||
		!safeID.MatchString(requestID) || amount < 1 || amount > maxCrateBatch {
		return OpenCratesResult{}, ErrInvalidRequest
	}
	allowed, err := validateCratesConfig(config)
	if err != nil {
		return OpenCratesResult{}, err
	}
	txID := "crate-open:" + hashID(e.scope+"\x00"+guildID+"\x00"+userID+"\x00"+requestID)
	fingerprint := requestFingerprintScoped(e.scope, guildID, userID,
		fmt.Sprintf("crate-open:v1:%s:%d:%d", config.CrateID, amount, config.DefinitionVersion))
	receiptKey := e.key("crate-open-receipt:" + hashID(txID))
	historyKey := e.key("crate-open-history:" + hashID(txID))
	accountKey := e.key("account:" + guildID + ":" + userID)
	inventoryPrefix := e.key("inventory:" + guildID + ":" + userID + ":")
	crateKey := inventoryPrefix + hashID(config.CrateID)
	cooldownKey := e.key("crate-open-cooldown:" + guildID + ":" + userID)
	now := e.now().UTC().Truncate(time.Millisecond)
	if now.UnixMilli() <= 0 {
		return OpenCratesResult{}, ErrInvalidRequest
	}
	var result OpenCratesResult
	receipt, err := e.store.Transact(txID, fingerprint, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		var current account
		if encoded, ok := tx.Get(accountKey); ok && json.Unmarshal(encoded, &current) != nil {
			return nil, storage.ErrCorrupt
		}
		if invalidAccount(current) {
			return nil, storage.ErrCorrupt
		}
		var crate inventoryRecord
		encodedCrate, ok := tx.Get(crateKey)
		var cooldown struct {
			LastOpenedMS int64 `json:"last_opened_ms"`
		}
		if encoded, ok := tx.Get(cooldownKey); ok {
			if json.Unmarshal(encoded, &cooldown) != nil || cooldown.LastOpenedMS <= 0 {
				return nil, storage.ErrCorrupt
			}
			if now.UnixMilli()-cooldown.LastOpenedMS < config.Cooldown.Milliseconds() {
				return nil, ErrCooldown
			}
		}
		if !ok || json.Unmarshal(encodedCrate, &crate) != nil || crate.ItemID != config.CrateID || crate.Quantity <= 0 {
			return nil, ErrItemNotOwned
		}
		if crate.Quantity < amount {
			return nil, ErrItemNotOwned
		}
		rows, _, more, err := tx.Scan(inventoryPrefix, "", maxInventoryItems+1)
		if err != nil {
			return nil, err
		}
		if more {
			return nil, ErrInventoryFull
		}
		items := make(map[string]inventoryRecord, len(rows))
		for _, row := range rows {
			var owned inventoryRecord
			if json.Unmarshal(row.Value, &owned) != nil || !safeID.MatchString(owned.ItemID) || owned.Quantity <= 0 ||
				row.Key != inventoryPrefix+hashID(owned.ItemID) {
				return nil, storage.ErrCorrupt
			}
			items[owned.ItemID] = owned
		}
		selected := make(map[string]CrateReward, len(allowed))
		for i := int64(0); i < amount; i++ {
			outcome, err := config.SelectOutcome()
			if err != nil {
				return nil, err
			}
			configured, exists := allowed[outcome.ID]
			if !exists || configured != outcome {
				return nil, ErrInvalidRequest
			}
			reward := selected[outcome.ID]
			if reward.ID == "" {
				reward = CrateReward{ID: outcome.ID, Name: outcome.Name}
			}
			if reward.Count > math.MaxInt64-outcome.Count {
				return nil, ErrOverflow
			}
			reward.Count += outcome.Count
			selected[outcome.ID] = reward
		}
		crate.Quantity -= amount
		if crate.Quantity == 0 {
			delete(items, config.CrateID)
		} else {
			items[config.CrateID] = crate
		}
		for id, reward := range selected {
			owned, exists := items[id]
			if exists && owned.ItemID != id {
				return nil, storage.ErrCorrupt
			}
			if !exists && len(items) >= maxInventoryItems {
				return nil, ErrInventoryFull
			}
			if owned.Quantity > math.MaxInt64-reward.Count {
				return nil, ErrOverflow
			}
			owned.ItemID, owned.Quantity = id, owned.Quantity+reward.Count
			items[id] = owned
		}
		result = OpenCratesResult{GuildID: guildID, UserID: userID, CrateID: config.CrateID, CrateName: config.CrateName,
			Opened: amount, Rewards: make([]CrateReward, 0, len(selected)), OpenedAt: now, DefinitionVersion: config.DefinitionVersion}
		for _, reward := range selected {
			result.Rewards = append(result.Rewards, reward)
		}
		sort.Slice(result.Rewards, func(i, j int) bool { return result.Rewards[i].ID < result.Rewards[j].ID })
		cooldown.LastOpenedMS = now.UnixMilli()
		cooldownBytes, err := json.Marshal(cooldown)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		receiptBytes, err := json.Marshal(persistedCrateOpen{Fingerprint: fingerprint, Result: result})
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		historyBytes, err := json.Marshal(result)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		mutations := []storage.Mutation{{Key: cooldownKey, Value: cooldownBytes}, {Key: receiptKey, Value: receiptBytes}, {Key: historyKey, Value: historyBytes}}
		if crate.Quantity == 0 {
			mutations = append(mutations, storage.Mutation{Key: crateKey, Delete: true})
		} else {
			crateBytes, err := json.Marshal(crate)
			if err != nil {
				return nil, storage.ErrCorrupt
			}
			mutations = append(mutations, storage.Mutation{Key: crateKey, Value: crateBytes})
		}
		for id, owned := range items {
			if id == config.CrateID {
				continue
			}
			value, err := json.Marshal(owned)
			if err != nil {
				return nil, storage.ErrCorrupt
			}
			mutations = append(mutations, storage.Mutation{Key: inventoryPrefix + hashID(id), Value: value})
		}
		return mutations, nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return OpenCratesResult{}, ErrIdempotency
	}
	if err != nil {
		return OpenCratesResult{}, err
	}
	if receipt.Duplicate {
		encoded, ok, err := e.store.Get(receiptKey)
		if err != nil {
			return OpenCratesResult{}, err
		}
		if !ok {
			return OpenCratesResult{}, storage.ErrCorrupt
		}
		var prior persistedCrateOpen
		if json.Unmarshal(encoded, &prior) != nil || prior.Fingerprint != fingerprint || prior.Result.Opened != amount {
			return OpenCratesResult{}, storage.ErrCorrupt
		}
		prior.Result.Duplicate = true
		return prior.Result, nil
	}
	return result, nil
}
