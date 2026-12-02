package economy

import (
	"encoding/json"
	"errors"
	"math"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

const (
	maxWorkUpgradeLevel    = uint16(10)
	maxWorkUpgradeBonusBPS = uint16(1_000)
	maxWorkUpgradeCost     = int64(1_000_000_000)
)

var ErrUpgradeMaxLevel = errors.New("work upgrade is already at its maximum level")

// WorkUpgradeConfig defines a bounded, guild-scoped work-reward upgrade.
// Each level costs BaseCost plus CostStep times the current level.
type WorkUpgradeConfig struct {
	BaseCost          int64
	CostStep          int64
	MaxLevel          uint16
	BonusPerLevelBPS  uint16
	DefinitionVersion uint64
}

// UpgradeResult reports a work-upgrade status or one committed purchase.
type UpgradeResult struct {
	Action            string    `json:"action"`
	GuildID           string    `json:"guild_id"`
	UserID            string    `json:"user_id"`
	Level             uint16    `json:"level"`
	MaxLevel          uint16    `json:"max_level"`
	BonusPerLevelBPS  uint16    `json:"bonus_per_level_bps"`
	Cost              int64     `json:"cost,omitempty"`
	NextCost          int64     `json:"next_cost,omitempty"`
	Balance           int64     `json:"balance"`
	TransactedAt      time.Time `json:"transacted_at"`
	DefinitionVersion uint64    `json:"definition_version,omitempty"`
	Duplicate         bool      `json:"-"`
}

type persistedUpgrade struct {
	Fingerprint string        `json:"fingerprint"`
	Result      UpgradeResult `json:"result"`
}

type workUpgradeRecord struct {
	Level uint16 `json:"level"`
}

// WorkUpgrade returns the current guild-scoped work-upgrade status or buys
// exactly one level. Purchases debit the wallet, advance the level, append a
// ledger entry, and persist the idempotency receipt atomically.
func (e *Engine) WorkUpgrade(action, guildID, userID, requestID string, config WorkUpgradeConfig) (UpgradeResult, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(userID) ||
		!validWorkUpgradeConfig(config) || (action != "status" && action != "buy") ||
		(action == "buy" && !safeID.MatchString(requestID)) || (action == "status" && requestID != "") {
		return UpgradeResult{}, ErrInvalidRequest
	}
	now := e.now().UTC().Truncate(time.Millisecond)
	if now.UnixMilli() <= 0 {
		return UpgradeResult{}, ErrInvalidRequest
	}
	levelKey := e.key("work-upgrade-level:" + guildID + ":" + userID)
	accountKey := e.key("account:" + guildID + ":" + userID)
	if action == "status" {
		var result UpgradeResult
		err := e.store.View(func(tx storage.ReadTx) error {
			level, err := readWorkUpgradeLevel(tx, levelKey)
			if err != nil {
				return err
			}
			var current account
			if encoded, ok := tx.Get(accountKey); ok && json.Unmarshal(encoded, &current) != nil {
				return storage.ErrCorrupt
			}
			if invalidAccount(current) {
				return storage.ErrCorrupt
			}
			result = newUpgradeResult(action, guildID, userID, level, current.Balance, now, config)
			return nil
		})
		return result, err
	}

	txID := "work-upgrade:" + hashID(e.scope+"\x00"+guildID+"\x00"+userID+"\x00"+requestID)
	fingerprint := requestFingerprintScoped(e.scope, guildID, userID,
		"work-upgrade:v1:"+requestID+":"+jsonFingerprint(config))
	receiptKey := e.key("work-upgrade-receipt:" + hashID(txID))
	historyKey := e.key("work-upgrade-history:" + hashID(txID))
	var result UpgradeResult
	receipt, err := e.store.Transact(txID, fingerprint, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		level, err := readWorkUpgradeLevel(tx, levelKey)
		if err != nil {
			return nil, err
		}
		if level >= config.MaxLevel {
			return nil, ErrUpgradeMaxLevel
		}
		cost, err := workUpgradeCost(config, level)
		if err != nil {
			return nil, err
		}
		var current account
		if encoded, ok := tx.Get(accountKey); ok && json.Unmarshal(encoded, &current) != nil {
			return nil, storage.ErrCorrupt
		}
		if invalidAccount(current) {
			return nil, storage.ErrCorrupt
		}
		if current.Balance < cost {
			return nil, ErrInsufficient
		}
		current.Balance -= cost
		level++
		result = newUpgradeResult(action, guildID, userID, level, current.Balance, now, config)
		result.Cost = cost
		accountBytes, err := json.Marshal(current)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		levelBytes, err := json.Marshal(workUpgradeRecord{Level: level})
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		receiptBytes, err := json.Marshal(persistedUpgrade{Fingerprint: fingerprint, Result: result})
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		historyBytes, err := json.Marshal(result)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		ledger, err := e.ledgerMutations(tx, LedgerEntry{ID: hashID(txID), GuildID: guildID, UserID: userID,
			Kind: "work-upgrade", WalletDelta: -cost, WalletBalance: current.Balance,
			BankBalance: current.BankBalance, Reference: hashID(txID), OccurredAt: now})
		if err != nil {
			return nil, err
		}
		mutations := []storage.Mutation{{Key: accountKey, Value: accountBytes}, {Key: levelKey, Value: levelBytes},
			{Key: receiptKey, Value: receiptBytes}, {Key: historyKey, Value: historyBytes}}
		return append(mutations, ledger...), nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return UpgradeResult{}, ErrIdempotency
	}
	if err != nil {
		return UpgradeResult{}, err
	}
	if receipt.Duplicate {
		encoded, ok, err := e.store.Get(receiptKey)
		if err != nil {
			return UpgradeResult{}, err
		}
		if !ok {
			return UpgradeResult{}, storage.ErrCorrupt
		}
		var prior persistedUpgrade
		if json.Unmarshal(encoded, &prior) != nil || prior.Fingerprint != fingerprint {
			return UpgradeResult{}, storage.ErrCorrupt
		}
		prior.Result.Duplicate = true
		return prior.Result, nil
	}
	return result, nil
}

func validWorkUpgradeConfig(config WorkUpgradeConfig) bool {
	if config.BaseCost < 1 || config.BaseCost > maxWorkUpgradeCost || config.CostStep < 0 ||
		config.CostStep > maxWorkUpgradeCost || config.MaxLevel < 1 || config.MaxLevel > maxWorkUpgradeLevel ||
		config.BonusPerLevelBPS < 1 || config.BonusPerLevelBPS > maxWorkUpgradeBonusBPS || config.DefinitionVersion == 0 {
		return false
	}
	_, err := workUpgradeCost(config, config.MaxLevel-1)
	return err == nil
}

// ValidateWorkUpgradeConfig checks the published limits for one work upgrade.
func ValidateWorkUpgradeConfig(config WorkUpgradeConfig) error {
	if !validWorkUpgradeConfig(config) {
		return ErrInvalidRequest
	}
	return nil
}

func workUpgradeCost(config WorkUpgradeConfig, level uint16) (int64, error) {
	if level >= config.MaxLevel || config.CostStep != 0 && int64(level) > (math.MaxInt64-config.BaseCost)/config.CostStep {
		return 0, ErrOverflow
	}
	cost := config.BaseCost + int64(level)*config.CostStep
	if cost < 1 || cost > maxWorkUpgradeCost {
		return 0, ErrInvalidRequest
	}
	return cost, nil
}

func newUpgradeResult(action, guildID, userID string, level uint16, balance int64, now time.Time,
	config WorkUpgradeConfig) UpgradeResult {
	result := UpgradeResult{Action: action, GuildID: guildID, UserID: userID, Level: level, MaxLevel: config.MaxLevel,
		BonusPerLevelBPS: config.BonusPerLevelBPS, Balance: balance, TransactedAt: now,
		DefinitionVersion: config.DefinitionVersion}
	if level < config.MaxLevel {
		result.NextCost, _ = workUpgradeCost(config, level)
	}
	return result
}

func readWorkUpgradeLevel(tx storage.ReadTx, key string) (uint16, error) {
	encoded, found := tx.Get(key)
	if !found {
		return 0, nil
	}
	var record workUpgradeRecord
	if json.Unmarshal(encoded, &record) != nil || record.Level == 0 || record.Level > maxWorkUpgradeLevel {
		return 0, storage.ErrCorrupt
	}
	return record.Level, nil
}

func jsonFingerprint(value any) string {
	encoded, err := json.Marshal(value)
	if err != nil {
		return "invalid"
	}
	return hashID(string(encoded))
}
