package economy

import (
	"encoding/json"
	"errors"
	"math"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

const (
	propertyCollectionInterval = 24 * time.Hour
	maxPropertyAmount          = int64(1_000_000_000)
)

var (
	ErrPropertyOwned    = errors.New("guild member already owns a property")
	ErrPropertyMissing  = errors.New("guild member has no property")
	ErrPropertyCooldown = errors.New("property income is not ready to collect")
)

// PropertyConfig is provisioned by a disabled-by-default typed command.
type PropertyConfig struct {
	PurchaseCost      int64
	DailyIncome       int64
	DefinitionVersion uint64
}

// PropertyAssetDefinition describes one configured, virtual property type.
// Each member may own one of each configured type in a guild.
type PropertyAssetDefinition struct {
	ID           string `json:"id"`
	Name         string `json:"name"`
	PurchaseCost int64  `json:"purchase_cost"`
	DailyIncome  int64  `json:"daily_income"`
}

// PropertyPortfolioConfig is a bounded server-provisioned catalog. Income is
// fixed, collected at most once per 24 hours per asset, and never catches up.
type PropertyPortfolioConfig struct {
	DefinitionVersion uint64                    `json:"definition_version"`
	Assets            []PropertyAssetDefinition `json:"assets"`
}

// PropertyAssetState reports one configured virtual property type and whether
// the member owns it.
type PropertyAssetState struct {
	ID               string    `json:"id"`
	Name             string    `json:"name"`
	PurchaseCost     int64     `json:"purchase_cost"`
	DailyIncome      int64     `json:"daily_income"`
	Owned            bool      `json:"owned"`
	PurchasedAt      time.Time `json:"purchased_at,omitempty"`
	LastCollectedAt  time.Time `json:"last_collected_at,omitempty"`
	NextCollectionAt time.Time `json:"next_collection_at,omitempty"`
}

// PropertyPortfolioResult is the result of one guild-scoped property catalog
// operation. Mutations remain atomic with wallet, ledger, history, and receipt.
type PropertyPortfolioResult struct {
	Action            string               `json:"action"`
	GuildID           string               `json:"guild_id"`
	OwnerID           string               `json:"owner_id"`
	PropertyID        string               `json:"property_id,omitempty"`
	PurchaseCost      int64                `json:"purchase_cost,omitempty"`
	Income            int64                `json:"income,omitempty"`
	Balance           int64                `json:"balance"`
	DefinitionVersion uint64               `json:"definition_version"`
	Assets            []PropertyAssetState `json:"assets"`
	Duplicate         bool                 `json:"-"`
}

// PropertyResult is the durable result of a guild-scoped property operation.
type PropertyResult struct {
	Action            string    `json:"action"`
	GuildID           string    `json:"guild_id"`
	OwnerID           string    `json:"owner_id"`
	PurchaseCost      int64     `json:"purchase_cost,omitempty"`
	Income            int64     `json:"income,omitempty"`
	Balance           int64     `json:"balance"`
	PurchasedAt       time.Time `json:"purchased_at"`
	LastCollectedAt   time.Time `json:"last_collected_at,omitempty"`
	NextCollectionAt  time.Time `json:"next_collection_at"`
	DefinitionVersion uint64    `json:"definition_version,omitempty"`
	Duplicate         bool      `json:"-"`
}

type propertyRecord struct {
	PurchasedAt     time.Time `json:"purchased_at"`
	LastCollectedAt time.Time `json:"last_collected_at,omitempty"`
	PurchaseCost    int64     `json:"purchase_cost,omitempty"`
	DailyIncome     int64     `json:"daily_income,omitempty"`
}

type persistedProperty struct {
	Fingerprint string         `json:"fingerprint"`
	Result      PropertyResult `json:"result"`
}

// Property atomically buys one virtual property or collects its fixed daily
// income. It has no real-estate or cash value.
func (e *Engine) Property(action, guildID, ownerID, requestID string, config PropertyConfig) (PropertyResult, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(ownerID) ||
		!validPropertyConfig(config) || (action != "status" && action != "buy" && action != "collect") ||
		(action == "status" && requestID != "") || (action != "status" && !safeID.MatchString(requestID)) {
		return PropertyResult{}, ErrInvalidRequest
	}
	now := e.now().UTC().Truncate(time.Millisecond)
	if now.UnixMilli() <= 0 {
		return PropertyResult{}, ErrInvalidRequest
	}
	propertyKey := e.key("property:" + guildID + ":" + ownerID)
	accountKey := e.key("account:" + guildID + ":" + ownerID)
	if action == "status" {
		var result PropertyResult
		err := e.store.View(func(tx storage.ReadTx) error {
			record, exists, err := readProperty(tx, propertyKey)
			if err != nil {
				return err
			}
			if !exists {
				return ErrPropertyMissing
			}
			var accountRecord account
			if encoded, ok := tx.Get(accountKey); ok && json.Unmarshal(encoded, &accountRecord) != nil {
				return storage.ErrCorrupt
			}
			if invalidAccount(accountRecord) {
				return storage.ErrCorrupt
			}
			result = propertyStatus(guildID, ownerID, record, accountRecord.Balance, config)
			result.Action = action
			return nil
		})
		return result, err
	}
	txID := "property:" + hashID(e.scope+"\x00"+guildID+"\x00"+ownerID+"\x00"+requestID)
	fingerprint := requestFingerprintScoped(e.scope, guildID, ownerID, "property:v1:"+action+":"+jsonFingerprint(config))
	receiptKey, historyKey := e.key("property-receipt:"+hashID(txID)), e.key("property-history:"+hashID(txID))
	var result PropertyResult
	receipt, err := e.store.Transact(txID, fingerprint, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		record, exists, err := readProperty(tx, propertyKey)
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
		walletDelta, income := int64(0), int64(0)
		switch action {
		case "buy":
			if exists {
				return nil, ErrPropertyOwned
			}
			if current.Balance < config.PurchaseCost {
				return nil, ErrInsufficient
			}
			current.Balance -= config.PurchaseCost
			walletDelta = -config.PurchaseCost
			record = propertyRecord{PurchasedAt: now}
		case "collect":
			if !exists {
				return nil, ErrPropertyMissing
			}
			if !record.LastCollectedAt.IsZero() && now.Before(record.LastCollectedAt.Add(propertyCollectionInterval)) {
				return nil, ErrPropertyCooldown
			}
			if current.Balance > math.MaxInt64-config.DailyIncome {
				return nil, ErrOverflow
			}
			current.Balance += config.DailyIncome
			walletDelta, income = config.DailyIncome, config.DailyIncome
			record.LastCollectedAt = now
		}
		propertyBytes, err := json.Marshal(record)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		accountBytes, err := json.Marshal(current)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		result = propertyStatus(guildID, ownerID, record, current.Balance, config)
		result.Action, result.DefinitionVersion = action, config.DefinitionVersion
		if action == "buy" {
			result.PurchaseCost = config.PurchaseCost
		}
		if action == "collect" {
			result.Income = income
		}
		receiptBytes, err := json.Marshal(persistedProperty{Fingerprint: fingerprint, Result: result})
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		historyBytes, err := json.Marshal(result)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		kind := "property-purchase"
		if action == "collect" {
			kind = "property-income"
		}
		ledger, err := e.ledgerMutations(tx, LedgerEntry{ID: hashID(txID), GuildID: guildID, UserID: ownerID,
			Kind: kind, WalletDelta: walletDelta, WalletBalance: current.Balance, BankBalance: current.BankBalance,
			Reference: hashID(txID), OccurredAt: now})
		if err != nil {
			return nil, err
		}
		mutations := []storage.Mutation{{Key: propertyKey, Value: propertyBytes}, {Key: accountKey, Value: accountBytes},
			{Key: receiptKey, Value: receiptBytes}, {Key: historyKey, Value: historyBytes}}
		return append(mutations, ledger...), nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return PropertyResult{}, ErrIdempotency
	}
	if err != nil {
		return PropertyResult{}, err
	}
	if receipt.Duplicate {
		encoded, found, readErr := e.store.Get(receiptKey)
		if readErr != nil {
			return PropertyResult{}, readErr
		}
		if !found {
			return PropertyResult{}, storage.ErrCorrupt
		}
		var prior persistedProperty
		if json.Unmarshal(encoded, &prior) != nil || prior.Fingerprint != fingerprint {
			return PropertyResult{}, storage.ErrCorrupt
		}
		prior.Result.Duplicate = true
		return prior.Result, nil
	}
	return result, nil
}

func validPropertyConfig(config PropertyConfig) bool {
	return config.PurchaseCost > 0 && config.PurchaseCost <= maxPropertyAmount &&
		config.DailyIncome > 0 && config.DailyIncome <= maxPropertyAmount && config.DefinitionVersion > 0
}

func readProperty(tx storage.ReadTx, key string) (propertyRecord, bool, error) {
	encoded, found := tx.Get(key)
	if !found {
		return propertyRecord{}, false, nil
	}
	var record propertyRecord
	if json.Unmarshal(encoded, &record) != nil || record.PurchasedAt.IsZero() ||
		!record.LastCollectedAt.IsZero() && record.LastCollectedAt.Before(record.PurchasedAt) {
		return propertyRecord{}, false, storage.ErrCorrupt
	}
	return record, true, nil
}

func propertyStatus(guildID, ownerID string, record propertyRecord, balance int64, config PropertyConfig) PropertyResult {
	next := record.PurchasedAt
	if !record.LastCollectedAt.IsZero() {
		next = record.LastCollectedAt.Add(propertyCollectionInterval)
	}
	return PropertyResult{GuildID: guildID, OwnerID: ownerID, Balance: balance, PurchasedAt: record.PurchasedAt,
		LastCollectedAt: record.LastCollectedAt, NextCollectionAt: next, DefinitionVersion: config.DefinitionVersion}
}
