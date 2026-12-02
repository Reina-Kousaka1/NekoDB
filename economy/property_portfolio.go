package economy

import (
	"encoding/json"
	"errors"
	"math"
	"sort"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

const maxPropertyAssets = 16

type persistedPropertyPortfolio struct {
	Fingerprint string                  `json:"fingerprint"`
	Result      PropertyPortfolioResult `json:"result"`
}

// PropertyPortfolio reads, purchases, or collects from a configured property
// catalog. The older Property method remains available for existing v1 records.
func (e *Engine) PropertyPortfolio(action, guildID, ownerID, propertyID, requestID string, config PropertyPortfolioConfig) (PropertyPortfolioResult, error) {
	assets, err := validatePropertyPortfolioConfig(config)
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(ownerID) || err != nil ||
		(action != "status" && action != "buy" && action != "collect") ||
		(action == "status" && requestID != "") || (action != "status" && !safeID.MatchString(requestID)) ||
		(propertyID != "" && !slotSymbolID.MatchString(propertyID)) || (action != "status" && propertyID == "") {
		return PropertyPortfolioResult{}, ErrInvalidRequest
	}
	if propertyID != "" {
		if _, ok := assets[propertyID]; !ok {
			return PropertyPortfolioResult{}, ErrInvalidRequest
		}
	}
	now := e.now().UTC().Truncate(time.Millisecond)
	if now.UnixMilli() <= 0 {
		return PropertyPortfolioResult{}, ErrInvalidRequest
	}
	if action == "status" {
		result, viewErr := e.readPropertyPortfolio(action, guildID, ownerID, propertyID, config, assets)
		return result, viewErr
	}

	txID := "property-portfolio:" + hashID(e.scope+"\x00"+guildID+"\x00"+ownerID+"\x00"+requestID)
	fingerprint := requestFingerprintScoped(e.scope, guildID, ownerID,
		"property-portfolio:v1:"+action+":"+propertyID+":"+jsonFingerprint(config))
	propertyKey := e.key("property-v2:" + guildID + ":" + ownerID + ":" + propertyID)
	accountKey := e.key("account:" + guildID + ":" + ownerID)
	receiptKey := e.key("property-portfolio-receipt:" + hashID(txID))
	historyKey := e.key("property-portfolio-history:" + hashID(txID))
	var result PropertyPortfolioResult
	receipt, err := e.store.Transact(txID, fingerprint, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		definition := assets[propertyID]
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
			if current.Balance < definition.PurchaseCost {
				return nil, ErrInsufficient
			}
			current.Balance -= definition.PurchaseCost
			walletDelta = -definition.PurchaseCost
			record = propertyRecord{PurchasedAt: now, PurchaseCost: definition.PurchaseCost, DailyIncome: definition.DailyIncome}
		case "collect":
			if !exists {
				return nil, ErrPropertyMissing
			}
			if !record.LastCollectedAt.IsZero() && now.Before(record.LastCollectedAt.Add(propertyCollectionInterval)) {
				return nil, ErrPropertyCooldown
			}
			if record.DailyIncome <= 0 || record.PurchaseCost <= 0 {
				return nil, storage.ErrCorrupt
			}
			if current.Balance > math.MaxInt64-record.DailyIncome {
				return nil, ErrOverflow
			}
			current.Balance += record.DailyIncome
			walletDelta, income = record.DailyIncome, record.DailyIncome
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
		result, err = propertyPortfolioResult(tx, e.key, action, guildID, ownerID, propertyID, current.Balance, config, assets)
		if err != nil {
			return nil, err
		}
		for i := range result.Assets {
			if result.Assets[i].ID == propertyID {
				result.Assets[i].Owned = true
				result.Assets[i].PurchaseCost = record.PurchaseCost
				result.Assets[i].DailyIncome = record.DailyIncome
				result.Assets[i].PurchasedAt = record.PurchasedAt
				result.Assets[i].LastCollectedAt = record.LastCollectedAt
				result.Assets[i].NextCollectionAt = record.PurchasedAt
				if !record.LastCollectedAt.IsZero() {
					result.Assets[i].NextCollectionAt = record.LastCollectedAt.Add(propertyCollectionInterval)
				}
				break
			}
		}
		result.PurchaseCost, result.Income = 0, income
		if action == "buy" {
			result.PurchaseCost = definition.PurchaseCost
		}
		receiptBytes, err := json.Marshal(persistedPropertyPortfolio{Fingerprint: fingerprint, Result: result})
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		historyBytes, err := json.Marshal(result)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		mutations := []storage.Mutation{{Key: propertyKey, Value: propertyBytes}, {Key: accountKey, Value: accountBytes},
			{Key: receiptKey, Value: receiptBytes}, {Key: historyKey, Value: historyBytes}}
		return append(mutations, ledger...), nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return PropertyPortfolioResult{}, ErrIdempotency
	}
	if err != nil {
		return PropertyPortfolioResult{}, err
	}
	if receipt.Duplicate {
		encoded, found, readErr := e.store.Get(receiptKey)
		if readErr != nil {
			return PropertyPortfolioResult{}, readErr
		}
		if !found {
			return PropertyPortfolioResult{}, storage.ErrCorrupt
		}
		var prior persistedPropertyPortfolio
		if json.Unmarshal(encoded, &prior) != nil || prior.Fingerprint != fingerprint {
			return PropertyPortfolioResult{}, storage.ErrCorrupt
		}
		prior.Result.Duplicate = true
		return prior.Result, nil
	}
	return result, nil
}

func validatePropertyPortfolioConfig(config PropertyPortfolioConfig) (map[string]PropertyAssetDefinition, error) {
	if config.DefinitionVersion == 0 || len(config.Assets) == 0 || len(config.Assets) > maxPropertyAssets {
		return nil, ErrInvalidRequest
	}
	assets := make(map[string]PropertyAssetDefinition, len(config.Assets))
	for _, asset := range config.Assets {
		if !slotSymbolID.MatchString(asset.ID) || !validRewardOutcomeName(asset.Name) || asset.PurchaseCost < 1 ||
			asset.PurchaseCost > maxPropertyAmount || asset.DailyIncome < 1 || asset.DailyIncome > maxPropertyAmount {
			return nil, ErrInvalidRequest
		}
		if _, exists := assets[asset.ID]; exists {
			return nil, ErrInvalidRequest
		}
		assets[asset.ID] = asset
	}
	return assets, nil
}

// ValidatePropertyPortfolioConfig reports whether a bounded property catalog
// can be provisioned safely.
func ValidatePropertyPortfolioConfig(config PropertyPortfolioConfig) error {
	_, err := validatePropertyPortfolioConfig(config)
	return err
}

func (e *Engine) readPropertyPortfolio(action, guildID, ownerID, selectedID string, config PropertyPortfolioConfig,
	assets map[string]PropertyAssetDefinition) (PropertyPortfolioResult, error) {
	result := PropertyPortfolioResult{Action: action, GuildID: guildID, OwnerID: ownerID,
		DefinitionVersion: config.DefinitionVersion}
	err := e.store.View(func(tx storage.ReadTx) error {
		var current account
		if encoded, ok := tx.Get(e.key("account:" + guildID + ":" + ownerID)); ok && json.Unmarshal(encoded, &current) != nil {
			return storage.ErrCorrupt
		}
		if invalidAccount(current) {
			return storage.ErrCorrupt
		}
		var err error
		result, err = propertyPortfolioResult(tx, e.key, action, guildID, ownerID, selectedID, current.Balance, config, assets)
		return err
	})
	return result, err
}

func propertyPortfolioResult(tx storage.ReadTx, key func(string) string, action, guildID, ownerID, selectedID string, balance int64,
	config PropertyPortfolioConfig, assets map[string]PropertyAssetDefinition) (PropertyPortfolioResult, error) {
	ids := make([]string, 0, len(assets))
	for id := range assets {
		if selectedID == "" || selectedID == id {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	result := PropertyPortfolioResult{Action: action, GuildID: guildID, OwnerID: ownerID, Balance: balance,
		DefinitionVersion: config.DefinitionVersion, Assets: make([]PropertyAssetState, 0, len(ids))}
	for _, id := range ids {
		definition := assets[id]
		state := PropertyAssetState{ID: id, Name: definition.Name, PurchaseCost: definition.PurchaseCost,
			DailyIncome: definition.DailyIncome}
		encoded, found := tx.Get(key("property-v2:" + guildID + ":" + ownerID + ":" + id))
		if !found {
			result.Assets = append(result.Assets, state)
			continue
		}
		var record propertyRecord
		if json.Unmarshal(encoded, &record) != nil || record.PurchasedAt.IsZero() || record.PurchaseCost <= 0 || record.PurchaseCost > maxPropertyAmount ||
			record.DailyIncome <= 0 || record.DailyIncome > maxPropertyAmount ||
			!record.LastCollectedAt.IsZero() && record.LastCollectedAt.Before(record.PurchasedAt) {
			return PropertyPortfolioResult{}, storage.ErrCorrupt
		}
		state.Owned, state.PurchasedAt, state.LastCollectedAt = true, record.PurchasedAt, record.LastCollectedAt
		state.PurchaseCost, state.DailyIncome = record.PurchaseCost, record.DailyIncome
		state.NextCollectionAt = record.PurchasedAt
		if !record.LastCollectedAt.IsZero() {
			state.NextCollectionAt = record.LastCollectedAt.Add(propertyCollectionInterval)
		}
		result.Assets = append(result.Assets, state)
	}
	if selectedID != "" {
		result.PropertyID = selectedID
	}
	return result, nil
}
