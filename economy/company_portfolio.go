package economy

import (
	"encoding/json"
	"errors"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

const maxCompanyAssets = 16
const companyPortfolioIndexVersion = 1

// CompanyAssetDefinition configures one virtual company type in a guild's
// bounded company catalog.
type CompanyAssetDefinition struct {
	ID              string `json:"id"`
	Name            string `json:"name"`
	FoundingCost    int64  `json:"founding_cost"`
	DailyRevenue    int64  `json:"daily_revenue"`
	UpgradeBaseCost int64  `json:"upgrade_base_cost,omitempty"`
	UpgradeCostStep int64  `json:"upgrade_cost_step,omitempty"`
	RevenuePerLevel int64  `json:"revenue_per_level,omitempty"`
	MaxLevel        uint16 `json:"max_level,omitempty"`
}

// CompanyPortfolioConfig is provisioned by a versioned, disabled-by-default
// command definition. Existing single-company records use a separate keyspace.
type CompanyPortfolioConfig struct {
	DefinitionVersion uint64                   `json:"definition_version"`
	Assets            []CompanyAssetDefinition `json:"assets"`
}

// CompanyAssetState reports ownership and the stored terms of one company.
type CompanyAssetState struct {
	ID               string    `json:"id"`
	Name             string    `json:"name"`
	CompanyName      string    `json:"company_name,omitempty"`
	FoundingCost     int64     `json:"founding_cost"`
	DailyRevenue     int64     `json:"daily_revenue"`
	Level            uint16    `json:"level"`
	NextUpgradeCost  int64     `json:"next_upgrade_cost,omitempty"`
	Owned            bool      `json:"owned"`
	FoundedAt        time.Time `json:"founded_at,omitempty"`
	LastCollectedAt  time.Time `json:"last_collected_at,omitempty"`
	NextCollectionAt time.Time `json:"next_collection_at,omitempty"`
}

// CompanyPortfolioResult is a bounded response for a catalog or one company
// mutation. Wallet and company changes are committed atomically.
type CompanyPortfolioResult struct {
	Action            string              `json:"action"`
	GuildID           string              `json:"guild_id"`
	OwnerID           string              `json:"owner_id"`
	CompanyID         string              `json:"company_id,omitempty"`
	CompanyName       string              `json:"company_name,omitempty"`
	FoundingCost      int64               `json:"founding_cost,omitempty"`
	Revenue           int64               `json:"revenue,omitempty"`
	UpgradeCost       int64               `json:"upgrade_cost,omitempty"`
	Balance           int64               `json:"balance"`
	DefinitionVersion uint64              `json:"definition_version"`
	Assets            []CompanyAssetState `json:"assets"`
	Duplicate         bool                `json:"-"`
}

type persistedCompanyPortfolio struct {
	Fingerprint string                 `json:"fingerprint"`
	Result      CompanyPortfolioResult `json:"result"`
}

type companyPortfolioIndex struct {
	Version uint8    `json:"version"`
	IDs     []string `json:"company_ids"`
}

// CompanyPortfolio reads or mutates a guild-scoped bounded company catalog.
// The action set is catalog/status/found/rename/collect/upgrade. Existing
// Company calls remain available and their stored records are not migrated.
func (e *Engine) CompanyPortfolio(action, guildID, ownerID, companyID, name, requestID string,
	config CompanyPortfolioConfig) (CompanyPortfolioResult, error) {
	assets, err := validateCompanyPortfolioConfig(config)
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(ownerID) || err != nil ||
		(action != "catalog" && action != "status" && action != "found" && action != "rename" && action != "collect" && action != "upgrade") ||
		((action == "catalog" || action == "status") && (requestID != "" || name != "")) ||
		((action == "found" || action == "rename") && (!safeID.MatchString(requestID) || !validCompanyName(name))) ||
		((action == "collect" || action == "upgrade") && (!safeID.MatchString(requestID) || name != "")) ||
		(action != "catalog" && action != "status" && companyID == "") ||
		(action == "catalog" && companyID != "") || (companyID != "" && !stockAssetID.MatchString(companyID)) {
		return CompanyPortfolioResult{}, ErrInvalidRequest
	}
	if companyID != "" {
		if _, ok := assets[companyID]; !ok {
			return CompanyPortfolioResult{}, ErrInvalidRequest
		}
	}
	now := e.now().UTC().Truncate(time.Millisecond)
	if now.UnixMilli() <= 0 {
		return CompanyPortfolioResult{}, ErrInvalidRequest
	}
	if action == "catalog" || action == "status" {
		return e.readCompanyPortfolio(action, guildID, ownerID, companyID, config, assets)
	}

	txID := "company-portfolio:" + hashID(e.scope+"\x00"+guildID+"\x00"+ownerID+"\x00"+requestID)
	fingerprint := requestFingerprintScoped(e.scope, guildID, ownerID,
		"company-portfolio:v1:"+action+":"+companyID+":"+strings.TrimSpace(name)+":"+jsonFingerprint(config))
	companyKey := e.key("company-v2:" + guildID + ":" + ownerID + ":" + companyID)
	accountKey := e.key("account:" + guildID + ":" + ownerID)
	receiptKey := e.key("company-portfolio-receipt:" + hashID(txID))
	historyKey := e.key("company-portfolio-history:" + hashID(txID))
	var result CompanyPortfolioResult
	receipt, err := e.store.Transact(txID, fingerprint, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		if _, legacyExists := tx.Get(e.key("company:" + guildID + ":" + ownerID)); legacyExists {
			return nil, ErrCompanyLegacyConflict
		}
		ownedIDs, err := companyPortfolioOwnedIDs(tx, e.key, guildID, ownerID, assets)
		if err != nil {
			return nil, err
		}
		definition := assets[companyID]
		record, exists, err := readCompany(tx, companyKey)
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
		fallback := companyAssetConfig(definition, config.DefinitionVersion)
		stored := companyConfigForRecord(record, fallback)
		walletDelta, revenue := int64(0), int64(0)
		kind := ""
		switch action {
		case "found":
			kind = "company-found"
			if exists {
				return nil, ErrCompanyExists
			}
			if current.Balance < fallback.FoundingCost {
				return nil, ErrInsufficient
			}
			current.Balance -= fallback.FoundingCost
			walletDelta = -fallback.FoundingCost
			record = companyRecord{Name: strings.TrimSpace(name), FoundedAt: now, DailyRevenue: fallback.DailyRevenue,
				FoundingCost: fallback.FoundingCost, UpgradeBaseCost: fallback.UpgradeBaseCost,
				UpgradeCostStep: fallback.UpgradeCostStep, RevenuePerLevel: fallback.RevenuePerLevel, MaxLevel: fallback.MaxLevel}
		case "rename":
			if !exists {
				return nil, ErrCompanyNotFound
			}
			if record.Name == strings.TrimSpace(name) {
				return nil, ErrCompanyName
			}
			record.Name = strings.TrimSpace(name)
		case "collect":
			kind = "company-revenue"
			if !exists {
				return nil, ErrCompanyNotFound
			}
			if !record.LastCollectedAt.IsZero() && now.Before(record.LastCollectedAt.Add(companyCollectionInterval)) {
				return nil, ErrCompanyCooldown
			}
			revenue = companyDailyRevenue(record, stored)
			if revenue <= 0 || current.Balance > math.MaxInt64-revenue {
				return nil, ErrOverflow
			}
			current.Balance += revenue
			walletDelta = revenue
			record.LastCollectedAt = now
		case "upgrade":
			kind = "company-upgrade"
			if !exists {
				return nil, ErrCompanyNotFound
			}
			if record.Level >= stored.MaxLevel {
				return nil, ErrCompanyMaxLevel
			}
			cost, costErr := companyUpgradeCost(record.Level, stored)
			if costErr != nil {
				return nil, costErr
			}
			if current.Balance < cost {
				return nil, ErrInsufficient
			}
			dailyRevenue := companyDailyRevenue(record, stored)
			if dailyRevenue > maxCompanyAmount-stored.RevenuePerLevel {
				return nil, ErrOverflow
			}
			current.Balance -= cost
			walletDelta, revenue = -cost, cost
			record.DailyRevenue = dailyRevenue + stored.RevenuePerLevel
			record.Level++
		}
		companyBytes, marshalErr := json.Marshal(record)
		if marshalErr != nil {
			return nil, storage.ErrCorrupt
		}
		accountBytes, marshalErr := json.Marshal(current)
		if marshalErr != nil {
			return nil, storage.ErrCorrupt
		}
		result, err = companyPortfolioResult(tx, e.key, action, guildID, ownerID, companyID, current.Balance, config, assets, ownedIDs)
		if err != nil {
			return nil, err
		}
		result.CompanyName = record.Name
		for i := range result.Assets {
			if result.Assets[i].ID != companyID {
				continue
			}
			state := &result.Assets[i]
			state.Owned, state.CompanyName, state.FoundedAt = true, record.Name, record.FoundedAt
			state.FoundingCost, state.DailyRevenue, state.Level = stored.FoundingCost, companyDailyRevenue(record, stored), record.Level
			state.LastCollectedAt, state.NextCollectionAt = record.LastCollectedAt, record.FoundedAt
			if !record.LastCollectedAt.IsZero() {
				state.NextCollectionAt = record.LastCollectedAt.Add(companyCollectionInterval)
			}
			state.NextUpgradeCost = 0
			if record.Level < stored.MaxLevel && stored.UpgradeBaseCost > 0 {
				state.NextUpgradeCost, _ = companyUpgradeCost(record.Level, stored)
			}
			break
		}
		if action == "found" {
			result.FoundingCost = fallback.FoundingCost
		}
		if action == "collect" {
			result.Revenue = revenue
		}
		if action == "upgrade" {
			result.UpgradeCost = revenue
		}
		if action == "found" {
			ownedIDs = append(ownedIDs, companyID)
			sort.Strings(ownedIDs)
		}
		indexBytes, marshalErr := json.Marshal(companyPortfolioIndex{Version: companyPortfolioIndexVersion, IDs: ownedIDs})
		if marshalErr != nil {
			return nil, storage.ErrCorrupt
		}
		receiptBytes, marshalErr := json.Marshal(persistedCompanyPortfolio{Fingerprint: fingerprint, Result: result})
		if marshalErr != nil {
			return nil, storage.ErrCorrupt
		}
		historyBytes, marshalErr := json.Marshal(result)
		if marshalErr != nil {
			return nil, storage.ErrCorrupt
		}
		mutations := []storage.Mutation{{Key: companyKey, Value: companyBytes},
			{Key: e.key("company-v2-index:" + guildID + ":" + ownerID), Value: indexBytes}, {Key: accountKey, Value: accountBytes},
			{Key: receiptKey, Value: receiptBytes}, {Key: historyKey, Value: historyBytes}}
		if kind != "" {
			ledger, ledgerErr := e.ledgerMutations(tx, LedgerEntry{ID: hashID(txID), GuildID: guildID, UserID: ownerID,
				Kind: kind, WalletDelta: walletDelta, WalletBalance: current.Balance, BankBalance: current.BankBalance,
				Reference: companyID, OccurredAt: now})
			if ledgerErr != nil {
				return nil, ledgerErr
			}
			mutations = append(mutations, ledger...)
		}
		return mutations, nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return CompanyPortfolioResult{}, ErrIdempotency
	}
	if err != nil {
		return CompanyPortfolioResult{}, err
	}
	if receipt.Duplicate {
		encoded, found, readErr := e.store.Get(receiptKey)
		if readErr != nil {
			return CompanyPortfolioResult{}, readErr
		}
		var saved persistedCompanyPortfolio
		if !found || json.Unmarshal(encoded, &saved) != nil || saved.Fingerprint != fingerprint {
			return CompanyPortfolioResult{}, storage.ErrCorrupt
		}
		saved.Result.Duplicate = true
		return saved.Result, nil
	}
	return result, nil
}

func validateCompanyPortfolioConfig(config CompanyPortfolioConfig) (map[string]CompanyAssetDefinition, error) {
	if config.DefinitionVersion == 0 || len(config.Assets) == 0 || len(config.Assets) > maxCompanyAssets {
		return nil, ErrInvalidRequest
	}
	assets := make(map[string]CompanyAssetDefinition, len(config.Assets))
	for _, asset := range config.Assets {
		if !stockAssetID.MatchString(asset.ID) || !validCompanyName(asset.Name) || strings.TrimSpace(asset.Name) != asset.Name {
			return nil, ErrInvalidRequest
		}
		if _, exists := assets[asset.ID]; exists {
			return nil, ErrInvalidRequest
		}
		companyConfig := companyAssetConfig(asset, config.DefinitionVersion)
		if !validCompanyConfig(companyConfig) {
			return nil, ErrInvalidRequest
		}
		assets[asset.ID] = asset
	}
	return assets, nil
}

// ValidateCompanyPortfolioConfig validates a bounded company catalog.
func ValidateCompanyPortfolioConfig(config CompanyPortfolioConfig) error {
	_, err := validateCompanyPortfolioConfig(config)
	return err
}

func companyAssetConfig(asset CompanyAssetDefinition, version uint64) CompanyConfig {
	return CompanyConfig{FoundingCost: asset.FoundingCost, DailyRevenue: asset.DailyRevenue,
		UpgradeBaseCost: asset.UpgradeBaseCost, UpgradeCostStep: asset.UpgradeCostStep,
		RevenuePerLevel: asset.RevenuePerLevel, MaxLevel: asset.MaxLevel, DefinitionVersion: version}
}

func (e *Engine) readCompanyPortfolio(action, guildID, ownerID, selectedID string, config CompanyPortfolioConfig,
	assets map[string]CompanyAssetDefinition) (CompanyPortfolioResult, error) {
	var result CompanyPortfolioResult
	err := e.store.View(func(tx storage.ReadTx) error {
		if _, legacyExists := tx.Get(e.key("company:" + guildID + ":" + ownerID)); legacyExists {
			return ErrCompanyLegacyConflict
		}
		var current account
		if encoded, ok := tx.Get(e.key("account:" + guildID + ":" + ownerID)); ok && json.Unmarshal(encoded, &current) != nil {
			return storage.ErrCorrupt
		}
		if invalidAccount(current) {
			return storage.ErrCorrupt
		}
		ownedIDs, err := companyPortfolioOwnedIDs(tx, e.key, guildID, ownerID, assets)
		if err != nil {
			return err
		}
		result, err = companyPortfolioResult(tx, e.key, action, guildID, ownerID, selectedID, current.Balance, config, assets, ownedIDs)
		return err
	})
	return result, err
}

func companyPortfolioResult(tx storage.ReadTx, key func(string) string, action, guildID, ownerID, selectedID string,
	balance int64, config CompanyPortfolioConfig, assets map[string]CompanyAssetDefinition, ownedIDs []string) (CompanyPortfolioResult, error) {
	for _, assetID := range ownedIDs {
		if _, configured := assets[assetID]; !configured {
			return CompanyPortfolioResult{}, storage.ErrCorrupt
		}
		record, exists, readErr := readCompany(tx, key("company-v2:"+guildID+":"+ownerID+":"+assetID))
		if readErr != nil || !exists || record.FoundingCost <= 0 || record.DailyRevenue <= 0 ||
			!validCompanyConfig(companyConfigForRecord(record, companyAssetConfig(assets[assetID], config.DefinitionVersion))) {
			return CompanyPortfolioResult{}, storage.ErrCorrupt
		}
	}
	ids := make([]string, 0, len(assets))
	for id := range assets {
		if selectedID == "" || selectedID == id {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	result := CompanyPortfolioResult{Action: action, GuildID: guildID, OwnerID: ownerID, Balance: balance,
		DefinitionVersion: config.DefinitionVersion, Assets: make([]CompanyAssetState, 0, len(ids))}
	for _, id := range ids {
		definition := assets[id]
		state := CompanyAssetState{ID: id, Name: definition.Name, FoundingCost: definition.FoundingCost, DailyRevenue: definition.DailyRevenue}
		_, found := tx.Get(key("company-v2:" + guildID + ":" + ownerID + ":" + id))
		if !found {
			result.Assets = append(result.Assets, state)
			continue
		}
		record, exists, err := readCompany(tx, key("company-v2:"+guildID+":"+ownerID+":"+id))
		if err != nil || !exists {
			return CompanyPortfolioResult{}, storage.ErrCorrupt
		}
		stored := companyConfigForRecord(record, companyAssetConfig(definition, config.DefinitionVersion))
		state.CompanyName, state.FoundingCost, state.DailyRevenue = record.Name, stored.FoundingCost, companyDailyRevenue(record, stored)
		state.Owned, state.FoundedAt, state.LastCollectedAt, state.Level = true, record.FoundedAt, record.LastCollectedAt, record.Level
		state.NextCollectionAt = record.FoundedAt
		if !record.LastCollectedAt.IsZero() {
			state.NextCollectionAt = record.LastCollectedAt.Add(companyCollectionInterval)
		}
		if record.Level < stored.MaxLevel && stored.UpgradeBaseCost > 0 {
			state.NextUpgradeCost, _ = companyUpgradeCost(record.Level, stored)
		}
		result.Assets = append(result.Assets, state)
	}
	if selectedID != "" {
		result.CompanyID = selectedID
	}
	return result, nil
}

func companyPortfolioOwnedIDs(tx storage.ReadTx, key func(string) string, guildID, ownerID string,
	assets map[string]CompanyAssetDefinition) ([]string, error) {
	indexKey := key("company-v2-index:" + guildID + ":" + ownerID)
	if encoded, exists := tx.Get(indexKey); exists {
		var index companyPortfolioIndex
		if json.Unmarshal(encoded, &index) != nil || index.Version != companyPortfolioIndexVersion ||
			index.IDs == nil || len(index.IDs) > maxCompanyAssets {
			return nil, storage.ErrCorrupt
		}
		for i, id := range index.IDs {
			if !stockAssetID.MatchString(id) || (i > 0 && index.IDs[i-1] >= id) {
				return nil, storage.ErrCorrupt
			}
		}
		return append([]string(nil), index.IDs...), nil
	}
	ownedPrefix := key("company-v2:" + guildID + ":" + ownerID + ":")
	owned, _, more, err := tx.Scan(ownedPrefix, "", maxCompanyAssets+1)
	if err != nil {
		return nil, err
	}
	if more || len(owned) > maxCompanyAssets {
		return nil, storage.ErrCorrupt
	}
	ids := make([]string, 0, len(owned))
	for _, row := range owned {
		assetID := strings.TrimPrefix(row.Key, ownedPrefix)
		if !stockAssetID.MatchString(assetID) || row.Key != ownedPrefix+assetID {
			return nil, storage.ErrCorrupt
		}
		ids = append(ids, assetID)
	}
	sort.Strings(ids)
	return ids, nil
}
