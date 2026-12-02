package economy

import (
	"encoding/json"
	"errors"
	"math"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

const (
	companyCollectionInterval = 24 * time.Hour
	maxCompanyAmount          = int64(1_000_000_000)
	maxCompanyNameRunes       = 48
)

var (
	ErrCompanyExists         = errors.New("guild member already owns a company")
	ErrCompanyNotFound       = errors.New("guild member has no company")
	ErrCompanyName           = errors.New("company name is unchanged")
	ErrCompanyCooldown       = errors.New("company revenue is not ready to collect")
	ErrCompanyMaxLevel       = errors.New("company is already at its maximum level")
	ErrCompanyLegacyConflict = errors.New("legacy company record requires an explicit migration before portfolio access")
)

// CompanyConfig is provisioned per command definition. DailyRevenue is a
// fixed virtual NekoCoin payout, not a claim about a real business.
type CompanyConfig struct {
	FoundingCost      int64
	DailyRevenue      int64
	UpgradeBaseCost   int64
	UpgradeCostStep   int64
	RevenuePerLevel   int64
	MaxLevel          uint16
	DefinitionVersion uint64
}

// CompanyResult reports one guild-scoped company action.
type CompanyResult struct {
	Action            string    `json:"action"`
	GuildID           string    `json:"guild_id"`
	OwnerID           string    `json:"owner_id"`
	Name              string    `json:"name"`
	FoundingCost      int64     `json:"founding_cost,omitempty"`
	Revenue           int64     `json:"revenue,omitempty"`
	DailyRevenue      int64     `json:"daily_revenue,omitempty"`
	Level             uint16    `json:"level"`
	UpgradeCost       int64     `json:"upgrade_cost,omitempty"`
	NextUpgradeCost   int64     `json:"next_upgrade_cost,omitempty"`
	Balance           int64     `json:"balance"`
	FoundedAt         time.Time `json:"founded_at"`
	LastCollectedAt   time.Time `json:"last_collected_at,omitempty"`
	NextCollectionAt  time.Time `json:"next_collection_at,omitempty"`
	DefinitionVersion uint64    `json:"definition_version,omitempty"`
	Duplicate         bool      `json:"-"`
}

type companyRecord struct {
	Name            string    `json:"name"`
	FoundedAt       time.Time `json:"founded_at"`
	LastCollectedAt time.Time `json:"last_collected_at,omitempty"`
	Level           uint16    `json:"level,omitempty"`
	DailyRevenue    int64     `json:"daily_revenue,omitempty"`
	FoundingCost    int64     `json:"founding_cost,omitempty"`
	UpgradeBaseCost int64     `json:"upgrade_base_cost,omitempty"`
	UpgradeCostStep int64     `json:"upgrade_cost_step,omitempty"`
	RevenuePerLevel int64     `json:"revenue_per_level,omitempty"`
	MaxLevel        uint16    `json:"max_level,omitempty"`
}

type persistedCompany struct {
	Fingerprint string        `json:"fingerprint"`
	Result      CompanyResult `json:"result"`
}

// Company executes a guild-scoped status, founding, rename, revenue collection,
// or fixed-rate company upgrade. Payments, wallet changes, history and
// idempotency are atomic.
func (e *Engine) Company(action, guildID, ownerID, name, requestID string, config CompanyConfig) (CompanyResult, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(ownerID) ||
		!validCompanyConfig(config) || (action != "status" && action != "found" && action != "rename" && action != "collect" && action != "upgrade") ||
		(action == "status" && (requestID != "" || name != "")) ||
		((action == "found" || action == "rename") && (!safeID.MatchString(requestID) || !validCompanyName(name))) ||
		((action == "collect" || action == "upgrade") && (!safeID.MatchString(requestID) || name != "")) {
		return CompanyResult{}, ErrInvalidRequest
	}
	now := e.now().UTC().Truncate(time.Millisecond)
	if now.UnixMilli() <= 0 {
		return CompanyResult{}, ErrInvalidRequest
	}
	companyKey := e.key("company:" + guildID + ":" + ownerID)
	accountKey := e.key("account:" + guildID + ":" + ownerID)
	if action == "status" {
		var result CompanyResult
		err := e.store.View(func(tx storage.ReadTx) error {
			record, exists, err := readCompany(tx, companyKey)
			if err != nil {
				return err
			}
			var accountRecord account
			if encoded, ok := tx.Get(accountKey); ok && json.Unmarshal(encoded, &accountRecord) != nil {
				return storage.ErrCorrupt
			}
			if invalidAccount(accountRecord) {
				return storage.ErrCorrupt
			}
			if !exists {
				return ErrCompanyNotFound
			}
			result = companyStatus(guildID, ownerID, record, accountRecord.Balance, config)
			result.Action = action
			return nil
		})
		return result, err
	}
	txID := "company:" + hashID(e.scope+"\x00"+guildID+"\x00"+ownerID+"\x00"+requestID)
	fingerprint := requestFingerprintScoped(e.scope, guildID, ownerID,
		"company:v1:"+action+":"+strings.TrimSpace(name)+":"+jsonFingerprint(config))
	receiptKey := e.key("company-receipt:" + hashID(txID))
	historyKey := e.key("company-history:" + hashID(txID))
	var result CompanyResult
	receipt, err := e.store.Transact(txID, fingerprint, func(tx storage.ReadTx) ([]storage.Mutation, error) {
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
		walletDelta, revenue := int64(0), int64(0)
		kind := ""
		switch action {
		case "found":
			kind = "company-found"
			if exists {
				return nil, ErrCompanyExists
			}
			if current.Balance < config.FoundingCost {
				return nil, ErrInsufficient
			}
			current.Balance -= config.FoundingCost
			walletDelta = -config.FoundingCost
			record = companyRecord{Name: strings.TrimSpace(name), FoundedAt: now, DailyRevenue: config.DailyRevenue,
				FoundingCost: config.FoundingCost, UpgradeBaseCost: config.UpgradeBaseCost,
				UpgradeCostStep: config.UpgradeCostStep, RevenuePerLevel: config.RevenuePerLevel, MaxLevel: config.MaxLevel}
		case "rename":
			if !exists {
				return nil, ErrCompanyNotFound
			}
			newName := strings.TrimSpace(name)
			if record.Name == newName {
				return nil, ErrCompanyName
			}
			record.Name = newName
		case "collect":
			kind = "company-revenue"
			if !exists {
				return nil, ErrCompanyNotFound
			}
			dailyRevenue := companyDailyRevenue(record, config)
			if !record.LastCollectedAt.IsZero() && now.Before(record.LastCollectedAt.Add(companyCollectionInterval)) {
				return nil, ErrCompanyCooldown
			}
			if current.Balance > math.MaxInt64-dailyRevenue {
				return nil, ErrOverflow
			}
			current.Balance += dailyRevenue
			walletDelta, revenue = dailyRevenue, dailyRevenue
			record.LastCollectedAt = now
		case "upgrade":
			kind = "company-upgrade"
			if !exists {
				return nil, ErrCompanyNotFound
			}
			config = companyConfigForRecord(record, config)
			if record.Level >= config.MaxLevel {
				return nil, ErrCompanyMaxLevel
			}
			cost, costErr := companyUpgradeCost(record.Level, config)
			if costErr != nil {
				return nil, costErr
			}
			if current.Balance < cost {
				return nil, ErrInsufficient
			}
			dailyRevenue := companyDailyRevenue(record, config)
			if dailyRevenue > maxCompanyAmount-config.RevenuePerLevel {
				return nil, ErrOverflow
			}
			current.Balance -= cost
			walletDelta = -cost
			record.DailyRevenue = dailyRevenue + config.RevenuePerLevel
			record.Level++
			revenue = cost
		}
		companyBytes, marshalErr := json.Marshal(record)
		if marshalErr != nil {
			return nil, storage.ErrCorrupt
		}
		accountBytes, marshalErr := json.Marshal(current)
		if marshalErr != nil {
			return nil, storage.ErrCorrupt
		}
		result = companyStatus(guildID, ownerID, record, current.Balance, config)
		result.Action, result.DefinitionVersion = action, config.DefinitionVersion
		if action == "found" {
			result.FoundingCost = config.FoundingCost
		}
		if action == "collect" {
			result.Revenue = revenue
		}
		if action == "upgrade" {
			result.UpgradeCost = revenue
		}
		receiptBytes, marshalErr := json.Marshal(persistedCompany{Fingerprint: fingerprint, Result: result})
		if marshalErr != nil {
			return nil, storage.ErrCorrupt
		}
		historyBytes, marshalErr := json.Marshal(result)
		if marshalErr != nil {
			return nil, storage.ErrCorrupt
		}
		mutations := []storage.Mutation{{Key: companyKey, Value: companyBytes}, {Key: accountKey, Value: accountBytes},
			{Key: receiptKey, Value: receiptBytes}, {Key: historyKey, Value: historyBytes}}
		if kind != "" {
			ledger, ledgerErr := e.ledgerMutations(tx, LedgerEntry{ID: hashID(txID), GuildID: guildID, UserID: ownerID,
				Kind: kind, WalletDelta: walletDelta, WalletBalance: current.Balance, BankBalance: current.BankBalance,
				Reference: hashID(txID), OccurredAt: now})
			if ledgerErr != nil {
				return nil, ledgerErr
			}
			mutations = append(mutations, ledger...)
		}
		return mutations, nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return CompanyResult{}, ErrIdempotency
	}
	if err != nil {
		return CompanyResult{}, err
	}
	if receipt.Duplicate {
		encoded, found, readErr := e.store.Get(receiptKey)
		if readErr != nil {
			return CompanyResult{}, readErr
		}
		if !found {
			return CompanyResult{}, storage.ErrCorrupt
		}
		var prior persistedCompany
		if json.Unmarshal(encoded, &prior) != nil || prior.Fingerprint != fingerprint {
			return CompanyResult{}, storage.ErrCorrupt
		}
		prior.Result.Duplicate = true
		return prior.Result, nil
	}
	return result, nil
}

func validCompanyConfig(config CompanyConfig) bool {
	validUpgrade := config.UpgradeBaseCost == 0 && config.UpgradeCostStep == 0 && config.RevenuePerLevel == 0 && config.MaxLevel == 0 ||
		config.UpgradeBaseCost > 0 && config.UpgradeBaseCost <= maxCompanyAmount && config.UpgradeCostStep >= 0 &&
			config.UpgradeCostStep <= maxCompanyAmount && config.RevenuePerLevel > 0 && config.RevenuePerLevel <= maxCompanyAmount &&
			config.MaxLevel > 0 && config.MaxLevel <= 50 &&
			(config.UpgradeCostStep == 0 || int64(config.MaxLevel-1) <=
				(maxCompanyAmount-config.UpgradeBaseCost)/config.UpgradeCostStep)
	return config.FoundingCost > 0 && config.FoundingCost <= maxCompanyAmount &&
		config.DailyRevenue > 0 && config.DailyRevenue <= maxCompanyAmount && config.DefinitionVersion > 0 &&
		validUpgrade
}

func companyUpgradeCost(level uint16, config CompanyConfig) (int64, error) {
	if config.UpgradeBaseCost <= 0 || config.UpgradeCostStep > 0 &&
		int64(level) > (math.MaxInt64-config.UpgradeBaseCost)/config.UpgradeCostStep {
		return 0, ErrOverflow
	}
	cost := config.UpgradeBaseCost + int64(level)*config.UpgradeCostStep
	if cost <= 0 || cost > maxCompanyAmount {
		return 0, ErrOverflow
	}
	return cost, nil
}

func companyDailyRevenue(record companyRecord, config CompanyConfig) int64 {
	if record.DailyRevenue > 0 {
		return record.DailyRevenue
	}
	// Older company records predate persisted revenue. Preserve their original
	// configured rate until the first upgrade writes the new field.
	return config.DailyRevenue
}

func companyConfigForRecord(record companyRecord, fallback CompanyConfig) CompanyConfig {
	if record.FoundingCost > 0 {
		fallback.FoundingCost = record.FoundingCost
	}
	if record.DailyRevenue > 0 {
		fallback.DailyRevenue = record.DailyRevenue
	}
	if record.UpgradeBaseCost > 0 {
		fallback.UpgradeBaseCost = record.UpgradeBaseCost
		fallback.UpgradeCostStep = record.UpgradeCostStep
		fallback.RevenuePerLevel = record.RevenuePerLevel
		fallback.MaxLevel = record.MaxLevel
	}
	return fallback
}

func validCompanyName(name string) bool {
	name = strings.TrimSpace(name)
	return name != "" && utf8.ValidString(name) && utf8.RuneCountInString(name) <= maxCompanyNameRunes &&
		!strings.ContainsAny(name, "\r\n\x00")
}

func readCompany(tx storage.ReadTx, key string) (companyRecord, bool, error) {
	encoded, found := tx.Get(key)
	if !found {
		return companyRecord{}, false, nil
	}
	var record companyRecord
	if json.Unmarshal(encoded, &record) != nil || !validCompanyName(record.Name) || record.FoundedAt.IsZero() ||
		record.Level > 50 || record.DailyRevenue < 0 || record.DailyRevenue > maxCompanyAmount ||
		!record.LastCollectedAt.IsZero() && record.LastCollectedAt.Before(record.FoundedAt) {
		return companyRecord{}, false, storage.ErrCorrupt
	}
	if record.FoundingCost < 0 || record.FoundingCost > maxCompanyAmount || record.UpgradeBaseCost < 0 ||
		record.UpgradeBaseCost > maxCompanyAmount || record.UpgradeCostStep < 0 || record.UpgradeCostStep > maxCompanyAmount ||
		record.RevenuePerLevel < 0 || record.RevenuePerLevel > maxCompanyAmount || record.MaxLevel > 50 ||
		(record.UpgradeBaseCost == 0) != (record.MaxLevel == 0) ||
		(record.UpgradeBaseCost == 0 && (record.UpgradeCostStep != 0 || record.RevenuePerLevel != 0)) {
		return companyRecord{}, false, storage.ErrCorrupt
	}
	return record, true, nil
}

func companyStatus(guildID, ownerID string, record companyRecord, balance int64, config CompanyConfig) CompanyResult {
	config = companyConfigForRecord(record, config)
	result := CompanyResult{GuildID: guildID, OwnerID: ownerID, Name: record.Name, Balance: balance,
		FoundedAt: record.FoundedAt, LastCollectedAt: record.LastCollectedAt, DefinitionVersion: config.DefinitionVersion,
		DailyRevenue: companyDailyRevenue(record, config), Level: record.Level}
	if record.Level < config.MaxLevel && config.UpgradeBaseCost > 0 {
		result.NextUpgradeCost, _ = companyUpgradeCost(record.Level, config)
	}
	if record.LastCollectedAt.IsZero() {
		result.NextCollectionAt = record.FoundedAt.Add(companyCollectionInterval)
	} else {
		result.NextCollectionAt = record.LastCollectedAt.Add(companyCollectionInterval)
	}
	if record.LastCollectedAt.IsZero() {
		result.NextCollectionAt = record.FoundedAt
	}
	return result
}
