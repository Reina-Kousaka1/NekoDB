// Package economy implements deterministic, persistent virtual-economy rules.
package economy

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"sort"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

var (
	ErrInvalidRequest   = errors.New("invalid economy request")
	ErrCooldown         = errors.New("economy reward is on cooldown")
	ErrIdempotency      = errors.New("idempotency key was reused for another request")
	ErrOverflow         = errors.New("economy balance limit exceeded")
	ErrInsufficient     = errors.New("economy balance is insufficient")
	ErrInventoryFull    = errors.New("economy inventory entry limit reached")
	ErrItemNotFound     = errors.New("economy catalog item is unavailable")
	ErrPurchaseNotFound = errors.New("economy purchase was not found")
	ErrAlreadyRefunded  = errors.New("economy purchase was already refunded")
	ErrSoldOut          = errors.New("economy catalog item is sold out")
	ErrItemNotOwned     = errors.New("economy item is not owned")
	ErrItemEquipped     = errors.New("economy item is equipped")
	ErrLoanOutstanding  = errors.New("economy loan already outstanding")
	ErrLoanNoDebt       = errors.New("economy loan debt is unavailable")
	ErrPrestigeLevel    = errors.New("economy prestige level requirement is not met")
)

const maxCooldown = 365 * 24 * time.Hour
const maxInventoryItems = 64

// MaxCatalogStockLimit bounds operator-defined per-guild item stock.
const MaxCatalogStockLimit int64 = 1_000_000_000

var safeID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}$`)
var safeWardrobeSlot = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,15}$`)
var rewardKindPattern = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,31}$`)

// ValidWardrobeSlot reports whether a slot name is safe for persistent keys.
func ValidWardrobeSlot(slot string) bool { return safeWardrobeSlot.MatchString(slot) }

type DailyConfig struct {
	Reward            int64
	Cooldown          time.Duration
	DefinitionVersion uint64
}

type DailyResult struct {
	GuildID           string    `json:"guild_id"`
	UserID            string    `json:"user_id"`
	Reward            int64     `json:"reward"`
	Balance           int64     `json:"balance"`
	Streak            uint64    `json:"streak"`
	ClaimedAt         time.Time `json:"claimed_at"`
	DefinitionVersion uint64    `json:"definition_version,omitempty"`
	Duplicate         bool      `json:"-"`
}

// RewardConfig defines a fixed reward or a lazily selected outcome with a rolling cooldown.
type RewardConfig struct {
	Amount              int64
	Cooldown            time.Duration
	DefinitionVersion   uint64
	WorkUpgradeMaxLevel uint16
	WorkUpgradeBonusBPS uint16
	// SelectOutcome is called only while preparing a new transaction. Its result
	// is persisted with the wallet update and never called for an idempotent replay.
	SelectOutcome func() (amount int64, outcomeID, outcomeName string, err error)
}

// RewardResult records one committed reward claim other than a daily claim.
type RewardResult struct {
	Kind              string    `json:"kind"`
	GuildID           string    `json:"guild_id"`
	UserID            string    `json:"user_id"`
	Amount            int64     `json:"amount"`
	BaseAmount        int64     `json:"base_amount,omitempty"`
	UpgradeLevel      uint16    `json:"upgrade_level,omitempty"`
	OutcomeID         string    `json:"outcome_id,omitempty"`
	OutcomeName       string    `json:"outcome_name,omitempty"`
	Balance           int64     `json:"balance"`
	ClaimedAt         time.Time `json:"claimed_at"`
	DefinitionVersion uint64    `json:"definition_version,omitempty"`
	Duplicate         bool      `json:"-"`
}

// TransferResult records both sides of one guild-scoped wallet transfer.
type TransferResult struct {
	GuildID           string    `json:"guild_id"`
	SenderID          string    `json:"sender_id"`
	RecipientID       string    `json:"recipient_id"`
	Amount            int64     `json:"amount"`
	SenderBalance     int64     `json:"sender_balance"`
	RecipientBalance  int64     `json:"recipient_balance"`
	TransferredAt     time.Time `json:"transferred_at"`
	DefinitionVersion uint64    `json:"definition_version,omitempty"`
	Duplicate         bool      `json:"-"`
}

// AdjustmentResult records an operator-authorized wallet correction. The
// actor and reason are retained in the durable ledger for later reconciliation.
type AdjustmentResult struct {
	GuildID    string    `json:"guild_id"`
	UserID     string    `json:"user_id"`
	ActorID    string    `json:"actor_id"`
	Amount     int64     `json:"amount"`
	Balance    int64     `json:"balance"`
	Reason     string    `json:"reason"`
	AdjustedAt time.Time `json:"adjusted_at"`
	Duplicate  bool      `json:"-"`
}

// BankResult records one atomic movement between a wallet and its guild bank.
type BankResult struct {
	Action            string    `json:"action"`
	GuildID           string    `json:"guild_id"`
	UserID            string    `json:"user_id"`
	Amount            int64     `json:"amount"`
	WalletBalance     int64     `json:"wallet_balance"`
	BankBalance       int64     `json:"bank_balance"`
	TransactedAt      time.Time `json:"transacted_at"`
	DefinitionVersion uint64    `json:"definition_version,omitempty"`
	Duplicate         bool      `json:"-"`
}

// LoanResult records one atomically committed loan or repayment. Interest is
// a one-time flat fee fixed when the principal is borrowed; it never compounds.
type LoanResult struct {
	Action            string    `json:"action"`
	GuildID           string    `json:"guild_id"`
	UserID            string    `json:"user_id"`
	Amount            int64     `json:"amount"`
	Fee               int64     `json:"fee,omitempty"`
	DebtBalance       int64     `json:"debt_balance"`
	WalletBalance     int64     `json:"wallet_balance"`
	TransactedAt      time.Time `json:"transacted_at"`
	DefinitionVersion uint64    `json:"definition_version,omitempty"`
	Duplicate         bool      `json:"-"`
}

// Profile is a consistent guild-scoped view of a wallet and its daily streak.
type Profile struct {
	GuildID        string    `json:"guild_id"`
	UserID         string    `json:"user_id"`
	Balance        int64     `json:"balance"`
	BankBalance    int64     `json:"bank_balance"`
	DailyStreak    uint64    `json:"daily_streak"`
	Experience     int64     `json:"experience"`
	Level          uint64    `json:"level"`
	Prestige       uint64    `json:"prestige"`
	LastDailyClaim time.Time `json:"last_daily_claim,omitempty"`
}

// PrestigeResult is the durable result of resetting guild-scoped XP after
// reaching a configured level. Prestige never changes NekoCoins.
type PrestigeResult struct {
	GuildID            string    `json:"guild_id"`
	UserID             string    `json:"user_id"`
	PreviousExperience int64     `json:"previous_experience"`
	PreviousLevel      uint64    `json:"previous_level"`
	Prestige           uint64    `json:"prestige"`
	ClaimedAt          time.Time `json:"claimed_at"`
	DefinitionVersion  uint64    `json:"definition_version"`
	Duplicate          bool      `json:"-"`
}

// PrestigeConfig sets the minimum level required for a prestige claim.
type PrestigeConfig struct {
	RequiredLevel     uint64
	DefinitionVersion uint64
}

// ExperienceResult records one committed guild-scoped experience award.
type ExperienceResult struct {
	GuildID           string    `json:"guild_id"`
	UserID            string    `json:"user_id"`
	Amount            int64     `json:"amount"`
	Total             int64     `json:"total"`
	Level             uint64    `json:"level"`
	AwardedAt         time.Time `json:"awarded_at"`
	DefinitionVersion uint64    `json:"definition_version,omitempty"`
	Duplicate         bool      `json:"-"`
}

// PurchaseConfig defines one catalog item and the version that authorizes it.
type PurchaseConfig struct {
	ItemID               string
	Name                 string
	Price                int64
	StockLimit           int64
	Pricing              *PriceRule
	AvailabilityRequired bool
	Available            bool
	DefinitionVersion    uint64
	// StockScope isolates limited stock to one catalog rotation generation.
	// Empty preserves the existing guild-wide stock behavior.
	StockScope string
}

// PriceRule adjusts a limited-stock item's price by Step for each prior sale,
// clamped to Floor and Ceiling. A nil rule preserves fixed-price behavior.
type PriceRule struct {
	Step    int64
	Floor   int64
	Ceiling int64
}

// StockAvailability is the guild-scoped availability of one configured item.
// Limited is false when StockLimit is zero, which means unlimited stock.
type StockAvailability struct {
	Limited   bool
	Remaining int64
	Price     int64
}

// PurchaseResult is the durable result of one guild-scoped item purchase.
type PurchaseResult struct {
	GuildID           string    `json:"guild_id"`
	UserID            string    `json:"user_id"`
	Reference         string    `json:"reference"`
	ItemID            string    `json:"item_id"`
	Name              string    `json:"name"`
	Price             int64     `json:"price"`
	StockLimit        int64     `json:"stock_limit,omitempty"`
	RemainingStock    int64     `json:"remaining_stock,omitempty"`
	Balance           int64     `json:"balance"`
	Quantity          int64     `json:"quantity"`
	PurchasedAt       time.Time `json:"purchased_at"`
	DefinitionVersion uint64    `json:"definition_version,omitempty"`
	StockScope        string    `json:"stock_scope,omitempty"`
	Duplicate         bool      `json:"-"`
}

// RefundResult is the durable result of reversing one guild-scoped purchase.
type RefundResult struct {
	GuildID    string    `json:"guild_id"`
	UserID     string    `json:"user_id"`
	Reference  string    `json:"reference"`
	ItemID     string    `json:"item_id"`
	Name       string    `json:"name"`
	Amount     int64     `json:"amount"`
	Balance    int64     `json:"balance"`
	Quantity   int64     `json:"quantity"`
	RefundedAt time.Time `json:"refunded_at"`
	Duplicate  bool      `json:"-"`
}

// InventoryEntry is the owned quantity of one item in one guild.
type InventoryEntry struct {
	ItemID   string `json:"item_id"`
	Quantity int64  `json:"quantity"`
}

// WardrobeEntry is one cosmetic item equipped in a guild-scoped slot.
type WardrobeEntry struct {
	Slot              string    `json:"slot"`
	ItemID            string    `json:"item_id"`
	Name              string    `json:"name"`
	EquippedAt        time.Time `json:"equipped_at"`
	DefinitionVersion uint64    `json:"definition_version,omitempty"`
}

// WardrobeResult reports one durable equip or unequip operation.
type WardrobeResult struct {
	GuildID           string    `json:"guild_id"`
	UserID            string    `json:"user_id"`
	Slot              string    `json:"slot"`
	ItemID            string    `json:"item_id,omitempty"`
	Name              string    `json:"name,omitempty"`
	EquippedAt        time.Time `json:"equipped_at"`
	DefinitionVersion uint64    `json:"definition_version,omitempty"`
	Duplicate         bool      `json:"-"`
}

type persistedWardrobe struct {
	Fingerprint string         `json:"fingerprint"`
	Result      WardrobeResult `json:"result"`
}

type account struct {
	Balance          int64  `json:"balance"`
	BankBalance      int64  `json:"bank_balance,omitempty"`
	LoanBalance      int64  `json:"loan_balance,omitempty"`
	LastDailyMS      int64  `json:"last_daily_ms"`
	DailyStreak      uint64 `json:"daily_streak"`
	Experience       int64  `json:"experience,omitempty"`
	Prestige         uint64 `json:"prestige,omitempty"`
	LastExperienceMS int64  `json:"last_experience_ms,omitempty"`
}

type persistedResult struct {
	Fingerprint string      `json:"fingerprint"`
	Result      DailyResult `json:"result"`
}

type persistedTransfer struct {
	Fingerprint string         `json:"fingerprint"`
	Result      TransferResult `json:"result"`
}

type persistedAdjustment struct {
	Fingerprint string           `json:"fingerprint"`
	Result      AdjustmentResult `json:"result"`
}

type persistedBank struct {
	Fingerprint string     `json:"fingerprint"`
	Result      BankResult `json:"result"`
}

type persistedReward struct {
	Fingerprint string       `json:"fingerprint"`
	Result      RewardResult `json:"result"`
}

type persistedPurchase struct {
	Fingerprint string         `json:"fingerprint"`
	Result      PurchaseResult `json:"result"`
}

type persistedRefund struct {
	Fingerprint string       `json:"fingerprint"`
	Result      RefundResult `json:"result"`
}

type refundedPurchase struct {
	RefundReference string    `json:"refund_reference"`
	RefundedAt      time.Time `json:"refunded_at"`
}

type persistedExperience struct {
	Fingerprint string           `json:"fingerprint"`
	Result      ExperienceResult `json:"result"`
}

type persistedPrestige struct {
	Fingerprint string         `json:"fingerprint"`
	Result      PrestigeResult `json:"result"`
}

type inventoryRecord struct {
	ItemID   string `json:"item_id"`
	Quantity int64  `json:"quantity"`
}

type catalogStockRecord struct {
	ItemID string `json:"item_id"`
	Sold   int64  `json:"sold"`
	Scope  string `json:"scope,omitempty"`
}

// Engine serializes economy operations within this process. NekoDB itself
// currently requires a single process to own its WAL path; do not open the same
// database from another process.
type Engine struct {
	store      *storage.Store
	config     DailyConfig
	now        func() time.Time
	scope      string
	marketDraw func(maxInclusive int64) (int64, error)
}

func New(store *storage.Store, config DailyConfig) (*Engine, error) {
	return newEngine(store, config, "")
}

// NewScoped creates an economy engine isolated to one application namespace.
// Existing callers of New retain the original unscoped storage-key layout.
func NewScoped(store *storage.Store, config DailyConfig, scope string) (*Engine, error) {
	return NewScopedWithClock(store, config, scope, time.Now)
}

// NewScopedWithClock creates an isolated engine using an injected clock. The
// clock must remain stable for the lifetime of the engine and is useful when
// several command operations must share one deterministic time source.
func NewScopedWithClock(store *storage.Store, config DailyConfig, scope string, now func() time.Time) (*Engine, error) {
	if scope == "" || len(scope) > 256 {
		return nil, ErrInvalidRequest
	}
	engine, err := newEngine(store, config, hashID(scope))
	if err != nil {
		return nil, err
	}
	if now == nil {
		return nil, ErrInvalidRequest
	}
	engine.now = now
	return engine, nil
}

func newEngine(store *storage.Store, config DailyConfig, scope string) (*Engine, error) {
	if store == nil || config.Reward <= 0 || config.Cooldown.Milliseconds() < 1 || config.Cooldown > maxCooldown {
		return nil, ErrInvalidRequest
	}
	return &Engine{store: store, config: config, now: time.Now, scope: scope, marketDraw: secureMarketDraw}, nil
}

// ClaimDaily atomically credits a daily reward, updates the balance/streak,
// writes a history record, and stores an idempotency result. A streak resets
// after more than two configured cooldown intervals without a successful claim.
func (e *Engine) ClaimDaily(guildID, userID, requestID string) (DailyResult, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(userID) || !safeID.MatchString(requestID) {
		return DailyResult{}, ErrInvalidRequest
	}
	txID := "daily:" + guildID + ":" + userID + ":" + requestID
	if e.scope != "" {
		txID = "daily:" + hashID(e.scope+"\x00"+guildID+"\x00"+userID+"\x00"+requestID)
	}
	if len(txID) > 128 {
		return DailyResult{}, ErrInvalidRequest
	}
	fingerprint := requestFingerprintScoped(e.scope, guildID, userID, "daily:v1")
	resultKey := e.key("receipt:" + hashID(txID))
	accountKey := e.key("account:" + guildID + ":" + userID)
	now := e.now().UTC().Truncate(time.Millisecond)
	if now.UnixMilli() <= 0 {
		return DailyResult{}, ErrInvalidRequest
	}
	nowMS := now.UnixMilli()
	cooldownMS := e.config.Cooldown.Milliseconds()
	historyKey := e.key("history:" + hashID(txID))
	var result DailyResult
	receipt, err := e.store.Transact(txID, fingerprint, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		var current account
		if encoded, ok := tx.Get(accountKey); ok && json.Unmarshal(encoded, &current) != nil {
			return nil, storage.ErrCorrupt
		}
		if invalidAccount(current) {
			return nil, storage.ErrCorrupt
		}
		if current.LastDailyMS > 0 && nowMS-current.LastDailyMS < cooldownMS {
			return nil, ErrCooldown
		}
		if current.Balance > math.MaxInt64-e.config.Reward {
			return nil, ErrOverflow
		}
		if current.LastDailyMS == 0 || nowMS-current.LastDailyMS > 2*cooldownMS {
			current.DailyStreak = 1
		} else {
			if current.DailyStreak == math.MaxUint64 {
				return nil, ErrOverflow
			}
			current.DailyStreak++
		}
		current.Balance += e.config.Reward
		current.LastDailyMS = nowMS
		result = DailyResult{GuildID: guildID, UserID: userID, Reward: e.config.Reward, Balance: current.Balance, Streak: current.DailyStreak, ClaimedAt: now}
		result.DefinitionVersion = e.config.DefinitionVersion

		accountBytes, err := json.Marshal(current)
		if err != nil {
			return nil, fmt.Errorf("encode economy account: %w", err)
		}
		resultBytes, err := json.Marshal(persistedResult{Fingerprint: fingerprint, Result: result})
		if err != nil {
			return nil, fmt.Errorf("encode economy receipt: %w", err)
		}
		historyBytes, err := json.Marshal(result)
		if err != nil {
			return nil, fmt.Errorf("encode economy history: %w", err)
		}
		ledger, err := e.ledgerMutations(tx, LedgerEntry{ID: hashID(txID), GuildID: guildID, UserID: userID,
			Kind: "daily", WalletDelta: e.config.Reward, WalletBalance: current.Balance, BankBalance: current.BankBalance,
			Reference: hashID(txID), OccurredAt: now})
		if err != nil {
			return nil, err
		}
		mutations := []storage.Mutation{
			{Key: accountKey, Value: accountBytes},
			{Key: resultKey, Value: resultBytes},
			{Key: historyKey, Value: historyBytes},
		}
		return append(mutations, ledger...), nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return DailyResult{}, ErrIdempotency
	}
	if err != nil {
		return DailyResult{}, err
	}
	if receipt.Duplicate {
		return e.loadDuplicate(resultKey, fingerprint)
	}
	return result, nil
}

func (e *Engine) loadDuplicate(resultKey, fingerprint string) (DailyResult, error) {
	encoded, ok, err := e.store.Get(resultKey)
	if err != nil {
		return DailyResult{}, err
	}
	if !ok {
		return DailyResult{}, storage.ErrCorrupt
	}
	var prior persistedResult
	if json.Unmarshal(encoded, &prior) != nil {
		return DailyResult{}, storage.ErrCorrupt
	}
	if prior.Fingerprint != fingerprint {
		return DailyResult{}, ErrIdempotency
	}
	prior.Result.Duplicate = true
	return prior.Result, nil
}

func validRewardOutcomeName(name string) bool {
	lower := strings.ToLower(name)
	return len(name) > 0 && len(name) <= 64 && utf8.ValidString(name) && strings.TrimSpace(name) == name &&
		strings.IndexFunc(name, unicode.IsControl) < 0 && !strings.Contains(lower, "@everyone") &&
		!strings.Contains(lower, "@here") && !strings.Contains(name, "<@")
}

// ClaimReward atomically credits a fixed reward or a lazily selected outcome
// with a separate rolling cooldown for each kind, guild, and user. Outcome
// selection runs only for a new transaction, so retries need no fresh entropy.
func (e *Engine) ClaimReward(kind, guildID, userID, requestID string, config RewardConfig) (RewardResult, error) {
	if e == nil || e.store == nil || !rewardKindPattern.MatchString(kind) || !safeID.MatchString(guildID) ||
		!safeID.MatchString(userID) || !safeID.MatchString(requestID) ||
		(config.Amount <= 0 && config.SelectOutcome == nil) || (config.Amount > 0 && config.SelectOutcome != nil) ||
		config.Cooldown.Milliseconds() < 1 || config.Cooldown > maxCooldown ||
		(kind != "work" && (config.WorkUpgradeMaxLevel != 0 || config.WorkUpgradeBonusBPS != 0)) ||
		config.WorkUpgradeMaxLevel > maxWorkUpgradeLevel || config.WorkUpgradeBonusBPS > maxWorkUpgradeBonusBPS {
		return RewardResult{}, ErrInvalidRequest
	}
	txID := "reward:" + hashID(e.scope+"\x00"+kind+"\x00"+guildID+"\x00"+userID+"\x00"+requestID)
	fingerprint := requestFingerprintScoped(e.scope, guildID, userID, "reward:v1:"+kind)
	receiptKey := e.key("reward-receipt:" + hashID(txID))
	historyKey := e.key("reward-history:" + hashID(txID))
	accountKey := e.key("account:" + guildID + ":" + userID)
	cooldownKey := e.key("reward-cooldown:" + kind + ":" + guildID + ":" + userID)
	now := e.now().UTC().Truncate(time.Millisecond)
	if now.UnixMilli() <= 0 {
		return RewardResult{}, ErrInvalidRequest
	}
	nowMS := now.UnixMilli()
	var result RewardResult
	receipt, err := e.store.Transact(txID, fingerprint, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		var current account
		if encoded, ok := tx.Get(accountKey); ok && json.Unmarshal(encoded, &current) != nil {
			return nil, storage.ErrCorrupt
		}
		if invalidAccount(current) {
			return nil, storage.ErrCorrupt
		}
		var cooldown struct {
			LastClaimMS int64 `json:"last_claim_ms"`
		}
		if encoded, ok := tx.Get(cooldownKey); ok {
			if json.Unmarshal(encoded, &cooldown) != nil || cooldown.LastClaimMS <= 0 {
				return nil, storage.ErrCorrupt
			}
			if nowMS-cooldown.LastClaimMS < config.Cooldown.Milliseconds() {
				return nil, ErrCooldown
			}
		}
		amount, outcomeID, outcomeName := config.Amount, "", ""
		if config.SelectOutcome != nil {
			var selectErr error
			amount, outcomeID, outcomeName, selectErr = config.SelectOutcome()
			if selectErr != nil {
				return nil, selectErr
			}
			if amount <= 0 || !safeID.MatchString(outcomeID) || !validRewardOutcomeName(outcomeName) {
				return nil, ErrInvalidRequest
			}
		}
		baseAmount := amount
		var upgradeLevel uint16
		if kind == "work" && config.WorkUpgradeMaxLevel > 0 && config.WorkUpgradeBonusBPS > 0 {
			level, levelErr := readWorkUpgradeLevel(tx, e.key("work-upgrade-level:"+guildID+":"+userID))
			if levelErr != nil {
				return nil, levelErr
			}
			if level > config.WorkUpgradeMaxLevel {
				return nil, storage.ErrCorrupt
			}
			upgradeLevel = level
			bonusBPS := int64(level) * int64(config.WorkUpgradeBonusBPS)
			if bonusBPS > 0 {
				whole, fraction := amount/10_000, amount%10_000
				fractionalBonus := fraction * bonusBPS / 10_000
				if whole > (math.MaxInt64-fractionalBonus)/bonusBPS {
					return nil, ErrOverflow
				}
				extra := whole*bonusBPS + fractionalBonus
				if amount > math.MaxInt64-extra {
					return nil, ErrOverflow
				}
				amount += extra
				if amount <= 0 {
					return nil, ErrOverflow
				}
			}
		}
		if current.Balance > math.MaxInt64-amount {
			return nil, ErrOverflow
		}
		current.Balance += amount
		cooldown.LastClaimMS = nowMS
		result = RewardResult{Kind: kind, GuildID: guildID, UserID: userID, Amount: amount, BaseAmount: baseAmount,
			UpgradeLevel: upgradeLevel,
			OutcomeID:    outcomeID, OutcomeName: outcomeName,
			Balance: current.Balance, ClaimedAt: now, DefinitionVersion: config.DefinitionVersion}
		accountBytes, err := json.Marshal(current)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		cooldownBytes, err := json.Marshal(cooldown)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		receiptBytes, err := json.Marshal(persistedReward{Fingerprint: fingerprint, Result: result})
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		historyBytes, err := json.Marshal(result)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		ledger, err := e.ledgerMutations(tx, LedgerEntry{ID: hashID(txID), GuildID: guildID, UserID: userID,
			Kind: "reward", WalletDelta: amount, WalletBalance: current.Balance, BankBalance: current.BankBalance,
			Reference: hashID(txID), OccurredAt: now})
		if err != nil {
			return nil, err
		}
		mutations := []storage.Mutation{
			{Key: accountKey, Value: accountBytes},
			{Key: cooldownKey, Value: cooldownBytes},
			{Key: receiptKey, Value: receiptBytes},
			{Key: historyKey, Value: historyBytes},
		}
		return append(mutations, ledger...), nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return RewardResult{}, ErrIdempotency
	}
	if err != nil {
		return RewardResult{}, err
	}
	if receipt.Duplicate {
		encoded, ok, err := e.store.Get(receiptKey)
		if err != nil {
			return RewardResult{}, err
		}
		if !ok {
			return RewardResult{}, storage.ErrCorrupt
		}
		var prior persistedReward
		if json.Unmarshal(encoded, &prior) != nil || prior.Fingerprint != fingerprint {
			return RewardResult{}, storage.ErrCorrupt
		}
		prior.Result.Duplicate = true
		return prior.Result, nil
	}
	return result, nil
}

// AwardExperience adds a fixed XP amount after a guild/user rolling cooldown.
// The profile, history, and stable receipt commit in one WAL transaction.
func (e *Engine) AwardExperience(guildID, userID, requestID string, config RewardConfig) (ExperienceResult, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(userID) ||
		!safeID.MatchString(requestID) || config.Amount <= 0 || config.Cooldown.Milliseconds() < 1 ||
		config.Cooldown > maxCooldown || config.DefinitionVersion == 0 {
		return ExperienceResult{}, ErrInvalidRequest
	}
	txID := "experience:" + hashID(e.scope+"\x00"+guildID+"\x00"+userID+"\x00"+requestID)
	fingerprint := requestFingerprintScoped(e.scope, guildID, userID, "experience:v1")
	accountKey := e.key("account:" + guildID + ":" + userID)
	receiptKey := e.key("experience-receipt:" + hashID(txID))
	historyKey := e.key("experience-history:" + hashID(txID))
	now := e.now().UTC().Truncate(time.Millisecond)
	if now.UnixMilli() <= 0 {
		return ExperienceResult{}, ErrInvalidRequest
	}
	nowMS := now.UnixMilli()
	var result ExperienceResult
	receipt, err := e.store.Transact(txID, fingerprint, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		var current account
		if encoded, ok := tx.Get(accountKey); ok && json.Unmarshal(encoded, &current) != nil {
			return nil, storage.ErrCorrupt
		}
		if invalidAccount(current) {
			return nil, storage.ErrCorrupt
		}
		if current.LastExperienceMS > 0 && nowMS-current.LastExperienceMS < config.Cooldown.Milliseconds() {
			return nil, ErrCooldown
		}
		if current.Experience > math.MaxInt64-config.Amount {
			return nil, ErrOverflow
		}
		current.Experience += config.Amount
		current.LastExperienceMS = nowMS
		result = ExperienceResult{GuildID: guildID, UserID: userID, Amount: config.Amount,
			Total: current.Experience, Level: ExperienceLevel(current.Experience), AwardedAt: now,
			DefinitionVersion: config.DefinitionVersion}
		accountBytes, err := json.Marshal(current)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		receiptBytes, err := json.Marshal(persistedExperience{Fingerprint: fingerprint, Result: result})
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		historyBytes, err := json.Marshal(result)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		return []storage.Mutation{{Key: accountKey, Value: accountBytes}, {Key: receiptKey, Value: receiptBytes},
			{Key: historyKey, Value: historyBytes}}, nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return ExperienceResult{}, ErrIdempotency
	}
	if errors.Is(err, ErrCooldown) {
		return ExperienceResult{}, ErrCooldown
	}
	if err != nil {
		return ExperienceResult{}, err
	}
	if receipt.Duplicate {
		encoded, ok, err := e.store.Get(receiptKey)
		if err != nil {
			return ExperienceResult{}, err
		}
		if !ok {
			return ExperienceResult{}, storage.ErrCorrupt
		}
		var prior persistedExperience
		if json.Unmarshal(encoded, &prior) != nil || prior.Fingerprint != fingerprint {
			return ExperienceResult{}, storage.ErrCorrupt
		}
		prior.Result.Duplicate = true
		return prior.Result, nil
	}
	return result, nil
}

// ExperienceLevel returns level one at zero XP and requires 100*level² XP for
// the next level. Integer arithmetic keeps thresholds deterministic.
func ExperienceLevel(total int64) uint64 {
	if total <= 0 {
		return 1
	}
	low, high := uint64(0), uint64(1)<<32
	for low < high {
		mid := low + (high-low+1)/2
		if mid > uint64(math.MaxInt64)/mid || mid*mid > uint64(total)/100 {
			high = mid - 1
		} else {
			low = mid
		}
	}
	return low + 1
}

// ClaimPrestige resets a member's guild-scoped XP after they reach the
// configured level. The XP reset, prestige count, history, and idempotency
// receipt are committed atomically. Career progress and NekoCoins are stored
// separately and are not changed.
func (e *Engine) ClaimPrestige(guildID, userID, requestID string, config PrestigeConfig) (PrestigeResult, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(userID) ||
		!safeID.MatchString(requestID) || config.RequiredLevel < 2 || config.RequiredLevel > 1_000_000 ||
		config.DefinitionVersion == 0 {
		return PrestigeResult{}, ErrInvalidRequest
	}
	threshold := int64(100 * (config.RequiredLevel - 1) * (config.RequiredLevel - 1))
	txID := "prestige:" + hashID(e.scope+"\x00"+guildID+"\x00"+userID+"\x00"+requestID)
	fingerprint := requestFingerprintScoped(e.scope, guildID, userID,
		fmt.Sprintf("prestige:v1:%d:%d", config.RequiredLevel, config.DefinitionVersion))
	accountKey := e.key("account:" + guildID + ":" + userID)
	receiptKey := e.key("prestige-receipt:" + hashID(txID))
	historyKey := e.key("prestige-history:" + hashID(txID))
	now := e.now().UTC().Truncate(time.Millisecond)
	if now.UnixMilli() <= 0 {
		return PrestigeResult{}, ErrInvalidRequest
	}
	var result PrestigeResult
	receipt, err := e.store.Transact(txID, fingerprint, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		var current account
		if encoded, ok := tx.Get(accountKey); ok {
			if json.Unmarshal(encoded, &current) != nil || invalidAccount(current) {
				return nil, storage.ErrCorrupt
			}
		}
		level := ExperienceLevel(current.Experience)
		if level < config.RequiredLevel || current.Experience < threshold {
			return nil, ErrPrestigeLevel
		}
		if current.Prestige == math.MaxUint64 {
			return nil, ErrOverflow
		}
		result = PrestigeResult{GuildID: guildID, UserID: userID, PreviousExperience: current.Experience,
			PreviousLevel: level, Prestige: current.Prestige + 1, ClaimedAt: now,
			DefinitionVersion: config.DefinitionVersion}
		current.Experience = 0
		current.Prestige = result.Prestige
		accountBytes, marshalErr := json.Marshal(current)
		if marshalErr != nil {
			return nil, storage.ErrCorrupt
		}
		receiptBytes, marshalErr := json.Marshal(persistedPrestige{Fingerprint: fingerprint, Result: result})
		if marshalErr != nil {
			return nil, storage.ErrCorrupt
		}
		historyBytes, marshalErr := json.Marshal(result)
		if marshalErr != nil {
			return nil, storage.ErrCorrupt
		}
		return []storage.Mutation{{Key: accountKey, Value: accountBytes},
			{Key: receiptKey, Value: receiptBytes}, {Key: historyKey, Value: historyBytes}}, nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return PrestigeResult{}, ErrIdempotency
	}
	if errors.Is(err, ErrPrestigeLevel) {
		return PrestigeResult{}, ErrPrestigeLevel
	}
	if err != nil {
		return PrestigeResult{}, err
	}
	if receipt.Duplicate {
		encoded, ok, readErr := e.store.Get(receiptKey)
		if readErr != nil {
			return PrestigeResult{}, readErr
		}
		if !ok {
			return PrestigeResult{}, storage.ErrCorrupt
		}
		var prior persistedPrestige
		if json.Unmarshal(encoded, &prior) != nil || prior.Fingerprint != fingerprint {
			return PrestigeResult{}, storage.ErrCorrupt
		}
		prior.Result.Duplicate = true
		return prior.Result, nil
	}
	return result, nil
}

// Balance returns the guild-scoped current balance.
func (e *Engine) Balance(guildID, userID string) (int64, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(userID) {
		return 0, ErrInvalidRequest
	}
	key := e.key("account:" + guildID + ":" + userID)
	encoded, ok, err := e.store.Get(key)
	if err != nil || !ok {
		return 0, err
	}
	var current account
	if json.Unmarshal(encoded, &current) != nil || invalidAccount(current) {
		return 0, storage.ErrCorrupt
	}
	return current.Balance, nil
}

// GetProfile reads the balance and daily streak from one consistent store view.
func (e *Engine) GetProfile(guildID, userID string) (Profile, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(userID) {
		return Profile{}, ErrInvalidRequest
	}
	profile := Profile{GuildID: guildID, UserID: userID, Level: 1}
	key := e.key("account:" + guildID + ":" + userID)
	err := e.store.View(func(tx storage.ReadTx) error {
		encoded, ok := tx.Get(key)
		if !ok {
			return nil
		}
		var current account
		if json.Unmarshal(encoded, &current) != nil || invalidAccount(current) {
			return storage.ErrCorrupt
		}
		profile.Balance = current.Balance
		profile.BankBalance = current.BankBalance
		profile.DailyStreak = current.DailyStreak
		profile.Experience = current.Experience
		profile.Level = ExperienceLevel(current.Experience)
		profile.Prestige = current.Prestige
		if current.LastDailyMS > 0 {
			profile.LastDailyClaim = time.UnixMilli(current.LastDailyMS).UTC()
		}
		return nil
	})
	if err != nil {
		return Profile{}, err
	}
	return profile, nil
}

// Purchase atomically debits the guild wallet, increments the item quantity,
// and commits purchase history with an idempotency receipt. Replays return the
// original price and result even if the catalog later changes.
func (e *Engine) Purchase(guildID, userID, requestID string, config PurchaseConfig) (PurchaseResult, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(userID) ||
		!safeID.MatchString(requestID) || !safeID.MatchString(config.ItemID) || !validProductName(config.Name) ||
		!validPurchasePricing(config.Price, config.StockLimit, config.Pricing) ||
		config.StockLimit < 0 || config.StockLimit > MaxCatalogStockLimit || config.DefinitionVersion == 0 ||
		!safeStockScope(config.StockScope) {
		return PurchaseResult{}, ErrInvalidRequest
	}
	txID := "purchase:" + hashID(e.scope+"\x00"+guildID+"\x00"+userID+"\x00"+requestID)
	fingerprint := purchaseFingerprint(e.scope, guildID, userID, config.ItemID, config.StockScope)
	receiptKey := e.key("purchase-receipt:" + hashID(txID))
	historyKey := e.key("purchase-history:" + hashID(txID))
	accountKey := e.key("account:" + guildID + ":" + userID)
	inventoryPrefix := e.key("inventory:" + guildID + ":" + userID + ":")
	inventoryKey := inventoryPrefix + hashID(config.ItemID)
	stockKey := e.key("catalog-stock:" + guildID + ":" + hashID(config.ItemID))
	now := e.now().UTC().Truncate(time.Millisecond)
	if now.UnixMilli() <= 0 {
		return PurchaseResult{}, ErrInvalidRequest
	}
	var result PurchaseResult
	receipt, err := e.store.Transact(txID, fingerprint, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		if config.AvailabilityRequired && !config.Available {
			return nil, ErrItemNotFound
		}
		var current account
		if encoded, ok := tx.Get(accountKey); ok && json.Unmarshal(encoded, &current) != nil {
			return nil, storage.ErrCorrupt
		}
		if invalidAccount(current) {
			return nil, storage.ErrCorrupt
		}
		var stock catalogStockRecord
		sold := int64(0)
		if config.StockLimit > 0 {
			if encoded, exists := tx.Get(stockKey); exists {
				if json.Unmarshal(encoded, &stock) != nil || stock.ItemID != config.ItemID ||
					stock.Sold < 0 || stock.Sold > MaxCatalogStockLimit || !safeStockScope(stock.Scope) {
					return nil, storage.ErrCorrupt
				}
			} else {
				stock.ItemID = config.ItemID
			}
			if stock.Scope != config.StockScope {
				stock = catalogStockRecord{ItemID: config.ItemID, Scope: config.StockScope}
			}
			if stock.Sold >= config.StockLimit {
				return nil, ErrSoldOut
			}
			sold = stock.Sold
		}
		price := priceForSales(config.Price, config.Pricing, sold)
		if price <= 0 {
			return nil, ErrInvalidRequest
		}
		if current.Balance < price {
			return nil, ErrInsufficient
		}
		var owned inventoryRecord
		encodedInventory, hasItem := tx.Get(inventoryKey)
		if hasItem && (json.Unmarshal(encodedInventory, &owned) != nil || owned.ItemID != config.ItemID || owned.Quantity <= 0) {
			return nil, storage.ErrCorrupt
		}
		if hasItem && owned.Quantity == math.MaxInt64 {
			return nil, ErrOverflow
		}
		entries, _, more, err := tx.Scan(inventoryPrefix, "", maxInventoryItems+1)
		if err != nil {
			return nil, err
		}
		if more || !hasItem && len(entries) >= maxInventoryItems {
			return nil, ErrInventoryFull
		}
		current.Balance -= price
		owned.ItemID = config.ItemID
		owned.Quantity++
		if config.StockLimit > 0 {
			stock.Sold++
		}
		result = PurchaseResult{GuildID: guildID, UserID: userID, Reference: requestID, ItemID: config.ItemID, Name: config.Name,
			Price: price, StockLimit: config.StockLimit, Balance: current.Balance, Quantity: owned.Quantity, PurchasedAt: now,
			DefinitionVersion: config.DefinitionVersion, StockScope: config.StockScope}
		if config.StockLimit > 0 {
			result.RemainingStock = config.StockLimit - stock.Sold
		}
		accountBytes, err := json.Marshal(current)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		inventoryBytes, err := json.Marshal(owned)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		receiptBytes, err := json.Marshal(persistedPurchase{Fingerprint: fingerprint, Result: result})
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		historyBytes, err := json.Marshal(result)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		ledger, err := e.ledgerMutations(tx, LedgerEntry{ID: hashID(txID), GuildID: guildID, UserID: userID,
			Kind: "purchase", WalletDelta: -price, WalletBalance: current.Balance, BankBalance: current.BankBalance,
			Reference: hashID(txID), OccurredAt: now})
		if err != nil {
			return nil, err
		}
		mutations := []storage.Mutation{
			{Key: accountKey, Value: accountBytes},
			{Key: inventoryKey, Value: inventoryBytes},
			{Key: receiptKey, Value: receiptBytes},
			{Key: historyKey, Value: historyBytes},
		}
		if config.StockLimit > 0 {
			stockBytes, err := json.Marshal(stock)
			if err != nil {
				return nil, storage.ErrCorrupt
			}
			mutations = append(mutations, storage.Mutation{Key: stockKey, Value: stockBytes})
		}
		return append(mutations, ledger...), nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return PurchaseResult{}, ErrIdempotency
	}
	if errors.Is(err, ErrInventoryFull) {
		return PurchaseResult{}, ErrInventoryFull
	}
	if errors.Is(err, ErrSoldOut) {
		return PurchaseResult{}, ErrSoldOut
	}
	if err != nil {
		return PurchaseResult{}, err
	}
	if receipt.Duplicate {
		encoded, ok, err := e.store.Get(receiptKey)
		if err != nil {
			return PurchaseResult{}, err
		}
		if !ok {
			return PurchaseResult{}, storage.ErrCorrupt
		}
		var prior persistedPurchase
		if json.Unmarshal(encoded, &prior) != nil || prior.Fingerprint != fingerprint {
			return PurchaseResult{}, storage.ErrCorrupt
		}
		prior.Result.Reference = requestID
		prior.Result.Duplicate = true
		return prior.Result, nil
	}
	return result, nil
}

// Refund reverses one purchase made by this user in this guild. It atomically
// credits the original price, removes one owned item, records the refund and
// marks the purchase as refunded. purchaseReference is the original purchase
// request ID returned by Purchase; refundRequestID is a separate stable key.
func (e *Engine) Refund(guildID, userID, purchaseReference, refundRequestID string) (RefundResult, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(userID) ||
		!safeID.MatchString(purchaseReference) || !safeID.MatchString(refundRequestID) {
		return RefundResult{}, ErrInvalidRequest
	}
	purchaseTxID := "purchase:" + hashID(e.scope+"\x00"+guildID+"\x00"+userID+"\x00"+purchaseReference)
	purchaseReceiptKey := e.key("purchase-receipt:" + hashID(purchaseTxID))
	refundedKey := e.key("purchase-refunded:" + hashID(purchaseTxID))
	txID := "refund:" + hashID(e.scope+"\x00"+guildID+"\x00"+userID+"\x00"+refundRequestID)
	fingerprint := requestFingerprintScoped(e.scope, guildID, userID, "refund:v1:"+purchaseReference)
	refundReceiptKey := e.key("refund-receipt:" + hashID(txID))
	historyKey := e.key("refund-history:" + hashID(txID))
	accountKey := e.key("account:" + guildID + ":" + userID)
	now := e.now().UTC().Truncate(time.Millisecond)
	if now.UnixMilli() <= 0 {
		return RefundResult{}, ErrInvalidRequest
	}
	var result RefundResult
	receipt, err := e.store.Transact(txID, fingerprint, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		purchaseBytes, exists := tx.Get(purchaseReceiptKey)
		if !exists {
			return nil, ErrPurchaseNotFound
		}
		var purchase persistedPurchase
		if json.Unmarshal(purchaseBytes, &purchase) != nil || purchase.Result.GuildID != guildID ||
			purchase.Result.UserID != userID || purchase.Result.Reference != "" && purchase.Result.Reference != purchaseReference ||
			purchase.Result.Price <= 0 || purchase.Result.StockLimit < 0 || purchase.Result.StockLimit > MaxCatalogStockLimit ||
			!safeID.MatchString(purchase.Result.ItemID) ||
			purchase.Fingerprint != purchaseFingerprint(e.scope, guildID, userID, purchase.Result.ItemID, purchase.Result.StockScope) ||
			!safeStockScope(purchase.Result.StockScope) {
			return nil, storage.ErrCorrupt
		}
		if _, alreadyRefunded := tx.Get(refundedKey); alreadyRefunded {
			return nil, ErrAlreadyRefunded
		}
		var current account
		if encoded, ok := tx.Get(accountKey); ok && json.Unmarshal(encoded, &current) != nil {
			return nil, storage.ErrCorrupt
		}
		if invalidAccount(current) {
			return nil, storage.ErrCorrupt
		}
		if current.Balance > math.MaxInt64-purchase.Result.Price {
			return nil, ErrOverflow
		}
		inventoryKey := e.key("inventory:" + guildID + ":" + userID + ":" + hashID(purchase.Result.ItemID))
		inventoryBytes, exists := tx.Get(inventoryKey)
		var owned inventoryRecord
		if !exists || json.Unmarshal(inventoryBytes, &owned) != nil || owned.ItemID != purchase.Result.ItemID || owned.Quantity <= 0 {
			return nil, storage.ErrCorrupt
		}
		if owned.Quantity == 1 {
			wardrobePrefix := e.key("wardrobe:" + guildID + ":" + userID + ":")
			wardrobeRows, _, more, err := tx.Scan(wardrobePrefix, "", 17)
			if err != nil || more || len(wardrobeRows) > 16 {
				return nil, storage.ErrCorrupt
			}
			for _, row := range wardrobeRows {
				var equipped WardrobeEntry
				if json.Unmarshal(row.Value, &equipped) != nil || !safeWardrobeSlot.MatchString(equipped.Slot) ||
					!safeID.MatchString(equipped.ItemID) || !validProductName(equipped.Name) || equipped.EquippedAt.IsZero() ||
					row.Key != wardrobePrefix+equipped.Slot {
					return nil, storage.ErrCorrupt
				}
				if equipped.ItemID == purchase.Result.ItemID {
					return nil, ErrItemEquipped
				}
			}
		}
		var stockBytes []byte
		var stock catalogStockRecord
		stockKey := e.key("catalog-stock:" + guildID + ":" + hashID(purchase.Result.ItemID))
		if purchase.Result.StockLimit > 0 {
			var stockExists bool
			stockBytes, stockExists = tx.Get(stockKey)
			if !stockExists || json.Unmarshal(stockBytes, &stock) != nil || stock.ItemID != purchase.Result.ItemID ||
				stock.Sold < 0 || stock.Sold > MaxCatalogStockLimit || !safeStockScope(stock.Scope) {
				return nil, storage.ErrCorrupt
			}
			if stock.Scope == purchase.Result.StockScope {
				if stock.Sold <= 0 {
					return nil, storage.ErrCorrupt
				}
				stock.Sold--
			} else {
				stockBytes = nil // An expired rotation cannot change the active period's stock.
			}
		}
		current.Balance += purchase.Result.Price
		owned.Quantity--
		result = RefundResult{GuildID: guildID, UserID: userID, Reference: purchaseReference,
			ItemID: purchase.Result.ItemID, Name: purchase.Result.Name, Amount: purchase.Result.Price, Balance: current.Balance,
			Quantity: owned.Quantity, RefundedAt: now}
		accountBytes, err := json.Marshal(current)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		refundBytes, err := json.Marshal(persistedRefund{Fingerprint: fingerprint, Result: result})
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		historyBytes, err := json.Marshal(result)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		markerBytes, err := json.Marshal(refundedPurchase{RefundReference: refundRequestID, RefundedAt: now})
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		ledger, err := e.ledgerMutations(tx, LedgerEntry{ID: hashID(txID), GuildID: guildID, UserID: userID,
			Kind: "refund", WalletDelta: purchase.Result.Price, WalletBalance: current.Balance, BankBalance: current.BankBalance,
			Reference: hashID(txID), OccurredAt: now})
		if err != nil {
			return nil, err
		}
		mutations := []storage.Mutation{
			{Key: accountKey, Value: accountBytes},
			{Key: refundReceiptKey, Value: refundBytes},
			{Key: historyKey, Value: historyBytes},
			{Key: refundedKey, Value: markerBytes},
		}
		if purchase.Result.StockLimit > 0 && stockBytes != nil {
			stockBytes, err = json.Marshal(stock)
			if err != nil {
				return nil, storage.ErrCorrupt
			}
			mutations = append(mutations, storage.Mutation{Key: stockKey, Value: stockBytes})
		}
		if owned.Quantity == 0 {
			mutations = append(mutations, storage.Mutation{Key: inventoryKey, Delete: true})
		} else {
			inventoryBytes, err := json.Marshal(owned)
			if err != nil {
				return nil, storage.ErrCorrupt
			}
			mutations = append(mutations, storage.Mutation{Key: inventoryKey, Value: inventoryBytes})
		}
		return append(mutations, ledger...), nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return RefundResult{}, ErrIdempotency
	}
	if errors.Is(err, ErrPurchaseNotFound) || errors.Is(err, ErrAlreadyRefunded) || errors.Is(err, ErrOverflow) {
		return RefundResult{}, err
	}
	if err != nil {
		return RefundResult{}, err
	}
	if receipt.Duplicate {
		encoded, found, err := e.store.Get(refundReceiptKey)
		if err != nil {
			return RefundResult{}, err
		}
		if !found {
			return RefundResult{}, storage.ErrCorrupt
		}
		var prior persistedRefund
		if json.Unmarshal(encoded, &prior) != nil || prior.Fingerprint != fingerprint || prior.Result.Reference != purchaseReference {
			return RefundResult{}, storage.ErrCorrupt
		}
		prior.Result.Duplicate = true
		return prior.Result, nil
	}
	return result, nil
}

// CatalogAvailability reads all configured stock counters from one consistent
// view. Stock is isolated by guild; a zero limit means unlimited availability.
func (e *Engine) CatalogAvailability(guildID string, products []PurchaseConfig) ([]StockAvailability, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || len(products) == 0 || len(products) > 64 {
		return nil, ErrInvalidRequest
	}
	result := make([]StockAvailability, len(products))
	seen := make(map[string]struct{}, len(products))
	err := e.store.View(func(tx storage.ReadTx) error {
		for i, product := range products {
			if !safeID.MatchString(product.ItemID) || !validProductName(product.Name) ||
				!validPurchasePricing(product.Price, product.StockLimit, product.Pricing) ||
				product.StockLimit < 0 || product.StockLimit > MaxCatalogStockLimit || !safeStockScope(product.StockScope) {
				return ErrInvalidRequest
			}
			if _, exists := seen[product.ItemID]; exists {
				return ErrInvalidRequest
			}
			seen[product.ItemID] = struct{}{}
			availability := StockAvailability{Price: product.Price}
			sold := int64(0)
			if product.StockLimit > 0 {
				availability.Limited = true
				availability.Remaining = product.StockLimit
			}
			encoded, exists := tx.Get(e.key("catalog-stock:" + guildID + ":" + hashID(product.ItemID)))
			if exists && product.StockLimit > 0 {
				var stock catalogStockRecord
				if json.Unmarshal(encoded, &stock) != nil || stock.ItemID != product.ItemID ||
					stock.Sold < 0 || stock.Sold > MaxCatalogStockLimit || !safeStockScope(stock.Scope) {
					return storage.ErrCorrupt
				}
				if stock.Scope != product.StockScope {
					stock.Sold = 0
				}
				if stock.Sold >= product.StockLimit {
					availability.Remaining = 0
				} else {
					availability.Remaining -= stock.Sold
				}
				sold = stock.Sold
			}
			availability.Price = priceForSales(product.Price, product.Pricing, sold)
			result[i] = availability
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

// validPurchasePricing checks bounds that keep sales-based price arithmetic
// within int64 and require dynamic pricing to be tied to limited inventory.
func validPurchasePricing(basePrice, stockLimit int64, rule *PriceRule) bool {
	if basePrice <= 0 {
		return false
	}
	if rule == nil {
		return true
	}
	const maxDynamicPrice = int64(1_000_000_000_000)
	const maxPriceStep = int64(1_000_000_000)
	return stockLimit > 0 && stockLimit <= MaxCatalogStockLimit && rule.Step != 0 &&
		rule.Floor > 0 && rule.Floor <= basePrice && basePrice <= rule.Ceiling &&
		rule.Ceiling <= maxDynamicPrice && rule.Floor <= rule.Ceiling &&
		rule.Step >= -maxPriceStep && rule.Step <= maxPriceStep
}

// ValidatePurchasePricing checks fixed-price and bounded sales-based pricing.
func ValidatePurchasePricing(basePrice, stockLimit int64, rule *PriceRule) bool {
	return validPurchasePricing(basePrice, stockLimit, rule)
}

func priceForSales(basePrice int64, rule *PriceRule, sold int64) int64 {
	if rule == nil {
		return basePrice
	}
	price := basePrice + rule.Step*sold
	if price < rule.Floor {
		return rule.Floor
	}
	if price > rule.Ceiling {
		return rule.Ceiling
	}
	return price
}

// Inventory returns a consistent, sorted inventory view with a fixed maximum
// of 64 distinct items. Larger inventories fail closed instead of truncating.
func (e *Engine) Inventory(guildID, userID string) ([]InventoryEntry, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(userID) {
		return nil, ErrInvalidRequest
	}
	prefix := e.key("inventory:" + guildID + ":" + userID + ":")
	entries := make([]InventoryEntry, 0)
	err := e.store.View(func(tx storage.ReadTx) error {
		rows, _, more, err := tx.Scan(prefix, "", maxInventoryItems+1)
		if err != nil {
			return err
		}
		if more {
			return ErrInventoryFull
		}
		for _, row := range rows {
			var item inventoryRecord
			if json.Unmarshal(row.Value, &item) != nil || !safeID.MatchString(item.ItemID) || item.Quantity <= 0 ||
				row.Key != prefix+hashID(item.ItemID) {
				return storage.ErrCorrupt
			}
			entries = append(entries, InventoryEntry{ItemID: item.ItemID, Quantity: item.Quantity})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].ItemID < entries[j].ItemID })
	return entries, nil
}

// Wardrobe returns a consistent, sorted view of the user's equipped items in
// one guild. Corrupt or excessive state fails closed instead of being hidden.
func (e *Engine) Wardrobe(guildID, userID string) ([]WardrobeEntry, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(userID) {
		return nil, ErrInvalidRequest
	}
	prefix := e.key("wardrobe:" + guildID + ":" + userID + ":")
	entries := make([]WardrobeEntry, 0, 8)
	err := e.store.View(func(tx storage.ReadTx) error {
		rows, _, more, err := tx.Scan(prefix, "", 17)
		if err != nil {
			return err
		}
		if more || len(rows) > 16 {
			return ErrInventoryFull
		}
		for _, row := range rows {
			var item WardrobeEntry
			if json.Unmarshal(row.Value, &item) != nil || !safeWardrobeSlot.MatchString(item.Slot) ||
				!safeID.MatchString(item.ItemID) || !validProductName(item.Name) || item.EquippedAt.IsZero() ||
				row.Key != prefix+item.Slot {
				return storage.ErrCorrupt
			}
			entries = append(entries, item)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Slot < entries[j].Slot })
	return entries, nil
}

// SetWardrobeSlot equips an owned item or clears one slot. The wardrobe row,
// history, and idempotency result commit atomically under the normal store
// transaction contract. allowedName is validated server-side configuration.
func (e *Engine) SetWardrobeSlot(guildID, userID, slot, itemID, allowedName, requestID string,
	definitionVersion uint64) (WardrobeResult, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(userID) ||
		!safeWardrobeSlot.MatchString(slot) || !safeID.MatchString(requestID) ||
		(itemID == "") != (allowedName == "") || itemID != "" && (!safeID.MatchString(itemID) || !validProductName(allowedName)) {
		return WardrobeResult{}, ErrInvalidRequest
	}
	txID := "wardrobe:" + hashID(e.scope+"\x00"+guildID+"\x00"+userID+"\x00"+requestID)
	fingerprint := requestFingerprintScoped(e.scope, guildID, userID, "wardrobe:v1:"+slot+":"+itemID)
	receiptKey := e.key("wardrobe-receipt:" + hashID(txID))
	stateKey := e.key("wardrobe:" + guildID + ":" + userID + ":" + slot)
	historyKey := e.key("wardrobe-history:" + hashID(txID))
	now := e.now().UTC().Truncate(time.Millisecond)
	if now.UnixMilli() <= 0 {
		return WardrobeResult{}, ErrInvalidRequest
	}
	result := WardrobeResult{GuildID: guildID, UserID: userID, Slot: slot, ItemID: itemID, Name: allowedName,
		EquippedAt: now, DefinitionVersion: definitionVersion}
	receipt, err := e.store.Transact(txID, fingerprint, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		if itemID != "" {
			inventoryKey := e.key("inventory:" + guildID + ":" + userID + ":" + hashID(itemID))
			encoded, exists := tx.Get(inventoryKey)
			var owned inventoryRecord
			if !exists || json.Unmarshal(encoded, &owned) != nil || owned.ItemID != itemID || owned.Quantity <= 0 {
				return nil, ErrItemNotOwned
			}
		}
		receiptBytes, err := json.Marshal(persistedWardrobe{Fingerprint: fingerprint, Result: result})
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		historyBytes, err := json.Marshal(result)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		mutations := []storage.Mutation{{Key: receiptKey, Value: receiptBytes}, {Key: historyKey, Value: historyBytes}}
		if itemID == "" {
			mutations = append(mutations, storage.Mutation{Key: stateKey, Delete: true})
		} else {
			stateBytes, err := json.Marshal(WardrobeEntry{Slot: slot, ItemID: itemID, Name: allowedName,
				EquippedAt: now, DefinitionVersion: definitionVersion})
			if err != nil {
				return nil, storage.ErrCorrupt
			}
			mutations = append(mutations, storage.Mutation{Key: stateKey, Value: stateBytes})
		}
		return mutations, nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return WardrobeResult{}, ErrIdempotency
	}
	if err != nil {
		return WardrobeResult{}, err
	}
	if receipt.Duplicate {
		encoded, exists, err := e.store.Get(receiptKey)
		if err != nil || !exists {
			return WardrobeResult{}, storage.ErrCorrupt
		}
		var prior persistedWardrobe
		if json.Unmarshal(encoded, &prior) != nil || prior.Fingerprint != fingerprint || prior.Result.GuildID != guildID ||
			prior.Result.UserID != userID || prior.Result.Slot != slot || prior.Result.ItemID != itemID {
			return WardrobeResult{}, ErrIdempotency
		}
		prior.Result.Duplicate = true
		return prior.Result, nil
	}
	return result, nil
}

func validProductName(name string) bool {
	if len(name) == 0 || len(name) > 64 {
		return false
	}
	for i, char := range name {
		allowed := char >= 'A' && char <= 'Z' || char >= 'a' && char <= 'z' ||
			char >= '0' && char <= '9' || strings.ContainsRune(" _-.'!?+", char)
		if !allowed || i == 0 && !(char >= 'A' && char <= 'Z' || char >= 'a' && char <= 'z' || char >= '0' && char <= '9') {
			return false
		}
	}
	return true
}

// Transfer moves a positive integer amount between two wallets in the same
// guild. Both balances, the durable idempotency result, and history entry are
// committed in one storage transaction. The sender and recipient must differ.
func (e *Engine) Transfer(guildID, senderID, recipientID string, amount int64, requestID string) (TransferResult, error) {
	return e.TransferWithVersion(guildID, senderID, recipientID, amount, requestID, 0)
}

// TransferWithVersion persists the command-definition version in the durable
// result so an idempotent replay reports which rule originally committed.
func (e *Engine) TransferWithVersion(guildID, senderID, recipientID string, amount int64, requestID string, definitionVersion uint64) (TransferResult, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(senderID) ||
		!safeID.MatchString(recipientID) || !safeID.MatchString(requestID) || senderID == recipientID || amount <= 0 {
		return TransferResult{}, ErrInvalidRequest
	}
	txID := "transfer:" + hashID(guildID+"\x00"+senderID+"\x00"+requestID)
	if e.scope != "" {
		txID = "transfer:" + hashID(e.scope+"\x00"+guildID+"\x00"+senderID+"\x00"+requestID)
	}
	fingerprint := transferFingerprintScoped(e.scope, guildID, senderID, recipientID, amount)
	receiptKey := e.key("transfer-receipt:" + hashID(txID))
	historyKey := e.key("transfer-history:" + hashID(txID))
	senderKey := e.key("account:" + guildID + ":" + senderID)
	recipientKey := e.key("account:" + guildID + ":" + recipientID)
	now := e.now().UTC().Truncate(time.Millisecond)
	if now.UnixMilli() <= 0 {
		return TransferResult{}, ErrInvalidRequest
	}
	var result TransferResult
	receipt, err := e.store.Transact(txID, fingerprint, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		var sender, recipient account
		if value, exists := tx.Get(senderKey); exists && json.Unmarshal(value, &sender) != nil {
			return nil, storage.ErrCorrupt
		}
		if value, exists := tx.Get(recipientKey); exists && json.Unmarshal(value, &recipient) != nil {
			return nil, storage.ErrCorrupt
		}
		if invalidAccount(sender) || invalidAccount(recipient) {
			return nil, storage.ErrCorrupt
		}
		if sender.Balance < amount {
			return nil, ErrInsufficient
		}
		if recipient.Balance > math.MaxInt64-amount {
			return nil, ErrOverflow
		}
		sender.Balance -= amount
		recipient.Balance += amount
		result = TransferResult{GuildID: guildID, SenderID: senderID, RecipientID: recipientID,
			Amount: amount, SenderBalance: sender.Balance, RecipientBalance: recipient.Balance, TransferredAt: now,
			DefinitionVersion: definitionVersion}
		senderData, err := json.Marshal(sender)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		recipientData, err := json.Marshal(recipient)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		receiptData, err := json.Marshal(persistedTransfer{Fingerprint: fingerprint, Result: result})
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		historyData, err := json.Marshal(result)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		transferID := hashID(txID)
		senderLedger, err := e.ledgerMutations(tx, LedgerEntry{ID: hashID(txID + "\x00" + senderID), GuildID: guildID,
			UserID: senderID, Kind: "transfer", WalletDelta: -amount, WalletBalance: sender.Balance,
			BankBalance: sender.BankBalance, CounterpartyID: recipientID, Reference: transferID, OccurredAt: now})
		if err != nil {
			return nil, err
		}
		recipientLedger, err := e.ledgerMutations(tx, LedgerEntry{ID: hashID(txID + "\x00" + recipientID), GuildID: guildID,
			UserID: recipientID, Kind: "transfer", WalletDelta: amount, WalletBalance: recipient.Balance,
			BankBalance: recipient.BankBalance, CounterpartyID: senderID, Reference: transferID, OccurredAt: now})
		if err != nil {
			return nil, err
		}
		mutations := []storage.Mutation{
			{Key: senderKey, Value: senderData},
			{Key: recipientKey, Value: recipientData},
			{Key: receiptKey, Value: receiptData},
			{Key: historyKey, Value: historyData},
		}
		mutations = append(mutations, senderLedger...)
		mutations = append(mutations, recipientLedger...)
		return mutations, nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return TransferResult{}, ErrIdempotency
	}
	if err != nil {
		return TransferResult{}, err
	}
	if receipt.Duplicate {
		return e.loadDuplicateTransfer(receiptKey, fingerprint)
	}
	return result, nil
}

// AdjustWallet applies one signed, operator-authorized correction to a single
// guild wallet. The account, ledger entry, result history, and idempotency
// receipt commit atomically. A negative amount may not overdraw the wallet.
func (e *Engine) AdjustWallet(guildID, userID, actorID string, amount int64, reason, requestID string) (AdjustmentResult, error) {
	reason = strings.TrimSpace(reason)
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(userID) ||
		!safeID.MatchString(actorID) || !safeID.MatchString(requestID) || amount == 0 || amount == math.MinInt64 ||
		reason == "" || len(reason) > 256 || !utf8.ValidString(reason) || strings.IndexFunc(reason, unicode.IsControl) >= 0 {
		return AdjustmentResult{}, ErrInvalidRequest
	}
	txID := "adjustment:" + hashID(e.scope+"\x00"+guildID+"\x00"+actorID+"\x00"+requestID)
	fingerprintBytes, _ := json.Marshal(struct {
		Operation string `json:"operation"`
		Scope     string `json:"scope"`
		GuildID   string `json:"guild_id"`
		UserID    string `json:"user_id"`
		ActorID   string `json:"actor_id"`
		Amount    int64  `json:"amount"`
		Reason    string `json:"reason"`
	}{"economy.adjust.v1", e.scope, guildID, userID, actorID, amount, reason})
	digest := sha256.Sum256(fingerprintBytes)
	fingerprint := hex.EncodeToString(digest[:])
	receiptKey := e.key("adjustment-receipt:" + hashID(txID))
	historyKey := e.key("adjustment-history:" + hashID(txID))
	accountKey := e.key("account:" + guildID + ":" + userID)
	now := e.now().UTC().Truncate(time.Millisecond)
	if now.UnixMilli() <= 0 {
		return AdjustmentResult{}, ErrInvalidRequest
	}
	var result AdjustmentResult
	receipt, err := e.store.Transact(txID, fingerprint, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		var current account
		if encoded, exists := tx.Get(accountKey); exists && json.Unmarshal(encoded, &current) != nil {
			return nil, storage.ErrCorrupt
		}
		if invalidAccount(current) {
			return nil, storage.ErrCorrupt
		}
		if amount < 0 {
			if current.Balance < -amount {
				return nil, ErrInsufficient
			}
		} else if current.Balance > math.MaxInt64-amount {
			return nil, ErrOverflow
		}
		current.Balance += amount
		result = AdjustmentResult{GuildID: guildID, UserID: userID, ActorID: actorID, Amount: amount,
			Balance: current.Balance, Reason: reason, AdjustedAt: now}
		accountData, err := json.Marshal(current)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		receiptData, err := json.Marshal(persistedAdjustment{Fingerprint: fingerprint, Result: result})
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		ledger, err := e.ledgerMutations(tx, LedgerEntry{ID: hashID(txID), GuildID: guildID, UserID: userID,
			Kind: "adjustment", WalletDelta: amount, WalletBalance: current.Balance, BankBalance: current.BankBalance,
			ActorID: actorID, Reason: reason, Reference: hashID(txID), OccurredAt: now})
		if err != nil {
			return nil, err
		}
		mutations := []storage.Mutation{{Key: accountKey, Value: accountData}, {Key: receiptKey, Value: receiptData},
			{Key: historyKey, Value: receiptData}}
		return append(mutations, ledger...), nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return AdjustmentResult{}, ErrIdempotency
	}
	if err != nil {
		return AdjustmentResult{}, err
	}
	if receipt.Duplicate {
		encoded, exists, err := e.store.Get(receiptKey)
		if err != nil || !exists {
			return AdjustmentResult{}, storage.ErrCorrupt
		}
		var prior persistedAdjustment
		if json.Unmarshal(encoded, &prior) != nil || prior.Fingerprint != fingerprint || prior.Result.GuildID != guildID ||
			prior.Result.UserID != userID || prior.Result.ActorID != actorID || prior.Result.Amount != amount || prior.Result.Reason != reason {
			return AdjustmentResult{}, ErrIdempotency
		}
		prior.Result.Duplicate = true
		return prior.Result, nil
	}
	return result, nil
}

func (e *Engine) loadDuplicateTransfer(receiptKey, fingerprint string) (TransferResult, error) {
	encoded, ok, err := e.store.Get(receiptKey)
	if err != nil {
		return TransferResult{}, err
	}
	if !ok {
		return TransferResult{}, storage.ErrCorrupt
	}
	var prior persistedTransfer
	if json.Unmarshal(encoded, &prior) != nil {
		return TransferResult{}, storage.ErrCorrupt
	}
	if prior.Fingerprint != fingerprint {
		return TransferResult{}, ErrIdempotency
	}
	prior.Result.Duplicate = true
	return prior.Result, nil
}

func invalidAccount(value account) bool {
	return value.Balance < 0 || value.BankBalance < 0 || value.LoanBalance < 0 || value.LastDailyMS < 0 || value.Experience < 0 || value.LastExperienceMS < 0 ||
		(value.LastDailyMS == 0 && value.DailyStreak != 0) ||
		(value.LastDailyMS > 0 && value.DailyStreak == 0) ||
		(value.LastExperienceMS == 0 && value.Experience > 0)
}

// MoveBank atomically deposits from the wallet or withdraws from the bank.
// The account, history, and durable idempotency receipt share one WAL commit.
func (e *Engine) MoveBank(action, guildID, userID string, amount int64, requestID string, definitionVersion uint64) (BankResult, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(userID) ||
		!safeID.MatchString(requestID) || amount <= 0 || definitionVersion == 0 ||
		(action != "deposit" && action != "withdraw") {
		return BankResult{}, ErrInvalidRequest
	}
	txID := "bank:" + hashID(e.scope+"\x00"+guildID+"\x00"+userID+"\x00"+requestID)
	fingerprintBytes, _ := json.Marshal(struct {
		Operation string `json:"operation"`
		Scope     string `json:"scope"`
		Guild     string `json:"guild"`
		User      string `json:"user"`
		Action    string `json:"action"`
		Amount    int64  `json:"amount"`
	}{"economy.bank.v1", e.scope, guildID, userID, action, amount})
	digest := sha256.Sum256(fingerprintBytes)
	fingerprint := hex.EncodeToString(digest[:])
	receiptKey := e.key("bank-receipt:" + hashID(txID))
	historyKey := e.key("bank-history:" + hashID(txID))
	accountKey := e.key("account:" + guildID + ":" + userID)
	now := e.now().UTC().Truncate(time.Millisecond)
	if now.UnixMilli() <= 0 {
		return BankResult{}, ErrInvalidRequest
	}
	var result BankResult
	receipt, err := e.store.Transact(txID, fingerprint, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		var current account
		if encoded, exists := tx.Get(accountKey); exists && json.Unmarshal(encoded, &current) != nil {
			return nil, storage.ErrCorrupt
		}
		if invalidAccount(current) {
			return nil, storage.ErrCorrupt
		}
		if action == "deposit" {
			if current.Balance < amount {
				return nil, ErrInsufficient
			}
			if current.BankBalance > math.MaxInt64-amount {
				return nil, ErrOverflow
			}
			current.Balance -= amount
			current.BankBalance += amount
		} else {
			if current.BankBalance < amount {
				return nil, ErrInsufficient
			}
			if current.Balance > math.MaxInt64-amount {
				return nil, ErrOverflow
			}
			current.BankBalance -= amount
			current.Balance += amount
		}
		result = BankResult{Action: action, GuildID: guildID, UserID: userID, Amount: amount,
			WalletBalance: current.Balance, BankBalance: current.BankBalance, TransactedAt: now,
			DefinitionVersion: definitionVersion}
		accountData, err := json.Marshal(current)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		receiptData, err := json.Marshal(persistedBank{Fingerprint: fingerprint, Result: result})
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		historyData, err := json.Marshal(result)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		walletDelta, bankDelta := -amount, amount
		if action == "withdraw" {
			walletDelta, bankDelta = amount, -amount
		}
		ledger, err := e.ledgerMutations(tx, LedgerEntry{ID: hashID(txID), GuildID: guildID, UserID: userID,
			Kind: "bank", WalletDelta: walletDelta, BankDelta: bankDelta, WalletBalance: current.Balance,
			BankBalance: current.BankBalance, Reference: hashID(txID), OccurredAt: now})
		if err != nil {
			return nil, err
		}
		mutations := []storage.Mutation{{Key: accountKey, Value: accountData}, {Key: receiptKey, Value: receiptData},
			{Key: historyKey, Value: historyData}}
		return append(mutations, ledger...), nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return BankResult{}, ErrIdempotency
	}
	if err != nil {
		return BankResult{}, err
	}
	if receipt.Duplicate {
		encoded, exists, err := e.store.Get(receiptKey)
		if err != nil {
			return BankResult{}, err
		}
		if !exists {
			return BankResult{}, storage.ErrCorrupt
		}
		var prior persistedBank
		if json.Unmarshal(encoded, &prior) != nil || prior.Fingerprint != fingerprint {
			return BankResult{}, storage.ErrCorrupt
		}
		prior.Result.Duplicate = true
		return prior.Result, nil
	}
	return result, nil
}

func transferFingerprint(guild, sender, recipient string, amount int64) string {
	encoded, _ := json.Marshal(struct {
		Operation string `json:"operation"`
		Guild     string `json:"guild"`
		Sender    string `json:"sender"`
		Recipient string `json:"recipient"`
		Amount    int64  `json:"amount"`
	}{"economy-transfer:v1", guild, sender, recipient, amount})
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:])
}

func requestFingerprint(guild, user, operation string) string {
	sum := sha256.Sum256([]byte(operation + "\x00" + guild + "\x00" + user))
	return hex.EncodeToString(sum[:])
}

func requestFingerprintScoped(scope, guild, user, operation string) string {
	if scope == "" {
		return requestFingerprint(guild, user, operation)
	}
	sum := sha256.Sum256([]byte(operation + "\x00" + scope + "\x00" + guild + "\x00" + user))
	return hex.EncodeToString(sum[:])
}

func transferFingerprintScoped(scope, guild, sender, recipient string, amount int64) string {
	if scope == "" {
		return transferFingerprint(guild, sender, recipient, amount)
	}
	encoded, _ := json.Marshal(struct {
		Operation string `json:"operation"`
		Scope     string `json:"scope"`
		Guild     string `json:"guild"`
		Sender    string `json:"sender"`
		Recipient string `json:"recipient"`
		Amount    int64  `json:"amount"`
	}{"economy-transfer:v1", scope, guild, sender, recipient, amount})
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:])
}

func (e *Engine) key(suffix string) string {
	if e.scope == "" {
		return "economy:v1:" + suffix
	}
	return "economy:v1:scope:" + e.scope + ":" + suffix
}

func safeStockScope(scope string) bool {
	return scope == "" || len(scope) <= 64 && strings.HasPrefix(scope, "rotation-v") && safeID.MatchString(scope)
}

func purchaseFingerprint(scope, guild, user, itemID, _ string) string {
	// The rotation generation is selected by the server, not the caller. Keep it
	// out of the request fingerprint so an uncertain purchase replay after a
	// period boundary still resolves to its original committed receipt.
	return requestFingerprintScoped(scope, guild, user, "purchase:v1:"+itemID)
}

func hashID(id string) string {
	sum := sha256.Sum256([]byte(id))
	return hex.EncodeToString(sum[:])
}
