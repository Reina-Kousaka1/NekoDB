// Package command executes versioned, data-driven NekoDB business commands.
package command

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/Reina-Kousaka1/NekoDB/economy"
	"github.com/Reina-Kousaka1/NekoDB/moderation"
	"github.com/Reina-Kousaka1/NekoDB/modmail"
	"github.com/Reina-Kousaka1/NekoDB/protocol/v1"
	"github.com/Reina-Kousaka1/NekoDB/relationship"
	"github.com/Reina-Kousaka1/NekoDB/reminder"
	"github.com/Reina-Kousaka1/NekoDB/social"
	"github.com/Reina-Kousaka1/NekoDB/storage"
	"github.com/Reina-Kousaka1/NekoDB/suggestion"
)

const (
	// KindDaily identifies the compiled daily-reward operation.
	KindDaily = "economy.daily.v1"
	// KindWeekly identifies the compiled weekly-reward operation.
	KindWeekly = "economy.weekly.v1"
	// KindWork identifies the compiled work-reward operation.
	KindWork = "economy.work.v1"
	// KindFishing identifies the compiled weighted fishing-reward operation.
	KindFishing = "economy.fishing.v1"
	// KindMining identifies the compiled weighted mining-reward operation.
	KindMining = "economy.mining.v1"
	// KindCrime identifies a weighted, virtual NekoCoin crime reward.
	KindCrime = "economy.crime.v1"
	// KindRob identifies a guild-scoped, idempotent wallet robbery attempt.
	KindRob = "economy.rob.v1"
	// KindSlots identifies the compiled, wager-backed slots operation.
	KindSlots = "economy.slots.v1"
	// KindCoinflip identifies the compiled, wager-backed coinflip operation.
	KindCoinflip = "economy.coinflip.v1"
	// KindRockPaperScissors identifies the compiled, wager-backed RPS operation.
	KindRockPaperScissors = "economy.rockpaperscissors.v1"
	// KindOpenCrates identifies an atomic inventory crate-opening operation.
	KindOpenCrates = "economy.opencrates.v1"
	// KindStockMarket identifies the guild-scoped virtual stock market.
	KindStockMarket = "economy.stockmarket.v1"
	// KindCrypto identifies a guild-scoped virtual-token exchange using NekoCoins.
	KindCrypto = "economy.crypto.v1"
	// KindBalance identifies the compiled balance-read operation.
	KindBalance = "economy.balance.v1"
	// KindProfile identifies the compiled guild-scoped economy profile read.
	KindProfile = "economy.profile.v1"
	// KindPurchase identifies a catalog-backed atomic wallet purchase.
	KindPurchase = "economy.purchase.v1"
	// KindMarketplace identifies guild-scoped, escrow-backed member listings.
	KindMarketplace = "economy.marketplace.v1"
	// KindInventory identifies a bounded guild-scoped inventory read.
	KindInventory = "economy.inventory.v1"
	// KindExperience identifies an idempotent guild-scoped XP award.
	KindExperience = "economy.experience.v1"
	// KindCareer identifies guild-scoped, idempotent career progression.
	KindCareer = "economy.career.v1"
	// KindTransfer identifies the compiled wallet-transfer operation.
	KindTransfer = "economy.transfer.v1"
	// KindBank identifies a guild-scoped atomic wallet/bank movement.
	KindBank = "economy.bank.v1"
	// KindLoan identifies a guild-scoped atomic virtual-credit facility.
	KindLoan = "economy.loan.v1"
	// KindBounty identifies guild-scoped escrowed task rewards.
	KindBounty = "economy.bounty.v1"
	// KindGiveaway identifies guild-scoped, escrowed random-prize giveaways.
	KindGiveaway = "economy.giveaway.v1"
	// KindUpgrade identifies the guild-scoped work-reward upgrade.
	KindUpgrade = "economy.upgrade.v1"
	// KindCompany identifies a guild-scoped virtual company.
	KindCompany = "economy.company.v1"
	// KindProperty identifies a guild-scoped virtual property asset.
	KindProperty = "economy.property.v1"
	// KindMiningRig identifies a guild-scoped virtual mining simulator.
	KindMiningRig = "economy.mining-rig.v1"
	// KindPrestige identifies a guild-scoped, idempotent XP-reset operation.
	KindPrestige = "economy.prestige.v1"
	// KindAchievements identifies guild-scoped milestone reads and one-time rewards.
	KindAchievements = "economy.achievements.v1"
	// KindModerationCase identifies an immutable guild-scoped case record.
	KindModerationCase = "moderation.case.v1"
	// KindRefund identifies an idempotent reversal of a user's own purchase.
	KindRefund = "economy.refund.v1"
	// KindWardrobe manages bounded, guild-scoped cosmetic equipment.
	KindWardrobe = "boutique.wardrobe.v1"
	// KindFashionCalendar evaluates a configured, read-only local fashion schedule.
	KindFashionCalendar = "boutique.calendar.v1"
	// KindTransformation stores voluntary, temporary cosmetic looks per guild member.
	KindTransformation = "persona.transformation.v1"
	// KindPersonaResponse selects a bounded, data-driven response variant.
	KindPersonaResponse = "persona.response.v1"
	// KindModmailSession manages durable, privacy-minimal Modmail lifecycle state.
	KindModmailSession = "modmail.session.v1"
	// KindModmailTranscript stores explicitly retained, encrypted Modmail content.
	KindModmailTranscript = "modmail.transcript.v1"
	// KindModmailOutbox stores private Modmail delivery payloads in the encrypted
	// store until delivery is resolved or the bounded retention period expires.
	KindModmailOutbox = "modmail.delivery.v1"
	// KindSuggestionOutbox stores bounded, encrypted suggestion deliveries.
	KindSuggestionOutbox = "suggestion.delivery.v1"
	// KindReminder stores durable guild-scoped scheduled member messages.
	KindReminder = "utility.reminder.v1"
	// KindSocial provides consent-gated, guild-scoped social interactions.
	KindSocial = "social.interaction.v1"
	// KindRelationship manages a mutually confirmed guild-scoped relationship.
	KindRelationship   = "social.relationship.v1"
	maxDefinitionBytes = 8 << 10
	// MaxDefinitionBundleCount bounds the number of definitions changed atomically.
	MaxDefinitionBundleCount = 64
	// MaxDefinitionBundleBytes bounds the encoded definition data in one bundle.
	MaxDefinitionBundleBytes = MaxDefinitionBundleCount * maxDefinitionBytes
)

var (
	// ErrInvalid reports a malformed or unsupported command definition or invocation.
	ErrInvalid = errors.New("invalid command definition or invocation")
	// ErrNotFound reports that no definition exists for an application command scope.
	ErrNotFound = errors.New("command definition not found")
	// ErrDisabled reports that the stored command definition is disabled.
	ErrDisabled = errors.New("command is disabled")
	// ErrVersionConflict reports a non-increasing or conflicting definition update.
	ErrVersionConflict = errors.New("command definition version conflicts with stored definition")
)

var identifier = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`)
var entityID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}$`)
var commandName = regexp.MustCompile(`^[a-z][a-z0-9-]{0,31}$`)
var personaLocale = regexp.MustCompile(`^[a-zA-Z]{2,3}(-[a-zA-Z0-9]{2,8}){0,3}$`)
var productID = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,31}$`)
var productName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9 _.'!?+-]{0,63}$`)
var nailColor = regexp.MustCompile(`^#[0-9A-Fa-f]{6}$`)

// Definition describes a supported business operation without executable code.
// Version must increase whenever a stored definition changes.
type Definition struct {
	Name                   string                            `json:"name"`
	Version                uint64                            `json:"version"`
	Kind                   string                            `json:"kind"`
	Enabled                bool                              `json:"enabled"`
	DailyReward            int64                             `json:"daily_reward,omitempty"`
	RewardAmount           int64                             `json:"reward_amount,omitempty"`
	CooldownMS             int64                             `json:"cooldown_ms,omitempty"`
	Products               []Product                         `json:"products,omitempty"`
	Rotation               *CatalogRotation                  `json:"rotation,omitempty"`
	CalendarCommand        string                            `json:"calendar_command,omitempty"`
	Calendar               *FashionCalendar                  `json:"calendar,omitempty"`
	Transformations        []TransformationVariant           `json:"transformations,omitempty"`
	ResponseVariants       []PersonaResponseVariant          `json:"response_variants,omitempty"`
	RewardOutcomes         []RewardOutcome                   `json:"reward_outcomes,omitempty"`
	MaxBet                 int64                             `json:"max_bet,omitempty"`
	RobSuccessBPS          uint16                            `json:"rob_success_bps,omitempty"`
	RobMaxAmount           int64                             `json:"rob_max_amount,omitempty"`
	LoanLimit              int64                             `json:"loan_limit,omitempty"`
	LoanInterestBPS        uint16                            `json:"loan_interest_bps,omitempty"`
	BountyMaxReward        int64                             `json:"bounty_max_reward,omitempty"`
	GiveawayMaxReward      int64                             `json:"giveaway_max_reward,omitempty"`
	UpgradeBaseCost        int64                             `json:"upgrade_base_cost,omitempty"`
	UpgradeCostStep        int64                             `json:"upgrade_cost_step,omitempty"`
	UpgradeMaxLevel        uint16                            `json:"upgrade_max_level,omitempty"`
	UpgradeBonusBPS        uint16                            `json:"upgrade_bonus_bps,omitempty"`
	CompanyFoundingCost    int64                             `json:"company_founding_cost,omitempty"`
	CompanyDailyRevenue    int64                             `json:"company_daily_revenue,omitempty"`
	CompanyUpgradeBaseCost int64                             `json:"company_upgrade_base_cost,omitempty"`
	CompanyUpgradeCostStep int64                             `json:"company_upgrade_cost_step,omitempty"`
	CompanyRevenuePerLevel int64                             `json:"company_revenue_per_level,omitempty"`
	CompanyMaxLevel        uint16                            `json:"company_max_level,omitempty"`
	CompanyAssets          []economy.CompanyAssetDefinition  `json:"company_assets,omitempty"`
	PropertyPurchaseCost   int64                             `json:"property_purchase_cost,omitempty"`
	PropertyDailyIncome    int64                             `json:"property_daily_income,omitempty"`
	PropertyAssets         []economy.PropertyAssetDefinition `json:"property_assets,omitempty"`
	MiningRigPurchaseCost  int64                             `json:"mining_rig_purchase_cost,omitempty"`
	MiningRigPowerCost     int64                             `json:"mining_rig_power_cost,omitempty"`
	MiningRigAssetID       string                            `json:"mining_rig_asset_id,omitempty"`
	MiningRigUnits         int64                             `json:"mining_rig_units,omitempty"`
	PrestigeRequiredLevel  uint64                            `json:"prestige_required_level,omitempty"`
	Achievements           []economy.AchievementDefinition   `json:"achievements,omitempty"`
	StockAssets            []economy.StockDefinition         `json:"stock_assets,omitempty"`
	CryptoAssets           []economy.CryptoDefinition        `json:"crypto_assets,omitempty"`
	SlotSymbols            []economy.SlotSymbol              `json:"slot_symbols,omitempty"`
	CrateID                string                            `json:"crate_id,omitempty"`
	CrateName              string                            `json:"crate_name,omitempty"`
	CrateOutcomes          []economy.CrateOutcome            `json:"crate_outcomes,omitempty"`
	CareerSwitchCooldownMS int64                             `json:"career_switch_cooldown_ms,omitempty"`
	Careers                []CareerTrack                     `json:"careers,omitempty"`
	TranscriptRetentionMS  int64                             `json:"transcript_retention_ms,omitempty"`
	DeliveryRetentionMS    int64                             `json:"delivery_retention_ms,omitempty"`
	SocialCooldownMS       int64                             `json:"social_cooldown_ms,omitempty"`
}

// CareerTrack is a data-only member career with bounded practice actions.
type CareerTrack struct {
	Code    string         `json:"code"`
	Name    string         `json:"name"`
	Actions []CareerAction `json:"actions"`
}

// CareerAction defines the XP, virtual reward, and cooldown for one practice activity.
type CareerAction struct {
	Code           string               `json:"code"`
	Name           string               `json:"name"`
	Experience     int64                `json:"experience"`
	Reward         int64                `json:"reward"`
	CooldownMS     int64                `json:"cooldown_ms"`
	RequiredLevel  uint64               `json:"required_level,omitempty"`
	RequiredItemID string               `json:"required_item_id,omitempty"`
	Prerequisites  []CareerPrerequisite `json:"prerequisites,omitempty"`
}

// CareerPrerequisite identifies a previously completed configured action.
type CareerPrerequisite struct {
	CareerCode string `json:"career_code"`
	ActionCode string `json:"action_code"`
}

// RewardOutcome is one validated, data-only result for a fishing or mining
// reward. Weight is relative to the other outcomes in the same definition.
type RewardOutcome struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	Amount int64  `json:"amount"`
	Weight uint16 `json:"weight"`
}

// Product defines a fixed or stock-dependent catalog entry for a purchase command.
type Product struct {
	ID             string             `json:"id"`
	Name           string             `json:"name"`
	Price          int64              `json:"price"`
	StockLimit     int64              `json:"stock_limit,omitempty"`
	Pricing        *economy.PriceRule `json:"pricing,omitempty"`
	CollectionID   string             `json:"collection_id,omitempty"`
	Slot           string             `json:"slot,omitempty"`
	Category       string             `json:"category,omitempty"`
	NailDesign     *v1.NailDesign     `json:"nail_design,omitempty"`
	PreviewURL     string             `json:"preview_url,omitempty"`
	RotationWeight uint16             `json:"rotation_weight,omitempty"`
}

// CatalogRotation configures a deterministic catalog subset for each UTC window.
type CatalogRotation struct {
	IntervalMS int64 `json:"interval_ms"`
	Count      int   `json:"count"`
}

// TransformationVariant is a safe, data-only cosmetic look choice.
type TransformationVariant struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	Ears   string `json:"ears"`
	Tail   string `json:"tail"`
	Outfit string `json:"outfit"`
}

// PersonaResponseVariant is a validated, data-only response choice. Weight
// affects deterministic selection for a request key; it never runs code.
type PersonaResponseVariant struct {
	ID      string `json:"id"`
	Context string `json:"context"`
	Locale  string `json:"locale,omitempty"`
	Text    string `json:"text"`
	Weight  uint16 `json:"weight"`
}

// CatalogEntry is a configured product with stock availability from one
// consistent guild-scoped store view.
type CatalogEntry struct {
	ID             string         `json:"id"`
	Name           string         `json:"name"`
	Price          int64          `json:"price"`
	StockLimit     int64          `json:"stock_limit,omitempty"`
	RemainingStock int64          `json:"remaining_stock,omitempty"`
	CollectionID   string         `json:"collection_id,omitempty"`
	Slot           string         `json:"slot,omitempty"`
	Category       string         `json:"category,omitempty"`
	NailDesign     *v1.NailDesign `json:"nail_design,omitempty"`
	PreviewURL     string         `json:"preview_url,omitempty"`
}

// Invocation contains identifiers already authenticated and authorized by the
// protocol server. Mutation idempotency uses IdempotencyKey, not RequestID.
type Invocation struct {
	ApplicationID              string
	Namespace                  string
	Name                       string
	GuildID                    string
	UserID                     string
	RecipientID                string
	ItemID                     string
	ListingID                  string
	MarketplaceCursor          string
	MarketplaceAction          string
	StockAction                string
	CryptoAction               string
	UpgradeAction              string
	CompanyAction              string
	CompanyName                string
	CompanyID                  string
	PropertyAction             string
	PropertyID                 string
	MiningRigAction            string
	PrestigeAction             string
	AchievementAction          string
	AchievementID              string
	Quantity                   int64
	Slot                       string
	PresetAction               string
	PresetName                 string
	TransformationAction       string
	PurchaseReference          string
	BankAction                 string
	LoanAction                 string
	BountyAction               string
	BountyID                   string
	BountyDescription          string
	GiveawayAction             string
	GiveawayID                 string
	GiveawayTitle              string
	Amount                     int64
	ModerationAction           string
	ModerationPhase            string
	ModerationOutcome          string
	ModerationCaseNumber       uint64
	TargetID                   string
	Reason                     string
	DurationMS                 int64
	PurgeLimit                 int
	ModmailAction              string
	ModmailMessageID           string
	ModmailDirection           string
	ModmailContent             string
	ModmailGeneration          uint64
	ModmailCursor              string
	ModmailDelivery            *modmail.DeliveryMessage
	ModmailClaimID             string
	ModmailChannelID           string
	ModmailChannelMessageID    string
	SuggestionAction           string
	SuggestionMessageID        string
	SuggestionDelivery         *suggestion.Message
	SuggestionClaimID          string
	SuggestionDiscordMessageID string
	SuggestionLimit            int
	TranscriptLimit            int
	ReminderAction             string
	ReminderID                 string
	ReminderText               string
	ReminderDueAt              time.Time
	ReminderClaimID            string
	ReminderLimit              int
	ResponseContext            string
	ResponseLocale             string
	SelectionKey               string
	SocialAction               string
	RelationshipAction         string
	CareerAction               string
	CareerCode                 string
	CareerActivity             string
	IdempotencyKey             string
}

// Result is a typed result for one executed command definition.
type Result struct {
	Name                 string                           `json:"name"`
	DefinitionVersion    uint64                           `json:"definition_version"`
	Kind                 string                           `json:"kind"`
	Duplicate            bool                             `json:"duplicate,omitempty"`
	Daily                *economy.DailyResult             `json:"daily,omitempty"`
	Balance              *int64                           `json:"balance,omitempty"`
	Transfer             *economy.TransferResult          `json:"transfer,omitempty"`
	Rob                  *economy.RobResult               `json:"rob,omitempty"`
	StockMarket          *economy.StockResult             `json:"stock_market,omitempty"`
	CryptoMarket         *economy.CryptoResult            `json:"crypto_market,omitempty"`
	Bank                 *economy.BankResult              `json:"bank,omitempty"`
	Loan                 *economy.LoanResult              `json:"loan,omitempty"`
	Bounty               *economy.BountyResult            `json:"bounty,omitempty"`
	Giveaway             *economy.GiveawayResult          `json:"giveaway,omitempty"`
	Upgrade              *economy.UpgradeResult           `json:"upgrade,omitempty"`
	Company              *economy.CompanyResult           `json:"company,omitempty"`
	Property             *economy.PropertyResult          `json:"property,omitempty"`
	PropertyPortfolio    *economy.PropertyPortfolioResult `json:"property_portfolio,omitempty"`
	CompanyPortfolio     *economy.CompanyPortfolioResult  `json:"company_portfolio,omitempty"`
	MiningRig            *economy.MiningRigResult         `json:"mining_rig,omitempty"`
	Prestige             *economy.PrestigeResult          `json:"prestige,omitempty"`
	Achievements         *economy.AchievementResult       `json:"achievements,omitempty"`
	Reward               *economy.RewardResult            `json:"reward,omitempty"`
	Slots                *economy.SlotsResult             `json:"slots,omitempty"`
	Coinflip             *economy.CoinflipResult          `json:"coinflip,omitempty"`
	RockPaperScissors    *economy.RPSResult               `json:"rockpaperscissors,omitempty"`
	CrateOpen            *economy.OpenCratesResult        `json:"crate_open,omitempty"`
	Profile              *economy.Profile                 `json:"profile,omitempty"`
	Purchase             *economy.PurchaseResult          `json:"purchase,omitempty"`
	MarketListings       []economy.MarketListing          `json:"market_listings,omitempty"`
	MarketCursor         string                           `json:"market_cursor,omitempty"`
	MarketMore           bool                             `json:"market_more,omitempty"`
	MarketListing        *economy.MarketListingResult     `json:"market_listing,omitempty"`
	MarketPurchase       *economy.MarketPurchaseResult    `json:"market_purchase,omitempty"`
	Refund               *economy.RefundResult            `json:"refund,omitempty"`
	Inventory            []economy.InventoryEntry         `json:"inventory,omitempty"`
	Catalog              []CatalogEntry                   `json:"catalog,omitempty"`
	Experience           *economy.ExperienceResult        `json:"experience,omitempty"`
	ModerationCase       *moderation.Case                 `json:"moderation_case,omitempty"`
	Wardrobe             []economy.WardrobeEntry          `json:"wardrobe,omitempty"`
	WardrobeChange       *economy.WardrobeResult          `json:"wardrobe_change,omitempty"`
	WardrobePresets      []economy.WardrobePreset         `json:"wardrobe_presets,omitempty"`
	WardrobePreset       *economy.WardrobePresetResult    `json:"wardrobe_preset,omitempty"`
	ActiveCollection     *ActiveCollection                `json:"active_collection,omitempty"`
	Transformation       *economy.Transformation          `json:"transformation,omitempty"`
	TransformationActive bool                             `json:"transformation_active,omitempty"`
	ModmailSession       *modmail.Session                 `json:"modmail_session,omitempty"`
	ModmailTranscript    *modmail.TranscriptPage          `json:"modmail_transcript,omitempty"`
	ModmailDelivery      *modmail.DeliveryItem            `json:"modmail_delivery,omitempty"`
	TranscriptPruned     int                              `json:"transcript_pruned,omitempty"`
	ModmailAffected      int                              `json:"modmail_affected,omitempty"`
	SuggestionDelivery   *suggestion.Item                 `json:"suggestion_delivery,omitempty"`
	SuggestionAffected   int                              `json:"suggestion_affected,omitempty"`
	SocialConsent        *social.ConsentResult            `json:"social_consent,omitempty"`
	SocialAction         *social.ActionResult             `json:"social_action,omitempty"`
	Relationship         *relationship.Result             `json:"relationship,omitempty"`
	PersonaResponse      string                           `json:"persona_response,omitempty"`
	CareerProfile        *economy.CareerProfile           `json:"career_profile,omitempty"`
	Career               *economy.CareerResult            `json:"career,omitempty"`
	Reminder             *reminder.Item                   `json:"reminder,omitempty"`
	Reminders            []reminder.Item                  `json:"reminders,omitempty"`
	ReminderAffected     int                              `json:"reminder_affected,omitempty"`
}

// Engine stores command definitions and delegates execution only to its
// compiled, typed allowlist of business operations.
type Engine struct {
	store       *storage.Store
	mu          sync.RWMutex
	now         func() time.Time
	randomBelow func(uint32) (uint32, error)
}

func New(store *storage.Store) (*Engine, error) {
	if store == nil {
		return nil, ErrInvalid
	}
	return &Engine{store: store, now: time.Now, randomBelow: secureRandomBelow}, nil
}

func secureRandomBelow(limit uint32) (uint32, error) {
	if limit == 0 {
		return 0, ErrInvalid
	}
	value, err := rand.Int(rand.Reader, new(big.Int).SetUint64(uint64(limit)))
	if err != nil {
		return 0, err
	}
	return uint32(value.Uint64()), nil
}

// ValidateDefinition checks the supported data-only command schema.
func ValidateDefinition(definition Definition) error {
	if !commandName.MatchString(definition.Name) || definition.Version == 0 {
		return ErrInvalid
	}
	if definition.Kind != KindModmailTranscript && definition.TranscriptRetentionMS != 0 {
		return ErrInvalid
	}
	if definition.Kind != KindPurchase && definition.Rotation != nil {
		return ErrInvalid
	}
	if definition.Kind != KindPurchase {
		for _, product := range definition.Products {
			if product.RotationWeight != 0 {
				return ErrInvalid
			}
		}
	}
	if definition.Kind != KindModmailOutbox && definition.Kind != KindSuggestionOutbox && definition.DeliveryRetentionMS != 0 {
		return ErrInvalid
	}
	if definition.Kind != KindSocial && definition.SocialCooldownMS != 0 {
		return ErrInvalid
	}
	if definition.Kind != KindCareer && (definition.CareerSwitchCooldownMS != 0 || len(definition.Careers) != 0) {
		return ErrInvalid
	}
	if definition.CalendarCommand != "" && (definition.Kind != KindPurchase || !commandName.MatchString(definition.CalendarCommand) ||
		definition.CalendarCommand == definition.Name) {
		return ErrInvalid
	}
	if definition.Kind != KindFashionCalendar && definition.Calendar != nil {
		return ErrInvalid
	}
	if definition.Kind != KindTransformation && len(definition.Transformations) != 0 {
		return ErrInvalid
	}
	if definition.Kind != KindPersonaResponse && len(definition.ResponseVariants) != 0 {
		return ErrInvalid
	}
	if definition.Kind != KindFishing && definition.Kind != KindMining && definition.Kind != KindCrime && len(definition.RewardOutcomes) != 0 {
		return ErrInvalid
	}
	if definition.Kind != KindSlots && definition.Kind != KindCoinflip && definition.Kind != KindRockPaperScissors && (definition.MaxBet != 0 || len(definition.SlotSymbols) != 0) {
		return ErrInvalid
	}
	if definition.Kind != KindSlots && len(definition.SlotSymbols) != 0 {
		return ErrInvalid
	}
	if definition.Kind != KindOpenCrates && (definition.CrateID != "" || definition.CrateName != "" || len(definition.CrateOutcomes) != 0) {
		return ErrInvalid
	}
	if definition.Kind != KindRob && (definition.RobSuccessBPS != 0 || definition.RobMaxAmount != 0) {
		return ErrInvalid
	}
	if definition.Kind != KindStockMarket && len(definition.StockAssets) != 0 {
		return ErrInvalid
	}
	if definition.Kind != KindCrypto && len(definition.CryptoAssets) != 0 {
		return ErrInvalid
	}
	if definition.Kind != KindLoan && (definition.LoanLimit != 0 || definition.LoanInterestBPS != 0) {
		return ErrInvalid
	}
	if definition.Kind != KindBounty && definition.BountyMaxReward != 0 {
		return ErrInvalid
	}
	if definition.Kind != KindGiveaway && definition.GiveawayMaxReward != 0 {
		return ErrInvalid
	}
	if definition.Kind != KindUpgrade && (definition.UpgradeBaseCost != 0 || definition.UpgradeCostStep != 0 ||
		definition.UpgradeMaxLevel != 0 || definition.UpgradeBonusBPS != 0) {
		return ErrInvalid
	}
	if definition.Kind != KindCompany && (definition.CompanyFoundingCost != 0 || definition.CompanyDailyRevenue != 0 || len(definition.CompanyAssets) != 0 ||
		definition.CompanyUpgradeBaseCost != 0 || definition.CompanyUpgradeCostStep != 0 ||
		definition.CompanyRevenuePerLevel != 0 || definition.CompanyMaxLevel != 0) {
		return ErrInvalid
	}
	if definition.Kind != KindProperty && (definition.PropertyPurchaseCost != 0 || definition.PropertyDailyIncome != 0 || len(definition.PropertyAssets) != 0) {
		return ErrInvalid
	}
	if definition.Kind != KindMiningRig && (definition.MiningRigPurchaseCost != 0 || definition.MiningRigPowerCost != 0 ||
		definition.MiningRigAssetID != "" || definition.MiningRigUnits != 0) {
		return ErrInvalid
	}
	if definition.Kind != KindPrestige && definition.PrestigeRequiredLevel != 0 {
		return ErrInvalid
	}
	if definition.Kind != KindAchievements && len(definition.Achievements) != 0 {
		return ErrInvalid
	}
	switch definition.Kind {
	case KindDaily:
		if definition.DailyReward <= 0 || definition.RewardAmount != 0 || len(definition.Products) != 0 || definition.CooldownMS < 1 ||
			definition.CooldownMS > int64((365*24*time.Hour)/time.Millisecond) {
			return ErrInvalid
		}
	case KindWeekly, KindWork:
		if definition.DailyReward != 0 || definition.RewardAmount <= 0 || len(definition.Products) != 0 || definition.CooldownMS < 1 ||
			definition.CooldownMS > int64((365*24*time.Hour)/time.Millisecond) {
			return ErrInvalid
		}
	case KindFishing, KindMining, KindCrime:
		if definition.DailyReward != 0 || definition.RewardAmount != 0 || len(definition.Products) != 0 || definition.CooldownMS < 1 ||
			definition.CooldownMS > int64((365*24*time.Hour)/time.Millisecond) || len(definition.RewardOutcomes) == 0 || len(definition.RewardOutcomes) > 32 {
			return ErrInvalid
		}
		seen := make(map[string]struct{}, len(definition.RewardOutcomes))
		var totalWeight uint32
		for _, outcome := range definition.RewardOutcomes {
			if !productID.MatchString(outcome.ID) || !validProductName(outcome.Name) || outcome.Amount <= 0 || outcome.Weight == 0 {
				return ErrInvalid
			}
			if _, exists := seen[outcome.ID]; exists {
				return ErrInvalid
			}
			seen[outcome.ID] = struct{}{}
			totalWeight += uint32(outcome.Weight)
			if totalWeight > 65_535 {
				return ErrInvalid
			}
		}
	case KindRob:
		if definition.DailyReward != 0 || definition.RewardAmount != 0 || len(definition.Products) != 0 ||
			len(definition.RewardOutcomes) != 0 || definition.CooldownMS < 1 ||
			definition.CooldownMS > int64((365*24*time.Hour)/time.Millisecond) ||
			definition.RobSuccessBPS == 0 || definition.RobSuccessBPS > 10_000 || definition.RobMaxAmount <= 0 {
			return ErrInvalid
		}
	case KindStockMarket:
		if definition.DailyReward != 0 || definition.RewardAmount != 0 || definition.CooldownMS != 0 ||
			definition.MaxBet != 0 || len(definition.SlotSymbols) != 0 || len(definition.RewardOutcomes) != 0 ||
			definition.RobSuccessBPS != 0 || definition.RobMaxAmount != 0 || len(definition.Products) != 0 ||
			!economy.ValidateStockDefinitions(definition.StockAssets) {
			return ErrInvalid
		}
	case KindCrypto:
		if definition.DailyReward != 0 || definition.RewardAmount != 0 || definition.CooldownMS != 0 ||
			definition.MaxBet != 0 || len(definition.SlotSymbols) != 0 || len(definition.RewardOutcomes) != 0 ||
			len(definition.Products) != 0 || !economy.ValidateCryptoDefinitions(definition.CryptoAssets) {
			return ErrInvalid
		}
	case KindLoan:
		if definition.CalendarCommand != "" || definition.Calendar != nil || definition.DailyReward != 0 || definition.RewardAmount != 0 ||
			definition.CooldownMS != 0 || len(definition.Products) != 0 || definition.LoanLimit <= 0 || definition.LoanInterestBPS > 10_000 {
			return ErrInvalid
		}
	case KindBounty:
		if definition.DailyReward != 0 || definition.RewardAmount != 0 || definition.CooldownMS != 0 ||
			len(definition.Products) != 0 || len(definition.RewardOutcomes) != 0 || definition.BountyMaxReward < 1 ||
			definition.BountyMaxReward > 1_000_000_000 {
			return ErrInvalid
		}
	case KindGiveaway:
		if definition.DailyReward != 0 || definition.RewardAmount != 0 || definition.CooldownMS != 0 ||
			len(definition.Products) != 0 || definition.GiveawayMaxReward < 1 || definition.GiveawayMaxReward > 1_000_000_000 {
			return ErrInvalid
		}
	case KindUpgrade:
		if definition.Name != "upgrade" || definition.DailyReward != 0 || definition.RewardAmount != 0 || definition.CooldownMS != 0 ||
			len(definition.Products) != 0 || economy.ValidateWorkUpgradeConfig(economy.WorkUpgradeConfig{
			BaseCost: definition.UpgradeBaseCost, CostStep: definition.UpgradeCostStep,
			MaxLevel: definition.UpgradeMaxLevel, BonusPerLevelBPS: definition.UpgradeBonusBPS,
			DefinitionVersion: definition.Version,
		}) != nil {
			return ErrInvalid
		}
	case KindCompany:
		if definition.Name != "firma" || definition.DailyReward != 0 || definition.RewardAmount != 0 || definition.CooldownMS != 0 ||
			len(definition.Products) != 0 || !validCompanyDefinition(definition) {
			return ErrInvalid
		}
	case KindProperty:
		if definition.Name != "immobilie" || definition.DailyReward != 0 || definition.RewardAmount != 0 || definition.CooldownMS != 0 ||
			len(definition.Products) != 0 || !validPropertyDefinition(definition) {
			return ErrInvalid
		}
	case KindMiningRig:
		if definition.Name != "rig" || definition.DailyReward != 0 || definition.RewardAmount != 0 || definition.CooldownMS != 0 ||
			len(definition.Products) != 0 || definition.MiningRigPurchaseCost <= 0 || definition.MiningRigPurchaseCost > 1_000_000_000 ||
			definition.MiningRigPowerCost <= 0 || definition.MiningRigPowerCost > 1_000_000_000 ||
			!productID.MatchString(definition.MiningRigAssetID) || definition.MiningRigUnits <= 0 || definition.MiningRigUnits > 1_000_000_000 {
			return ErrInvalid
		}
	case KindPrestige:
		if definition.Name != "prestige" || definition.DailyReward != 0 || definition.RewardAmount != 0 || definition.CooldownMS != 0 ||
			len(definition.Products) != 0 || definition.PrestigeRequiredLevel < 2 || definition.PrestigeRequiredLevel > 1_000_000 {
			return ErrInvalid
		}
	case KindAchievements:
		if definition.Name != "achievements" || definition.DailyReward != 0 || definition.RewardAmount != 0 ||
			definition.CooldownMS != 0 || len(definition.Products) != 0 || !economy.ValidateAchievementDefinitions(definition.Achievements) {
			return ErrInvalid
		}
	case KindSlots:
		if definition.DailyReward != 0 || definition.RewardAmount != 0 || len(definition.Products) != 0 || len(definition.RewardOutcomes) != 0 ||
			definition.CooldownMS < int64(time.Second/time.Millisecond) || definition.CooldownMS > int64((365*24*time.Hour)/time.Millisecond) {
			return ErrInvalid
		}
		if economy.ValidateSlotsConfig(economy.SlotsConfig{MaxBet: definition.MaxBet,
			Cooldown: time.Duration(definition.CooldownMS) * time.Millisecond, DefinitionVersion: definition.Version,
			Symbols: definition.SlotSymbols, SelectSymbols: func() ([3]string, error) { return [3]string{}, nil }}) != nil {
			return ErrInvalid
		}
	case KindCoinflip:
		if definition.Name != "coinflip" || definition.DailyReward != 0 || definition.RewardAmount != 0 ||
			len(definition.Products) != 0 || len(definition.RewardOutcomes) != 0 || definition.CooldownMS < int64(time.Second/time.Millisecond) ||
			definition.CooldownMS > int64((365*24*time.Hour)/time.Millisecond) ||
			economy.ValidateCoinflipConfig(economy.CoinflipConfig{MaxBet: definition.MaxBet,
				Cooldown: time.Duration(definition.CooldownMS) * time.Millisecond, DefinitionVersion: definition.Version,
				SelectSide: func() (string, error) { return "heads", nil }}) != nil {
			return ErrInvalid
		}
	case KindRockPaperScissors:
		if definition.Name != "rockpaperscissors" || definition.DailyReward != 0 || definition.RewardAmount != 0 ||
			len(definition.Products) != 0 || len(definition.RewardOutcomes) != 0 || definition.CooldownMS < int64(time.Second/time.Millisecond) ||
			definition.CooldownMS > int64((365*24*time.Hour)/time.Millisecond) ||
			economy.ValidateRPSConfig(economy.RPSConfig{MaxBet: definition.MaxBet,
				Cooldown: time.Duration(definition.CooldownMS) * time.Millisecond, DefinitionVersion: definition.Version,
				SelectMove: func() (string, error) { return "rock", nil }}) != nil {
			return ErrInvalid
		}
	case KindOpenCrates:
		if definition.DailyReward != 0 || definition.RewardAmount != 0 || len(definition.Products) != 0 ||
			len(definition.RewardOutcomes) != 0 || definition.MaxBet != 0 || len(definition.SlotSymbols) != 0 ||
			definition.CooldownMS < int64(time.Second/time.Millisecond) ||
			definition.CooldownMS > int64((365*24*time.Hour)/time.Millisecond) {
			return ErrInvalid
		}
		if economy.ValidateCratesConfig(economy.CratesConfig{CrateID: definition.CrateID, CrateName: definition.CrateName,
			Cooldown: time.Duration(definition.CooldownMS) * time.Millisecond, DefinitionVersion: definition.Version,
			Outcomes: definition.CrateOutcomes, SelectOutcome: func() (economy.CrateOutcome, error) { return economy.CrateOutcome{}, nil }}) != nil {
			return ErrInvalid
		}
	case KindExperience:
		if definition.DailyReward != 0 || definition.RewardAmount <= 0 || len(definition.Products) != 0 || definition.CooldownMS < int64(time.Minute/time.Millisecond) ||
			definition.CooldownMS > int64((365*24*time.Hour)/time.Millisecond) {
			return ErrInvalid
		}
	case KindCareer:
		if definition.DailyReward != 0 || definition.RewardAmount != 0 || definition.CooldownMS != 0 ||
			len(definition.Products) != 0 || len(definition.Careers) == 0 || len(definition.Careers) > 3 ||
			definition.CareerSwitchCooldownMS < int64(time.Minute/time.Millisecond) ||
			definition.CareerSwitchCooldownMS > int64((365*24*time.Hour)/time.Millisecond) {
			return ErrInvalid
		}
		seenTracks := make(map[string]struct{}, len(definition.Careers))
		config := economy.CareerConfig{DefinitionVersion: definition.Version,
			SwitchCooldown: time.Duration(definition.CareerSwitchCooldownMS) * time.Millisecond,
			Tracks:         make([]economy.CareerTrackConfig, len(definition.Careers))}
		for i, track := range definition.Careers {
			if !productID.MatchString(track.Code) || !validProductName(track.Name) || len(track.Actions) == 0 || len(track.Actions) > 8 {
				return ErrInvalid
			}
			if _, exists := seenTracks[track.Code]; exists {
				return ErrInvalid
			}
			seenTracks[track.Code] = struct{}{}
			config.Tracks[i] = economy.CareerTrackConfig{Code: track.Code, Name: track.Name,
				Actions: make([]economy.CareerActionConfig, len(track.Actions))}
			seenActions := make(map[string]struct{}, len(track.Actions))
			for j, action := range track.Actions {
				if !productID.MatchString(action.Code) || !validProductName(action.Name) || action.Experience <= 0 || action.Reward < 0 || action.RequiredLevel > 1_000_000 ||
					(action.RequiredItemID != "" && !productID.MatchString(action.RequiredItemID)) ||
					action.CooldownMS < int64(time.Minute/time.Millisecond) ||
					action.CooldownMS > int64((365*24*time.Hour)/time.Millisecond) {
					return ErrInvalid
				}
				if _, exists := seenActions[action.Code]; exists {
					return ErrInvalid
				}
				seenActions[action.Code] = struct{}{}
				prerequisites := make([]economy.CareerPrerequisite, len(action.Prerequisites))
				for k, prerequisite := range action.Prerequisites {
					prerequisites[k] = economy.CareerPrerequisite{CareerCode: prerequisite.CareerCode, ActionCode: prerequisite.ActionCode}
				}
				config.Tracks[i].Actions[j] = economy.CareerActionConfig{Code: action.Code, Name: action.Name,
					Experience: action.Experience, Reward: action.Reward, Cooldown: time.Duration(action.CooldownMS) * time.Millisecond,
					RequiredLevel: action.RequiredLevel, RequiredItemID: action.RequiredItemID,
					Prerequisites: prerequisites}
			}
		}
		if economy.ValidateCareerConfig(config) != nil {
			return ErrInvalid
		}
	case KindPurchase:
		if definition.DailyReward != 0 || definition.RewardAmount != 0 || definition.CooldownMS != 0 ||
			len(definition.Products) == 0 || len(definition.Products) > 64 {
			return ErrInvalid
		}
		seen := make(map[string]struct{}, len(definition.Products))
		if definition.Rotation != nil && (definition.Rotation.IntervalMS < int64(time.Hour/time.Millisecond) ||
			definition.Rotation.IntervalMS > int64((7*24*time.Hour)/time.Millisecond) || definition.Rotation.Count < 1 ||
			definition.Rotation.Count > 30 || definition.Rotation.Count > len(definition.Products)) {
			return ErrInvalid
		}
		hasExclusiveProduct := false
		for _, product := range definition.Products {
			if !productID.MatchString(product.ID) || !validProductName(product.Name) ||
				!economy.ValidatePurchasePricing(product.Price, product.StockLimit, product.Pricing) ||
				(product.CollectionID != "" && !productID.MatchString(product.CollectionID)) ||
				product.StockLimit < 0 || product.StockLimit > economy.MaxCatalogStockLimit || product.Slot != "" ||
				!validProductCategory(product.Category, product.NailDesign) || !v1.ValidCatalogPreviewURL(product.PreviewURL) ||
				(definition.Rotation == nil && product.RotationWeight != 0) || product.RotationWeight > 1000 {
				return ErrInvalid
			}
			if _, exists := seen[product.ID]; exists {
				return ErrInvalid
			}
			seen[product.ID] = struct{}{}
			hasExclusiveProduct = hasExclusiveProduct || product.CollectionID != ""
		}
		if hasExclusiveProduct != (definition.CalendarCommand != "") {
			return ErrInvalid
		}
	case KindMarketplace:
		if definition.Rotation != nil || definition.CalendarCommand != "" || definition.Calendar != nil || definition.DailyReward != 0 || definition.RewardAmount != 0 ||
			definition.CooldownMS != 0 || len(definition.Products) == 0 || len(definition.Products) > 64 {
			return ErrInvalid
		}
		seen := make(map[string]struct{}, len(definition.Products))
		for _, product := range definition.Products {
			if !productID.MatchString(product.ID) || !validProductName(product.Name) || product.Price != 0 || product.StockLimit != 0 ||
				product.Pricing != nil || product.CollectionID != "" || product.Slot != "" || product.Category != "" ||
				product.NailDesign != nil || product.PreviewURL != "" {
				return ErrInvalid
			}
			if _, exists := seen[product.ID]; exists {
				return ErrInvalid
			}
			seen[product.ID] = struct{}{}
		}
	case KindWardrobe:
		if definition.CalendarCommand != "" || definition.DailyReward != 0 || definition.RewardAmount != 0 || definition.CooldownMS != 0 ||
			len(definition.Products) == 0 || len(definition.Products) > 64 {
			return ErrInvalid
		}
		seen := make(map[string]struct{}, len(definition.Products))
		for _, product := range definition.Products {
			if !productID.MatchString(product.ID) || !validProductName(product.Name) || product.Price != 0 ||
				product.StockLimit != 0 || !economy.ValidWardrobeSlot(product.Slot) || product.Category != "" || product.NailDesign != nil {
				return ErrInvalid
			}
			if _, exists := seen[product.ID]; exists {
				return ErrInvalid
			}
			seen[product.ID] = struct{}{}
		}
	case KindInventory, KindRefund:
		if definition.CalendarCommand != "" || definition.DailyReward != 0 || definition.RewardAmount != 0 || definition.CooldownMS != 0 || len(definition.Products) != 0 {
			return ErrInvalid
		}
	case KindBalance, KindProfile, KindTransfer, KindBank:
		if definition.CalendarCommand != "" || definition.DailyReward != 0 || definition.RewardAmount != 0 || definition.CooldownMS != 0 || len(definition.Products) != 0 {
			return ErrInvalid
		}
	case KindModerationCase:
		if definition.CalendarCommand != "" || definition.DailyReward != 0 || definition.RewardAmount != 0 || definition.CooldownMS != 0 || len(definition.Products) != 0 {
			return ErrInvalid
		}
	case KindFashionCalendar:
		if definition.CalendarCommand != "" || definition.DailyReward != 0 || definition.RewardAmount != 0 || definition.CooldownMS != 0 || len(definition.Products) != 0 ||
			definition.Calendar == nil || definition.Calendar.Validate() != nil {
			return ErrInvalid
		}
	case KindTransformation:
		if definition.CalendarCommand != "" || definition.Calendar != nil || definition.DailyReward != 0 || definition.RewardAmount != 0 ||
			definition.CooldownMS != 0 || len(definition.Products) != 0 || len(definition.Transformations) == 0 || len(definition.Transformations) > 32 {
			return ErrInvalid
		}
		seen := make(map[string]struct{}, len(definition.Transformations))
		for _, variant := range definition.Transformations {
			if !productID.MatchString(variant.ID) || !validProductName(variant.Name) || !productID.MatchString(variant.Ears) ||
				!productID.MatchString(variant.Tail) || !productID.MatchString(variant.Outfit) {
				return ErrInvalid
			}
			if _, exists := seen[variant.ID]; exists {
				return ErrInvalid
			}
			seen[variant.ID] = struct{}{}
		}
	case KindPersonaResponse:
		if definition.CalendarCommand != "" || definition.Calendar != nil || definition.DailyReward != 0 || definition.RewardAmount != 0 ||
			definition.CooldownMS != 0 || len(definition.Products) != 0 || len(definition.ResponseVariants) == 0 || len(definition.ResponseVariants) > 16 {
			return ErrInvalid
		}
		seen := make(map[string]struct{}, len(definition.ResponseVariants))
		weights := make(map[string]uint32)
		for _, variant := range definition.ResponseVariants {
			text := strings.TrimSpace(variant.Text)
			lower := strings.ToLower(text)
			if !productID.MatchString(variant.ID) || !commandName.MatchString(variant.Context) ||
				(len(variant.Locale) > 35 || (variant.Locale != "" && !personaLocale.MatchString(variant.Locale))) || variant.Weight == 0 ||
				len(text) == 0 || len(text) > 320 || !utf8.ValidString(text) || text != variant.Text ||
				strings.Contains(lower, "@everyone") || strings.Contains(lower, "@here") || strings.Contains(text, "<@") ||
				strings.IndexFunc(text, unicode.IsControl) >= 0 {
				return ErrInvalid
			}
			if _, exists := seen[variant.ID]; exists {
				return ErrInvalid
			}
			seen[variant.ID] = struct{}{}
			weightKey := variant.Context + "\x00" + strings.ToLower(variant.Locale)
			weights[weightKey] += uint32(variant.Weight)
			if weights[weightKey] > 65_535 {
				return ErrInvalid
			}
		}
	case KindSocial:
		if definition.CalendarCommand != "" || definition.Calendar != nil || definition.DailyReward != 0 || definition.RewardAmount != 0 ||
			len(definition.Products) != 0 || len(definition.Transformations) != 0 || definition.SocialCooldownMS < int64(time.Second/time.Millisecond) ||
			definition.SocialCooldownMS > int64((24*time.Hour)/time.Millisecond) {
			return ErrInvalid
		}
	case KindRelationship:
		if definition.CalendarCommand != "" || definition.Calendar != nil || definition.DailyReward != 0 || definition.RewardAmount != 0 ||
			definition.CooldownMS != 0 || len(definition.Products) != 0 || len(definition.Transformations) != 0 ||
			definition.SocialCooldownMS != 0 {
			return ErrInvalid
		}
	case KindModmailSession:
		if definition.CalendarCommand != "" || definition.Calendar != nil || definition.DailyReward != 0 || definition.RewardAmount != 0 ||
			definition.CooldownMS != 0 || len(definition.Products) != 0 || len(definition.Transformations) != 0 || definition.TranscriptRetentionMS != 0 {
			return ErrInvalid
		}
	case KindModmailTranscript:
		if definition.CalendarCommand != "" || definition.Calendar != nil || definition.DailyReward != 0 || definition.RewardAmount != 0 ||
			definition.CooldownMS != 0 || len(definition.Products) != 0 || len(definition.Transformations) != 0 ||
			definition.TranscriptRetentionMS < int64(modmail.MinTranscriptRetention/time.Millisecond) ||
			definition.TranscriptRetentionMS > int64(modmail.MaxTranscriptRetention/time.Millisecond) {
			return ErrInvalid
		}
	case KindModmailOutbox:
		if definition.CalendarCommand != "" || definition.Calendar != nil || definition.DailyReward != 0 || definition.RewardAmount != 0 ||
			definition.CooldownMS != 0 || len(definition.Products) != 0 || len(definition.Transformations) != 0 || definition.TranscriptRetentionMS != 0 ||
			(definition.DeliveryRetentionMS != 0 && (definition.DeliveryRetentionMS < int64(modmail.MinOutboxRetention/time.Millisecond) ||
				definition.DeliveryRetentionMS > int64(modmail.MaxOutboxRetention/time.Millisecond))) {
			return ErrInvalid
		}
	case KindSuggestionOutbox:
		if definition.CalendarCommand != "" || definition.Calendar != nil || definition.DailyReward != 0 || definition.RewardAmount != 0 ||
			definition.CooldownMS != 0 || len(definition.Products) != 0 || len(definition.Transformations) != 0 || definition.TranscriptRetentionMS != 0 ||
			(definition.DeliveryRetentionMS != 0 && (definition.DeliveryRetentionMS < int64(suggestion.MinRetention/time.Millisecond) ||
				definition.DeliveryRetentionMS > int64(suggestion.MaxRetention/time.Millisecond))) {
			return ErrInvalid
		}
	case KindReminder:
		if definition.CalendarCommand != "" || definition.Calendar != nil || definition.DailyReward != 0 || definition.RewardAmount != 0 ||
			definition.CooldownMS != 0 || len(definition.Products) != 0 || len(definition.Transformations) != 0 ||
			definition.TranscriptRetentionMS != 0 || definition.DeliveryRetentionMS != 0 {
			return ErrInvalid
		}
	default:
		return ErrInvalid
	}
	return nil
}

func validCompanyDefinition(definition Definition) bool {
	legacyConfigured := definition.CompanyFoundingCost > 0 && definition.CompanyFoundingCost <= 1_000_000_000 &&
		definition.CompanyDailyRevenue > 0 && definition.CompanyDailyRevenue <= 1_000_000_000 &&
		len(definition.CompanyAssets) == 0 && validCompanyUpgradeDefinition(definition)
	legacyUnset := definition.CompanyFoundingCost == 0 && definition.CompanyDailyRevenue == 0 &&
		definition.CompanyUpgradeBaseCost == 0 && definition.CompanyUpgradeCostStep == 0 &&
		definition.CompanyRevenuePerLevel == 0 && definition.CompanyMaxLevel == 0
	portfolioConfigured := len(definition.CompanyAssets) > 0 && legacyUnset &&
		economy.ValidateCompanyPortfolioConfig(economy.CompanyPortfolioConfig{DefinitionVersion: definition.Version,
			Assets: definition.CompanyAssets}) == nil
	return legacyConfigured || portfolioConfigured
}

func validCompanyUpgradeDefinition(definition Definition) bool {
	allUnset := definition.CompanyUpgradeBaseCost == 0 && definition.CompanyUpgradeCostStep == 0 &&
		definition.CompanyRevenuePerLevel == 0 && definition.CompanyMaxLevel == 0
	configured := definition.CompanyUpgradeBaseCost > 0 && definition.CompanyUpgradeBaseCost <= 1_000_000_000 &&
		definition.CompanyUpgradeCostStep >= 0 && definition.CompanyUpgradeCostStep <= 1_000_000_000 &&
		definition.CompanyRevenuePerLevel > 0 && definition.CompanyRevenuePerLevel <= 1_000_000_000 &&
		definition.CompanyMaxLevel > 0 && definition.CompanyMaxLevel <= 50 &&
		(definition.CompanyUpgradeCostStep == 0 || int64(definition.CompanyMaxLevel-1) <=
			(1_000_000_000-definition.CompanyUpgradeBaseCost)/definition.CompanyUpgradeCostStep)
	return allUnset || configured
}

func validPropertyDefinition(definition Definition) bool {
	legacyUnset := definition.PropertyPurchaseCost == 0 && definition.PropertyDailyIncome == 0
	legacyConfigured := definition.PropertyPurchaseCost > 0 && definition.PropertyPurchaseCost <= 1_000_000_000 &&
		definition.PropertyDailyIncome > 0 && definition.PropertyDailyIncome <= 1_000_000_000
	portfolioConfigured := len(definition.PropertyAssets) > 0 && economy.ValidatePropertyPortfolioConfig(economy.PropertyPortfolioConfig{
		DefinitionVersion: definition.Version, Assets: definition.PropertyAssets,
	}) == nil
	return (legacyConfigured && len(definition.PropertyAssets) == 0) || (portfolioConfigured && (legacyConfigured || legacyUnset))
}

func validProductCategory(category string, nails *v1.NailDesign) bool {
	if category == "" {
		return nails == nil
	}
	if category != "nails" || nails == nil || len(nails.Colors) == 0 || len(nails.Colors) > 4 ||
		!validNailEnum(nails.Shape, "almond", "coffin", "oval", "square", "stiletto") ||
		!validNailEnum(nails.Length, "short", "medium", "long") || !validProductName(nails.Design) ||
		!validNailEnum(nails.Finish, "glossy", "matte", "chrome", "pearl", "cat-eye", "french") ||
		!validNailEnum(nails.Rarity, "common", "uncommon", "rare", "epic", "legendary") ||
		(nails.Season != "" && !validNailEnum(nails.Season, "spring", "summer", "autumn", "winter")) {
		return false
	}
	for _, color := range nails.Colors {
		if !nailColor.MatchString(color) {
			return false
		}
	}
	return true
}

func selectPersonaResponse(definition Definition, invocation Invocation) (string, bool) {
	locale := strings.ToLower(strings.TrimSpace(invocation.ResponseLocale))
	baseLocale := locale
	if separator := strings.IndexByte(baseLocale, '-'); separator >= 0 {
		baseLocale = baseLocale[:separator]
	}
	selectedLocale := ""
	foundLocale := false
	for _, candidate := range []string{locale, baseLocale, ""} {
		for _, variant := range definition.ResponseVariants {
			if variant.Context == invocation.ResponseContext && strings.EqualFold(variant.Locale, candidate) {
				selectedLocale, foundLocale = candidate, true
				break
			}
		}
		if foundLocale {
			break
		}
	}
	if !foundLocale {
		return "", false
	}
	variants := make([]PersonaResponseVariant, 0, len(definition.ResponseVariants))
	var total uint64
	for _, variant := range definition.ResponseVariants {
		if variant.Context == invocation.ResponseContext && strings.EqualFold(variant.Locale, selectedLocale) {
			variants = append(variants, variant)
			total += uint64(variant.Weight)
		}
	}
	if total == 0 {
		return "", false
	}
	selection := sha256.Sum256([]byte(invocation.ApplicationID + "\x00" + invocation.Namespace + "\x00" +
		invocation.GuildID + "\x00" + invocation.Name + "\x00" + invocation.ResponseContext + "\x00" + selectedLocale + "\x00" +
		invocation.SelectionKey + "\x00" + fmt.Sprint(definition.Version)))
	choice := binary.BigEndian.Uint64(selection[:8]) % total
	for _, variant := range variants {
		weight := uint64(variant.Weight)
		if choice < weight {
			return variant.Text, true
		}
		choice -= weight
	}
	return "", false
}

func selectRewardOutcome(engine *Engine, outcomes []RewardOutcome) (RewardOutcome, error) {
	var total uint32
	for _, outcome := range outcomes {
		total += uint32(outcome.Weight)
	}
	if total == 0 || engine == nil || engine.randomBelow == nil {
		return RewardOutcome{}, ErrInvalid
	}
	selection, err := engine.randomBelow(total)
	if err != nil {
		return RewardOutcome{}, err
	}
	if selection >= total {
		return RewardOutcome{}, ErrInvalid
	}
	for _, outcome := range outcomes {
		weight := uint32(outcome.Weight)
		if selection < weight {
			return outcome, nil
		}
		selection -= weight
	}
	return RewardOutcome{}, ErrInvalid
}

func selectCrateOutcome(engine *Engine, outcomes []economy.CrateOutcome) (economy.CrateOutcome, error) {
	var total uint32
	for _, outcome := range outcomes {
		total += uint32(outcome.Weight)
	}
	if total == 0 || engine == nil || engine.randomBelow == nil {
		return economy.CrateOutcome{}, ErrInvalid
	}
	selection, err := engine.randomBelow(total)
	if err != nil {
		return economy.CrateOutcome{}, err
	}
	if selection >= total {
		return economy.CrateOutcome{}, ErrInvalid
	}
	for _, outcome := range outcomes {
		weight := uint32(outcome.Weight)
		if selection < weight {
			return outcome, nil
		}
		selection -= weight
	}
	return economy.CrateOutcome{}, ErrInvalid
}

func selectSlotsSymbols(engine *Engine, symbols []economy.SlotSymbol) ([3]string, error) {
	var selected [3]string
	var total uint32
	for _, symbol := range symbols {
		total += uint32(symbol.Weight)
	}
	if total == 0 || engine == nil || engine.randomBelow == nil {
		return selected, ErrInvalid
	}
	for reel := range selected {
		value, err := engine.randomBelow(total)
		if err != nil {
			return [3]string{}, err
		}
		for _, symbol := range symbols {
			if value < uint32(symbol.Weight) {
				selected[reel] = symbol.ID
				break
			}
			value -= uint32(symbol.Weight)
		}
		if selected[reel] == "" {
			return [3]string{}, ErrInvalid
		}
	}
	return selected, nil
}

func selectCoinflipSide(engine *Engine) (string, error) {
	if engine == nil || engine.randomBelow == nil {
		return "", ErrInvalid
	}
	selection, err := engine.randomBelow(2)
	if err != nil {
		return "", err
	}
	if selection >= 2 {
		return "", ErrInvalid
	}
	return []string{"heads", "tails"}[selection], nil
}

func selectRPSMove(engine *Engine) (string, error) {
	if engine == nil || engine.randomBelow == nil {
		return "", ErrInvalid
	}
	selection, err := engine.randomBelow(3)
	if err != nil {
		return "", err
	}
	if selection >= 3 {
		return "", ErrInvalid
	}
	return []string{"rock", "paper", "scissors"}[selection], nil
}

func validNailEnum(value string, allowed ...string) bool {
	for _, candidate := range allowed {
		if value == candidate {
			return true
		}
	}
	return false
}

func validProductName(name string) bool {
	return productName.MatchString(name)
}

// PutDefinition persists a versioned definition in the authenticated
// application's namespace. Repeating the same version and content is safe;
// changing content requires a larger version.
func (e *Engine) PutDefinition(applicationID, namespace string, definition Definition) (bool, error) {
	if e == nil || e.store == nil || !identifier.MatchString(applicationID) ||
		!identifier.MatchString(namespace) || ValidateDefinition(definition) != nil {
		return false, ErrInvalid
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	encoded, err := json.Marshal(definition)
	if err != nil || len(encoded) > maxDefinitionBytes {
		return false, ErrInvalid
	}
	key := definitionKey(applicationID, namespace, definition.Name)
	fingerprint := sha256.Sum256(encoded)
	versionToken := fmt.Sprintf("%d", definition.Version)
	txID := "command-definition:" + hash(applicationID+"\x00"+namespace+"\x00"+definition.Name+"\x00"+versionToken)
	var duplicate bool
	receipt, err := e.store.Transact(txID, hex.EncodeToString(fingerprint[:]), func(tx storage.ReadTx) ([]storage.Mutation, error) {
		priorBytes, exists := tx.Get(key)
		if exists {
			prior, decodeErr := decodeDefinition(priorBytes)
			if decodeErr != nil {
				return nil, storage.ErrCorrupt
			}
			if definition.Version < prior.Version {
				return nil, ErrVersionConflict
			}
			if definition.Version == prior.Version {
				if bytes.Equal(priorBytes, encoded) {
					duplicate = true
					return []storage.Mutation{{Key: key, Value: encoded}}, nil
				}
				return nil, ErrVersionConflict
			}
		}
		return []storage.Mutation{{Key: key, Value: encoded}}, nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return false, ErrVersionConflict
	}
	if err != nil {
		return false, err
	}
	return duplicate || receipt.Duplicate, nil
}

// PutDefinitions validates and stores a bounded set of definitions atomically.
// Repeating an identical bundle is idempotent; any version conflict rejects the
// entire bundle without changing any definition.
func (e *Engine) PutDefinitions(applicationID, namespace string, definitions []Definition) (bool, error) {
	if e == nil || e.store == nil || !identifier.MatchString(applicationID) ||
		!identifier.MatchString(namespace) || len(definitions) == 0 || len(definitions) > MaxDefinitionBundleCount {
		return false, ErrInvalid
	}

	ordered := append([]Definition(nil), definitions...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].Name < ordered[j].Name })
	encoded := make([][]byte, len(ordered))
	totalBytes := 0
	for index, definition := range ordered {
		if ValidateDefinition(definition) != nil ||
			(index > 0 && ordered[index-1].Name == definition.Name) {
			return false, ErrInvalid
		}
		value, err := json.Marshal(definition)
		if err != nil || len(value) > maxDefinitionBytes || len(value) > MaxDefinitionBundleBytes-totalBytes {
			return false, ErrInvalid
		}
		encoded[index] = value
		totalBytes += len(value)
	}
	canonical, err := json.Marshal(ordered)
	if err != nil || len(canonical) > MaxDefinitionBundleBytes {
		return false, ErrInvalid
	}
	fingerprint := sha256.Sum256(canonical)
	fingerprintHex := hex.EncodeToString(fingerprint[:])
	txID := "command-bundle:" + hash(applicationID+"\x00"+namespace+"\x00"+fingerprintHex)

	e.mu.Lock()
	defer e.mu.Unlock()
	allUnchanged := true
	mutations := make([]storage.Mutation, len(ordered))
	for index, definition := range ordered {
		mutations[index] = storage.Mutation{Key: definitionKey(applicationID, namespace, definition.Name), Value: encoded[index]}
	}
	receipt, err := e.store.Transact(txID, fingerprintHex, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		unchanged := true
		for index, definition := range ordered {
			priorBytes, exists := tx.Get(mutations[index].Key)
			if !exists {
				unchanged = false
				continue
			}
			prior, decodeErr := decodeDefinition(priorBytes)
			if decodeErr != nil {
				return nil, storage.ErrCorrupt
			}
			if definition.Version < prior.Version ||
				(definition.Version == prior.Version && !bytes.Equal(priorBytes, encoded[index])) {
				return nil, ErrVersionConflict
			}
			if definition.Version > prior.Version {
				unchanged = false
			}
		}
		allUnchanged = unchanged
		return mutations, nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return false, ErrVersionConflict
	}
	if err != nil {
		return false, err
	}
	return allUnchanged || receipt.Duplicate, nil
}

// Definition reads and validates the current stored definition.
func (e *Engine) Definition(applicationID, namespace, name string) (Definition, bool, error) {
	if e == nil || e.store == nil || !identifier.MatchString(applicationID) ||
		!identifier.MatchString(namespace) || !commandName.MatchString(name) {
		return Definition{}, false, ErrInvalid
	}
	encoded, found, err := e.store.Get(definitionKey(applicationID, namespace, name))
	if err != nil || !found {
		return Definition{}, found, err
	}
	definition, err := decodeDefinition(encoded)
	if err != nil || definition.Name != name {
		return Definition{}, false, storage.ErrCorrupt
	}
	return definition, true, nil
}

// Execute runs one supported command and returns the definition version used.
func (e *Engine) Execute(invocation Invocation) (Result, error) {
	if e == nil || e.store == nil || !identifier.MatchString(invocation.ApplicationID) ||
		!identifier.MatchString(invocation.Namespace) || !commandName.MatchString(invocation.Name) ||
		!entityID.MatchString(invocation.GuildID) || !entityID.MatchString(invocation.UserID) {
		return Result{}, ErrInvalid
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	definition, found, err := e.Definition(invocation.ApplicationID, invocation.Namespace, invocation.Name)
	if err != nil {
		return Result{}, err
	}
	if !found {
		return Result{}, ErrNotFound
	}
	if !definition.Enabled {
		return Result{}, ErrDisabled
	}
	if definition.Kind != KindWardrobe && definition.Kind != KindTransformation && (invocation.Slot != "" || invocation.PresetAction != "" || invocation.PresetName != "") {
		return Result{}, ErrInvalid
	}
	if definition.Kind != KindTransformation && invocation.TransformationAction != "" {
		return Result{}, ErrInvalid
	}
	if definition.Kind != KindSocial && invocation.SocialAction != "" {
		return Result{}, ErrInvalid
	}
	if definition.Kind != KindRelationship && invocation.RelationshipAction != "" {
		return Result{}, ErrInvalid
	}
	if definition.Kind != KindCareer && (invocation.CareerAction != "" || invocation.CareerCode != "" || invocation.CareerActivity != "") {
		return Result{}, ErrInvalid
	}
	if definition.Kind != KindStockMarket && invocation.StockAction != "" {
		return Result{}, ErrInvalid
	}
	if definition.Kind != KindCrypto && invocation.CryptoAction != "" {
		return Result{}, ErrInvalid
	}
	if definition.Kind != KindUpgrade && invocation.UpgradeAction != "" {
		return Result{}, ErrInvalid
	}
	if definition.Kind != KindCompany && (invocation.CompanyAction != "" || invocation.CompanyName != "" || invocation.CompanyID != "") {
		return Result{}, ErrInvalid
	}
	if definition.Kind != KindProperty && (invocation.PropertyAction != "" || invocation.PropertyID != "") {
		return Result{}, ErrInvalid
	}
	if definition.Kind != KindMiningRig && invocation.MiningRigAction != "" {
		return Result{}, ErrInvalid
	}
	if definition.Kind != KindPrestige && invocation.PrestigeAction != "" {
		return Result{}, ErrInvalid
	}
	if definition.Kind != KindAchievements && (invocation.AchievementAction != "" || invocation.AchievementID != "") {
		return Result{}, ErrInvalid
	}
	if definition.Kind != KindPersonaResponse && (invocation.ResponseContext != "" || invocation.ResponseLocale != "" || invocation.SelectionKey != "") {
		return Result{}, ErrInvalid
	}
	if definition.Kind != KindModerationCase && (invocation.ModerationAction != "" || invocation.ModerationPhase != "" ||
		invocation.ModerationOutcome != "" || invocation.ModerationCaseNumber != 0 || invocation.TargetID != "" || invocation.Reason != "" || invocation.DurationMS != 0 || invocation.PurgeLimit != 0) {
		return Result{}, ErrInvalid
	}
	if definition.Kind != KindModmailSession && definition.Kind != KindModmailTranscript && definition.Kind != KindModmailOutbox && (invocation.ModmailAction != "" ||
		invocation.ModmailMessageID != "" || invocation.ModmailDirection != "" || invocation.ModmailContent != "" ||
		invocation.ModmailGeneration != 0 || invocation.ModmailCursor != "" || invocation.TranscriptLimit != 0) {
		return Result{}, ErrInvalid
	}
	if definition.Kind != KindModmailOutbox && (invocation.ModmailDelivery != nil || invocation.ModmailClaimID != "" ||
		invocation.ModmailChannelID != "" || invocation.ModmailChannelMessageID != "") {
		return Result{}, ErrInvalid
	}
	if definition.Kind != KindSuggestionOutbox && (invocation.SuggestionAction != "" || invocation.SuggestionMessageID != "" ||
		invocation.SuggestionDelivery != nil || invocation.SuggestionClaimID != "" || invocation.SuggestionDiscordMessageID != "" || invocation.SuggestionLimit != 0) {
		return Result{}, ErrInvalid
	}
	if definition.Kind != KindReminder && (invocation.ReminderAction != "" || invocation.ReminderID != "" || invocation.ReminderText != "" ||
		!invocation.ReminderDueAt.IsZero() || invocation.ReminderClaimID != "" || invocation.ReminderLimit != 0) {
		return Result{}, ErrInvalid
	}
	if definition.Kind == KindReminder && (invocation.ReminderAction != "" && invocation.ReminderAction != "create" && invocation.ReminderAction != "list" &&
		invocation.ReminderAction != "cancel" && invocation.ReminderAction != "claim" && invocation.ReminderAction != "delivered" &&
		invocation.ReminderAction != "unknown" && invocation.ReminderAction != "release" && invocation.ReminderAction != "recover" && invocation.ReminderAction != "prune") {
		return Result{}, ErrInvalid
	}
	if definition.Kind != KindRefund && invocation.PurchaseReference != "" {
		return Result{}, ErrInvalid
	}
	if definition.Kind != KindBank && invocation.BankAction != "" {
		return Result{}, ErrInvalid
	}
	if definition.Kind != KindLoan && invocation.LoanAction != "" {
		return Result{}, ErrInvalid
	}
	if definition.Kind != KindBounty && (invocation.BountyAction != "" || invocation.BountyID != "" || invocation.BountyDescription != "") {
		return Result{}, ErrInvalid
	}
	if definition.Kind != KindGiveaway && (invocation.GiveawayAction != "" || invocation.GiveawayID != "" || invocation.GiveawayTitle != "") {
		return Result{}, ErrInvalid
	}
	if definition.Kind != KindMarketplace && definition.Kind != KindOpenCrates && definition.Kind != KindStockMarket && definition.Kind != KindCrypto && (invocation.MarketplaceAction != "" || invocation.ListingID != "" ||
		invocation.MarketplaceCursor != "" || invocation.Quantity != 0) {
		return Result{}, ErrInvalid
	}
	if definition.Kind != KindOpenCrates && definition.Kind != KindMarketplace && definition.Kind != KindStockMarket && definition.Kind != KindCrypto && invocation.Quantity != 0 {
		return Result{}, ErrInvalid
	}
	result := Result{Name: definition.Name, DefinitionVersion: definition.Version, Kind: definition.Kind}
	activeCollectionID := ""
	if definition.Kind == KindPurchase && definition.CalendarCommand != "" {
		calendarDefinition, exists, err := e.Definition(invocation.ApplicationID, invocation.Namespace, definition.CalendarCommand)
		if err != nil {
			return Result{}, err
		}
		if !exists || !calendarDefinition.Enabled || calendarDefinition.Kind != KindFashionCalendar || calendarDefinition.Calendar == nil {
			return Result{}, ErrInvalid
		}
		active, err := calendarDefinition.Calendar.EvaluateForGuild(e.now(), invocation.GuildID)
		if err != nil {
			return Result{}, err
		}
		activeCollectionID = active.CollectionID
	}
	visibleProducts, rotationScope, err := selectCatalogProducts(definition, invocation.ApplicationID, invocation.Namespace,
		invocation.GuildID, e.now(), activeCollectionID)
	if err != nil {
		return Result{}, err
	}
	dailyConfig := economy.DailyConfig{Reward: 1, Cooldown: time.Millisecond, DefinitionVersion: definition.Version}
	if definition.Kind == KindDaily {
		dailyConfig = economy.DailyConfig{Reward: definition.DailyReward, Cooldown: time.Duration(definition.CooldownMS) * time.Millisecond,
			DefinitionVersion: definition.Version}
	}
	economyEngine, err := economy.NewScopedWithClock(e.store, dailyConfig, invocation.ApplicationID+"\x00"+invocation.Namespace, e.now)
	if err != nil {
		return Result{}, err
	}
	switch definition.Kind {
	case KindPersonaResponse:
		if invocation.ResponseContext == "" || !commandName.MatchString(invocation.ResponseContext) ||
			(len(invocation.ResponseLocale) > 35 || (invocation.ResponseLocale != "" && !personaLocale.MatchString(invocation.ResponseLocale))) ||
			!entityID.MatchString(invocation.SelectionKey) || invocation.RecipientID != "" || invocation.ItemID != "" ||
			invocation.Amount != 0 || invocation.IdempotencyKey != "" {
			return Result{}, ErrInvalid
		}
		response, ok := selectPersonaResponse(definition, invocation)
		if !ok {
			return Result{}, ErrInvalid
		}
		result.PersonaResponse = response
	case KindDaily:
		if invocation.RecipientID != "" || invocation.ItemID != "" || invocation.Amount != 0 || invocation.IdempotencyKey == "" {
			return Result{}, ErrInvalid
		}
		daily, err := economyEngine.ClaimDaily(invocation.GuildID, invocation.UserID, invocation.IdempotencyKey)
		if err != nil {
			return Result{}, err
		}
		result.DefinitionVersion = daily.DefinitionVersion
		result.Duplicate, result.Daily = daily.Duplicate, &daily
	case KindBalance:
		if invocation.RecipientID != "" || invocation.ItemID != "" || invocation.Amount != 0 || invocation.IdempotencyKey != "" {
			return Result{}, ErrInvalid
		}
		balance, err := economyEngine.Balance(invocation.GuildID, invocation.UserID)
		if err != nil {
			return Result{}, err
		}
		result.Balance = &balance
	case KindProfile:
		if invocation.RecipientID != "" || invocation.ItemID != "" || invocation.Amount != 0 || invocation.IdempotencyKey != "" {
			return Result{}, ErrInvalid
		}
		profile, err := economyEngine.GetProfile(invocation.GuildID, invocation.UserID)
		if err != nil {
			return Result{}, err
		}
		result.Profile = &profile
	case KindInventory:
		if invocation.RecipientID != "" || invocation.ItemID != "" || invocation.Amount != 0 || invocation.IdempotencyKey != "" {
			return Result{}, ErrInvalid
		}
		inventory, err := economyEngine.Inventory(invocation.GuildID, invocation.UserID)
		if err != nil {
			return Result{}, err
		}
		result.Inventory = inventory
	case KindWardrobe:
		if invocation.RecipientID != "" || invocation.Amount != 0 || invocation.PurchaseReference != "" ||
			invocation.BankAction != "" {
			return Result{}, ErrInvalid
		}
		if invocation.PresetAction != "" {
			if invocation.Slot != "" || invocation.ItemID != "" || invocation.RecipientID != "" || invocation.Amount != 0 {
				return Result{}, ErrInvalid
			}
			switch invocation.PresetAction {
			case "list":
				if invocation.PresetName != "" || invocation.IdempotencyKey != "" {
					return Result{}, ErrInvalid
				}
				result.WardrobePresets, err = economyEngine.ListWardrobePresets(invocation.GuildID, invocation.UserID)
			case "save":
				if !safePresetName(invocation.PresetName) || !identifier.MatchString(invocation.IdempotencyKey) {
					return Result{}, ErrInvalid
				}
				var change economy.WardrobePresetResult
				change, err = economyEngine.SaveWardrobePreset(invocation.GuildID, invocation.UserID, invocation.PresetName, invocation.IdempotencyKey)
				result.Duplicate, result.WardrobePreset = change.Duplicate, &change
			case "delete":
				if !safePresetName(invocation.PresetName) || !identifier.MatchString(invocation.IdempotencyKey) {
					return Result{}, ErrInvalid
				}
				var change economy.WardrobePresetResult
				change, err = economyEngine.DeleteWardrobePreset(invocation.GuildID, invocation.UserID, invocation.PresetName, invocation.IdempotencyKey)
				result.Duplicate, result.WardrobePreset = change.Duplicate, &change
			case "apply":
				if !safePresetName(invocation.PresetName) || !identifier.MatchString(invocation.IdempotencyKey) {
					return Result{}, ErrInvalid
				}
				allowed := make([]economy.WardrobeEntry, len(definition.Products))
				for i, product := range definition.Products {
					allowed[i] = economy.WardrobeEntry{Slot: product.Slot, ItemID: product.ID, Name: product.Name}
				}
				var change economy.WardrobePresetResult
				change, err = economyEngine.ApplyWardrobePreset(invocation.GuildID, invocation.UserID, invocation.PresetName,
					invocation.IdempotencyKey, allowed, definition.Version)
				result.Duplicate, result.WardrobePreset = change.Duplicate, &change
			default:
				return Result{}, ErrInvalid
			}
			if err != nil {
				return Result{}, err
			}
			break
		}
		if invocation.PresetName != "" {
			return Result{}, ErrInvalid
		}
		if invocation.Slot == "" {
			if invocation.IdempotencyKey != "" || invocation.ItemID != "" {
				return Result{}, ErrInvalid
			}
			result.Wardrobe, err = economyEngine.Wardrobe(invocation.GuildID, invocation.UserID)
			if err != nil {
				return Result{}, err
			}
			break
		}
		if !economy.ValidWardrobeSlot(invocation.Slot) || !identifier.MatchString(invocation.IdempotencyKey) {
			return Result{}, ErrInvalid
		}
		allowedSlot := false
		itemName := ""
		for _, product := range definition.Products {
			if product.Slot == invocation.Slot {
				allowedSlot = true
			}
			if product.ID == invocation.ItemID && product.Slot == invocation.Slot {
				itemName = product.Name
			}
		}
		if invocation.ItemID != "" && (itemName == "" || !allowedSlot) {
			return Result{}, economy.ErrItemNotFound
		}
		change, err := economyEngine.SetWardrobeSlot(invocation.GuildID, invocation.UserID, invocation.Slot,
			invocation.ItemID, itemName, invocation.IdempotencyKey, definition.Version)
		if err != nil {
			return Result{}, err
		}
		result.Duplicate, result.WardrobeChange = change.Duplicate, &change
	case KindFashionCalendar:
		if invocation.RecipientID != "" || invocation.ItemID != "" || invocation.Slot != "" || invocation.PresetAction != "" ||
			invocation.PresetName != "" || invocation.PurchaseReference != "" || invocation.BankAction != "" ||
			invocation.Amount != 0 || invocation.IdempotencyKey != "" {
			return Result{}, ErrInvalid
		}
		active, err := definition.Calendar.EvaluateForGuild(e.now(), invocation.GuildID)
		if err != nil {
			return Result{}, err
		}
		result.ActiveCollection = &active
	case KindTransformation:
		if invocation.RecipientID != "" || invocation.ItemID != "" || invocation.Slot != "" || invocation.PresetAction != "" ||
			invocation.PurchaseReference != "" || invocation.BankAction != "" || invocation.Amount != 0 || invocation.TransformationAction == "" {
			return Result{}, ErrInvalid
		}
		switch invocation.TransformationAction {
		case "profile":
			if invocation.PresetName != "" || invocation.IdempotencyKey != "" {
				return Result{}, ErrInvalid
			}
			state, active, stateErr := economyEngine.GetTransformation(invocation.GuildID, invocation.UserID)
			if stateErr != nil {
				return Result{}, stateErr
			}
			if active {
				result.Transformation, result.TransformationActive = &state, true
			}
		case "restore":
			if invocation.PresetName != "" || !identifier.MatchString(invocation.IdempotencyKey) {
				return Result{}, ErrInvalid
			}
			fresh, clearErr := economyEngine.ClearTransformation(invocation.GuildID, invocation.UserID, invocation.IdempotencyKey)
			if clearErr != nil {
				return Result{}, clearErr
			}
			result.Duplicate = !fresh
		case "set":
			if !identifier.MatchString(invocation.IdempotencyKey) || invocation.PresetName == "" {
				return Result{}, ErrInvalid
			}
			var selected *TransformationVariant
			for i := range definition.Transformations {
				if definition.Transformations[i].ID == invocation.PresetName {
					selected = &definition.Transformations[i]
					break
				}
			}
			if selected == nil {
				return Result{}, ErrInvalid
			}
			change, setErr := economyEngine.SetTransformation(invocation.GuildID, invocation.UserID, selected.ID,
				selected.Ears, selected.Tail, selected.Outfit, invocation.IdempotencyKey, time.Hour)
			if setErr != nil {
				return Result{}, setErr
			}
			result.Duplicate = change.Duplicate
			if e.now().Before(change.Transformation.ExpiresAt) {
				result.Transformation, result.TransformationActive = &change.Transformation, true
			}
		default:
			return Result{}, ErrInvalid
		}
	case KindExperience:
		if invocation.RecipientID != "" || invocation.ItemID != "" || invocation.Amount != 0 || invocation.IdempotencyKey == "" {
			return Result{}, ErrInvalid
		}
		award, err := economyEngine.AwardExperience(invocation.GuildID, invocation.UserID, invocation.IdempotencyKey,
			economy.RewardConfig{Amount: definition.RewardAmount,
				Cooldown:          time.Duration(definition.CooldownMS) * time.Millisecond,
				DefinitionVersion: definition.Version})
		if err != nil {
			return Result{}, err
		}
		result.DefinitionVersion = award.DefinitionVersion
		result.Duplicate, result.Experience = award.Duplicate, &award
	case KindCareer:
		if invocation.RecipientID != "" || invocation.ItemID != "" || invocation.Amount != 0 || invocation.BankAction != "" ||
			invocation.CareerAction == "" {
			return Result{}, ErrInvalid
		}
		config := economy.CareerConfig{DefinitionVersion: definition.Version,
			SwitchCooldown: time.Duration(definition.CareerSwitchCooldownMS) * time.Millisecond,
			Tracks:         make([]economy.CareerTrackConfig, len(definition.Careers))}
		for i, track := range definition.Careers {
			config.Tracks[i] = economy.CareerTrackConfig{Code: track.Code, Name: track.Name,
				Actions: make([]economy.CareerActionConfig, len(track.Actions))}
			for j, action := range track.Actions {
				prerequisites := make([]economy.CareerPrerequisite, len(action.Prerequisites))
				for k, prerequisite := range action.Prerequisites {
					prerequisites[k] = economy.CareerPrerequisite{CareerCode: prerequisite.CareerCode, ActionCode: prerequisite.ActionCode}
				}
				config.Tracks[i].Actions[j] = economy.CareerActionConfig{Code: action.Code, Name: action.Name,
					Experience: action.Experience, Reward: action.Reward, Cooldown: time.Duration(action.CooldownMS) * time.Millisecond,
					RequiredLevel: action.RequiredLevel, RequiredItemID: action.RequiredItemID,
					Prerequisites: prerequisites}
			}
		}
		switch invocation.CareerAction {
		case "profile":
			if invocation.CareerCode != "" || invocation.CareerActivity != "" || invocation.IdempotencyKey != "" {
				return Result{}, ErrInvalid
			}
			profile, profileErr := economyEngine.CareerSnapshot(invocation.GuildID, invocation.UserID, config)
			if profileErr != nil {
				return Result{}, profileErr
			}
			result.CareerProfile = &profile
		case "select":
			if !productID.MatchString(invocation.CareerCode) || invocation.CareerActivity != "" ||
				!identifier.MatchString(invocation.IdempotencyKey) {
				return Result{}, ErrInvalid
			}
			selected, selectErr := economyEngine.SelectCareer(invocation.GuildID, invocation.UserID, invocation.CareerCode,
				invocation.IdempotencyKey, config)
			if selectErr != nil {
				return Result{}, selectErr
			}
			result.Duplicate, result.Career = selected.Duplicate, &selected
		case "practice":
			if invocation.CareerCode != "" || !productID.MatchString(invocation.CareerActivity) ||
				!identifier.MatchString(invocation.IdempotencyKey) {
				return Result{}, ErrInvalid
			}
			practice, practiceErr := economyEngine.PracticeCareer(invocation.GuildID, invocation.UserID, invocation.CareerActivity,
				invocation.IdempotencyKey, config)
			if practiceErr != nil {
				return Result{}, practiceErr
			}
			result.Duplicate, result.Career = practice.Duplicate, &practice
		default:
			return Result{}, ErrInvalid
		}
	case KindPurchase:
		if invocation.RecipientID != "" || invocation.Amount != 0 {
			return Result{}, ErrInvalid
		}
		if invocation.ItemID == "" {
			if invocation.IdempotencyKey != "" {
				return Result{}, ErrInvalid
			}
			products := make([]economy.PurchaseConfig, 0, len(definition.Products))
			for _, product := range visibleProducts {
				products = append(products, economy.PurchaseConfig{ItemID: product.ID, Name: product.Name, Price: product.Price,
					Pricing: product.Pricing, StockLimit: product.StockLimit, DefinitionVersion: definition.Version, StockScope: rotationScope})
			}
			availability := make([]economy.StockAvailability, 0, len(products))
			if len(products) > 0 {
				availability, err = economyEngine.CatalogAvailability(invocation.GuildID, products)
				if err != nil {
					return Result{}, err
				}
			}
			result.Catalog = make([]CatalogEntry, len(visibleProducts))
			for i, product := range visibleProducts {
				result.Catalog[i] = CatalogEntry{ID: product.ID, Name: product.Name, Price: availability[i].Price,
					StockLimit: product.StockLimit, RemainingStock: availability[i].Remaining, CollectionID: product.CollectionID,
					Category: product.Category, NailDesign: cloneNailDesign(product.NailDesign), PreviewURL: product.PreviewURL}
			}
			sort.Slice(result.Catalog, func(i, j int) bool { return result.Catalog[i].ID < result.Catalog[j].ID })
			break
		}
		if invocation.IdempotencyKey == "" || !productID.MatchString(invocation.ItemID) {
			return Result{}, ErrInvalid
		}
		var selected Product
		for _, product := range definition.Products {
			if product.ID == invocation.ItemID {
				selected = product
				break
			}
		}
		if selected.ID == "" {
			return Result{}, economy.ErrItemNotFound
		}
		availableNow := false
		for _, product := range visibleProducts {
			if product.ID == selected.ID {
				availableNow = true
				break
			}
		}
		purchase, err := economyEngine.Purchase(invocation.GuildID, invocation.UserID, invocation.IdempotencyKey,
			economy.PurchaseConfig{ItemID: selected.ID, Name: selected.Name, Price: selected.Price, Pricing: selected.Pricing,
				AvailabilityRequired: selected.CollectionID != "" || definition.Rotation != nil, Available: availableNow, StockLimit: selected.StockLimit,
				DefinitionVersion: definition.Version, StockScope: rotationScope})
		if err != nil {
			return Result{}, err
		}
		result.DefinitionVersion = purchase.DefinitionVersion
		result.Duplicate, result.Purchase = purchase.Duplicate, &purchase
	case KindMarketplace:
		switch invocation.MarketplaceAction {
		case "browse":
			if invocation.RecipientID != "" || invocation.ItemID != "" || invocation.ListingID != "" ||
				invocation.Amount != 0 || invocation.Quantity != 0 || invocation.IdempotencyKey != "" {
				return Result{}, ErrInvalid
			}
			listings, cursor, more, browseErr := economyEngine.ListMarketListings(invocation.GuildID, invocation.MarketplaceCursor, 8)
			if browseErr != nil {
				return Result{}, browseErr
			}
			result.MarketListings, result.MarketCursor, result.MarketMore = listings, cursor, more
		case "list":
			if invocation.RecipientID != "" || invocation.MarketplaceCursor != "" || !productID.MatchString(invocation.ItemID) || invocation.ListingID != "" || invocation.Amount <= 0 ||
				invocation.Quantity < 1 || invocation.Quantity > 10_000 || !identifier.MatchString(invocation.IdempotencyKey) {
				return Result{}, ErrInvalid
			}
			var selected *Product
			for i := range definition.Products {
				if definition.Products[i].ID == invocation.ItemID {
					selected = &definition.Products[i]
					break
				}
			}
			if selected == nil {
				return Result{}, economy.ErrItemNotFound
			}
			listing, listErr := economyEngine.CreateMarketListing(invocation.GuildID, invocation.UserID,
				selected.ID, selected.Name, invocation.Quantity, invocation.Amount, invocation.IdempotencyKey)
			if listErr != nil {
				return Result{}, listErr
			}
			result.Duplicate, result.MarketListing = listing.Duplicate, &listing
		case "buy":
			if invocation.RecipientID != "" || invocation.MarketplaceCursor != "" || !entityID.MatchString(invocation.ListingID) || invocation.ItemID != "" || invocation.Amount != 0 ||
				invocation.Quantity < 1 || invocation.Quantity > 10_000 || !identifier.MatchString(invocation.IdempotencyKey) {
				return Result{}, ErrInvalid
			}
			purchase, buyErr := economyEngine.BuyMarketListing(invocation.GuildID, invocation.UserID,
				invocation.ListingID, invocation.Quantity, invocation.IdempotencyKey)
			if buyErr != nil {
				return Result{}, buyErr
			}
			result.Duplicate, result.MarketPurchase = purchase.Duplicate, &purchase
		case "cancel":
			if invocation.RecipientID != "" || invocation.MarketplaceCursor != "" || !entityID.MatchString(invocation.ListingID) || invocation.ItemID != "" || invocation.Amount != 0 ||
				invocation.Quantity != 0 || !identifier.MatchString(invocation.IdempotencyKey) {
				return Result{}, ErrInvalid
			}
			listing, cancelErr := economyEngine.CancelMarketListing(invocation.GuildID, invocation.UserID,
				invocation.ListingID, invocation.IdempotencyKey)
			if cancelErr != nil {
				return Result{}, cancelErr
			}
			result.Duplicate, result.MarketListing = listing.Duplicate, &listing
		default:
			return Result{}, ErrInvalid
		}
	case KindRefund:
		if invocation.RecipientID != "" || invocation.ItemID != "" || invocation.PurchaseReference == "" ||
			invocation.Amount != 0 || invocation.IdempotencyKey == "" {
			return Result{}, ErrInvalid
		}
		refund, err := economyEngine.Refund(invocation.GuildID, invocation.UserID, invocation.PurchaseReference,
			invocation.IdempotencyKey)
		if err != nil {
			return Result{}, err
		}
		result.Duplicate, result.Refund = refund.Duplicate, &refund
	case KindTransfer:
		if !entityID.MatchString(invocation.RecipientID) || invocation.ItemID != "" || invocation.Amount <= 0 || invocation.IdempotencyKey == "" {
			return Result{}, ErrInvalid
		}
		transfer, err := economyEngine.TransferWithVersion(invocation.GuildID, invocation.UserID, invocation.RecipientID,
			invocation.Amount, invocation.IdempotencyKey, definition.Version)
		if err != nil {
			return Result{}, err
		}
		result.DefinitionVersion = transfer.DefinitionVersion
		result.Duplicate, result.Transfer = transfer.Duplicate, &transfer
	case KindRob:
		if !entityID.MatchString(invocation.RecipientID) || invocation.ItemID != "" || invocation.Amount != 0 || invocation.IdempotencyKey == "" {
			return Result{}, ErrInvalid
		}
		rob, err := economyEngine.RobAttempt(invocation.GuildID, invocation.UserID, invocation.RecipientID,
			invocation.IdempotencyKey, economy.RobConfig{Cooldown: time.Duration(definition.CooldownMS) * time.Millisecond,
				SuccessChanceBPS: definition.RobSuccessBPS, MaxAmount: definition.RobMaxAmount,
				DefinitionVersion: definition.Version})
		if err != nil {
			return Result{}, err
		}
		result.DefinitionVersion = rob.DefinitionVersion
		result.Duplicate, result.Rob = rob.Duplicate, &rob
	case KindStockMarket:
		if invocation.RecipientID != "" || invocation.PurchaseReference != "" || invocation.BankAction != "" ||
			invocation.Amount != 0 || invocation.IdempotencyKey == "" {
			return Result{}, ErrInvalid
		}
		stock, err := economyEngine.StockMarket(invocation.GuildID, invocation.UserID, invocation.StockAction,
			invocation.ItemID, invocation.Quantity, definition.StockAssets, invocation.IdempotencyKey, definition.Version)
		if err != nil {
			return Result{}, err
		}
		result.Duplicate, result.StockMarket = stock.Duplicate, &stock
	case KindCrypto:
		if invocation.RecipientID != "" || invocation.PurchaseReference != "" || invocation.BankAction != "" || invocation.StockAction != "" ||
			invocation.Amount != 0 ||
			((invocation.CryptoAction == "buy" || invocation.CryptoAction == "sell") && invocation.IdempotencyKey == "") ||
			((invocation.CryptoAction == "market" || invocation.CryptoAction == "wallet") && invocation.IdempotencyKey != "") {
			return Result{}, ErrInvalid
		}
		cryptoResult, err := economyEngine.CryptoMarket(invocation.GuildID, invocation.UserID, invocation.CryptoAction,
			invocation.ItemID, invocation.Quantity, definition.CryptoAssets, invocation.IdempotencyKey, definition.Version)
		if err != nil {
			return Result{}, err
		}
		result.Duplicate, result.CryptoMarket = cryptoResult.Duplicate, &cryptoResult
	case KindBank:
		if invocation.RecipientID != "" || invocation.ItemID != "" || invocation.PurchaseReference != "" ||
			(invocation.BankAction != "deposit" && invocation.BankAction != "withdraw") ||
			invocation.Amount <= 0 || invocation.IdempotencyKey == "" {
			return Result{}, ErrInvalid
		}
		bank, err := economyEngine.MoveBank(invocation.BankAction, invocation.GuildID, invocation.UserID,
			invocation.Amount, invocation.IdempotencyKey, definition.Version)
		if err != nil {
			return Result{}, err
		}
		result.DefinitionVersion = bank.DefinitionVersion
		result.Duplicate, result.Bank = bank.Duplicate, &bank
	case KindLoan:
		if invocation.RecipientID != "" || invocation.ItemID != "" || invocation.PurchaseReference != "" ||
			invocation.BankAction != "" || invocation.IdempotencyKey == "" {
			return Result{}, ErrInvalid
		}
		var loan economy.LoanResult
		if invocation.LoanAction == "status" {
			if invocation.Amount != 0 {
				return Result{}, ErrInvalid
			}
			loan, err = economyEngine.LoanStatus(invocation.GuildID, invocation.UserID)
		} else {
			if (invocation.LoanAction != "borrow" && invocation.LoanAction != "repay") || invocation.Amount <= 0 {
				return Result{}, ErrInvalid
			}
			loan, err = economyEngine.Loan(invocation.LoanAction, invocation.GuildID, invocation.UserID, invocation.Amount,
				economy.LoanConfig{MaxPrincipal: definition.LoanLimit, InterestBPS: definition.LoanInterestBPS,
					DefinitionVersion: definition.Version}, invocation.IdempotencyKey)
		}
		if err != nil {
			return Result{}, err
		}
		result.DefinitionVersion = definition.Version
		result.Duplicate, result.Loan = loan.Duplicate, &loan
	case KindBounty:
		if invocation.RecipientID != "" || invocation.ItemID != "" || invocation.PurchaseReference != "" ||
			invocation.BankAction != "" || invocation.LoanAction != "" || invocation.StockAction != "" {
			return Result{}, ErrInvalid
		}
		mutating := invocation.BountyAction != "list" && invocation.BountyAction != "status"
		if mutating && invocation.IdempotencyKey == "" {
			return Result{}, ErrInvalid
		}
		if !mutating && invocation.IdempotencyKey != "" {
			return Result{}, ErrInvalid
		}
		bounty, err := economyEngine.Bounty(invocation.BountyAction, invocation.GuildID, invocation.UserID,
			invocation.BountyID, invocation.BountyDescription, invocation.Amount,
			economy.BountyConfig{MaxReward: definition.BountyMaxReward, DefinitionVersion: definition.Version}, invocation.IdempotencyKey)
		if err != nil {
			return Result{}, err
		}
		result.DefinitionVersion = definition.Version
		result.Duplicate, result.Bounty = bounty.Duplicate, &bounty
	case KindGiveaway:
		if invocation.RecipientID != "" || invocation.ItemID != "" || invocation.PurchaseReference != "" ||
			invocation.BankAction != "" || invocation.LoanAction != "" || invocation.StockAction != "" || invocation.BountyAction != "" {
			return Result{}, ErrInvalid
		}
		mutating := invocation.GiveawayAction != "list" && invocation.GiveawayAction != "status"
		if mutating && invocation.IdempotencyKey == "" || !mutating && invocation.IdempotencyKey != "" {
			return Result{}, ErrInvalid
		}
		giveaway, err := economyEngine.Giveaway(invocation.GiveawayAction, invocation.GuildID, invocation.UserID,
			invocation.GiveawayID, invocation.GiveawayTitle, invocation.Amount,
			economy.GiveawayConfig{MaxReward: definition.GiveawayMaxReward, DefinitionVersion: definition.Version}, invocation.IdempotencyKey)
		if err != nil {
			return Result{}, err
		}
		result.DefinitionVersion = definition.Version
		result.Duplicate, result.Giveaway = giveaway.Duplicate, &giveaway
	case KindUpgrade:
		if invocation.RecipientID != "" || invocation.ItemID != "" || invocation.Amount != 0 || invocation.BankAction != "" ||
			invocation.PurchaseReference != "" || (invocation.UpgradeAction != "buy" && invocation.UpgradeAction != "status") ||
			(invocation.UpgradeAction == "status" && invocation.IdempotencyKey != "") ||
			(invocation.UpgradeAction == "buy" && invocation.IdempotencyKey == "") {
			return Result{}, ErrInvalid
		}
		upgrade, err := economyEngine.WorkUpgrade(invocation.UpgradeAction, invocation.GuildID, invocation.UserID,
			invocation.IdempotencyKey, economy.WorkUpgradeConfig{BaseCost: definition.UpgradeBaseCost,
				CostStep: definition.UpgradeCostStep, MaxLevel: definition.UpgradeMaxLevel,
				BonusPerLevelBPS: definition.UpgradeBonusBPS, DefinitionVersion: definition.Version})
		if err != nil {
			return Result{}, err
		}
		result.DefinitionVersion = definition.Version
		result.Duplicate, result.Upgrade = upgrade.Duplicate, &upgrade
	case KindCompany:
		if len(definition.CompanyAssets) != 0 {
			if invocation.RecipientID != "" || invocation.ItemID != "" || invocation.Amount != 0 || invocation.BankAction != "" ||
				invocation.PurchaseReference != "" || invocation.UpgradeAction != "" || invocation.StockAction != "" ||
				invocation.LoanAction != "" || invocation.BountyAction != "" || invocation.BountyID != "" || invocation.BountyDescription != "" ||
				((invocation.CompanyAction == "catalog" || invocation.CompanyAction == "status") && (invocation.IdempotencyKey != "" || invocation.CompanyName != "")) ||
				((invocation.CompanyAction == "found" || invocation.CompanyAction == "rename") &&
					(invocation.IdempotencyKey == "" || invocation.CompanyName == "" || invocation.CompanyID == "")) ||
				((invocation.CompanyAction == "collect" || invocation.CompanyAction == "upgrade") &&
					(invocation.IdempotencyKey == "" || invocation.CompanyName != "" || invocation.CompanyID == "")) ||
				(invocation.CompanyAction == "catalog" && invocation.CompanyID != "") ||
				(invocation.CompanyAction != "catalog" && invocation.CompanyAction != "status" && invocation.CompanyAction != "found" &&
					invocation.CompanyAction != "rename" && invocation.CompanyAction != "collect" && invocation.CompanyAction != "upgrade") {
				return Result{}, ErrInvalid
			}
			portfolioAction := invocation.CompanyAction
			if portfolioAction == "catalog" {
				portfolioAction = "status"
			}
			portfolio, err := economyEngine.CompanyPortfolio(portfolioAction, invocation.GuildID, invocation.UserID,
				invocation.CompanyID, invocation.CompanyName, invocation.IdempotencyKey,
				economy.CompanyPortfolioConfig{DefinitionVersion: definition.Version, Assets: definition.CompanyAssets})
			if err != nil {
				return Result{}, err
			}
			result.DefinitionVersion = definition.Version
			result.Duplicate, result.CompanyPortfolio = portfolio.Duplicate, &portfolio
			break
		}
		if invocation.RecipientID != "" || invocation.ItemID != "" || invocation.Amount != 0 || invocation.BankAction != "" ||
			invocation.CompanyID != "" ||
			invocation.PurchaseReference != "" || invocation.UpgradeAction != "" || invocation.StockAction != "" ||
			invocation.LoanAction != "" || invocation.BountyAction != "" || invocation.BountyID != "" || invocation.BountyDescription != "" ||
			(invocation.CompanyAction == "status" && (invocation.IdempotencyKey != "" || invocation.CompanyName != "")) ||
			((invocation.CompanyAction == "found" || invocation.CompanyAction == "rename") && (invocation.IdempotencyKey == "" || invocation.CompanyName == "")) ||
			(invocation.CompanyAction == "collect" && (invocation.IdempotencyKey == "" || invocation.CompanyName != "")) ||
			(invocation.CompanyAction == "upgrade" && (invocation.IdempotencyKey == "" || invocation.CompanyName != "")) ||
			(invocation.CompanyAction != "status" && invocation.CompanyAction != "found" && invocation.CompanyAction != "rename" && invocation.CompanyAction != "collect" && invocation.CompanyAction != "upgrade") {
			return Result{}, ErrInvalid
		}
		company, err := economyEngine.Company(invocation.CompanyAction, invocation.GuildID, invocation.UserID,
			invocation.CompanyName, invocation.IdempotencyKey,
			economy.CompanyConfig{FoundingCost: definition.CompanyFoundingCost, DailyRevenue: definition.CompanyDailyRevenue,
				UpgradeBaseCost: definition.CompanyUpgradeBaseCost, UpgradeCostStep: definition.CompanyUpgradeCostStep,
				RevenuePerLevel: definition.CompanyRevenuePerLevel, MaxLevel: definition.CompanyMaxLevel,
				DefinitionVersion: definition.Version})
		if err != nil {
			return Result{}, err
		}
		result.DefinitionVersion = definition.Version
		result.Duplicate, result.Company = company.Duplicate, &company
	case KindProperty:
		if invocation.RecipientID != "" || invocation.ItemID != "" || invocation.Amount != 0 || invocation.BankAction != "" ||
			invocation.PurchaseReference != "" || invocation.UpgradeAction != "" || invocation.StockAction != "" ||
			invocation.LoanAction != "" || invocation.BountyAction != "" || invocation.BountyID != "" || invocation.BountyDescription != "" ||
			((invocation.PropertyAction == "status" || invocation.PropertyAction == "catalog") && invocation.IdempotencyKey != "") ||
			((invocation.PropertyAction == "buy" || invocation.PropertyAction == "collect") && invocation.IdempotencyKey == "") ||
			(invocation.PropertyAction != "status" && invocation.PropertyAction != "catalog" && invocation.PropertyAction != "buy" && invocation.PropertyAction != "collect") ||
			(len(definition.PropertyAssets) != 0 && (invocation.PropertyAction == "buy" || invocation.PropertyAction == "collect") &&
				invocation.PropertyID == "" && definition.PropertyPurchaseCost == 0) ||
			(len(definition.PropertyAssets) != 0 && invocation.PropertyID != "" && !productID.MatchString(invocation.PropertyID)) ||
			(len(definition.PropertyAssets) == 0 && (invocation.PropertyAction == "catalog" || invocation.PropertyID != "" && invocation.PropertyID != "property")) ||
			(len(definition.PropertyAssets) != 0 && invocation.PropertyID == "" && invocation.PropertyAction != "catalog" && invocation.PropertyAction != "status" &&
				(definition.PropertyPurchaseCost == 0 || definition.PropertyDailyIncome == 0)) {
			return Result{}, ErrInvalid
		}
		usePortfolio := len(definition.PropertyAssets) != 0 && (invocation.PropertyAction == "catalog" || invocation.PropertyID != "" ||
			invocation.PropertyAction == "status" && definition.PropertyPurchaseCost == 0)
		if usePortfolio {
			portfolioAction := invocation.PropertyAction
			if portfolioAction == "catalog" {
				portfolioAction = "status"
			}
			portfolio, err := economyEngine.PropertyPortfolio(portfolioAction, invocation.GuildID, invocation.UserID,
				invocation.PropertyID, invocation.IdempotencyKey, economy.PropertyPortfolioConfig{
					DefinitionVersion: definition.Version, Assets: definition.PropertyAssets})
			if err != nil {
				return Result{}, err
			}
			result.DefinitionVersion = definition.Version
			result.Duplicate, result.PropertyPortfolio = portfolio.Duplicate, &portfolio
		} else {
			property, err := economyEngine.Property(invocation.PropertyAction, invocation.GuildID, invocation.UserID, invocation.IdempotencyKey,
				economy.PropertyConfig{PurchaseCost: definition.PropertyPurchaseCost, DailyIncome: definition.PropertyDailyIncome,
					DefinitionVersion: definition.Version})
			if err != nil {
				return Result{}, err
			}
			result.DefinitionVersion = definition.Version
			result.Duplicate, result.Property = property.Duplicate, &property
		}
	case KindMiningRig:
		if invocation.RecipientID != "" || invocation.ItemID != "" || invocation.Amount != 0 || invocation.BankAction != "" ||
			invocation.PurchaseReference != "" || invocation.UpgradeAction != "" || invocation.StockAction != "" ||
			invocation.LoanAction != "" || invocation.BountyAction != "" || invocation.BountyID != "" || invocation.BountyDescription != "" ||
			(invocation.MiningRigAction == "status" && invocation.IdempotencyKey != "") ||
			(invocation.MiningRigAction != "status" && invocation.IdempotencyKey == "") ||
			(invocation.MiningRigAction != "status" && invocation.MiningRigAction != "build" && invocation.MiningRigAction != "power" && invocation.MiningRigAction != "collect") {
			return Result{}, ErrInvalid
		}
		item, err := economyEngine.MiningRig(invocation.MiningRigAction, invocation.GuildID, invocation.UserID, invocation.IdempotencyKey,
			economy.MiningRigConfig{PurchaseCost: definition.MiningRigPurchaseCost, ElectricityCost: definition.MiningRigPowerCost,
				AssetID: definition.MiningRigAssetID, UnitsPerCycle: definition.MiningRigUnits, DefinitionVersion: definition.Version})
		if err != nil {
			return Result{}, err
		}
		result.DefinitionVersion = definition.Version
		result.Duplicate, result.MiningRig = item.Duplicate, &item
	case KindPrestige:
		if invocation.RecipientID != "" || invocation.ItemID != "" || invocation.Amount != 0 || invocation.BankAction != "" ||
			invocation.PurchaseReference != "" || invocation.UpgradeAction != "" || invocation.StockAction != "" ||
			invocation.LoanAction != "" || invocation.BountyAction != "" || invocation.BountyID != "" ||
			invocation.BountyDescription != "" || invocation.PrestigeAction != "claim" || invocation.IdempotencyKey == "" {
			return Result{}, ErrInvalid
		}
		prestige, prestigeErr := economyEngine.ClaimPrestige(invocation.GuildID, invocation.UserID, invocation.IdempotencyKey,
			economy.PrestigeConfig{RequiredLevel: definition.PrestigeRequiredLevel, DefinitionVersion: definition.Version})
		if prestigeErr != nil {
			return Result{}, prestigeErr
		}
		result.DefinitionVersion = definition.Version
		result.Duplicate, result.Prestige = prestige.Duplicate, &prestige
	case KindAchievements:
		if invocation.RecipientID != "" || invocation.ItemID != "" || invocation.Amount != 0 || invocation.BankAction != "" ||
			invocation.PurchaseReference != "" || invocation.IdempotencyKey != "" && invocation.AchievementAction != "claim" ||
			invocation.AchievementAction != "list" && invocation.AchievementAction != "claim" ||
			(invocation.AchievementAction == "list" && (invocation.AchievementID != "" || invocation.IdempotencyKey != "")) ||
			(invocation.AchievementAction == "claim" && (!productID.MatchString(invocation.AchievementID) || invocation.IdempotencyKey == "")) {
			return Result{}, ErrInvalid
		}
		var achievementResult economy.AchievementResult
		var achievementErr error
		if invocation.AchievementAction == "claim" {
			achievementResult, achievementErr = economyEngine.ClaimAchievement(invocation.GuildID, invocation.UserID,
				invocation.AchievementID, invocation.IdempotencyKey, definition.Achievements, definition.Version)
		} else {
			achievementResult, achievementErr = economyEngine.Achievements(invocation.GuildID, invocation.UserID,
				definition.Achievements, definition.Version)
		}
		if achievementErr != nil {
			return Result{}, achievementErr
		}
		result.DefinitionVersion = definition.Version
		result.Duplicate, result.Achievements = achievementResult.Duplicate, &achievementResult
	case KindModerationCase:
		if invocation.RecipientID != "" || invocation.ItemID != "" || invocation.Amount != 0 || invocation.IdempotencyKey == "" {
			return Result{}, ErrInvalid
		}
		caseEngine, err := moderation.NewScoped(e.store, invocation.ApplicationID+"\x00"+invocation.Namespace)
		if err != nil {
			return Result{}, err
		}
		var recorded moderation.Case
		var duplicate bool
		if invocation.ModerationPhase == "reconcile" {
			if invocation.ModerationAction != "" || invocation.TargetID != "" || invocation.DurationMS != 0 || invocation.PurgeLimit != 0 ||
				invocation.ModerationCaseNumber == 0 || invocation.Reason == "" {
				return Result{}, ErrInvalid
			}
			recorded, duplicate, err = caseEngine.Resolve(invocation.GuildID, invocation.ModerationCaseNumber,
				invocation.UserID, moderation.Status(invocation.ModerationOutcome), invocation.Reason, invocation.IdempotencyKey)
		} else if invocation.ModerationPhase == "complete" {
			if invocation.ModerationCaseNumber != 0 {
				return Result{}, ErrInvalid
			}
			if invocation.ModerationAction != "" || invocation.TargetID != "" || invocation.Reason != "" || invocation.DurationMS != 0 || invocation.PurgeLimit != 0 {
				return Result{}, ErrInvalid
			}
			recorded, duplicate, err = caseEngine.Complete(invocation.GuildID, invocation.UserID, invocation.IdempotencyKey,
				moderation.Status(invocation.ModerationOutcome))
		} else {
			if invocation.ModerationCaseNumber != 0 || invocation.ModerationOutcome != "" || invocation.ModerationAction == "" || invocation.TargetID == "" || invocation.DurationMS < 0 {
				return Result{}, ErrInvalid
			}
			request := moderation.Request{GuildID: invocation.GuildID, ActorID: invocation.UserID,
				TargetID: invocation.TargetID, Action: moderation.Action(invocation.ModerationAction), Reason: invocation.Reason,
				Duration: time.Duration(invocation.DurationMS) * time.Millisecond, PurgeLimit: invocation.PurgeLimit,
				IdempotencyKey: invocation.IdempotencyKey}
			if invocation.ModerationPhase == "begin" {
				recorded, duplicate, err = caseEngine.Begin(request)
			} else if invocation.ModerationPhase == "" {
				recorded, duplicate, err = caseEngine.Record(request)
			} else {
				return Result{}, ErrInvalid
			}
		}
		if err != nil {
			return Result{}, err
		}
		result.Duplicate, result.ModerationCase = duplicate, &recorded
	case KindModmailSession:
		if invocation.RecipientID == "" || invocation.ItemID != "" || invocation.Amount != 0 || invocation.ModerationAction != "" || invocation.PurgeLimit != 0 ||
			invocation.ModmailMessageID != "" || invocation.ModmailDirection != "" || invocation.ModmailContent != "" || invocation.ModmailGeneration != 0 ||
			invocation.ModmailCursor != "" || invocation.TranscriptLimit != 0 ||
			invocation.IdempotencyKey == "" && invocation.ModmailAction != "get" {
			return Result{}, ErrInvalid
		}
		sessionEngine, err := modmail.NewScoped(e.store, invocation.ApplicationID+"\x00"+invocation.Namespace)
		if err != nil {
			return Result{}, err
		}
		if invocation.ModmailAction == "get" {
			if invocation.IdempotencyKey != "" {
				return Result{}, ErrInvalid
			}
			session, found, getErr := sessionEngine.Get(invocation.GuildID, invocation.RecipientID)
			if getErr != nil {
				return Result{}, getErr
			}
			if !found {
				return Result{}, modmail.ErrNotFound
			}
			result.ModmailSession = &session
			break
		}
		action := modmail.Action(invocation.ModmailAction)
		if !identifier.MatchString(invocation.IdempotencyKey) {
			return Result{}, ErrInvalid
		}
		session, duplicate, transitionErr := sessionEngine.Transition(invocation.GuildID, invocation.UserID,
			invocation.RecipientID, action, invocation.IdempotencyKey)
		if transitionErr != nil {
			return Result{}, transitionErr
		}
		result.Duplicate, result.ModmailSession = duplicate, &session
	case KindModmailTranscript:
		if invocation.ItemID != "" || invocation.Amount != 0 || invocation.ModerationAction != "" || invocation.PurgeLimit != 0 ||
			invocation.ModmailAction == "" ||
			invocation.TranscriptLimit < 1 || invocation.TranscriptLimit > 32 {
			return Result{}, ErrInvalid
		}
		transcriptEngine, err := modmail.NewTranscriptEngine(e.store, invocation.ApplicationID+"\x00"+invocation.Namespace, e.now)
		if err != nil {
			return Result{}, err
		}
		switch invocation.ModmailAction {
		case "append":
			if invocation.RecipientID == "" || invocation.ModmailGeneration == 0 || !identifier.MatchString(invocation.IdempotencyKey) ||
				invocation.ModmailMessageID == "" || invocation.ModmailDirection == "" ||
				invocation.ModmailContent == "" || invocation.ModmailCursor != "" {
				return Result{}, ErrInvalid
			}
			duplicate, appendErr := transcriptEngine.Append(invocation.GuildID, invocation.RecipientID, invocation.ModmailGeneration,
				invocation.ModmailMessageID, invocation.UserID, invocation.ModmailDirection, invocation.ModmailContent,
				time.Duration(definition.TranscriptRetentionMS)*time.Millisecond, invocation.IdempotencyKey)
			if appendErr != nil {
				return Result{}, appendErr
			}
			result.Duplicate = duplicate
		case "read":
			if invocation.RecipientID == "" || invocation.ModmailGeneration == 0 || invocation.IdempotencyKey != "" ||
				invocation.UserID == invocation.RecipientID || invocation.ModmailMessageID != "" || invocation.TranscriptLimit > 8 ||
				invocation.ModmailDirection != "" || invocation.ModmailContent != "" {
				return Result{}, ErrInvalid
			}
			page, readErr := transcriptEngine.Read(invocation.GuildID, invocation.RecipientID, invocation.ModmailGeneration,
				invocation.ModmailCursor, invocation.TranscriptLimit)
			if readErr != nil {
				return Result{}, readErr
			}
			result.ModmailTranscript = &page
		case "prune":
			if !identifier.MatchString(invocation.IdempotencyKey) || invocation.RecipientID != "" || invocation.ModmailGeneration != 0 ||
				invocation.ModmailMessageID != "" || invocation.ModmailDirection != "" || invocation.ModmailContent != "" {
				return Result{}, ErrInvalid
			}
			page, pruned, pruneErr := transcriptEngine.Prune(invocation.GuildID, invocation.ModmailCursor, invocation.IdempotencyKey, invocation.TranscriptLimit)
			if pruneErr != nil {
				return Result{}, pruneErr
			}
			result.ModmailTranscript, result.TranscriptPruned = &page, pruned
		default:
			return Result{}, ErrInvalid
		}
	case KindModmailOutbox:
		if invocation.RecipientID != "" || invocation.ItemID != "" || invocation.Amount != 0 || invocation.ModerationAction != "" ||
			invocation.ModmailDirection != "" || invocation.ModmailContent != "" || invocation.ModmailGeneration != 0 || invocation.ModmailCursor != "" ||
			invocation.ResponseContext != "" || invocation.ResponseLocale != "" || invocation.SelectionKey != "" || invocation.SocialAction != "" {
			return Result{}, ErrInvalid
		}
		retention := modmail.DefaultOutboxRetention
		if definition.DeliveryRetentionMS != 0 {
			retention = time.Duration(definition.DeliveryRetentionMS) * time.Millisecond
		}
		outbox, err := modmail.NewOutboxWithRetention(e.store, invocation.ApplicationID+"\x00"+invocation.Namespace, e.now, retention)
		if err != nil {
			return Result{}, err
		}
		switch invocation.ModmailAction {
		case "get":
			if invocation.ModmailDelivery != nil || invocation.ModmailMessageID == "" || invocation.ModmailClaimID != "" ||
				invocation.ModmailChannelID != "" || invocation.ModmailChannelMessageID != "" || invocation.TranscriptLimit != 0 || invocation.IdempotencyKey != "" {
				return Result{}, ErrInvalid
			}
			item, found, getErr := outbox.Get(invocation.GuildID, invocation.ModmailMessageID)
			if getErr != nil {
				return Result{}, getErr
			}
			if found {
				result.ModmailDelivery = &item
			}
		case "enqueue":
			if invocation.ModmailDelivery == nil || invocation.ModmailDelivery.GuildID != invocation.GuildID ||
				invocation.ModmailDelivery.MemberID != invocation.UserID || invocation.ModmailMessageID != "" || invocation.ModmailClaimID != "" ||
				invocation.ModmailChannelID != "" || invocation.ModmailChannelMessageID != "" || invocation.TranscriptLimit != 0 || invocation.IdempotencyKey != "" {
				return Result{}, ErrInvalid
			}
			duplicate, enqueueErr := outbox.Enqueue(*invocation.ModmailDelivery)
			if enqueueErr != nil {
				return Result{}, enqueueErr
			}
			result.Duplicate = duplicate
		case "claim":
			if invocation.ModmailDelivery != nil || invocation.ModmailMessageID != "" || invocation.ModmailClaimID == "" ||
				invocation.ModmailChannelID != "" || invocation.ModmailChannelMessageID != "" || invocation.TranscriptLimit != 0 || invocation.IdempotencyKey != "" {
				return Result{}, ErrInvalid
			}
			item, found, claimErr := outbox.ClaimNext(invocation.GuildID, invocation.ModmailClaimID)
			if claimErr != nil {
				return Result{}, claimErr
			}
			if found {
				result.ModmailDelivery = &item
			}
		case "delivered", "unknown", "release":
			if invocation.ModmailDelivery != nil || invocation.ModmailMessageID == "" || invocation.ModmailClaimID == "" || invocation.TranscriptLimit != 0 || invocation.IdempotencyKey != "" {
				return Result{}, ErrInvalid
			}
			switch invocation.ModmailAction {
			case "delivered":
				if err := outbox.Complete(invocation.GuildID, invocation.ModmailMessageID, invocation.ModmailClaimID,
					invocation.ModmailChannelID, invocation.ModmailChannelMessageID); err != nil {
					return Result{}, err
				}
			case "unknown":
				if invocation.ModmailChannelID != "" || invocation.ModmailChannelMessageID != "" {
					return Result{}, ErrInvalid
				}
				if err := outbox.MarkUnknown(invocation.GuildID, invocation.ModmailMessageID, invocation.ModmailClaimID); err != nil {
					return Result{}, err
				}
			case "release":
				if invocation.ModmailChannelID != "" || invocation.ModmailChannelMessageID != "" {
					return Result{}, ErrInvalid
				}
				if err := outbox.Release(invocation.GuildID, invocation.ModmailMessageID, invocation.ModmailClaimID); err != nil {
					return Result{}, err
				}
			}
		case "recover", "prune":
			if invocation.ModmailDelivery != nil || invocation.ModmailMessageID != "" || invocation.ModmailClaimID != "" ||
				invocation.ModmailChannelID != "" || invocation.ModmailChannelMessageID != "" || !identifier.MatchString(invocation.IdempotencyKey) ||
				invocation.TranscriptLimit < 1 || invocation.TranscriptLimit > 64 {
				return Result{}, ErrInvalid
			}
			var affected int
			if invocation.ModmailAction == "recover" {
				affected, err = outbox.RecoverExpiredClaims(invocation.GuildID, invocation.IdempotencyKey, invocation.TranscriptLimit)
			} else {
				affected, err = outbox.PruneExpired(invocation.GuildID, invocation.IdempotencyKey, invocation.TranscriptLimit)
			}
			if err != nil {
				return Result{}, err
			}
			result.ModmailAffected = affected
		default:
			return Result{}, ErrInvalid
		}
	case KindSuggestionOutbox:
		if invocation.RecipientID != "" || invocation.ItemID != "" || invocation.Amount != 0 || invocation.ModerationAction != "" ||
			invocation.ModmailAction != "" || invocation.ModmailMessageID != "" || invocation.ModmailDirection != "" || invocation.ModmailContent != "" ||
			invocation.ModmailGeneration != 0 || invocation.ModmailCursor != "" || invocation.ModmailDelivery != nil || invocation.ModmailClaimID != "" ||
			invocation.ModmailChannelID != "" || invocation.ModmailChannelMessageID != "" || invocation.ResponseContext != "" ||
			invocation.ResponseLocale != "" || invocation.SelectionKey != "" || invocation.SocialAction != "" || invocation.SuggestionLimit < 0 ||
			invocation.SuggestionLimit > 64 {
			return Result{}, ErrInvalid
		}
		retention := suggestion.DefaultRetention
		if definition.DeliveryRetentionMS != 0 {
			retention = time.Duration(definition.DeliveryRetentionMS) * time.Millisecond
		}
		outbox, err := suggestion.New(e.store, invocation.ApplicationID+"\x00"+invocation.Namespace, e.now, retention)
		if err != nil {
			return Result{}, err
		}
		switch invocation.SuggestionAction {
		case "get":
			if invocation.SuggestionMessageID == "" || invocation.SuggestionDelivery != nil || invocation.SuggestionClaimID != "" ||
				invocation.SuggestionDiscordMessageID != "" || invocation.SuggestionLimit != 0 || invocation.IdempotencyKey != "" {
				return Result{}, ErrInvalid
			}
			item, found, getErr := outbox.Get(invocation.GuildID, invocation.SuggestionMessageID)
			if getErr != nil {
				return Result{}, getErr
			}
			if found {
				result.SuggestionDelivery = &item
			}
		case "enqueue":
			if invocation.SuggestionDelivery == nil || invocation.SuggestionDelivery.GuildID != invocation.GuildID ||
				invocation.SuggestionDelivery.UserID != invocation.UserID || invocation.SuggestionMessageID != "" || invocation.SuggestionClaimID != "" ||
				invocation.SuggestionDiscordMessageID != "" || invocation.SuggestionLimit != 0 || invocation.IdempotencyKey != "" {
				return Result{}, ErrInvalid
			}
			duplicate, enqueueErr := outbox.Enqueue(*invocation.SuggestionDelivery)
			if enqueueErr != nil {
				return Result{}, enqueueErr
			}
			result.Duplicate = duplicate
		case "claim":
			if invocation.SuggestionMessageID != "" || invocation.SuggestionClaimID == "" || invocation.SuggestionDelivery != nil ||
				invocation.SuggestionDiscordMessageID != "" || invocation.SuggestionLimit != 0 || invocation.IdempotencyKey != "" {
				return Result{}, ErrInvalid
			}
			item, found, claimErr := outbox.ClaimNext(invocation.GuildID, invocation.SuggestionClaimID)
			if claimErr != nil {
				return Result{}, claimErr
			}
			if found {
				result.SuggestionDelivery = &item
			}
		case "delivered", "unknown", "release":
			if invocation.SuggestionMessageID == "" || invocation.SuggestionClaimID == "" || invocation.SuggestionDelivery != nil || invocation.SuggestionLimit != 0 || invocation.IdempotencyKey != "" {
				return Result{}, ErrInvalid
			}
			switch invocation.SuggestionAction {
			case "delivered":
				err = outbox.Complete(invocation.GuildID, invocation.SuggestionMessageID, invocation.SuggestionClaimID, invocation.SuggestionDiscordMessageID)
			case "unknown":
				if invocation.SuggestionDiscordMessageID != "" {
					return Result{}, ErrInvalid
				}
				err = outbox.MarkUnknown(invocation.GuildID, invocation.SuggestionMessageID, invocation.SuggestionClaimID)
			case "release":
				if invocation.SuggestionDiscordMessageID != "" {
					return Result{}, ErrInvalid
				}
				err = outbox.Release(invocation.GuildID, invocation.SuggestionMessageID, invocation.SuggestionClaimID)
			}
			if err != nil {
				return Result{}, err
			}
		case "recover", "prune":
			if invocation.SuggestionMessageID != "" || invocation.SuggestionClaimID != "" || invocation.SuggestionDelivery != nil || invocation.SuggestionDiscordMessageID != "" ||
				!identifier.MatchString(invocation.IdempotencyKey) || invocation.SuggestionLimit < 1 {
				return Result{}, ErrInvalid
			}
			var affected int
			if invocation.SuggestionAction == "recover" {
				affected, err = outbox.RecoverExpiredClaims(invocation.GuildID, invocation.IdempotencyKey, invocation.SuggestionLimit)
			} else {
				affected, err = outbox.PruneExpired(invocation.GuildID, invocation.IdempotencyKey, invocation.SuggestionLimit)
			}
			if err != nil {
				return Result{}, err
			}
			result.SuggestionAffected = affected
		default:
			return Result{}, ErrInvalid
		}
	case KindReminder:
		if invocation.RecipientID != "" || invocation.ItemID != "" || invocation.Amount != 0 || invocation.ModmailAction != "" ||
			invocation.ModmailMessageID != "" || invocation.ModmailDirection != "" || invocation.ModmailContent != "" || invocation.ModmailGeneration != 0 ||
			invocation.ModmailCursor != "" || invocation.ModmailDelivery != nil || invocation.ModmailClaimID != "" || invocation.ModmailChannelID != "" ||
			invocation.ModmailChannelMessageID != "" || invocation.ResponseContext != "" || invocation.ResponseLocale != "" || invocation.SelectionKey != "" ||
			invocation.SocialAction != "" || invocation.RelationshipAction != "" || invocation.CareerAction != "" || invocation.CareerCode != "" || invocation.CareerActivity != "" {
			return Result{}, ErrInvalid
		}
		queue, err := reminder.New(e.store, invocation.ApplicationID+"\x00"+invocation.Namespace, e.now)
		if err != nil {
			return Result{}, err
		}
		switch invocation.ReminderAction {
		case "create":
			if invocation.ReminderID == "" || invocation.ReminderText == "" || invocation.ReminderDueAt.IsZero() || invocation.ReminderClaimID != "" ||
				invocation.ReminderLimit != 0 || invocation.IdempotencyKey != "" {
				return Result{}, ErrInvalid
			}
			duplicate, createErr := queue.Create(invocation.GuildID, invocation.UserID, invocation.ReminderID,
				invocation.ReminderText, invocation.ReminderDueAt)
			if createErr != nil {
				return Result{}, createErr
			}
			result.Duplicate = duplicate
		case "list":
			if invocation.ReminderID != "" || invocation.ReminderText != "" || !invocation.ReminderDueAt.IsZero() || invocation.ReminderClaimID != "" ||
				invocation.ReminderLimit < 1 || invocation.ReminderLimit > 20 || invocation.IdempotencyKey != "" {
				return Result{}, ErrInvalid
			}
			items, listErr := queue.List(invocation.GuildID, invocation.UserID, invocation.ReminderLimit)
			if listErr != nil {
				return Result{}, listErr
			}
			result.Reminders = items
		case "cancel":
			if invocation.ReminderID == "" || invocation.ReminderText != "" || !invocation.ReminderDueAt.IsZero() || invocation.ReminderClaimID != "" ||
				invocation.ReminderLimit != 0 || !identifier.MatchString(invocation.IdempotencyKey) {
				return Result{}, ErrInvalid
			}
			changed, cancelErr := queue.Cancel(invocation.GuildID, invocation.UserID, invocation.ReminderID, invocation.IdempotencyKey)
			if cancelErr != nil {
				return Result{}, cancelErr
			}
			result.Duplicate = !changed
		case "claim":
			if invocation.ReminderID != "" || invocation.ReminderText != "" || !invocation.ReminderDueAt.IsZero() || invocation.ReminderClaimID == "" ||
				invocation.ReminderLimit != 0 || invocation.IdempotencyKey != "" {
				return Result{}, ErrInvalid
			}
			item, found, claimErr := queue.ClaimDue(invocation.ReminderClaimID)
			if claimErr != nil {
				return Result{}, claimErr
			}
			if found {
				result.Reminder = &item
			}
		case "delivered", "unknown", "release":
			if invocation.ReminderID == "" || invocation.ReminderText != "" || !invocation.ReminderDueAt.IsZero() || invocation.ReminderClaimID == "" ||
				invocation.ReminderLimit != 0 || invocation.IdempotencyKey != "" {
				return Result{}, ErrInvalid
			}
			var finishErr error
			switch invocation.ReminderAction {
			case "delivered":
				finishErr = queue.Complete(invocation.GuildID, invocation.UserID, invocation.ReminderID, invocation.ReminderClaimID, e.now())
			case "unknown":
				finishErr = queue.MarkUnknown(invocation.GuildID, invocation.UserID, invocation.ReminderID, invocation.ReminderClaimID)
			case "release":
				finishErr = queue.Release(invocation.GuildID, invocation.UserID, invocation.ReminderID, invocation.ReminderClaimID)
			}
			if finishErr != nil {
				return Result{}, finishErr
			}
		case "recover", "prune":
			if invocation.ReminderID != "" || invocation.ReminderText != "" || !invocation.ReminderDueAt.IsZero() || invocation.ReminderClaimID != "" ||
				invocation.ReminderLimit < 1 || invocation.ReminderLimit > 64 || !identifier.MatchString(invocation.IdempotencyKey) {
				return Result{}, ErrInvalid
			}
			var affected int
			if invocation.ReminderAction == "recover" {
				affected, err = queue.RecoverExpiredClaims(invocation.IdempotencyKey, invocation.ReminderLimit)
			} else {
				affected, err = queue.PruneExpired(invocation.IdempotencyKey, invocation.ReminderLimit)
			}
			if err != nil {
				return Result{}, err
			}
			result.ReminderAffected = affected
		default:
			return Result{}, ErrInvalid
		}
	case KindWeekly, KindWork:
		if invocation.RecipientID != "" || invocation.ItemID != "" || invocation.Amount != 0 || invocation.IdempotencyKey == "" {
			return Result{}, ErrInvalid
		}
		rewardKind := "weekly"
		if definition.Kind == KindWork {
			rewardKind = "work"
		}
		upgradeConfig := economy.WorkUpgradeConfig{}
		if definition.Kind == KindWork {
			upgradeDefinition, exists, lookupErr := e.Definition(invocation.ApplicationID, invocation.Namespace, "upgrade")
			if lookupErr != nil {
				return Result{}, lookupErr
			}
			if exists && upgradeDefinition.Enabled {
				if upgradeDefinition.Kind != KindUpgrade {
					return Result{}, ErrInvalid
				}
				upgradeConfig = economy.WorkUpgradeConfig{BaseCost: upgradeDefinition.UpgradeBaseCost,
					CostStep: upgradeDefinition.UpgradeCostStep, MaxLevel: upgradeDefinition.UpgradeMaxLevel,
					BonusPerLevelBPS: upgradeDefinition.UpgradeBonusBPS, DefinitionVersion: upgradeDefinition.Version}
			}
		}
		reward, err := economyEngine.ClaimReward(rewardKind, invocation.GuildID, invocation.UserID, invocation.IdempotencyKey,
			economy.RewardConfig{Amount: definition.RewardAmount, Cooldown: time.Duration(definition.CooldownMS) * time.Millisecond,
				DefinitionVersion: definition.Version, WorkUpgradeMaxLevel: upgradeConfig.MaxLevel,
				WorkUpgradeBonusBPS: upgradeConfig.BonusPerLevelBPS})
		if err != nil {
			return Result{}, err
		}
		result.DefinitionVersion = reward.DefinitionVersion
		result.Duplicate, result.Reward = reward.Duplicate, &reward
	case KindFishing, KindMining, KindCrime:
		if invocation.RecipientID != "" || invocation.ItemID != "" || invocation.Amount != 0 || invocation.IdempotencyKey == "" {
			return Result{}, ErrInvalid
		}
		rewardKind := strings.TrimSuffix(strings.TrimPrefix(definition.Kind, "economy."), ".v1")
		reward, err := economyEngine.ClaimReward(rewardKind, invocation.GuildID, invocation.UserID, invocation.IdempotencyKey,
			economy.RewardConfig{Cooldown: time.Duration(definition.CooldownMS) * time.Millisecond,
				DefinitionVersion: definition.Version, SelectOutcome: func() (int64, string, string, error) {
					outcome, err := selectRewardOutcome(e, definition.RewardOutcomes)
					return outcome.Amount, outcome.ID, outcome.Name, err
				}})
		if err != nil {
			return Result{}, err
		}
		result.DefinitionVersion = reward.DefinitionVersion
		result.Duplicate, result.Reward = reward.Duplicate, &reward
	case KindSlots:
		if invocation.RecipientID != "" || invocation.ItemID != "" || invocation.BankAction != "" ||
			invocation.PurchaseReference != "" || invocation.Amount < 1 || invocation.Amount > definition.MaxBet || invocation.IdempotencyKey == "" {
			return Result{}, ErrInvalid
		}
		spin, err := economyEngine.PlaySlots(invocation.GuildID, invocation.UserID, invocation.IdempotencyKey, invocation.Amount,
			economy.SlotsConfig{MaxBet: definition.MaxBet, Cooldown: time.Duration(definition.CooldownMS) * time.Millisecond,
				DefinitionVersion: definition.Version, Symbols: definition.SlotSymbols,
				SelectSymbols: func() ([3]string, error) { return selectSlotsSymbols(e, definition.SlotSymbols) }})
		if err != nil {
			return Result{}, err
		}
		result.DefinitionVersion = spin.DefinitionVersion
		result.Duplicate, result.Slots = spin.Duplicate, &spin
	case KindCoinflip:
		if invocation.RecipientID != "" || (invocation.ItemID != "heads" && invocation.ItemID != "tails") ||
			invocation.BankAction != "" || invocation.PurchaseReference != "" || invocation.Amount < 1 ||
			invocation.Amount > definition.MaxBet || invocation.IdempotencyKey == "" {
			return Result{}, ErrInvalid
		}
		flip, err := economyEngine.PlayCoinflip(invocation.GuildID, invocation.UserID, invocation.IdempotencyKey,
			invocation.ItemID, invocation.Amount, economy.CoinflipConfig{MaxBet: definition.MaxBet,
				Cooldown: time.Duration(definition.CooldownMS) * time.Millisecond, DefinitionVersion: definition.Version,
				SelectSide: func() (string, error) { return selectCoinflipSide(e) }})
		if err != nil {
			return Result{}, err
		}
		result.DefinitionVersion = flip.DefinitionVersion
		result.Duplicate, result.Coinflip = flip.Duplicate, &flip
	case KindRockPaperScissors:
		if invocation.RecipientID != "" || !validNailEnum(invocation.ItemID, "rock", "paper", "scissors") ||
			invocation.BankAction != "" || invocation.PurchaseReference != "" || invocation.Amount < 1 ||
			invocation.Amount > definition.MaxBet || invocation.IdempotencyKey == "" {
			return Result{}, ErrInvalid
		}
		played, err := economyEngine.PlayRockPaperScissors(invocation.GuildID, invocation.UserID, invocation.IdempotencyKey,
			invocation.ItemID, invocation.Amount, economy.RPSConfig{MaxBet: definition.MaxBet,
				Cooldown: time.Duration(definition.CooldownMS) * time.Millisecond, DefinitionVersion: definition.Version,
				SelectMove: func() (string, error) { return selectRPSMove(e) }})
		if err != nil {
			return Result{}, err
		}
		result.DefinitionVersion = played.DefinitionVersion
		result.Duplicate, result.RockPaperScissors = played.Duplicate, &played
	case KindOpenCrates:
		if invocation.RecipientID != "" || invocation.ItemID != "" || invocation.Amount != 0 || invocation.Slot != "" ||
			invocation.PurchaseReference != "" || invocation.BankAction != "" || invocation.MarketplaceAction != "" ||
			invocation.ListingID != "" || invocation.MarketplaceCursor != "" || invocation.Quantity < 1 ||
			invocation.Quantity > 10 || !identifier.MatchString(invocation.IdempotencyKey) {
			return Result{}, ErrInvalid
		}
		opened, err := economyEngine.OpenCrates(invocation.GuildID, invocation.UserID, invocation.IdempotencyKey,
			invocation.Quantity, economy.CratesConfig{CrateID: definition.CrateID, CrateName: definition.CrateName,
				Cooldown: time.Duration(definition.CooldownMS) * time.Millisecond, DefinitionVersion: definition.Version,
				Outcomes: definition.CrateOutcomes, SelectOutcome: func() (economy.CrateOutcome, error) {
					return selectCrateOutcome(e, definition.CrateOutcomes)
				}})
		if err != nil {
			return Result{}, err
		}
		result.DefinitionVersion = opened.DefinitionVersion
		result.Duplicate, result.CrateOpen = opened.Duplicate, &opened
	case KindSocial:
		if invocation.ItemID != "" || invocation.Amount != 0 || invocation.BankAction != "" || invocation.PurchaseReference != "" ||
			invocation.TransformationAction != "" || invocation.ModerationAction != "" || invocation.ModmailAction != "" ||
			invocation.IdempotencyKey == "" || invocation.SocialAction == "" {
			return Result{}, ErrInvalid
		}
		engine, err := social.New(e.store, invocation.ApplicationID, invocation.Namespace,
			time.Duration(definition.SocialCooldownMS)*time.Millisecond)
		if err != nil {
			return Result{}, ErrInvalid
		}
		switch invocation.SocialAction {
		case "opt-in", "opt-out":
			if invocation.RecipientID != "" {
				return Result{}, ErrInvalid
			}
			consent, err := engine.SetConsent(invocation.GuildID, invocation.UserID, invocation.SocialAction == "opt-in", invocation.IdempotencyKey)
			if err != nil {
				return Result{}, err
			}
			result.Duplicate, result.SocialConsent = consent.Duplicate, &consent
		default:
			if !social.SupportedAction(invocation.SocialAction) || !entityID.MatchString(invocation.RecipientID) {
				return Result{}, ErrInvalid
			}
			action, err := engine.Apply(invocation.GuildID, invocation.UserID, invocation.RecipientID,
				invocation.SocialAction, invocation.IdempotencyKey)
			if err != nil {
				return Result{}, err
			}
			result.Duplicate, result.SocialAction = action.Duplicate, &action
		}
	case KindRelationship:
		if invocation.ItemID != "" || invocation.Amount != 0 || invocation.BankAction != "" || invocation.PurchaseReference != "" ||
			invocation.TransformationAction != "" || invocation.ModerationAction != "" || invocation.ModmailAction != "" ||
			invocation.SocialAction != "" || invocation.RelationshipAction == "" {
			return Result{}, ErrInvalid
		}
		engine, err := relationship.New(e.store, invocation.ApplicationID, invocation.Namespace)
		if err != nil {
			return Result{}, ErrInvalid
		}
		if invocation.RelationshipAction == "get" {
			if invocation.RecipientID != "" || invocation.IdempotencyKey != "" {
				return Result{}, ErrInvalid
			}
			state, getErr := engine.Get(invocation.GuildID, invocation.UserID)
			if getErr != nil {
				return Result{}, getErr
			}
			result.Relationship = &state
		} else {
			if invocation.IdempotencyKey == "" {
				return Result{}, ErrInvalid
			}
			state, changeErr := engine.Change(invocation.GuildID, invocation.UserID, invocation.RecipientID,
				invocation.RelationshipAction, invocation.IdempotencyKey)
			if changeErr != nil {
				return Result{}, changeErr
			}
			result.Duplicate, result.Relationship = state.Duplicate, &state
		}
	default:
		return Result{}, storage.ErrCorrupt
	}
	return result, nil
}

func cloneNailDesign(design *v1.NailDesign) *v1.NailDesign {
	if design == nil {
		return nil
	}
	copy := *design
	copy.Colors = append([]string(nil), design.Colors...)
	return &copy
}

func safePresetName(name string) bool {
	if len(name) == 0 || len(name) > 24 || name[0] < 'a' || name[0] > 'z' {
		return false
	}
	for i := 1; i < len(name); i++ {
		c := name[i]
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

func definitionKey(applicationID, namespace, name string) string {
	return "command:v1:definition:" + applicationID + ":" + namespace + ":" + name
}

func decodeDefinition(encoded []byte) (Definition, error) {
	if len(encoded) == 0 || len(encoded) > maxDefinitionBytes {
		return Definition{}, storage.ErrCorrupt
	}
	decoder := json.NewDecoder(bytes.NewReader(encoded))
	decoder.DisallowUnknownFields()
	var definition Definition
	if decoder.Decode(&definition) != nil || decoder.Decode(new(any)) != io.EOF || ValidateDefinition(definition) != nil {
		return Definition{}, storage.ErrCorrupt
	}
	return definition, nil
}

func hash(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}
