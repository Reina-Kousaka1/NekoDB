// Package v1 defines the bounded NekoDB protocol v1 frame format.
package v1

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	Version       = 1
	MaxFrameBytes = 1 << 20
	// MaxVectorDimensions limits vector values accepted by protocol v1.
	MaxVectorDimensions = 2048
	// MaxVectorTopK limits vector search results accepted by protocol v1.
	MaxVectorTopK               = 100
	MaxVectorMetadataEntries    = 32
	MaxVectorMetadataKeyBytes   = 64
	MaxVectorMetadataValueBytes = 512
	MaxVectorMetadataBytes      = 4 << 10
	maxIDBytes                  = 128
	maxNameBytes                = 64
	maxKeyBytes                 = 256
	maxValueBytes               = 700 << 10
	// MaxEconomyAuditEntries caps complete per-wallet ledger audits.
	MaxEconomyAuditEntries = 100_000
)

var ErrInvalidFrame = errors.New("invalid NekoDB protocol frame")

type Request struct {
	Version                    int                        `json:"version"`
	RequestID                  string                     `json:"request_id"`
	Operation                  string                     `json:"operation"`
	Command                    string                     `json:"command,omitempty"`
	ResponseContext            string                     `json:"response_context,omitempty"`
	ResponseLocale             string                     `json:"response_locale,omitempty"`
	TargetApplicationID        string                     `json:"target_application_id,omitempty"`
	Namespace                  string                     `json:"namespace,omitempty"`
	Key                        string                     `json:"key,omitempty"`
	GuildID                    string                     `json:"guild_id,omitempty"`
	UserID                     string                     `json:"user_id,omitempty"`
	ActorID                    string                     `json:"actor_id,omitempty"`
	RecipientID                string                     `json:"recipient_id,omitempty"`
	ItemID                     string                     `json:"item_id,omitempty"`
	ListingID                  string                     `json:"listing_id,omitempty"`
	MarketplaceCursor          string                     `json:"marketplace_cursor,omitempty"`
	MarketplaceAction          string                     `json:"marketplace_action,omitempty"`
	StockAction                string                     `json:"stock_action,omitempty"`
	CryptoAction               string                     `json:"crypto_action,omitempty"`
	Quantity                   int64                      `json:"quantity,omitempty"`
	Slot                       string                     `json:"slot,omitempty"`
	PresetAction               string                     `json:"preset_action,omitempty"`
	PresetName                 string                     `json:"preset_name,omitempty"`
	TransformationAction       string                     `json:"transformation_action,omitempty"`
	DataTypeAction             string                     `json:"data_type_action,omitempty"`
	Member                     string                     `json:"member,omitempty"`
	PurchaseReference          string                     `json:"purchase_reference,omitempty"`
	BankAction                 string                     `json:"bank_action,omitempty"`
	LoanAction                 string                     `json:"loan_action,omitempty"`
	BountyAction               string                     `json:"bounty_action,omitempty"`
	BountyID                   string                     `json:"bounty_id,omitempty"`
	BountyDescription          string                     `json:"bounty_description,omitempty"`
	GiveawayAction             string                     `json:"giveaway_action,omitempty"`
	GiveawayID                 string                     `json:"giveaway_id,omitempty"`
	GiveawayTitle              string                     `json:"giveaway_title,omitempty"`
	UpgradeAction              string                     `json:"upgrade_action,omitempty"`
	CompanyAction              string                     `json:"company_action,omitempty"`
	CompanyName                string                     `json:"company_name,omitempty"`
	CompanyID                  string                     `json:"company_id,omitempty"`
	PropertyAction             string                     `json:"property_action,omitempty"`
	PropertyID                 string                     `json:"property_id,omitempty"`
	MiningRigAction            string                     `json:"mining_rig_action,omitempty"`
	PrestigeAction             string                     `json:"prestige_action,omitempty"`
	AchievementAction          string                     `json:"achievement_action,omitempty"`
	AchievementID              string                     `json:"achievement_id,omitempty"`
	ReminderAction             string                     `json:"reminder_action,omitempty"`
	ReminderID                 string                     `json:"reminder_id,omitempty"`
	ReminderText               string                     `json:"reminder_text,omitempty"`
	ReminderDueAt              *time.Time                 `json:"reminder_due_at,omitempty"`
	ReminderClaimID            string                     `json:"reminder_claim_id,omitempty"`
	ReminderLimit              int                        `json:"reminder_limit,omitempty"`
	Amount                     int64                      `json:"amount,omitempty"`
	ExpectedCounter            *int64                     `json:"expected_counter,omitempty"`
	ExpectedCounterExists      *bool                      `json:"expected_counter_exists,omitempty"`
	CounterValue               *int64                     `json:"counter_value,omitempty"`
	Limit                      int                        `json:"limit,omitempty"`
	Score                      *int64                     `json:"score,omitempty"`
	MinScore                   *int64                     `json:"min_score,omitempty"`
	MaxScore                   *int64                     `json:"max_score,omitempty"`
	ModerationAction           string                     `json:"moderation_action,omitempty"`
	ModerationPhase            string                     `json:"moderation_phase,omitempty"`
	ModerationOutcome          string                     `json:"moderation_outcome,omitempty"`
	ModerationCaseNumber       uint64                     `json:"moderation_case_number,omitempty"`
	AutoModAction              string                     `json:"automod_action,omitempty"`
	ExpectedVersion            uint64                     `json:"expected_version,omitempty"`
	AutoModConfig              *AutoModConfig             `json:"automod_config,omitempty"`
	AutoModEvent               *AutoModEvent              `json:"automod_event,omitempty"`
	ModmailAction              string                     `json:"modmail_action,omitempty"`
	ModmailMessageID           string                     `json:"modmail_message_id,omitempty"`
	ModmailDirection           string                     `json:"modmail_direction,omitempty"`
	ModmailContent             string                     `json:"modmail_content,omitempty"`
	ModmailGeneration          uint64                     `json:"modmail_generation,omitempty"`
	ModmailCursor              string                     `json:"modmail_cursor,omitempty"`
	ModmailDelivery            *ModmailDeliveryMessage    `json:"modmail_delivery,omitempty"`
	ModmailClaimID             string                     `json:"modmail_claim_id,omitempty"`
	ModmailChannelID           string                     `json:"modmail_channel_id,omitempty"`
	ModmailChannelMessageID    string                     `json:"modmail_channel_message_id,omitempty"`
	SuggestionAction           string                     `json:"suggestion_action,omitempty"`
	SuggestionMessageID        string                     `json:"suggestion_message_id,omitempty"`
	SuggestionDelivery         *SuggestionDeliveryMessage `json:"suggestion_delivery,omitempty"`
	SuggestionClaimID          string                     `json:"suggestion_claim_id,omitempty"`
	SuggestionDiscordMessageID string                     `json:"suggestion_discord_message_id,omitempty"`
	SocialAction               string                     `json:"social_action,omitempty"`
	RelationshipAction         string                     `json:"relationship_action,omitempty"`
	CareerAction               string                     `json:"career_action,omitempty"`
	CareerCode                 string                     `json:"career_code,omitempty"`
	CareerActivity             string                     `json:"career_activity,omitempty"`
	TargetID                   string                     `json:"target_id,omitempty"`
	Reason                     string                     `json:"reason,omitempty"`
	DurationMS                 int64                      `json:"duration_ms,omitempty"`
	PurgeLimit                 int                        `json:"purge_limit,omitempty"`
	Value                      []byte                     `json:"value,omitempty"`
	IdempotencyKey             string                     `json:"idempotency_key,omitempty"`
	VectorCollection           string                     `json:"vector_collection,omitempty"`
	VectorID                   string                     `json:"vector_id,omitempty"`
	Vector                     []float32                  `json:"vector,omitempty"`
	VectorDimensions           int                        `json:"vector_dimensions,omitempty"`
	VectorMetric               string                     `json:"vector_metric,omitempty"`
	VectorTopK                 int                        `json:"vector_top_k,omitempty"`
	VectorMinScore             *float64                   `json:"vector_min_score,omitempty"`
	VectorMaxDistance          *float64                   `json:"vector_max_distance,omitempty"`
	VectorUpdatedAfter         *time.Time                 `json:"vector_updated_after,omitempty"`
	VectorUpdatedBefore        *time.Time                 `json:"vector_updated_before,omitempty"`
	VectorMetadata             map[string]string          `json:"vector_metadata,omitempty"`
	VectorMetadataFilter       map[string]string          `json:"vector_metadata_filter,omitempty"`
}

type Response struct {
	Version           int                 `json:"version"`
	RequestID         string              `json:"request_id"`
	OK                bool                `json:"ok"`
	Code              string              `json:"code,omitempty"`
	Message           string              `json:"message,omitempty"`
	Found             bool                `json:"found,omitempty"`
	Value             []byte              `json:"value,omitempty"`
	Duplicate         bool                `json:"duplicate,omitempty"`
	Receipt           *Receipt            `json:"receipt,omitempty"`
	Stats             *StorageStats       `json:"stats,omitempty"`
	Metrics           *RuntimeMetrics     `json:"metrics,omitempty"`
	Daily             *DailyResult        `json:"daily,omitempty"`
	Balance           *int64              `json:"balance,omitempty"`
	Transfer          *TransferResult     `json:"transfer,omitempty"`
	EconomyHistory    *EconomyHistoryPage `json:"economy_history,omitempty"`
	EconomyAudit      *EconomyAudit       `json:"economy_audit,omitempty"`
	EconomyAdjustment *EconomyAdjustment  `json:"economy_adjustment,omitempty"`
	CommandResult     *CommandResult      `json:"command_result,omitempty"`
	ModerationCases   []ModerationCase    `json:"moderation_cases,omitempty"`
	AutoModConfig     *AutoModConfig      `json:"automod_config,omitempty"`
	AutoModEvents     []AutoModEvent      `json:"automod_events,omitempty"`
	SetChanged        *bool               `json:"set_changed,omitempty"`
	SetExists         *bool               `json:"set_exists,omitempty"`
	SetScore          *int64              `json:"set_score,omitempty"`
	SortedSet         *[]SortedSetEntry   `json:"sorted_set,omitempty"`
	Counter           *int64              `json:"counter,omitempty"`
	CounterExists     *bool               `json:"counter_exists,omitempty"`
	Members           *[]string           `json:"members,omitempty"`
	Changed           *bool               `json:"changed,omitempty"`
	ListLength        *int                `json:"list_length,omitempty"`
	VectorCollection  *VectorCollection   `json:"vector_collection,omitempty"`
	VectorRecord      *VectorRecord       `json:"vector_record,omitempty"`
	VectorResults     []VectorResult      `json:"vector_results,omitempty"`
}

// VectorCollection describes the fixed dimension and bounded size of one
// application-, namespace-, and guild-scoped collection.
type VectorCollection struct {
	Name       string `json:"name"`
	GuildID    string `json:"guild_id"`
	Dimensions int    `json:"dimensions"`
	Count      int    `json:"count"`
}

// VectorRecord contains one persisted dense vector and its last update time.
type VectorRecord struct {
	ID        string            `json:"id"`
	Values    []float32         `json:"values"`
	Metadata  map[string]string `json:"metadata,omitempty"`
	UpdatedAt time.Time         `json:"updated_at"`
}

// VectorResult contains one exact top-k match. Scores are ordered descending
// for cosine similarity and dot product, and ascending for L2 distance.
type VectorResult struct {
	ID    string  `json:"id"`
	Score float64 `json:"score"`
}

// Capabilities is the bounded, authenticated protocol-v1 capability payload.
// It is carried in Response.Value to preserve the existing response schema.
type Capabilities struct {
	ProtocolVersion int      `json:"protocol_version"`
	Operations      []string `json:"operations"`
}

// EconomyAudit is aggregate evidence from a complete audit of one guild wallet.
// The protocol never returns individual ledger records through this operation.
type EconomyAudit struct {
	GuildID       string `json:"guild_id"`
	UserID        string `json:"user_id"`
	LedgerEntries uint64 `json:"ledger_entries"`
	Consistent    bool   `json:"consistent"`
}

// EconomyHistoryPage is a bounded newest-first page for one guild wallet.
type EconomyHistoryPage struct {
	Entries    []EconomyLedgerEntry `json:"entries"`
	NextCursor string               `json:"next_cursor,omitempty"`
	More       bool                 `json:"more"`
}

// EconomyLedgerEntry is one committed wallet, bank, or loan ledger event.
type EconomyLedgerEntry struct {
	Sequence       uint64    `json:"sequence"`
	ID             string    `json:"id"`
	GuildID        string    `json:"guild_id"`
	UserID         string    `json:"user_id"`
	Kind           string    `json:"kind"`
	WalletDelta    int64     `json:"wallet_delta"`
	BankDelta      int64     `json:"bank_delta,omitempty"`
	LoanDelta      int64     `json:"loan_delta,omitempty"`
	WalletBalance  int64     `json:"wallet_balance"`
	BankBalance    int64     `json:"bank_balance"`
	LoanBalance    int64     `json:"loan_balance,omitempty"`
	CounterpartyID string    `json:"counterparty_id,omitempty"`
	AssetID        string    `json:"asset_id,omitempty"`
	Shares         int64     `json:"shares,omitempty"`
	ActorID        string    `json:"actor_id,omitempty"`
	Reason         string    `json:"reason,omitempty"`
	Reference      string    `json:"reference"`
	OccurredAt     time.Time `json:"occurred_at"`
}

// SortedSetEntry is one member and signed score returned by a bounded protocol query.
type SortedSetEntry struct {
	Member string `json:"member"`
	Score  int64  `json:"score"`
}

// CommandDefinition is the bounded, data-only command schema accepted by the
// native command engine. Its Kind must match a compiled operation.
type AchievementDefinition struct {
	ID                    string `json:"id"`
	Name                  string `json:"name"`
	RequiredExperience    int64  `json:"required_experience,omitempty"`
	RequiredDailyStreak   uint64 `json:"required_daily_streak,omitempty"`
	RequiredWalletBalance int64  `json:"required_wallet_balance,omitempty"`
	RequiredLevel         uint64 `json:"required_level,omitempty"`
	RewardNekoCoins       int64  `json:"reward_nekocoins"`
}

type CommandDefinition struct {
	Name                   string                    `json:"name"`
	Version                uint64                    `json:"version"`
	Kind                   string                    `json:"kind"`
	Enabled                bool                      `json:"enabled"`
	DailyReward            int64                     `json:"daily_reward,omitempty"`
	RewardAmount           int64                     `json:"reward_amount,omitempty"`
	CooldownMS             int64                     `json:"cooldown_ms,omitempty"`
	MaxBet                 int64                     `json:"max_bet,omitempty"`
	RobSuccessBPS          uint16                    `json:"rob_success_bps,omitempty"`
	RobMaxAmount           int64                     `json:"rob_max_amount,omitempty"`
	LoanLimit              int64                     `json:"loan_limit,omitempty"`
	LoanInterestBPS        uint16                    `json:"loan_interest_bps,omitempty"`
	BountyMaxReward        int64                     `json:"bounty_max_reward,omitempty"`
	GiveawayMaxReward      int64                     `json:"giveaway_max_reward,omitempty"`
	UpgradeBaseCost        int64                     `json:"upgrade_base_cost,omitempty"`
	UpgradeCostStep        int64                     `json:"upgrade_cost_step,omitempty"`
	UpgradeMaxLevel        uint16                    `json:"upgrade_max_level,omitempty"`
	UpgradeBonusBPS        uint16                    `json:"upgrade_bonus_bps,omitempty"`
	CompanyFoundingCost    int64                     `json:"company_founding_cost,omitempty"`
	CompanyDailyRevenue    int64                     `json:"company_daily_revenue,omitempty"`
	CompanyUpgradeBaseCost int64                     `json:"company_upgrade_base_cost,omitempty"`
	CompanyUpgradeCostStep int64                     `json:"company_upgrade_cost_step,omitempty"`
	CompanyRevenuePerLevel int64                     `json:"company_revenue_per_level,omitempty"`
	CompanyMaxLevel        uint16                    `json:"company_max_level,omitempty"`
	CompanyAssets          []CompanyAssetDefinition  `json:"company_assets,omitempty"`
	PropertyPurchaseCost   int64                     `json:"property_purchase_cost,omitempty"`
	PropertyDailyIncome    int64                     `json:"property_daily_income,omitempty"`
	PropertyAssets         []PropertyAssetDefinition `json:"property_assets,omitempty"`
	MiningRigPurchaseCost  int64                     `json:"mining_rig_purchase_cost,omitempty"`
	MiningRigPowerCost     int64                     `json:"mining_rig_power_cost,omitempty"`
	MiningRigAssetID       string                    `json:"mining_rig_asset_id,omitempty"`
	MiningRigUnits         int64                     `json:"mining_rig_units,omitempty"`
	SlotSymbols            []SlotSymbol              `json:"slot_symbols,omitempty"`
	CrateID                string                    `json:"crate_id,omitempty"`
	CrateName              string                    `json:"crate_name,omitempty"`
	CrateOutcomes          []CrateOutcome            `json:"crate_outcomes,omitempty"`
	Products               []CatalogProduct          `json:"products,omitempty"`
	StockAssets            []StockDefinition         `json:"stock_assets,omitempty"`
	CryptoAssets           []CryptoDefinition        `json:"crypto_assets,omitempty"`
	Rotation               *CatalogRotation          `json:"rotation,omitempty"`
	CalendarCommand        string                    `json:"calendar_command,omitempty"`
	Calendar               *FashionCalendar          `json:"calendar,omitempty"`
	Transformations        []TransformationVariant   `json:"transformations,omitempty"`
	ResponseVariants       []PersonaResponseVariant  `json:"response_variants,omitempty"`
	TranscriptRetentionMS  int64                     `json:"transcript_retention_ms,omitempty"`
	SocialCooldownMS       int64                     `json:"social_cooldown_ms,omitempty"`
	CareerSwitchCooldownMS int64                     `json:"career_switch_cooldown_ms,omitempty"`
	Careers                []CareerTrack             `json:"careers,omitempty"`
	Achievements           []AchievementDefinition   `json:"achievements,omitempty"`
}

// SlotSymbol defines a weighted slot reel symbol and its gross three-match payout.
type SlotSymbol struct {
	ID               string `json:"id"`
	Name             string `json:"name"`
	Weight           uint16 `json:"weight"`
	PayoutMultiplier uint32 `json:"payout_multiplier_bps"`
}

// CrateOutcome defines a bounded weighted inventory reward for one crate.
type CrateOutcome struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	Count  int64  `json:"count"`
	Weight uint16 `json:"weight"`
}

// StockDefinition configures one bounded virtual NekoCoin market asset.
type StockDefinition struct {
	ID              string `json:"id"`
	Name            string `json:"name"`
	InitialPrice    int64  `json:"initial_price"`
	MinimumPrice    int64  `json:"minimum_price"`
	MaximumPrice    int64  `json:"maximum_price"`
	MaxDailyMoveBPS int64  `json:"max_daily_move_bps"`
	DividendBPS     uint16 `json:"dividend_bps,omitempty"`
}

// CryptoDefinition configures one virtual token at a fixed NekoCoin exchange rate.
type CryptoDefinition struct {
	ID             string `json:"id"`
	Name           string `json:"name"`
	PriceNekoCoins int64  `json:"price_nekocoins"`
}

// CatalogRotation selects a stable, weighted subset of a purchase catalog for
// each fixed UTC interval. The selection is deterministic for the definition,
// application, namespace, guild, and interval.
type CatalogRotation struct {
	IntervalMS int64 `json:"interval_ms"`
	Count      int   `json:"count"`
}

// CareerTrack is a bounded career path accepted by the typed command engine.
type CareerTrack struct {
	Code    string         `json:"code"`
	Name    string         `json:"name"`
	Actions []CareerAction `json:"actions"`
}

// CareerAction defines one configured career activity.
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

// CareerPrerequisite names a completed action required by another action.
type CareerPrerequisite struct {
	CareerCode string `json:"career_code"`
	ActionCode string `json:"action_code"`
}

type TransformationVariant struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	Ears   string `json:"ears"`
	Tail   string `json:"tail"`
	Outfit string `json:"outfit"`
}

type PersonaResponseVariant struct {
	ID      string `json:"id"`
	Context string `json:"context"`
	Locale  string `json:"locale,omitempty"`
	Text    string `json:"text"`
	Weight  uint16 `json:"weight"`
}

// FashionCalendar is the bounded data contract for a configured collection schedule.
type FashionCalendar struct {
	TimeZone          string                  `json:"time_zone"`
	Region            string                  `json:"region,omitempty"`
	DefaultCollection string                  `json:"default_collection"`
	Guilds            []GuildCalendarSettings `json:"guilds,omitempty"`
	Seasons           []SeasonRange           `json:"seasons,omitempty"`
	Segments          []DaySegment            `json:"segments"`
	Events            []CalendarEvent         `json:"events,omitempty"`
	Rules             []CollectionRule        `json:"rules,omitempty"`
}

type GuildCalendarSettings struct {
	GuildID           string `json:"guild_id"`
	TimeZone          string `json:"time_zone"`
	Region            string `json:"region,omitempty"`
	DefaultCollection string `json:"default_collection,omitempty"`
}

type SeasonRange struct {
	Name      string `json:"name"`
	StartDate string `json:"start_date"`
	EndDate   string `json:"end_date"`
}

type DaySegment struct {
	Name      string `json:"name"`
	StartTime string `json:"start_time"`
	EndTime   string `json:"end_time"`
	Priority  int    `json:"priority"`
}

type CalendarEvent struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	Date   string `json:"date"`
	Region string `json:"region,omitempty"`
}

type CollectionRule struct {
	GuildID      string `json:"guild_id,omitempty"`
	CollectionID string `json:"collection_id"`
	Name         string `json:"name"`
	Priority     int    `json:"priority"`
	Season       string `json:"season,omitempty"`
	Weekday      *int   `json:"weekday,omitempty"`
	Segment      string `json:"segment,omitempty"`
	EventID      string `json:"event_id,omitempty"`
}

// ActiveCollection is the calendar selection for one server-local instant.
type ActiveCollection struct {
	GuildID      string    `json:"guild_id"`
	CollectionID string    `json:"collection_id"`
	Name         string    `json:"name"`
	TimeZone     string    `json:"time_zone"`
	LocalDate    string    `json:"local_date"`
	Season       string    `json:"season,omitempty"`
	Segment      string    `json:"segment,omitempty"`
	EventID      string    `json:"event_id,omitempty"`
	EvaluatedAt  time.Time `json:"evaluated_at"`
}

// CatalogProduct is a product configured for a purchase command. Pricing is
// optional; a nil rule preserves the product's fixed price.
type CatalogProduct struct {
	ID             string      `json:"id"`
	Name           string      `json:"name"`
	Price          int64       `json:"price"`
	StockLimit     int64       `json:"stock_limit,omitempty"`
	Pricing        *PriceRule  `json:"pricing,omitempty"`
	CollectionID   string      `json:"collection_id,omitempty"`
	RemainingStock int64       `json:"remaining_stock,omitempty"`
	Slot           string      `json:"slot,omitempty"`
	Category       string      `json:"category,omitempty"`
	NailDesign     *NailDesign `json:"nail_design,omitempty"`
	PreviewURL     string      `json:"preview_url,omitempty"`
	RotationWeight uint16      `json:"rotation_weight,omitempty"`
}

// ValidCatalogPreviewURL accepts an optional HTTPS link for catalog
// presentation. It validates URL syntax, not whether the host is publicly
// reachable. NekoDB never fetches the link; credentials, query parameters,
// fragments, whitespace, and mention syntax are rejected.
func ValidCatalogPreviewURL(value string) bool {
	if value == "" {
		return true
	}
	if len(value) > 512 || strings.ContainsAny(value, " \t\r\n<>\\@?#") {
		return false
	}
	parsed, err := url.ParseRequestURI(value)
	if err != nil || !strings.EqualFold(parsed.Scheme, "https") || parsed.Opaque != "" || parsed.Hostname() == "" ||
		parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" || parsed.RawFragment != "" {
		return false
	}
	return parsed.Port() == "" || parsed.Port() == "443"
}

// PriceRule adjusts the base price per prior sale and clamps it to the bounds.
type PriceRule struct {
	Step    int64 `json:"step"`
	Floor   int64 `json:"floor"`
	Ceiling int64 `json:"ceiling"`
}

// NailDesign contains bounded catalog metadata for a cosmetic nail item.
type NailDesign struct {
	Colors []string `json:"colors"`
	Shape  string   `json:"shape"`
	Length string   `json:"length"`
	Design string   `json:"design"`
	Finish string   `json:"finish"`
	Rarity string   `json:"rarity"`
	Season string   `json:"season,omitempty"`
}

// CommandResult is the typed result of executing one stored command definition.
type CommandResult struct {
	Name                 string                   `json:"name"`
	DefinitionVersion    uint64                   `json:"definition_version"`
	Kind                 string                   `json:"kind"`
	Duplicate            bool                     `json:"duplicate,omitempty"`
	Daily                *DailyResult             `json:"daily,omitempty"`
	Balance              *int64                   `json:"balance,omitempty"`
	Transfer             *TransferResult          `json:"transfer,omitempty"`
	Rob                  *RobResult               `json:"rob,omitempty"`
	StockMarket          *StockMarketResult       `json:"stock_market,omitempty"`
	CryptoMarket         *CryptoMarketResult      `json:"crypto_market,omitempty"`
	Reward               *RewardResult            `json:"reward,omitempty"`
	Slots                *SlotsResult             `json:"slots,omitempty"`
	Coinflip             *CoinflipResult          `json:"coinflip,omitempty"`
	RockPaperScissors    *RockPaperScissorsResult `json:"rockpaperscissors,omitempty"`
	CrateOpen            *CrateOpenResult         `json:"crate_open,omitempty"`
	Profile              *ProfileResult           `json:"profile,omitempty"`
	Purchase             *PurchaseResult          `json:"purchase,omitempty"`
	MarketListings       []MarketListing          `json:"market_listings,omitempty"`
	MarketCursor         string                   `json:"market_cursor,omitempty"`
	MarketMore           bool                     `json:"market_more,omitempty"`
	MarketListing        *MarketListingResult     `json:"market_listing,omitempty"`
	MarketPurchase       *MarketPurchaseResult    `json:"market_purchase,omitempty"`
	Refund               *RefundResult            `json:"refund,omitempty"`
	Inventory            []InventoryItem          `json:"inventory,omitempty"`
	Catalog              []CatalogProduct         `json:"catalog,omitempty"`
	Experience           *ExperienceResult        `json:"experience,omitempty"`
	ModerationCase       *ModerationCase          `json:"moderation_case,omitempty"`
	Bank                 *BankResult              `json:"bank,omitempty"`
	Loan                 *LoanResult              `json:"loan,omitempty"`
	Bounty               *BountyResult            `json:"bounty,omitempty"`
	Giveaway             *GiveawayResult          `json:"giveaway,omitempty"`
	Upgrade              *UpgradeResult           `json:"upgrade,omitempty"`
	Company              *CompanyResult           `json:"company,omitempty"`
	CompanyPortfolio     *CompanyPortfolioResult  `json:"company_portfolio,omitempty"`
	Property             *PropertyResult          `json:"property,omitempty"`
	PropertyPortfolio    *PropertyPortfolioResult `json:"property_portfolio,omitempty"`
	MiningRig            *MiningRigResult         `json:"mining_rig,omitempty"`
	Prestige             *PrestigeResult          `json:"prestige,omitempty"`
	Achievements         *AchievementsResult      `json:"achievements,omitempty"`
	Wardrobe             []WardrobeItem           `json:"wardrobe"`
	WardrobeChange       *WardrobeResult          `json:"wardrobe_change,omitempty"`
	WardrobePresets      []WardrobePreset         `json:"wardrobe_presets"`
	WardrobePreset       *WardrobePresetResult    `json:"wardrobe_preset,omitempty"`
	ActiveCollection     *ActiveCollection        `json:"active_collection,omitempty"`
	Transformation       *Transformation          `json:"transformation,omitempty"`
	TransformationActive bool                     `json:"transformation_active,omitempty"`
	ModmailSession       *ModmailSession          `json:"modmail_session,omitempty"`
	ModmailTranscript    *ModmailTranscriptPage   `json:"modmail_transcript,omitempty"`
	TranscriptPruned     int                      `json:"transcript_pruned,omitempty"`
	ModmailDelivery      *ModmailDeliveryItem     `json:"modmail_delivery,omitempty"`
	ModmailAffected      int                      `json:"modmail_affected,omitempty"`
	SuggestionDelivery   *SuggestionDeliveryItem  `json:"suggestion_delivery,omitempty"`
	SuggestionAffected   int                      `json:"suggestion_affected,omitempty"`
	SocialConsent        *SocialConsentResult     `json:"social_consent,omitempty"`
	SocialAction         *SocialActionResult      `json:"social_action,omitempty"`
	Relationship         *RelationshipResult      `json:"relationship,omitempty"`
	CareerProfile        *CareerProfile           `json:"career_profile,omitempty"`
	Career               *CareerResult            `json:"career,omitempty"`
	Reminder             *ReminderItem            `json:"reminder,omitempty"`
	Reminders            []ReminderItem           `json:"reminders,omitempty"`
	ReminderAffected     int                      `json:"reminder_affected,omitempty"`
	PersonaResponse      string                   `json:"persona_response,omitempty"`
}

// ReminderItem is a bounded, durable scheduled message owned by a guild member.
type ReminderItem struct {
	GuildID       string    `json:"guild_id"`
	UserID        string    `json:"user_id"`
	ID            string    `json:"id"`
	Text          string    `json:"text,omitempty"`
	PayloadDigest string    `json:"payload_digest"`
	DueAt         time.Time `json:"due_at"`
	CreatedAt     time.Time `json:"created_at"`
	ExpiresAt     time.Time `json:"expires_at"`
	State         string    `json:"state"`
	ClaimID       string    `json:"claim_id,omitempty"`
	ClaimUntil    time.Time `json:"claim_until,omitempty"`
	DeliveredAt   time.Time `json:"delivered_at,omitempty"`
}

// UpgradeResult is the bounded result of viewing or buying a work-upgrade level.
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
}

// CompanyResult reports one configured, guild-scoped virtual company action.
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
}

// CompanyAssetDefinition configures one virtual company type.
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

// CompanyAssetState reports ownership and terms for a configured virtual company.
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

// CompanyPortfolioResult is the bounded output of a company catalog operation.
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
}

// PropertyResult reports one configured, guild-scoped virtual property action.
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
}

// PropertyAssetDefinition configures one operator-managed virtual property type.
type PropertyAssetDefinition struct {
	ID           string `json:"id"`
	Name         string `json:"name"`
	PurchaseCost int64  `json:"purchase_cost"`
	DailyIncome  int64  `json:"daily_income"`
}

// PropertyAssetState reports ownership and the fixed income schedule for one
// configured virtual property type.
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

// PropertyPortfolioResult is the bounded output of a property catalog action.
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
}

// MiningRigResult reports a non-convertible, guild-scoped virtual mining operation.
type MiningRigResult struct {
	Action            string    `json:"action"`
	GuildID           string    `json:"guild_id"`
	OwnerID           string    `json:"owner_id"`
	AssetID           string    `json:"asset_id"`
	AssetBalance      int64     `json:"asset_balance"`
	WalletBalance     int64     `json:"wallet_balance"`
	Cost              int64     `json:"cost,omitempty"`
	Units             int64     `json:"units,omitempty"`
	PowerPaid         bool      `json:"power_paid"`
	ProductionReadyAt time.Time `json:"production_ready_at,omitempty"`
	PurchasedAt       time.Time `json:"purchased_at"`
	LastMinedAt       time.Time `json:"last_mined_at,omitempty"`
	DefinitionVersion uint64    `json:"definition_version,omitempty"`
}

// PrestigeResult describes a guild-scoped XP reset after a level threshold.
type PrestigeResult struct {
	GuildID            string    `json:"guild_id"`
	UserID             string    `json:"user_id"`
	PreviousExperience int64     `json:"previous_experience"`
	PreviousLevel      uint64    `json:"previous_level"`
	Prestige           uint64    `json:"prestige"`
	ClaimedAt          time.Time `json:"claimed_at"`
	DefinitionVersion  uint64    `json:"definition_version"`
}

// AchievementItem is one configured guild milestone and its current status.
type AchievementItem struct {
	ID              string `json:"id"`
	Name            string `json:"name"`
	RewardNekoCoins int64  `json:"reward_nekocoins"`
	Unlocked        bool   `json:"unlocked"`
	Claimed         bool   `json:"claimed"`
}

// AchievementsResult reports bounded milestone status or a durable reward claim.
type AchievementsResult struct {
	Action            string            `json:"action"`
	GuildID           string            `json:"guild_id"`
	UserID            string            `json:"user_id"`
	AchievementID     string            `json:"achievement_id,omitempty"`
	RewardNekoCoins   int64             `json:"reward_nekocoins,omitempty"`
	Balance           int64             `json:"balance"`
	ClaimedAt         time.Time         `json:"claimed_at,omitempty"`
	Items             []AchievementItem `json:"items,omitempty"`
	DefinitionVersion uint64            `json:"definition_version,omitempty"`
}

// RobResult is the durable result of one guild-scoped robbery attempt.
type RobResult struct {
	GuildID           string    `json:"guild_id"`
	ActorID           string    `json:"actor_id"`
	TargetID          string    `json:"target_id"`
	Succeeded         bool      `json:"succeeded"`
	Amount            int64     `json:"amount"`
	ActorBalance      int64     `json:"actor_balance"`
	TargetBalance     int64     `json:"target_balance"`
	AttemptedAt       time.Time `json:"attempted_at"`
	DefinitionVersion uint64    `json:"definition_version"`
}

// StockMarketResult is the bounded output of one virtual market operation.
type StockMarketResult struct {
	Action            string          `json:"action"`
	GuildID           string          `json:"guild_id"`
	UserID            string          `json:"user_id"`
	AssetID           string          `json:"asset_id,omitempty"`
	Shares            int64           `json:"shares,omitempty"`
	UnitPrice         int64           `json:"unit_price,omitempty"`
	Total             int64           `json:"total,omitempty"`
	Balance           int64           `json:"balance,omitempty"`
	Position          int64           `json:"position,omitempty"`
	Dividend          int64           `json:"dividend,omitempty"`
	DividendDay       string          `json:"dividend_day,omitempty"`
	Quotes            []StockQuote    `json:"quotes,omitempty"`
	Portfolio         []StockPosition `json:"portfolio,omitempty"`
	TransactedAt      time.Time       `json:"transacted_at"`
	DefinitionVersion uint64          `json:"definition_version,omitempty"`
}

type StockQuote struct {
	AssetID string    `json:"asset_id"`
	Name    string    `json:"name"`
	Price   int64     `json:"price"`
	AsOf    time.Time `json:"as_of"`
	Change  int64     `json:"change"`
	GuildID string    `json:"guild_id"`
}

type StockPosition struct {
	AssetID string `json:"asset_id"`
	Name    string `json:"name"`
	Shares  int64  `json:"shares"`
}

// CryptoMarketResult is the bounded output of one virtual token operation.
type CryptoMarketResult struct {
	Action            string          `json:"action"`
	GuildID           string          `json:"guild_id"`
	UserID            string          `json:"user_id"`
	AssetID           string          `json:"asset_id,omitempty"`
	Units             int64           `json:"units,omitempty"`
	UnitPrice         int64           `json:"unit_price_nekocoins,omitempty"`
	Total             int64           `json:"total_nekocoins,omitempty"`
	NekoCoinBalance   int64           `json:"nekocoins_balance,omitempty"`
	Holding           int64           `json:"holding_units,omitempty"`
	Holdings          []CryptoHolding `json:"holdings,omitempty"`
	Quotes            []CryptoQuote   `json:"quotes,omitempty"`
	TransactedAt      time.Time       `json:"transacted_at"`
	DefinitionVersion uint64          `json:"definition_version,omitempty"`
}

type CryptoHolding struct {
	AssetID string `json:"asset_id"`
	Name    string `json:"name"`
	Units   int64  `json:"units"`
}

type CryptoQuote struct {
	AssetID        string `json:"asset_id"`
	Name           string `json:"name"`
	PriceNekoCoins int64  `json:"price_nekocoins"`
}

// SlotsResult is the committed result of one configured, guild-scoped spin.
type SlotsResult struct {
	GuildID           string    `json:"guild_id"`
	UserID            string    `json:"user_id"`
	Bet               int64     `json:"bet"`
	Payout            int64     `json:"payout"`
	Net               int64     `json:"net"`
	Balance           int64     `json:"balance"`
	Symbols           [3]string `json:"symbols"`
	PlayedAt          time.Time `json:"played_at"`
	DefinitionVersion uint64    `json:"definition_version"`
}

// CoinflipResult is the committed result of one configured, guild-scoped wager.
type CoinflipResult struct {
	GuildID           string    `json:"guild_id"`
	UserID            string    `json:"user_id"`
	Choice            string    `json:"choice"`
	Outcome           string    `json:"outcome"`
	Won               bool      `json:"won"`
	Bet               int64     `json:"bet"`
	Payout            int64     `json:"payout"`
	Net               int64     `json:"net"`
	Balance           int64     `json:"balance"`
	PlayedAt          time.Time `json:"played_at"`
	DefinitionVersion uint64    `json:"definition_version"`
}

// RockPaperScissorsResult is the committed result of one configured,
// guild-scoped virtual wager.
type RockPaperScissorsResult struct {
	GuildID           string    `json:"guild_id"`
	UserID            string    `json:"user_id"`
	Choice            string    `json:"choice"`
	Outcome           string    `json:"outcome"`
	Won               bool      `json:"won"`
	Tie               bool      `json:"tie"`
	Bet               int64     `json:"bet"`
	Payout            int64     `json:"payout"`
	Net               int64     `json:"net"`
	Balance           int64     `json:"balance"`
	PlayedAt          time.Time `json:"played_at"`
	DefinitionVersion uint64    `json:"definition_version"`
}

// CrateReward is an aggregated configured item reward.
type CrateReward struct {
	ID    string `json:"id"`
	Name  string `json:"name"`
	Count int64  `json:"count"`
}

// CrateOpenResult is the committed result of one crate-opening request.
type CrateOpenResult struct {
	GuildID           string        `json:"guild_id"`
	UserID            string        `json:"user_id"`
	CrateID           string        `json:"crate_id"`
	CrateName         string        `json:"crate_name"`
	Opened            int64         `json:"opened"`
	Rewards           []CrateReward `json:"rewards"`
	OpenedAt          time.Time     `json:"opened_at"`
	DefinitionVersion uint64        `json:"definition_version"`
}

// CareerProfile is a consistent guild-scoped view of configured career progress.
type CareerProfile struct {
	GuildID       string           `json:"guild_id"`
	UserID        string           `json:"user_id"`
	SelectedCode  string           `json:"selected_code,omitempty"`
	SelectedAt    time.Time        `json:"selected_at,omitempty"`
	SwitchReadyAt time.Time        `json:"switch_ready_at,omitempty"`
	Careers       []CareerProgress `json:"careers"`
}

// CareerProgress reports one career and its available activities.
type CareerProgress struct {
	Code       string                 `json:"code"`
	Name       string                 `json:"name"`
	Experience int64                  `json:"experience"`
	Level      uint64                 `json:"level"`
	Selected   bool                   `json:"selected"`
	Actions    []CareerActionProgress `json:"actions"`
}

// CareerActionProgress reports an activity's configured reward and cooldown.
type CareerActionProgress struct {
	Code                 string               `json:"code"`
	Name                 string               `json:"name"`
	Experience           int64                `json:"experience"`
	Reward               int64                `json:"reward"`
	RequiredLevel        uint64               `json:"required_level"`
	RequiredItemID       string               `json:"required_item_id,omitempty"`
	Prerequisites        []CareerPrerequisite `json:"prerequisites,omitempty"`
	MissingPrerequisites []CareerPrerequisite `json:"missing_prerequisites,omitempty"`
	PrerequisitesMet     bool                 `json:"prerequisites_met"`
	ItemEquipped         bool                 `json:"item_equipped"`
	Unlocked             bool                 `json:"unlocked"`
	CooldownMS           int64                `json:"cooldown_ms"`
	CooldownRemainingMS  int64                `json:"cooldown_remaining_ms,omitempty"`
	Available            bool                 `json:"available"`
}

// CareerResult is the committed result of selecting a career or practicing.
type CareerResult struct {
	GuildID           string    `json:"guild_id"`
	UserID            string    `json:"user_id"`
	CareerCode        string    `json:"career_code"`
	CareerName        string    `json:"career_name"`
	ActionCode        string    `json:"action_code,omitempty"`
	ActionName        string    `json:"action_name,omitempty"`
	ExperienceAwarded int64     `json:"experience_awarded,omitempty"`
	ExperienceTotal   int64     `json:"experience_total,omitempty"`
	Level             uint64    `json:"level"`
	Reward            int64     `json:"reward,omitempty"`
	Balance           int64     `json:"balance,omitempty"`
	CompletedAt       time.Time `json:"completed_at"`
	DefinitionVersion uint64    `json:"definition_version"`
}

type SocialConsentResult struct {
	GuildID   string    `json:"guild_id"`
	UserID    string    `json:"user_id"`
	Enabled   bool      `json:"enabled"`
	Changed   bool      `json:"changed"`
	UpdatedAt time.Time `json:"updated_at"`
}

type SocialActionResult struct {
	GuildID     string    `json:"guild_id"`
	ActorID     string    `json:"actor_id"`
	RecipientID string    `json:"recipient_id"`
	Action      string    `json:"action"`
	OccurredAt  time.Time `json:"occurred_at"`
}

// RelationshipResult is the current pending or accepted relationship state.
type RelationshipResult struct {
	ID          string    `json:"id"`
	GuildID     string    `json:"guild_id"`
	ProposerID  string    `json:"proposer_id"`
	RecipientID string    `json:"recipient_id"`
	Status      string    `json:"status"`
	ProposedAt  time.Time `json:"proposed_at"`
	RespondedAt time.Time `json:"responded_at,omitempty"`
	EndedAt     time.Time `json:"ended_at,omitempty"`
}

// ModmailTranscriptPage is bounded private transcript data for an authorized caller.
type ModmailTranscriptPage struct {
	Entries []ModmailTranscriptEntry `json:"entries"`
	Cursor  string                   `json:"cursor,omitempty"`
	More    bool                     `json:"more"`
}

// ModmailTranscriptEntry is one retained Modmail message body.
type ModmailTranscriptEntry struct {
	GuildID    string    `json:"guild_id"`
	MemberID   string    `json:"member_id"`
	Generation uint64    `json:"generation"`
	MessageID  string    `json:"message_id"`
	ActorID    string    `json:"actor_id"`
	Direction  string    `json:"direction"`
	Content    string    `json:"content"`
	CreatedAt  time.Time `json:"created_at"`
	ExpiresAt  time.Time `json:"expires_at"`
}

// ModmailDeliveryMessage is a bounded private message payload accepted by the
// encrypted delivery outbox.
type ModmailDeliveryMessage struct {
	GuildID     string                      `json:"guild_id"`
	MessageID   string                      `json:"message_id"`
	MemberID    string                      `json:"member_id"`
	Username    string                      `json:"username"`
	Content     string                      `json:"content,omitempty"`
	Timestamp   time.Time                   `json:"timestamp"`
	Attachments []ModmailDeliveryAttachment `json:"attachments,omitempty"`
}

type ModmailDeliveryAttachment struct {
	Name string `json:"name"`
	URL  string `json:"url"`
}

// ModmailDeliveryItem is one queued or resolved delivery record. Its payload
// is only returned to the authenticated application that owns the command.
type ModmailDeliveryItem struct {
	Message          ModmailDeliveryMessage `json:"message"`
	State            string                 `json:"state"`
	ContentDigest    string                 `json:"content_digest"`
	EnqueuedAt       time.Time              `json:"enqueued_at"`
	ExpiresAt        time.Time              `json:"expires_at"`
	ClaimID          string                 `json:"claim_id,omitempty"`
	ClaimUntil       time.Time              `json:"claim_until,omitempty"`
	ChannelID        string                 `json:"channel_id,omitempty"`
	ChannelMessageID string                 `json:"channel_message_id,omitempty"`
	DeliveredAt      time.Time              `json:"delivered_at,omitempty"`
}

// SuggestionDeliveryMessage is the bounded content retained for a suggestion post.
type SuggestionDeliveryMessage struct {
	GuildID   string    `json:"guild_id"`
	RequestID string    `json:"request_id"`
	UserID    string    `json:"user_id"`
	ChannelID string    `json:"channel_id"`
	Content   string    `json:"content,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}

// SuggestionDeliveryItem is a durable, guild-scoped suggestion receipt.
type SuggestionDeliveryItem struct {
	Message          SuggestionDeliveryMessage `json:"message"`
	State            string                    `json:"state"`
	Digest           string                    `json:"digest"`
	CreatedAt        time.Time                 `json:"created_at"`
	ExpiresAt        time.Time                 `json:"expires_at"`
	ClaimID          string                    `json:"claim_id,omitempty"`
	ClaimUntil       time.Time                 `json:"claim_until,omitempty"`
	DiscordMessageID string                    `json:"discord_message_id,omitempty"`
	DeliveredAt      time.Time                 `json:"delivered_at,omitempty"`
}

// ModmailSession is the protocol representation of privacy-minimal lifecycle state.
type ModmailSession struct {
	GuildID      string                `json:"guild_id"`
	MemberID     string                `json:"member_id"`
	Generation   uint64                `json:"generation"`
	State        string                `json:"state"`
	AssignedTo   string                `json:"assigned_to,omitempty"`
	CreatedAt    time.Time             `json:"created_at"`
	UpdatedAt    time.Time             `json:"updated_at"`
	ClosedAt     time.Time             `json:"closed_at,omitempty"`
	RecentEvents []ModmailSessionEvent `json:"recent_events"`
}

// ModmailSessionEvent carries only action metadata, never message content.
type ModmailSessionEvent struct {
	Action string    `json:"action"`
	Actor  string    `json:"actor_id"`
	At     time.Time `json:"at"`
}

type Transformation struct {
	GuildID   string    `json:"guild_id"`
	UserID    string    `json:"user_id"`
	Variant   string    `json:"variant"`
	Ears      string    `json:"ears"`
	Tail      string    `json:"tail"`
	Outfit    string    `json:"outfit"`
	StartedAt time.Time `json:"started_at"`
	ExpiresAt time.Time `json:"expires_at"`
}

// WardrobeItem is one equipped cosmetic item in a guild-scoped slot.
type WardrobeItem struct {
	Slot              string    `json:"slot"`
	ItemID            string    `json:"item_id"`
	Name              string    `json:"name"`
	EquippedAt        time.Time `json:"equipped_at"`
	DefinitionVersion uint64    `json:"definition_version,omitempty"`
}

// WardrobeResult reports a committed equip or unequip operation.
type WardrobeResult struct {
	GuildID           string    `json:"guild_id"`
	UserID            string    `json:"user_id"`
	Slot              string    `json:"slot"`
	ItemID            string    `json:"item_id,omitempty"`
	Name              string    `json:"name,omitempty"`
	EquippedAt        time.Time `json:"equipped_at"`
	DefinitionVersion uint64    `json:"definition_version,omitempty"`
}

// WardrobePreset is a saved outfit scoped to one guild member.
type WardrobePreset struct {
	Name    string         `json:"name"`
	Items   []WardrobeItem `json:"items"`
	SavedAt time.Time      `json:"saved_at"`
}

// WardrobePresetResult is the durable result of one preset operation.
type WardrobePresetResult struct {
	GuildID string         `json:"guild_id"`
	UserID  string         `json:"user_id"`
	Name    string         `json:"name"`
	Items   []WardrobeItem `json:"items"`
	At      time.Time      `json:"at"`
	Deleted bool           `json:"deleted,omitempty"`
}

// ModerationCaseStatus is the durable external-action state of a moderation case.
type ModerationCaseStatus string

const (
	// ModerationCaseStatusPending means the external action has no confirmed outcome.
	ModerationCaseStatusPending ModerationCaseStatus = "pending"
	// ModerationCaseStatusSucceeded means the external action was confirmed successful.
	ModerationCaseStatusSucceeded ModerationCaseStatus = "succeeded"
	// ModerationCaseStatusFailed means the external action was confirmed not applied.
	ModerationCaseStatusFailed ModerationCaseStatus = "failed"
	// ModerationCaseStatusUnknown means the external action outcome is ambiguous.
	ModerationCaseStatusUnknown ModerationCaseStatus = "unknown"
)

// ModerationCase is one durable server-scoped moderation record.
type ModerationCase struct {
	GuildID           string               `json:"guild_id"`
	Number            uint64               `json:"number"`
	ActorID           string               `json:"actor_id"`
	TargetID          string               `json:"target_id"`
	Action            string               `json:"action"`
	Reason            string               `json:"reason,omitempty"`
	Duration          int64                `json:"duration_ms,omitempty"`
	PurgeLimit        int                  `json:"purge_limit,omitempty"`
	CreatedAt         time.Time            `json:"created_at"`
	Status            ModerationCaseStatus `json:"status"`
	CompletedAt       time.Time            `json:"completed_at,omitempty"`
	ResolutionOutcome string               `json:"resolution_outcome,omitempty"`
	ResolvedBy        string               `json:"resolved_by,omitempty"`
	ResolutionNote    string               `json:"resolution_note,omitempty"`
	ResolvedAt        time.Time            `json:"resolved_at,omitempty"`
}

// AutoModRule is a bounded detection-only guild policy.
type AutoModRule struct {
	ID        string `json:"id"`
	Enabled   bool   `json:"enabled"`
	Threshold int    `json:"threshold"`
	WindowMS  int64  `json:"window_ms,omitempty"`
}

// AutoModConfig is the versioned per-guild detection configuration.
type AutoModConfig struct {
	GuildID string        `json:"guild_id"`
	Version uint64        `json:"version"`
	Enabled bool          `json:"enabled"`
	Rules   []AutoModRule `json:"rules"`
	Updated time.Time     `json:"updated_at,omitempty"`
}

// AutoModEvent is a privacy-minimal detection audit record without raw content.
type AutoModEvent struct {
	GuildID    string    `json:"guild_id"`
	Ordinal    uint64    `json:"ordinal"`
	MessageID  string    `json:"message_id"`
	ChannelID  string    `json:"channel_id"`
	UserID     string    `json:"user_id"`
	RuleID     string    `json:"rule_id"`
	ObservedAt time.Time `json:"observed_at"`
}

// RewardResult is a committed non-daily reward claim returned by the command engine.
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
}

// ProfileResult is a consistent guild-scoped wallet and daily-streak view.
type ProfileResult struct {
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

// BankResult reports one committed wallet/bank movement.
type BankResult struct {
	Action            string    `json:"action"`
	GuildID           string    `json:"guild_id"`
	UserID            string    `json:"user_id"`
	Amount            int64     `json:"amount"`
	WalletBalance     int64     `json:"wallet_balance"`
	BankBalance       int64     `json:"bank_balance"`
	TransactedAt      time.Time `json:"transacted_at"`
	DefinitionVersion uint64    `json:"definition_version,omitempty"`
}

// LoanResult reports one committed virtual loan or a read-only debt status.
type LoanResult struct {
	Action            string    `json:"action"`
	GuildID           string    `json:"guild_id"`
	UserID            string    `json:"user_id"`
	Amount            int64     `json:"amount"`
	Fee               int64     `json:"fee,omitempty"`
	DebtBalance       int64     `json:"debt_balance"`
	WalletBalance     int64     `json:"wallet_balance"`
	TransactedAt      time.Time `json:"transacted_at,omitempty"`
	DefinitionVersion uint64    `json:"definition_version,omitempty"`
}

// BountyResult is a bounded guild-scoped task reward state.
type BountyResult struct {
	Action            string         `json:"action"`
	GuildID           string         `json:"guild_id"`
	BountyID          string         `json:"bounty_id,omitempty"`
	CreatorID         string         `json:"creator_id,omitempty"`
	ClaimantID        string         `json:"claimant_id,omitempty"`
	Description       string         `json:"description,omitempty"`
	State             string         `json:"state,omitempty"`
	Reward            int64          `json:"reward,omitempty"`
	WalletBalance     int64          `json:"wallet_balance,omitempty"`
	UpdatedAt         time.Time      `json:"updated_at,omitempty"`
	DefinitionVersion uint64         `json:"definition_version,omitempty"`
	Bounties          []BountyResult `json:"bounties,omitempty"`
}

// GiveawayResult is one bounded guild-scoped, escrowed random-prize giveaway.
type GiveawayResult struct {
	Action            string           `json:"action"`
	GuildID           string           `json:"guild_id"`
	GiveawayID        string           `json:"giveaway_id,omitempty"`
	CreatorID         string           `json:"creator_id,omitempty"`
	Title             string           `json:"title,omitempty"`
	State             string           `json:"state,omitempty"`
	Reward            int64            `json:"reward,omitempty"`
	Participants      uint32           `json:"participants,omitempty"`
	WinnerID          string           `json:"winner_id,omitempty"`
	WalletBalance     int64            `json:"wallet_balance,omitempty"`
	UpdatedAt         time.Time        `json:"updated_at,omitempty"`
	DefinitionVersion uint64           `json:"definition_version,omitempty"`
	Giveaways         []GiveawayResult `json:"giveaways,omitempty"`
}

// ExperienceResult is one committed guild-scoped XP award.
type ExperienceResult struct {
	GuildID           string    `json:"guild_id"`
	UserID            string    `json:"user_id"`
	Amount            int64     `json:"amount"`
	Total             int64     `json:"total"`
	Level             uint64    `json:"level"`
	AwardedAt         time.Time `json:"awarded_at"`
	DefinitionVersion uint64    `json:"definition_version,omitempty"`
}

// PurchaseResult is the durable result returned for one committed purchase.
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
}

// MarketListing is one guild-scoped offer with its remaining escrowed quantity.
type MarketListing struct {
	ID        string    `json:"id"`
	GuildID   string    `json:"guild_id"`
	SellerID  string    `json:"seller_id"`
	ItemID    string    `json:"item_id"`
	Name      string    `json:"name"`
	UnitPrice int64     `json:"unit_price"`
	Quantity  int64     `json:"quantity"`
	CreatedAt time.Time `json:"created_at"`
}

// MarketListingResult reports one committed listing or cancellation.
type MarketListingResult struct {
	Listing   MarketListing `json:"listing"`
	Cancelled bool          `json:"cancelled,omitempty"`
}

// MarketPurchaseResult reports an atomic item-for-currency marketplace sale.
type MarketPurchaseResult struct {
	GuildID       string    `json:"guild_id"`
	BuyerID       string    `json:"buyer_id"`
	SellerID      string    `json:"seller_id"`
	ListingID     string    `json:"listing_id"`
	ItemID        string    `json:"item_id"`
	Name          string    `json:"name"`
	Quantity      int64     `json:"quantity"`
	UnitPrice     int64     `json:"unit_price"`
	Total         int64     `json:"total"`
	BuyerBalance  int64     `json:"buyer_balance"`
	SellerBalance int64     `json:"seller_balance"`
	PurchasedAt   time.Time `json:"purchased_at"`
}

// RefundResult is the committed result of reversing one guild-scoped purchase.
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
}

// InventoryItem reports one owned product and its quantity.
type InventoryItem struct {
	ItemID   string `json:"item_id"`
	Quantity int64  `json:"quantity"`
}

// DailyResult is the committed response to an economy daily-claim request.
// Discord snowflake identifiers remain strings to avoid numeric precision loss.
type DailyResult struct {
	GuildID           string    `json:"guild_id"`
	UserID            string    `json:"user_id"`
	Reward            int64     `json:"reward"`
	Balance           int64     `json:"balance"`
	Streak            uint64    `json:"streak"`
	ClaimedAt         time.Time `json:"claimed_at"`
	DefinitionVersion uint64    `json:"definition_version,omitempty"`
}

// TransferResult is the durable result of a guild-scoped wallet transfer.
type TransferResult struct {
	GuildID           string    `json:"guild_id"`
	SenderID          string    `json:"sender_id"`
	RecipientID       string    `json:"recipient_id"`
	Amount            int64     `json:"amount"`
	SenderBalance     int64     `json:"sender_balance"`
	RecipientBalance  int64     `json:"recipient_balance"`
	TransferredAt     time.Time `json:"transferred_at"`
	DefinitionVersion uint64    `json:"definition_version,omitempty"`
}

// EconomyAdjustment is the committed outcome of a privileged wallet correction.
type EconomyAdjustment struct {
	GuildID    string    `json:"guild_id"`
	UserID     string    `json:"user_id"`
	ActorID    string    `json:"actor_id"`
	Amount     int64     `json:"amount"`
	Balance    int64     `json:"balance"`
	Reason     string    `json:"reason"`
	AdjustedAt time.Time `json:"adjusted_at"`
}

type StorageStats struct {
	Sequence    uint64 `json:"sequence"`
	LiveKeys    int    `json:"live_keys"`
	Receipts    int    `json:"receipts"`
	WALBytes    int64  `json:"wal_bytes"`
	MaxLiveKeys int    `json:"max_live_keys"`
	MaxReceipts int    `json:"max_receipts"`
	MaxWALBytes int64  `json:"max_wal_bytes"`
	Ready       bool   `json:"ready"`
}

// RuntimeMetrics contains process-wide aggregate, storage, and memory values.
// It deliberately excludes client identities, namespaces, keys, and payloads.
type RuntimeMetrics struct {
	CollectedAt                         time.Time  `json:"collected_at"`
	UptimeMilliseconds                  int64      `json:"uptime_ms"`
	ConnectionsTotal                    uint64     `json:"connections_total"`
	ActiveConnections                   int        `json:"active_connections"`
	MaxConnections                      int        `json:"max_connections"`
	RequestsTotal                       uint64     `json:"requests_total"`
	RequestsFailed                      uint64     `json:"requests_failed"`
	RequestDurationNanosTotal           uint64     `json:"request_duration_ns_total"`
	VectorQueriesTotal                  uint64     `json:"vector_queries_total"`
	VectorQueriesFailed                 uint64     `json:"vector_queries_failed"`
	VectorQueriesActive                 uint64     `json:"vector_queries_active"`
	VectorQueryDurationNanosTotal       uint64     `json:"vector_query_duration_ns_total"`
	VectorQueryP50Milliseconds          float64    `json:"vector_query_p50_ms"`
	VectorQueryP95Milliseconds          float64    `json:"vector_query_p95_ms"`
	VectorQueryP99Milliseconds          float64    `json:"vector_query_p99_ms"`
	CommandExecutionsTotal              uint64     `json:"command_executions_total"`
	CommandExecutionsFailed             uint64     `json:"command_executions_failed"`
	CommandDurationNanosTotal           uint64     `json:"command_duration_ns_total"`
	TransactionsCommitted               uint64     `json:"transactions_committed"`
	StorageBytes                        int64      `json:"storage_bytes"`
	MaxStorageBytes                     int64      `json:"max_storage_bytes"`
	WALBytes                            int64      `json:"wal_bytes"`
	MaxWALBytes                         int64      `json:"max_wal_bytes"`
	TransactionCommitAttempts           uint64     `json:"transaction_commit_attempts"`
	TransactionCommitFailures           uint64     `json:"transaction_commit_failures"`
	TransactionCommitDurationNanosTotal uint64     `json:"transaction_commit_duration_ns_total"`
	LastTransactionCommitAt             *time.Time `json:"last_transaction_commit_at,omitempty"`
	CompactionAttempts                  uint64     `json:"compaction_attempts"`
	CompactionFailures                  uint64     `json:"compaction_failures"`
	CompactionDurationNanosTotal        uint64     `json:"compaction_duration_ns_total"`
	LastCompactionAt                    *time.Time `json:"last_compaction_at,omitempty"`
	HeapAllocBytes                      uint64     `json:"heap_alloc_bytes"`
	HeapSysBytes                        uint64     `json:"heap_sys_bytes"`
	Goroutines                          int        `json:"goroutines"`
	GarbageCollections                  uint32     `json:"garbage_collections"`
}

type Receipt struct {
	Sequence uint64 `json:"sequence"`
	Digest   string `json:"digest"`
}

func ValidateRequest(req Request) error {
	maxLimit := 20
	if req.Operation == "command-execute" && (req.Command == "modmail-transcript" || req.Command == "modmail-outbox" || req.Command == "suggestion-outbox" || req.Command == "reminder") {
		maxLimit = 32
		if req.Command == "modmail-outbox" {
			maxLimit = 64
		}
		if req.Command == "suggestion-outbox" {
			maxLimit = 64
		}
	}
	if req.Operation == "sorted-set-read" && req.DataTypeAction == "range" {
		maxLimit = 256
	}
	if req.Operation == "economy-history" {
		maxLimit = 19
	}
	if req.Version != Version || req.RequestID == "" || len(req.RequestID) > maxIDBytes ||
		req.Operation == "" || len(req.Operation) > 32 || len(req.Command) > 32 || len(req.ResponseContext) > 32 || len(req.ResponseLocale) > 35 || len(req.TargetApplicationID) > maxNameBytes || len(req.Namespace) > maxNameBytes ||
		len(req.Key) > maxKeyBytes || len(req.GuildID) > maxNameBytes || len(req.UserID) > maxNameBytes || len(req.ActorID) > maxNameBytes ||
		len(req.RecipientID) > maxNameBytes ||
		len(req.ItemID) > 32 || len(req.ListingID) > maxIDBytes || len(req.MarketplaceCursor) > maxIDBytes || len(req.MarketplaceAction) > 16 ||
		len(req.StockAction) > 16 || len(req.CryptoAction) > 16 || len(req.LoanAction) > 8 || len(req.BountyAction) > 8 || len(req.BountyID) > 16 ||
		len(req.GiveawayAction) > 8 || len(req.GiveawayID) > 16 || len(req.GiveawayTitle) > 160 ||
		len(req.BountyDescription) > 1024 || req.Quantity < 0 || len(req.UpgradeAction) > 8 ||
		len(req.CompanyAction) > 16 || len(req.CompanyName) > 256 || len(req.CompanyID) > 32 || len(req.PropertyAction) > 16 || len(req.PropertyID) > 32 || len(req.MiningRigAction) > 16 || len(req.PrestigeAction) > 16 ||
		len(req.AchievementAction) > 8 || len(req.AchievementID) > 32 ||
		len(req.ReminderAction) > 16 || len(req.ReminderID) > maxIDBytes || len(req.ReminderText) > 500 || len(req.ReminderClaimID) > 64 || req.ReminderLimit < 0 || req.ReminderLimit > 64 ||
		len(req.Slot) > 16 || len(req.PresetAction) > 8 || len(req.PresetName) > 24 || len(req.DataTypeAction) > 16 ||
		len(req.Member) > 192 || len(req.BankAction) > 8 ||
		req.Limit < 0 || req.Limit > maxLimit ||
		len(req.ModerationAction) > 32 || len(req.ModerationPhase) > 16 || len(req.ModerationOutcome) > 16 || len(req.AutoModAction) > 24 || len(req.ModmailAction) > 24 ||
		len(req.ModmailMessageID) > maxIDBytes || len(req.ModmailDirection) > 16 || len(req.ModmailContent) > 12<<10 || len(req.ModmailCursor) > maxKeyBytes ||
		len(req.ModmailClaimID) > 64 || len(req.ModmailChannelID) > maxIDBytes || len(req.ModmailChannelMessageID) > maxIDBytes ||
		len(req.SuggestionAction) > 16 || len(req.SuggestionMessageID) > maxIDBytes || len(req.SuggestionClaimID) > 64 || len(req.SuggestionDiscordMessageID) > maxIDBytes ||
		len(req.SocialAction) > 16 || len(req.RelationshipAction) > 16 || len(req.CareerAction) > 16 || len(req.CareerCode) > 24 || len(req.CareerActivity) > 24 ||
		len(req.TargetID) > maxNameBytes || len(req.Reason) > 512 || req.DurationMS < 0 ||
		req.PurgeLimit < 0 || req.PurgeLimit > 100 ||
		len(req.Value) > maxValueBytes || len(req.IdempotencyKey) > maxIDBytes {
		return ErrInvalidFrame
	}
	if len(req.VectorCollection) > 32 || len(req.VectorID) > 64 || len(req.VectorMetric) > 16 || req.VectorDimensions < 0 || req.VectorDimensions > MaxVectorDimensions ||
		req.VectorTopK < 0 || req.VectorTopK > MaxVectorTopK || len(req.Vector) > MaxVectorDimensions {
		return ErrInvalidFrame
	}
	vectorOperation := req.Operation == "vector-collection-create" || req.Operation == "vector-upsert" || req.Operation == "vector-upsert-metadata" ||
		req.Operation == "vector-get" || req.Operation == "vector-delete" || req.Operation == "vector-search" || req.Operation == "vector-search-filtered"
	if !validVectorMetadata(req.VectorMetadata) || !validVectorMetadata(req.VectorMetadataFilter) {
		return ErrInvalidFrame
	}
	if !vectorOperation && (req.VectorCollection != "" || req.VectorID != "" || len(req.Vector) != 0 || req.VectorDimensions != 0 ||
		req.VectorMetric != "" || req.VectorTopK != 0 || req.VectorMinScore != nil || req.VectorMaxDistance != nil ||
		req.VectorUpdatedAfter != nil || req.VectorUpdatedBefore != nil || len(req.VectorMetadata) != 0 || len(req.VectorMetadataFilter) != 0) {
		return ErrInvalidFrame
	}
	if req.Operation != "vector-search-filtered" && (req.VectorMinScore != nil || req.VectorMaxDistance != nil ||
		req.VectorUpdatedAfter != nil || req.VectorUpdatedBefore != nil) {
		return ErrInvalidFrame
	}
	if req.Operation != "vector-upsert-metadata" && len(req.VectorMetadata) != 0 ||
		req.Operation != "vector-search-filtered" && len(req.VectorMetadataFilter) != 0 {
		return ErrInvalidFrame
	}
	if req.VectorMinScore != nil && (req.VectorMetric == "l2" || math.IsNaN(*req.VectorMinScore) || math.IsInf(*req.VectorMinScore, 0)) ||
		req.VectorMaxDistance != nil && (req.VectorMetric != "l2" || *req.VectorMaxDistance < 0 ||
			math.IsNaN(*req.VectorMaxDistance) || math.IsInf(*req.VectorMaxDistance, 0)) ||
		req.VectorUpdatedAfter != nil && req.VectorUpdatedAfter.IsZero() ||
		req.VectorUpdatedBefore != nil && req.VectorUpdatedBefore.IsZero() ||
		req.VectorUpdatedAfter != nil && req.VectorUpdatedBefore != nil && !req.VectorUpdatedAfter.Before(*req.VectorUpdatedBefore) {
		return ErrInvalidFrame
	}
	if vectorOperation {
		for _, value := range req.Vector {
			if math.IsNaN(float64(value)) || math.IsInf(float64(value), 0) {
				return ErrInvalidFrame
			}
		}
	}
	if req.StockAction != "" && req.Operation != "command-execute" {
		return ErrInvalidFrame
	}
	if req.CryptoAction != "" && req.Operation != "command-execute" {
		return ErrInvalidFrame
	}
	if req.LoanAction != "" && req.Operation != "command-execute" {
		return ErrInvalidFrame
	}
	if (req.BountyAction != "" || req.BountyID != "" || req.BountyDescription != "") && req.Operation != "command-execute" {
		return ErrInvalidFrame
	}
	if (req.GiveawayAction != "" || req.GiveawayID != "" || req.GiveawayTitle != "") && req.Operation != "command-execute" {
		return ErrInvalidFrame
	}
	if req.UpgradeAction != "" && req.Operation != "command-execute" {
		return ErrInvalidFrame
	}
	if req.MiningRigAction != "" && req.Operation != "command-execute" {
		return ErrInvalidFrame
	}
	if req.PrestigeAction != "" && req.Operation != "command-execute" {
		return ErrInvalidFrame
	}
	if (req.AchievementAction != "" || req.AchievementID != "") && req.Operation != "command-execute" {
		return ErrInvalidFrame
	}
	if (req.ReminderAction != "" || req.ReminderID != "" || req.ReminderText != "" || req.ReminderDueAt != nil || req.ReminderClaimID != "" || req.ReminderLimit != 0) && req.Operation != "command-execute" {
		return ErrInvalidFrame
	}
	if req.ReminderDueAt != nil && req.ReminderDueAt.IsZero() {
		return ErrInvalidFrame
	}
	if req.PropertyID != "" && req.Operation != "command-execute" {
		return ErrInvalidFrame
	}
	if (req.CompanyAction != "" || req.CompanyName != "" || req.CompanyID != "" || req.PropertyAction != "") && req.Operation != "command-execute" {
		return ErrInvalidFrame
	}
	if req.ModmailDelivery != nil {
		message := req.ModmailDelivery
		if len(message.GuildID) > maxNameBytes || len(message.MessageID) > maxIDBytes || len(message.MemberID) > maxNameBytes ||
			len(message.Username) > 128 || len(message.Content) > 8<<10 || len(message.Attachments) > 10 || message.Timestamp.IsZero() {
			return ErrInvalidFrame
		}
		for _, attachment := range message.Attachments {
			if len(attachment.Name) > 256 || len(attachment.URL) > 2048 {
				return ErrInvalidFrame
			}
		}
	}
	if (req.SuggestionAction != "" || req.SuggestionMessageID != "" || req.SuggestionDelivery != nil || req.SuggestionClaimID != "" || req.SuggestionDiscordMessageID != "") && req.Operation != "command-execute" {
		return ErrInvalidFrame
	}
	if req.SuggestionDelivery != nil {
		item := req.SuggestionDelivery
		if len(item.GuildID) > maxNameBytes || len(item.RequestID) > maxIDBytes || len(item.UserID) > maxNameBytes || len(item.ChannelID) > maxNameBytes || len(item.Content) > 6<<10 || item.CreatedAt.IsZero() {
			return ErrInvalidFrame
		}
	}
	if req.AutoModConfig != nil {
		if len(req.AutoModConfig.GuildID) > maxNameBytes || len(req.AutoModConfig.Rules) > 3 {
			return ErrInvalidFrame
		}
		for _, rule := range req.AutoModConfig.Rules {
			if len(rule.ID) > 32 || rule.Threshold < 0 || rule.Threshold > 100 || rule.WindowMS < 0 || rule.WindowMS > int64(24*time.Hour/time.Millisecond) {
				return ErrInvalidFrame
			}
		}
	}
	if req.AutoModEvent != nil && (len(req.AutoModEvent.GuildID) > maxNameBytes || len(req.AutoModEvent.MessageID) > maxIDBytes ||
		len(req.AutoModEvent.ChannelID) > maxNameBytes || len(req.AutoModEvent.UserID) > maxNameBytes || len(req.AutoModEvent.RuleID) > 32) {
		return ErrInvalidFrame
	}
	return nil
}

func validVectorMetadata(metadata map[string]string) bool {
	if len(metadata) > MaxVectorMetadataEntries {
		return false
	}
	total := 0
	for key, value := range metadata {
		if key == "" || len(key) > MaxVectorMetadataKeyBytes || !utf8.ValidString(key) ||
			len(value) > MaxVectorMetadataValueBytes || !utf8.ValidString(value) {
			return false
		}
		total += len(key) + len(value)
		if total > MaxVectorMetadataBytes {
			return false
		}
	}
	return true
}

func ReadRequest(r io.Reader) (Request, error) {
	var prefix [4]byte
	if _, err := io.ReadFull(r, prefix[:]); err != nil {
		return Request{}, err
	}
	length := binary.BigEndian.Uint32(prefix[:])
	if length == 0 || length > MaxFrameBytes {
		return Request{}, ErrInvalidFrame
	}
	payload := make([]byte, int(length))
	if _, err := io.ReadFull(r, payload); err != nil {
		return Request{}, ErrInvalidFrame
	}
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	var request Request
	if decoder.Decode(&request) != nil || decoder.Decode(new(any)) != io.EOF || ValidateRequest(request) != nil {
		return Request{}, ErrInvalidFrame
	}
	return request, nil
}

func WriteRequest(w io.Writer, request Request) error {
	if ValidateRequest(request) != nil {
		return ErrInvalidFrame
	}
	payload, err := json.Marshal(request)
	if err != nil || len(payload) == 0 || len(payload) > MaxFrameBytes {
		return ErrInvalidFrame
	}
	return writeFrame(w, payload)
}

func WriteResponse(w io.Writer, response Response) error {
	if !ValidateResponse(response) {
		return ErrInvalidFrame
	}
	payload, err := json.Marshal(response)
	if err != nil || len(payload) == 0 || len(payload) > MaxFrameBytes {
		return ErrInvalidFrame
	}
	return writeFrame(w, payload)
}

func writeFrame(w io.Writer, payload []byte) error {
	var prefix [4]byte
	binary.BigEndian.PutUint32(prefix[:], uint32(len(payload)))
	if err := writeFull(w, prefix[:]); err != nil {
		return fmt.Errorf("write NekoDB frame header: %w", err)
	}
	if err := writeFull(w, payload); err != nil {
		return fmt.Errorf("write NekoDB frame: %w", err)
	}
	return nil
}

func ReadResponse(r io.Reader) (Response, error) {
	var prefix [4]byte
	if _, err := io.ReadFull(r, prefix[:]); err != nil {
		return Response{}, err
	}
	length := binary.BigEndian.Uint32(prefix[:])
	if length == 0 || length > MaxFrameBytes {
		return Response{}, ErrInvalidFrame
	}
	payload := make([]byte, int(length))
	if _, err := io.ReadFull(r, payload); err != nil {
		return Response{}, ErrInvalidFrame
	}
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	var response Response
	if decoder.Decode(&response) != nil || decoder.Decode(new(any)) != io.EOF || !ValidateResponse(response) {
		return Response{}, ErrInvalidFrame
	}
	return response, nil
}

// ValidateResponse enforces the protocol envelope and bounds vector payloads
// before callers accept or emit them.
func ValidateResponse(response Response) bool {
	if response.Version != Version || response.RequestID == "" || len(response.RequestID) > maxIDBytes ||
		len(response.VectorResults) > MaxVectorTopK {
		return false
	}
	if response.VectorCollection != nil {
		collection := response.VectorCollection
		if collection.Name == "" || len(collection.Name) > 32 || collection.GuildID == "" || len(collection.GuildID) > maxNameBytes ||
			collection.Dimensions < 1 || collection.Dimensions > MaxVectorDimensions || collection.Count < 0 || collection.Count > 1000 {
			return false
		}
	}
	if response.VectorRecord != nil {
		record := response.VectorRecord
		if record.ID == "" || len(record.ID) > 64 || len(record.Values) == 0 || len(record.Values) > MaxVectorDimensions ||
			record.UpdatedAt.IsZero() || !validVectorMetadata(record.Metadata) {
			return false
		}
		for _, value := range record.Values {
			if math.IsNaN(float64(value)) || math.IsInf(float64(value), 0) {
				return false
			}
		}
	}
	for _, result := range response.VectorResults {
		if result.ID == "" || len(result.ID) > 64 || math.IsNaN(result.Score) || math.IsInf(result.Score, 0) {
			return false
		}
	}
	return true
}

func writeFull(w io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := w.Write(data)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}
