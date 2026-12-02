package economy

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

const (
	maxSlotsBet           int64  = 1_000_000_000
	maxSlotsMultiplierBPS uint32 = 100_000
	maxSlotsSymbolCount          = 16
	maxSlotsWeight        uint32 = 65_535
)

var slotSymbolID = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,31}$`)

// SlotSymbol defines one equally likely reel symbol's relative weight and
// gross payout multiplier for a three-symbol match. A zero multiplier means
// the matched combination pays nothing. One hundred percent is 10,000 BPS.
type SlotSymbol struct {
	ID               string `json:"id"`
	Name             string `json:"name"`
	Weight           uint16 `json:"weight"`
	PayoutMultiplier uint32 `json:"payout_multiplier_bps"`
}

// SlotsConfig defines bounded, operator-managed slot rules. SelectSymbols is
// called only inside a new transaction; idempotent replays use the stored
// symbols and never request fresh randomness.
type SlotsConfig struct {
	MaxBet            int64
	Cooldown          time.Duration
	DefinitionVersion uint64
	Symbols           []SlotSymbol
	SelectSymbols     func() ([3]string, error)
}

// SlotsResult is the durable result of one guild-scoped slot spin. Payout is
// the gross credit; Net is the payout minus the wager.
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
	Duplicate         bool      `json:"-"`
}

type persistedSlots struct {
	Fingerprint string      `json:"fingerprint"`
	Result      SlotsResult `json:"result"`
}

func validateSlotsConfig(config SlotsConfig) (map[string]SlotSymbol, error) {
	if config.MaxBet < 1 || config.MaxBet > maxSlotsBet || config.Cooldown < time.Second ||
		config.Cooldown > maxCooldown || config.DefinitionVersion == 0 || config.SelectSymbols == nil ||
		len(config.Symbols) < 3 || len(config.Symbols) > maxSlotsSymbolCount {
		return nil, ErrInvalidRequest
	}
	byID := make(map[string]SlotSymbol, len(config.Symbols))
	var totalWeight uint32
	winning := false
	for _, symbol := range config.Symbols {
		if !slotSymbolID.MatchString(symbol.ID) || !validRewardOutcomeName(symbol.Name) || symbol.Weight == 0 ||
			symbol.PayoutMultiplier > maxSlotsMultiplierBPS {
			return nil, ErrInvalidRequest
		}
		if _, exists := byID[symbol.ID]; exists {
			return nil, ErrInvalidRequest
		}
		byID[symbol.ID] = symbol
		totalWeight += uint32(symbol.Weight)
		if symbol.PayoutMultiplier > 0 {
			winning = true
		}
	}
	if totalWeight > maxSlotsWeight || !winning {
		return nil, ErrInvalidRequest
	}
	return byID, nil
}

// ValidateSlotsConfig reports whether the bounded slot rules can be executed
// safely by PlaySlots.
func ValidateSlotsConfig(config SlotsConfig) error {
	_, err := validateSlotsConfig(config)
	return err
}

// PlaySlots atomically debits the wager, applies any gross payout, persists
// the outcome and cooldown, and appends the wallet ledger entry. A failed
// transaction leaves the balance unchanged. Reusing an idempotency key with
// another wager is rejected; an exact replay returns the original outcome.
func (e *Engine) PlaySlots(guildID, userID, requestID string, bet int64, config SlotsConfig) (SlotsResult, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(userID) ||
		!safeID.MatchString(requestID) || bet < 1 || bet > config.MaxBet {
		return SlotsResult{}, ErrInvalidRequest
	}
	symbols, err := validateSlotsConfig(config)
	if err != nil {
		return SlotsResult{}, err
	}
	txID := "slots:" + hashID(e.scope+"\x00"+guildID+"\x00"+userID+"\x00"+requestID)
	fingerprint := requestFingerprintScoped(e.scope, guildID, userID, fmt.Sprintf("slots:v1:%d", bet))
	receiptKey := e.key("slots-receipt:" + hashID(txID))
	historyKey := e.key("slots-history:" + hashID(txID))
	accountKey := e.key("account:" + guildID + ":" + userID)
	cooldownKey := e.key("slots-cooldown:" + guildID + ":" + userID)
	now := e.now().UTC().Truncate(time.Millisecond)
	if now.UnixMilli() <= 0 {
		return SlotsResult{}, ErrInvalidRequest
	}
	nowMS := now.UnixMilli()
	var result SlotsResult
	receipt, err := e.store.Transact(txID, fingerprint, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		var current account
		if encoded, ok := tx.Get(accountKey); ok && json.Unmarshal(encoded, &current) != nil {
			return nil, storage.ErrCorrupt
		}
		if invalidAccount(current) {
			return nil, storage.ErrCorrupt
		}
		if current.Balance < bet {
			return nil, ErrInsufficient
		}
		var cooldown struct {
			LastSpinMS int64 `json:"last_spin_ms"`
		}
		if encoded, ok := tx.Get(cooldownKey); ok {
			if json.Unmarshal(encoded, &cooldown) != nil || cooldown.LastSpinMS <= 0 {
				return nil, storage.ErrCorrupt
			}
			if nowMS-cooldown.LastSpinMS < config.Cooldown.Milliseconds() {
				return nil, ErrCooldown
			}
		}
		selected, err := config.SelectSymbols()
		if err != nil {
			return nil, err
		}
		var matched SlotSymbol
		for i, id := range selected {
			symbol, found := symbols[id]
			if !found {
				return nil, ErrInvalidRequest
			}
			if i == 0 {
				matched = symbol
			} else if id != selected[0] {
				matched = SlotSymbol{}
			}
		}
		payout := int64(0)
		if matched.ID != "" {
			multiplier := int64(matched.PayoutMultiplier)
			if multiplier != 0 {
				if bet > math.MaxInt64/multiplier {
					return nil, ErrOverflow
				}
				payout = bet * multiplier / 10_000
			}
		}
		balanceAfterBet := current.Balance - bet
		if payout > math.MaxInt64-balanceAfterBet {
			return nil, ErrOverflow
		}
		current.Balance = balanceAfterBet + payout
		net := payout - bet
		cooldown.LastSpinMS = nowMS
		result = SlotsResult{GuildID: guildID, UserID: userID, Bet: bet, Payout: payout, Net: net,
			Balance: current.Balance, Symbols: selected, PlayedAt: now, DefinitionVersion: config.DefinitionVersion}
		accountBytes, err := json.Marshal(current)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		cooldownBytes, err := json.Marshal(cooldown)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		receiptBytes, err := json.Marshal(persistedSlots{Fingerprint: fingerprint, Result: result})
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		historyBytes, err := json.Marshal(result)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		ledger, err := e.ledgerMutations(tx, LedgerEntry{ID: hashID(txID), GuildID: guildID, UserID: userID,
			Kind: "slots", WalletDelta: net, WalletBalance: current.Balance, BankBalance: current.BankBalance,
			Reference: hashID(txID), OccurredAt: now})
		if err != nil {
			return nil, err
		}
		mutations := []storage.Mutation{{Key: accountKey, Value: accountBytes},
			{Key: cooldownKey, Value: cooldownBytes}, {Key: receiptKey, Value: receiptBytes}, {Key: historyKey, Value: historyBytes}}
		return append(mutations, ledger...), nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return SlotsResult{}, ErrIdempotency
	}
	if err != nil {
		return SlotsResult{}, err
	}
	if receipt.Duplicate {
		encoded, found, err := e.store.Get(receiptKey)
		if err != nil {
			return SlotsResult{}, err
		}
		if !found {
			return SlotsResult{}, storage.ErrCorrupt
		}
		var prior persistedSlots
		if json.Unmarshal(encoded, &prior) != nil || prior.Fingerprint != fingerprint || prior.Result.Bet != bet ||
			prior.Result.GuildID != guildID || prior.Result.UserID != userID || prior.Result.DefinitionVersion == 0 {
			return SlotsResult{}, storage.ErrCorrupt
		}
		prior.Result.Duplicate = true
		return prior.Result, nil
	}
	return result, nil
}
