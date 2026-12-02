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

const maxRPSBet int64 = 1_000_000_000

var rpsMoveID = regexp.MustCompile(`^(rock|paper|scissors)$`)

// RPSConfig defines a bounded, operator-managed virtual wager. SelectMove must
// choose rock, paper, or scissors using a cryptographically secure source.
type RPSConfig struct {
	MaxBet            int64
	Cooldown          time.Duration
	DefinitionVersion uint64
	SelectMove        func() (string, error)
}

// RPSResult is the committed result of one guild-scoped wager. Payout is a
// gross wallet credit: wins return 2x the wager, ties return the wager, and
// losses return nothing.
type RPSResult struct {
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
	Duplicate         bool      `json:"-"`
}

type persistedRPS struct {
	Fingerprint string    `json:"fingerprint"`
	Result      RPSResult `json:"result"`
}

// ValidateRPSConfig checks the operator-provided limits and move selector.
func ValidateRPSConfig(config RPSConfig) error {
	if config.MaxBet < 1 || config.MaxBet > maxRPSBet || config.Cooldown < time.Second ||
		config.Cooldown > maxCooldown || config.DefinitionVersion == 0 || config.SelectMove == nil {
		return ErrInvalidRequest
	}
	return nil
}

// PlayRockPaperScissors atomically debits the wager, applies the configured
// 2x-win/refund-on-tie payout, and stores the result, cooldown, receipt, and
// ledger entry in one transaction. Replays use the stored outcome and entropy
// is never requested for an already committed request.
func (e *Engine) PlayRockPaperScissors(guildID, userID, requestID, choice string, bet int64, config RPSConfig) (RPSResult, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(userID) ||
		!safeID.MatchString(requestID) || !rpsMoveID.MatchString(choice) || bet < 1 || bet > config.MaxBet {
		return RPSResult{}, ErrInvalidRequest
	}
	if err := ValidateRPSConfig(config); err != nil {
		return RPSResult{}, err
	}
	txID := "rps:" + hashID(e.scope+"\x00"+guildID+"\x00"+userID+"\x00"+requestID)
	fingerprint := requestFingerprintScoped(e.scope, guildID, userID, fmt.Sprintf("rps:v1:%s:%d", choice, bet))
	receiptKey := e.key("rps-receipt:" + hashID(txID))
	historyKey := e.key("rps-history:" + hashID(txID))
	accountKey := e.key("account:" + guildID + ":" + userID)
	cooldownKey := e.key("rps-cooldown:" + guildID + ":" + userID)
	now := e.now().UTC().Truncate(time.Millisecond)
	if now.UnixMilli() <= 0 {
		return RPSResult{}, ErrInvalidRequest
	}
	nowMS := now.UnixMilli()
	var result RPSResult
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
			LastPlayedMS int64 `json:"last_played_ms"`
		}
		if encoded, ok := tx.Get(cooldownKey); ok {
			if json.Unmarshal(encoded, &cooldown) != nil || cooldown.LastPlayedMS <= 0 {
				return nil, storage.ErrCorrupt
			}
			if nowMS-cooldown.LastPlayedMS < config.Cooldown.Milliseconds() {
				return nil, ErrCooldown
			}
		}
		outcome, err := config.SelectMove()
		if err != nil {
			return nil, err
		}
		if !rpsMoveID.MatchString(outcome) {
			return nil, ErrInvalidRequest
		}
		tie := choice == outcome
		won := !tie && ((choice == "rock" && outcome == "scissors") ||
			(choice == "paper" && outcome == "rock") || (choice == "scissors" && outcome == "paper"))
		payout, net := int64(0), -bet
		if tie {
			payout, net = bet, 0
		} else if won {
			if bet > math.MaxInt64/2 {
				return nil, ErrOverflow
			}
			payout = bet * 2
			net = bet
		}
		if net > 0 && current.Balance > math.MaxInt64-net {
			return nil, ErrOverflow
		}
		current.Balance += net
		cooldown.LastPlayedMS = nowMS
		result = RPSResult{GuildID: guildID, UserID: userID, Choice: choice, Outcome: outcome, Won: won, Tie: tie,
			Bet: bet, Payout: payout, Net: net, Balance: current.Balance, PlayedAt: now,
			DefinitionVersion: config.DefinitionVersion}
		accountBytes, err := json.Marshal(current)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		cooldownBytes, err := json.Marshal(cooldown)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		receiptBytes, err := json.Marshal(persistedRPS{Fingerprint: fingerprint, Result: result})
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		historyBytes, err := json.Marshal(result)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		ledger, err := e.ledgerMutations(tx, LedgerEntry{ID: hashID(txID), GuildID: guildID, UserID: userID,
			Kind: "rockpaperscissors", WalletDelta: net, WalletBalance: current.Balance, BankBalance: current.BankBalance,
			Reference: hashID(txID), OccurredAt: now})
		if err != nil {
			return nil, err
		}
		mutations := []storage.Mutation{{Key: accountKey, Value: accountBytes}, {Key: cooldownKey, Value: cooldownBytes},
			{Key: receiptKey, Value: receiptBytes}, {Key: historyKey, Value: historyBytes}}
		return append(mutations, ledger...), nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return RPSResult{}, ErrIdempotency
	}
	if err != nil {
		return RPSResult{}, err
	}
	if receipt.Duplicate {
		encoded, found, err := e.store.Get(receiptKey)
		if err != nil {
			return RPSResult{}, err
		}
		if !found {
			return RPSResult{}, storage.ErrCorrupt
		}
		var prior persistedRPS
		if json.Unmarshal(encoded, &prior) != nil || prior.Fingerprint != fingerprint || prior.Result.Choice != choice ||
			prior.Result.Bet != bet || prior.Result.GuildID != guildID || prior.Result.UserID != userID ||
			prior.Result.DefinitionVersion == 0 || prior.Result.PlayedAt.IsZero() || !rpsMoveID.MatchString(prior.Result.Outcome) ||
			prior.Result.Tie != (prior.Result.Choice == prior.Result.Outcome) ||
			prior.Result.Won != (!prior.Result.Tie && ((choice == "rock" && prior.Result.Outcome == "scissors") ||
				(choice == "paper" && prior.Result.Outcome == "rock") || (choice == "scissors" && prior.Result.Outcome == "paper"))) ||
			prior.Result.Payout != map[bool]int64{true: 2 * bet, false: map[bool]int64{true: bet, false: 0}[prior.Result.Tie]}[prior.Result.Won] ||
			prior.Result.Net != prior.Result.Payout-bet || prior.Result.Balance < 0 {
			return RPSResult{}, storage.ErrCorrupt
		}
		prior.Result.Duplicate = true
		return prior.Result, nil
	}
	return result, nil
}
