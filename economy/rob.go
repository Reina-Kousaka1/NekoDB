package economy

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"math/big"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

// RobConfig bounds one guild-scoped robbery attempt. SuccessChanceBPS is in
// basis points (1..10000); MaxAmount caps the amount taken from the target.
type RobConfig struct {
	Cooldown          time.Duration
	SuccessChanceBPS  uint16
	MaxAmount         int64
	DefinitionVersion uint64
}

// RobResult records an idempotent attempt. Failed attempts retain both
// balances and still consume the configured cooldown.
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
	Duplicate         bool      `json:"-"`
}

type persistedRob struct {
	Fingerprint string    `json:"fingerprint"`
	Result      RobResult `json:"result"`
}

// RobAttempt performs a virtual, guild-isolated robbery attempt. It either
// transfers at most MaxAmount from the target wallet or records a failed
// attempt without changing balances. The attempt result, cooldown, account
// updates, ledger entries, and idempotency receipt commit atomically.
func (e *Engine) RobAttempt(guildID, actorID, targetID, requestID string, config RobConfig) (RobResult, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(actorID) ||
		!safeID.MatchString(targetID) || !safeID.MatchString(requestID) || actorID == targetID ||
		config.Cooldown.Milliseconds() < 1 || config.Cooldown > maxCooldown || config.SuccessChanceBPS == 0 ||
		config.SuccessChanceBPS > 10_000 || config.MaxAmount <= 0 || config.DefinitionVersion == 0 {
		return RobResult{}, ErrInvalidRequest
	}
	txID := "rob:" + hashID(e.scope+"\x00"+guildID+"\x00"+actorID+"\x00"+requestID)
	fingerprintBytes, _ := json.Marshal(struct {
		Scope, GuildID, ActorID, TargetID string
		Chance                            uint16
		MaxAmount                         int64
		CooldownMS                        int64
		Version                           uint64
	}{e.scope, guildID, actorID, targetID, config.SuccessChanceBPS, config.MaxAmount, config.Cooldown.Milliseconds(), config.DefinitionVersion})
	digest := sha256.Sum256(fingerprintBytes)
	fingerprint := hex.EncodeToString(digest[:])
	receiptKey := e.key("rob-receipt:" + hashID(txID))
	historyKey := e.key("rob-history:" + hashID(txID))
	cooldownKey := e.key("rob-cooldown:" + guildID + ":" + actorID)
	actorKey := e.key("account:" + guildID + ":" + actorID)
	targetKey := e.key("account:" + guildID + ":" + targetID)
	now := e.now().UTC().Truncate(time.Millisecond)
	if now.UnixMilli() <= 0 {
		return RobResult{}, ErrInvalidRequest
	}
	var result RobResult
	receipt, err := e.store.Transact(txID, fingerprint, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		var actor, target account
		if encoded, ok := tx.Get(actorKey); ok && json.Unmarshal(encoded, &actor) != nil {
			return nil, storage.ErrCorrupt
		}
		if encoded, ok := tx.Get(targetKey); ok && json.Unmarshal(encoded, &target) != nil {
			return nil, storage.ErrCorrupt
		}
		if invalidAccount(actor) || invalidAccount(target) {
			return nil, storage.ErrCorrupt
		}
		var cooldown struct {
			LastAttemptMS int64 `json:"last_attempt_ms"`
		}
		if encoded, ok := tx.Get(cooldownKey); ok {
			if json.Unmarshal(encoded, &cooldown) != nil || cooldown.LastAttemptMS <= 0 {
				return nil, storage.ErrCorrupt
			}
			if now.UnixMilli()-cooldown.LastAttemptMS < config.Cooldown.Milliseconds() {
				return nil, ErrCooldown
			}
		}
		roll, err := rand.Int(rand.Reader, big.NewInt(10_000))
		if err != nil {
			return nil, err
		}
		succeeded := roll.Int64() < int64(config.SuccessChanceBPS) && target.Balance > 0
		amount := int64(0)
		if succeeded {
			amount = min(target.Balance, config.MaxAmount)
			if actor.Balance > math.MaxInt64-amount {
				return nil, ErrOverflow
			}
			actor.Balance += amount
			target.Balance -= amount
		}
		cooldown.LastAttemptMS = now.UnixMilli()
		result = RobResult{GuildID: guildID, ActorID: actorID, TargetID: targetID, Succeeded: succeeded, Amount: amount,
			ActorBalance: actor.Balance, TargetBalance: target.Balance, AttemptedAt: now, DefinitionVersion: config.DefinitionVersion}
		actorBytes, err := json.Marshal(actor)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		targetBytes, err := json.Marshal(target)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		cooldownBytes, err := json.Marshal(cooldown)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		receiptBytes, err := json.Marshal(persistedRob{Fingerprint: fingerprint, Result: result})
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		historyBytes, err := json.Marshal(result)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		mutations := []storage.Mutation{{Key: actorKey, Value: actorBytes}, {Key: targetKey, Value: targetBytes},
			{Key: cooldownKey, Value: cooldownBytes}, {Key: receiptKey, Value: receiptBytes}, {Key: historyKey, Value: historyBytes}}
		if amount > 0 {
			ref := hashID(txID)
			actorLedger, err := e.ledgerMutations(tx, LedgerEntry{ID: hashID(txID + "\x00actor"), GuildID: guildID,
				UserID: actorID, Kind: "robbery", WalletDelta: amount, WalletBalance: actor.Balance,
				BankBalance: actor.BankBalance, CounterpartyID: targetID, Reference: ref, OccurredAt: now})
			if err != nil {
				return nil, err
			}
			targetLedger, err := e.ledgerMutations(tx, LedgerEntry{ID: hashID(txID + "\x00target"), GuildID: guildID,
				UserID: targetID, Kind: "robbery", WalletDelta: -amount, WalletBalance: target.Balance,
				BankBalance: target.BankBalance, CounterpartyID: actorID, Reference: ref, OccurredAt: now})
			if err != nil {
				return nil, err
			}
			mutations = append(mutations, actorLedger...)
			mutations = append(mutations, targetLedger...)
		}
		return mutations, nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return RobResult{}, ErrIdempotency
	}
	if err != nil {
		return RobResult{}, err
	}
	if receipt.Duplicate {
		encoded, ok, err := e.store.Get(receiptKey)
		if err != nil {
			return RobResult{}, err
		}
		if !ok {
			return RobResult{}, storage.ErrCorrupt
		}
		var prior persistedRob
		if json.Unmarshal(encoded, &prior) != nil || prior.Fingerprint != fingerprint {
			return RobResult{}, storage.ErrCorrupt
		}
		prior.Result.Duplicate = true
		return prior.Result, nil
	}
	return result, nil
}
