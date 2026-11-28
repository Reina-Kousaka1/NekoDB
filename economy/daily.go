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
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

var (
	ErrInvalidRequest = errors.New("invalid economy request")
	ErrCooldown       = errors.New("daily reward is on cooldown")
	ErrIdempotency    = errors.New("idempotency key was reused for another request")
	ErrOverflow       = errors.New("economy balance limit exceeded")
)

const maxCooldown = 365 * 24 * time.Hour

var safeID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}$`)

type DailyConfig struct {
	Reward   int64
	Cooldown time.Duration
}

type DailyResult struct {
	GuildID   string    `json:"guild_id"`
	UserID    string    `json:"user_id"`
	Reward    int64     `json:"reward"`
	Balance   int64     `json:"balance"`
	Streak    uint64    `json:"streak"`
	ClaimedAt time.Time `json:"claimed_at"`
	Duplicate bool      `json:"-"`
}

type account struct {
	Balance     int64  `json:"balance"`
	LastDailyMS int64  `json:"last_daily_ms"`
	DailyStreak uint64 `json:"daily_streak"`
}

type persistedResult struct {
	Fingerprint string      `json:"fingerprint"`
	Result      DailyResult `json:"result"`
}

// Engine serializes economy operations within this process. NekoDB itself
// currently requires a single process to own its WAL path; do not open the same
// database from another process.
type Engine struct {
	store  *storage.Store
	config DailyConfig
	now    func() time.Time
}

func New(store *storage.Store, config DailyConfig) (*Engine, error) {
	if store == nil || config.Reward <= 0 || config.Cooldown.Milliseconds() < 1 || config.Cooldown > maxCooldown {
		return nil, ErrInvalidRequest
	}
	return &Engine{store: store, config: config, now: time.Now}, nil
}

// ClaimDaily atomically credits a daily reward, updates the balance/streak,
// writes a history record, and stores an idempotency result. A streak resets
// after more than two configured cooldown intervals without a successful claim.
func (e *Engine) ClaimDaily(guildID, userID, requestID string) (DailyResult, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(userID) || !safeID.MatchString(requestID) {
		return DailyResult{}, ErrInvalidRequest
	}
	txID := "daily:" + guildID + ":" + userID + ":" + requestID
	if len(txID) > 128 {
		return DailyResult{}, ErrInvalidRequest
	}
	fingerprint := requestFingerprint(guildID, userID, "daily:v1")
	resultKey := "economy:v1:receipt:" + hashID(txID)
	accountKey := "economy:v1:account:" + guildID + ":" + userID
	now := e.now().UTC().Truncate(time.Millisecond)
	if now.UnixMilli() <= 0 {
		return DailyResult{}, ErrInvalidRequest
	}
	nowMS := now.UnixMilli()
	cooldownMS := e.config.Cooldown.Milliseconds()
	historyKey := "economy:v1:history:" + hashID(txID)
	var result DailyResult
	receipt, err := e.store.Transact(txID, fingerprint, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		var current account
		if encoded, ok := tx.Get(accountKey); ok && json.Unmarshal(encoded, &current) != nil {
			return nil, storage.ErrCorrupt
		}
		if current.Balance < 0 || current.LastDailyMS < 0 ||
			(current.LastDailyMS == 0 && current.DailyStreak != 0) ||
			(current.LastDailyMS > 0 && current.DailyStreak == 0) {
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
		return []storage.Mutation{
			{Key: accountKey, Value: accountBytes},
			{Key: resultKey, Value: resultBytes},
			{Key: historyKey, Value: historyBytes},
		}, nil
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

// Balance returns the guild-scoped current balance.
func (e *Engine) Balance(guildID, userID string) (int64, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(userID) {
		return 0, ErrInvalidRequest
	}
	key := "economy:v1:account:" + guildID + ":" + userID
	encoded, ok, err := e.store.Get(key)
	if err != nil || !ok {
		return 0, err
	}
	var current account
	if json.Unmarshal(encoded, &current) != nil || current.Balance < 0 {
		return 0, storage.ErrCorrupt
	}
	return current.Balance, nil
}

func requestFingerprint(guild, user, operation string) string {
	sum := sha256.Sum256([]byte(operation + "\x00" + guild + "\x00" + user))
	return hex.EncodeToString(sum[:])
}

func hashID(id string) string {
	sum := sha256.Sum256([]byte(id))
	return hex.EncodeToString(sum[:])
}
