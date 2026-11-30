// Package social stores opt-in, guild-scoped social interactions.
package social

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"regexp"
	"strings"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

var (
	ErrInvalid          = errors.New("invalid social request")
	ErrConsentRequired  = errors.New("both members must opt in")
	ErrCooldown         = errors.New("social action is on cooldown")
	ErrIdempotency      = errors.New("social idempotency key conflicts")
	ErrStorageCorrupted = errors.New("social state is corrupt")
)

var safeID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}$`)
var supportedActions = map[string]struct{}{"hug": {}, "boop": {}, "compliment": {}, "highfive": {}}

const maxCooldown = 24 * time.Hour

type Engine struct {
	store    *storage.Store
	scope    string
	cooldown time.Duration
	now      func() time.Time
}

type ConsentResult struct {
	GuildID   string    `json:"guild_id"`
	UserID    string    `json:"user_id"`
	Enabled   bool      `json:"enabled"`
	Changed   bool      `json:"changed"`
	UpdatedAt time.Time `json:"updated_at"`
	Duplicate bool      `json:"-"`
}

type ActionResult struct {
	GuildID     string    `json:"guild_id"`
	ActorID     string    `json:"actor_id"`
	RecipientID string    `json:"recipient_id"`
	Action      string    `json:"action"`
	OccurredAt  time.Time `json:"occurred_at"`
	Duplicate   bool      `json:"-"`
}

type persistedConsent struct {
	Fingerprint string        `json:"fingerprint"`
	Result      ConsentResult `json:"result"`
}

type persistedAction struct {
	Fingerprint string       `json:"fingerprint"`
	Result      ActionResult `json:"result"`
}

type consentState struct {
	Enabled bool      `json:"enabled"`
	Updated time.Time `json:"updated_at"`
}

type cooldownState struct {
	Occurred time.Time `json:"occurred_at"`
}

func New(store *storage.Store, applicationID, namespace string, cooldown time.Duration) (*Engine, error) {
	if store == nil || !safeID.MatchString(applicationID) || !safeID.MatchString(namespace) ||
		cooldown < time.Second || cooldown > maxCooldown {
		return nil, ErrInvalid
	}
	return &Engine{store: store, scope: applicationID + "\x00" + namespace, cooldown: cooldown, now: time.Now}, nil
}

// SetConsent changes only the caller's own preference in one guild.
func (e *Engine) SetConsent(guildID, userID string, enabled bool, requestID string) (ConsentResult, error) {
	if !e.validIdentity(guildID, userID) || !safeID.MatchString(requestID) {
		return ConsentResult{}, ErrInvalid
	}
	now := e.now().UTC().Truncate(time.Millisecond)
	if now.UnixMilli() <= 0 {
		return ConsentResult{}, ErrInvalid
	}
	fingerprint := digest(struct {
		Operation string `json:"operation"`
		Scope     string `json:"scope"`
		GuildID   string `json:"guild_id"`
		UserID    string `json:"user_id"`
		Enabled   bool   `json:"enabled"`
	}{"social.consent.v1", e.scope, guildID, userID, enabled})
	txID := "social-consent:" + digest(e.scope+"\x00"+guildID+"\x00"+userID+"\x00"+requestID)
	receiptKey := e.key("receipt:" + txID)
	stateKey := e.key("consent:" + guildID + ":" + userID)
	result := ConsentResult{GuildID: guildID, UserID: userID, Enabled: enabled, UpdatedAt: now}
	receipt, err := e.store.Transact(txID, fingerprint, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		var previous consentState
		if encoded, exists := tx.Get(stateKey); exists && json.Unmarshal(encoded, &previous) != nil {
			return nil, storage.ErrCorrupt
		}
		result.Changed = previous.Enabled != enabled || previous.Updated.IsZero()
		stateData, err := json.Marshal(consentState{Enabled: enabled, Updated: now})
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		resultData, err := json.Marshal(persistedConsent{Fingerprint: fingerprint, Result: result})
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		return []storage.Mutation{{Key: stateKey, Value: stateData}, {Key: receiptKey, Value: resultData}}, nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return ConsentResult{}, ErrIdempotency
	}
	if err != nil {
		return ConsentResult{}, err
	}
	if receipt.Duplicate {
		return e.loadConsentReceipt(receiptKey, fingerprint)
	}
	return result, nil
}

// Apply executes a consent-gated action and advances the actor's cooldown atomically.
func (e *Engine) Apply(guildID, actorID, recipientID, action, requestID string) (ActionResult, error) {
	if !e.validIdentity(guildID, actorID) || !e.validIdentity(guildID, recipientID) || actorID == recipientID ||
		!safeID.MatchString(requestID) {
		return ActionResult{}, ErrInvalid
	}
	if _, ok := supportedActions[action]; !ok {
		return ActionResult{}, ErrInvalid
	}
	now := e.now().UTC().Truncate(time.Millisecond)
	if now.UnixMilli() <= 0 {
		return ActionResult{}, ErrInvalid
	}
	fingerprint := digest(struct {
		Operation   string `json:"operation"`
		Scope       string `json:"scope"`
		GuildID     string `json:"guild_id"`
		ActorID     string `json:"actor_id"`
		RecipientID string `json:"recipient_id"`
		Action      string `json:"action"`
	}{"social.action.v1", e.scope, guildID, actorID, recipientID, action})
	txID := "social-action:" + digest(e.scope+"\x00"+guildID+"\x00"+actorID+"\x00"+requestID)
	receiptKey := e.key("receipt:" + txID)
	actorConsentKey, recipientConsentKey := e.key("consent:"+guildID+":"+actorID), e.key("consent:"+guildID+":"+recipientID)
	cooldownKey := e.key("cooldown:" + guildID + ":" + actorID)
	result := ActionResult{GuildID: guildID, ActorID: actorID, RecipientID: recipientID, Action: action, OccurredAt: now}
	receipt, err := e.store.Transact(txID, fingerprint, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		actorEnabled, err := consented(tx, actorConsentKey)
		if err != nil {
			return nil, err
		}
		recipientEnabled, err := consented(tx, recipientConsentKey)
		if err != nil {
			return nil, err
		}
		if !actorEnabled || !recipientEnabled {
			return nil, ErrConsentRequired
		}
		var previous cooldownState
		if encoded, exists := tx.Get(cooldownKey); exists {
			if json.Unmarshal(encoded, &previous) != nil || previous.Occurred.IsZero() {
				return nil, storage.ErrCorrupt
			}
		}
		if !previous.Occurred.IsZero() && now.Before(previous.Occurred.Add(e.cooldown)) {
			return nil, ErrCooldown
		}
		cooldownData, err := json.Marshal(cooldownState{Occurred: now})
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		resultData, err := json.Marshal(persistedAction{Fingerprint: fingerprint, Result: result})
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		return []storage.Mutation{{Key: cooldownKey, Value: cooldownData}, {Key: receiptKey, Value: resultData}}, nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return ActionResult{}, ErrIdempotency
	}
	if err != nil {
		if errors.Is(err, storage.ErrCorrupt) {
			return ActionResult{}, ErrStorageCorrupted
		}
		return ActionResult{}, err
	}
	if receipt.Duplicate {
		return e.loadActionReceipt(receiptKey, fingerprint)
	}
	return result, nil
}

func (e *Engine) loadConsentReceipt(key, fingerprint string) (ConsentResult, error) {
	encoded, exists, err := e.store.Get(key)
	if err != nil || !exists {
		return ConsentResult{}, ErrStorageCorrupted
	}
	var receipt persistedConsent
	if json.Unmarshal(encoded, &receipt) != nil || receipt.Fingerprint != fingerprint || receipt.Result.GuildID == "" || receipt.Result.UserID == "" || receipt.Result.UpdatedAt.IsZero() {
		return ConsentResult{}, ErrStorageCorrupted
	}
	stateData, stateExists, err := e.store.Get(e.key("consent:" + receipt.Result.GuildID + ":" + receipt.Result.UserID))
	if err != nil || !stateExists {
		return ConsentResult{}, ErrStorageCorrupted
	}
	var state consentState
	if json.Unmarshal(stateData, &state) != nil || state.Updated.IsZero() {
		return ConsentResult{}, ErrStorageCorrupted
	}
	receipt.Result.Enabled = state.Enabled
	receipt.Result.Changed = false
	receipt.Result.UpdatedAt = state.Updated
	receipt.Result.Duplicate = true
	return receipt.Result, nil
}

func (e *Engine) loadActionReceipt(key, fingerprint string) (ActionResult, error) {
	encoded, exists, err := e.store.Get(key)
	if err != nil || !exists {
		return ActionResult{}, ErrStorageCorrupted
	}
	var receipt persistedAction
	if json.Unmarshal(encoded, &receipt) != nil || receipt.Fingerprint != fingerprint || receipt.Result.GuildID == "" ||
		receipt.Result.ActorID == "" || receipt.Result.RecipientID == "" || receipt.Result.OccurredAt.IsZero() {
		return ActionResult{}, ErrStorageCorrupted
	}
	receipt.Result.Duplicate = true
	return receipt.Result, nil
}

func consented(tx storage.ReadTx, key string) (bool, error) {
	encoded, exists := tx.Get(key)
	if !exists {
		return false, nil
	}
	var state consentState
	if json.Unmarshal(encoded, &state) != nil || state.Updated.IsZero() {
		return false, storage.ErrCorrupt
	}
	return state.Enabled, nil
}

func (e *Engine) validIdentity(guildID, userID string) bool {
	return e != nil && e.store != nil && len(e.scope) <= 129 && safeID.MatchString(guildID) && safeID.MatchString(userID)
}

func (e *Engine) key(value string) string {
	return "social:v1:" + digest(e.scope) + ":" + value
}

func digest(value any) string {
	var encoded []byte
	switch item := value.(type) {
	case string:
		encoded = []byte(item)
	default:
		encoded, _ = json.Marshal(item)
	}
	result := sha256.Sum256(encoded)
	return hex.EncodeToString(result[:])
}

// ValidatePolicy bounds a command-provided cooldown before engine construction.
func ValidatePolicy(cooldown time.Duration) bool {
	return cooldown >= time.Second && cooldown <= maxCooldown
}

func SupportedAction(action string) bool {
	_, ok := supportedActions[strings.TrimSpace(action)]
	return ok
}
