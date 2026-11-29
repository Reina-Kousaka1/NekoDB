package economy

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

const (
	MaxTransformationTTL = 24 * time.Hour
)

var ErrTransformationInvalid = errors.New("invalid cosmetic transformation")

// Transformation is a voluntary, guild-scoped cosmetic state. It never
// changes Discord roles, nicknames, or profile data.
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

type TransformationResult struct {
	Transformation Transformation `json:"transformation"`
	Duplicate      bool           `json:"duplicate,omitempty"`
}

type persistedTransformation struct {
	Fingerprint string               `json:"fingerprint"`
	Result      TransformationResult `json:"result"`
}

// SetTransformation applies a validated cosmetic choice atomically with its
// idempotency receipt. The operation is isolated by application scope, guild,
// user, and request ID.
func (e *Engine) SetTransformation(guildID, userID, variant, ears, tail, outfit, requestID string,
	ttl time.Duration) (TransformationResult, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(userID) ||
		!safeID.MatchString(variant) || !safeID.MatchString(ears) || !safeID.MatchString(tail) ||
		!safeID.MatchString(outfit) || !safeID.MatchString(requestID) || ttl <= 0 || ttl > MaxTransformationTTL {
		return TransformationResult{}, ErrTransformationInvalid
	}
	now := e.now().UTC().Truncate(time.Millisecond)
	if now.UnixMilli() <= 0 {
		return TransformationResult{}, ErrTransformationInvalid
	}
	state := Transformation{GuildID: guildID, UserID: userID, Variant: variant, Ears: ears, Tail: tail,
		Outfit: outfit, StartedAt: now, ExpiresAt: now.Add(ttl)}
	txID := "transformation:" + hashID(e.scope+"\x00"+guildID+"\x00"+userID+"\x00"+requestID)
	fingerprint := requestFingerprintScoped(e.scope, guildID, userID,
		fmt.Sprintf("transformation:v1:%s:%s:%s:%s:%d", variant, ears, tail, outfit, ttl.Milliseconds()))
	stateKey := e.key("transformation:" + guildID + ":" + userID)
	receiptKey := e.key("transformation-receipt:" + hashID(txID))
	historyKey := e.key("transformation-history:" + hashID(txID))
	result := TransformationResult{Transformation: state}
	receipt, err := e.store.Transact(txID, fingerprint, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		stateBytes, marshalErr := json.Marshal(state)
		if marshalErr != nil {
			return nil, storage.ErrCorrupt
		}
		receiptBytes, marshalErr := json.Marshal(persistedTransformation{Fingerprint: fingerprint, Result: result})
		if marshalErr != nil {
			return nil, storage.ErrCorrupt
		}
		return []storage.Mutation{{Key: stateKey, Value: stateBytes}, {Key: receiptKey, Value: receiptBytes},
			{Key: historyKey, Value: stateBytes}}, nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return TransformationResult{}, ErrIdempotency
	}
	if err != nil {
		return TransformationResult{}, err
	}
	if receipt.Duplicate {
		encoded, found, getErr := e.store.Get(receiptKey)
		var previous persistedTransformation
		if getErr != nil || !found || json.Unmarshal(encoded, &previous) != nil || previous.Fingerprint != fingerprint ||
			previous.Result.Transformation.GuildID != guildID || previous.Result.Transformation.UserID != userID {
			return TransformationResult{}, storage.ErrCorrupt
		}
		previous.Result.Duplicate = true
		return previous.Result, nil
	}
	return result, nil
}

// GetTransformation returns the member's current transformation. An expired
// look is reported as inactive without requiring a background writer.
func (e *Engine) GetTransformation(guildID, userID string) (Transformation, bool, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(userID) {
		return Transformation{}, false, ErrTransformationInvalid
	}
	encoded, found, err := e.store.Get(e.key("transformation:" + guildID + ":" + userID))
	if err != nil || !found {
		return Transformation{}, false, err
	}
	var state Transformation
	if json.Unmarshal(encoded, &state) != nil || state.GuildID != guildID || state.UserID != userID ||
		!safeID.MatchString(state.Variant) || !safeID.MatchString(state.Ears) || !safeID.MatchString(state.Tail) ||
		!safeID.MatchString(state.Outfit) || state.StartedAt.IsZero() || !state.ExpiresAt.After(state.StartedAt) ||
		state.ExpiresAt.Sub(state.StartedAt) > MaxTransformationTTL {
		return Transformation{}, false, storage.ErrCorrupt
	}
	if !e.now().Before(state.ExpiresAt) {
		return Transformation{}, false, nil
	}
	return state, true, nil
}

// ClearTransformation restores the member's ordinary cosmetic state and
// records the request idempotently in one durable transaction.
func (e *Engine) ClearTransformation(guildID, userID, requestID string) (bool, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(userID) || !safeID.MatchString(requestID) {
		return false, ErrTransformationInvalid
	}
	txID := "transformation-clear:" + hashID(e.scope+"\x00"+guildID+"\x00"+userID+"\x00"+requestID)
	fingerprint := requestFingerprintScoped(e.scope, guildID, userID, "transformation:v1:clear")
	stateKey := e.key("transformation:" + guildID + ":" + userID)
	receiptKey := e.key("transformation-receipt:" + hashID(txID))
	historyKey := e.key("transformation-history:" + hashID(txID))
	receipt, err := e.store.Transact(txID, fingerprint, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		state := Transformation{GuildID: guildID, UserID: userID, StartedAt: e.now().UTC().Truncate(time.Millisecond)}
		encoded, marshalErr := json.Marshal(persistedTransformation{Fingerprint: fingerprint, Result: TransformationResult{Transformation: state}})
		if marshalErr != nil {
			return nil, storage.ErrCorrupt
		}
		historyBytes, marshalErr := json.Marshal(state)
		if marshalErr != nil {
			return nil, storage.ErrCorrupt
		}
		return []storage.Mutation{{Key: stateKey, Delete: true}, {Key: receiptKey, Value: encoded}, {Key: historyKey, Value: historyBytes}}, nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return false, ErrIdempotency
	}
	return err == nil && !receipt.Duplicate, err
}
