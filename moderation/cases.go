// Package moderation stores guild-scoped moderation cases in NekoDB.
package moderation

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

var (
	// ErrInvalidRequest indicates that a case request violates its typed bounds.
	ErrInvalidRequest = errors.New("invalid moderation case request")
	// ErrIdempotency indicates that a key was reused for different case data.
	ErrIdempotency = errors.New("moderation idempotency key was reused")
	// ErrNotFound indicates that the requested guild case does not exist.
	ErrNotFound = errors.New("moderation case not found")
	// ErrInvalidTransition indicates that a completed moderation outcome cannot be changed.
	ErrInvalidTransition = errors.New("moderation case outcome is already final")
)

const maxReasonBytes = 512
const maxTimeout = 28 * 24 * time.Hour

// Action is a supported, recorded moderation action. NekoDB records outcomes;
// it does not execute Discord moderation operations.
type Action string

const (
	// ActionWarn records a warning.
	ActionWarn Action = "warn"
	// ActionTimeout records a timeout with a required duration.
	ActionTimeout Action = "timeout"
	// ActionTimeoutClear records removal of a timeout.
	ActionTimeoutClear Action = "timeout_clear"
	// ActionKick records a kick.
	ActionKick Action = "kick"
	// ActionBan records a ban.
	ActionBan Action = "ban"
	// ActionUnban records removal of a ban.
	ActionUnban Action = "unban"
	// ActionPurge records a bounded channel-message purge. TargetID is the channel ID.
	ActionPurge Action = "purge"
)

// Request describes a moderation action already authorized and performed by
// the calling application. IdempotencyKey must be stable across retries.
type Request struct {
	GuildID        string
	ActorID        string
	TargetID       string
	Action         Action
	Reason         string
	Duration       time.Duration
	PurgeLimit     int
	IdempotencyKey string
}

// Status describes the durable execution state of a moderation case.
type Status string

const (
	// StatusPending means an action was durably reserved but has no confirmed outcome.
	StatusPending Status = "pending"
	// StatusSucceeded means the caller confirmed that Discord accepted the action.
	StatusSucceeded Status = "succeeded"
	// StatusFailed means the caller confirmed that Discord rejected the action without applying it.
	StatusFailed Status = "failed"
	// StatusUnknown means the caller could not determine whether Discord applied the action.
	StatusUnknown Status = "unknown"
)

// Case is a durable record with a monotonically increasing guild number. Its
// original execution status is preserved when a one-time review is appended.
type Case struct {
	GuildID           string    `json:"guild_id"`
	Number            uint64    `json:"number"`
	ActorID           string    `json:"actor_id"`
	TargetID          string    `json:"target_id"`
	Action            Action    `json:"action"`
	Reason            string    `json:"reason,omitempty"`
	Duration          int64     `json:"duration_ms,omitempty"`
	PurgeLimit        int       `json:"purge_limit,omitempty"`
	CreatedAt         time.Time `json:"created_at"`
	Status            Status    `json:"status"`
	CompletedAt       time.Time `json:"completed_at,omitempty"`
	ResolutionOutcome Status    `json:"resolution_outcome,omitempty"`
	ResolvedBy        string    `json:"resolved_by,omitempty"`
	ResolutionNote    string    `json:"resolution_note,omitempty"`
	ResolvedAt        time.Time `json:"resolved_at,omitempty"`
}

type receipt struct {
	RequestDigest string `json:"request_digest"`
	Case          Case   `json:"case"`
}

// Engine writes cases to the encrypted NekoDB store. A scope separates
// applications and namespaces that share one store.
type Engine struct {
	store *storage.Store
	scope string
	now   func() time.Time
}

// NewScoped creates a case engine isolated to one application namespace.
func NewScoped(store *storage.Store, scope string) (*Engine, error) {
	if store == nil || strings.TrimSpace(scope) == "" || len(scope) > 256 {
		return nil, ErrInvalidRequest
	}
	return &Engine{store: store, scope: hash(scope), now: time.Now}, nil
}

// Begin atomically allocates a guild case number and stores a pending case with
// a durable idempotency receipt. Replaying the same key and request returns
// the original case; a changed request with that key is rejected.
func (e *Engine) Begin(request Request) (Case, bool, error) {
	if e == nil || e.store == nil || !validID(request.GuildID) || !validID(request.ActorID) ||
		!validID(request.TargetID) || !validID(request.IdempotencyKey) || !validAction(request.Action) ||
		!utf8.ValidString(request.Reason) || len(request.Reason) > maxReasonBytes ||
		strings.IndexFunc(request.Reason, func(r rune) bool { return r < 0x20 && r != '\n' && r != '\t' }) >= 0 {
		return Case{}, false, ErrInvalidRequest
	}
	if request.Action == ActionTimeout {
		if request.Duration <= 0 || request.Duration > maxTimeout || request.Duration%time.Millisecond != 0 {
			return Case{}, false, ErrInvalidRequest
		}
	} else if request.Duration != 0 {
		return Case{}, false, ErrInvalidRequest
	}
	if request.Action == ActionPurge {
		if request.PurgeLimit < 1 || request.PurgeLimit > 100 {
			return Case{}, false, ErrInvalidRequest
		}
	} else if request.PurgeLimit != 0 {
		return Case{}, false, ErrInvalidRequest
	}

	requestBytes, err := json.Marshal(request)
	if err != nil {
		return Case{}, false, ErrInvalidRequest
	}
	requestDigest := digest(requestBytes)
	transactionID := "moderation:" + hash(e.scope+"\x00"+request.GuildID+"\x00"+request.IdempotencyKey)
	receiptKey := e.key("receipt:" + hash(request.GuildID+"\x00"+request.IdempotencyKey))
	counterKey := e.key("counter:" + request.GuildID)
	var recorded Case
	now := e.now().UTC().Truncate(time.Millisecond)
	if now.UnixMilli() <= 0 {
		return Case{}, false, ErrInvalidRequest
	}

	commit, err := e.store.Transact(transactionID, requestDigest, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		var counter struct {
			Number uint64 `json:"number"`
		}
		if encoded, ok := tx.Get(counterKey); ok {
			if json.Unmarshal(encoded, &counter) != nil || counter.Number == 0 {
				return nil, storage.ErrCorrupt
			}
		}
		if counter.Number == ^uint64(0) {
			return nil, storage.ErrLimit
		}
		counter.Number++
		recorded = Case{GuildID: request.GuildID, Number: counter.Number, ActorID: request.ActorID,
			TargetID: request.TargetID, Action: request.Action, Reason: request.Reason,
			Duration: request.Duration.Milliseconds(), PurgeLimit: request.PurgeLimit,
			CreatedAt: now, Status: StatusPending}
		counterBytes, err := json.Marshal(counter)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		receiptBytes, err := json.Marshal(receipt{RequestDigest: requestDigest, Case: recorded})
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		caseBytes, err := json.Marshal(recorded)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		return []storage.Mutation{
			{Key: counterKey, Value: counterBytes},
			{Key: receiptKey, Value: receiptBytes},
			{Key: e.caseKey(request.GuildID, counter.Number), Value: caseBytes},
		}, nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return Case{}, false, ErrIdempotency
	}
	if err != nil {
		return Case{}, false, err
	}
	if commit.Duplicate {
		stored, ok, err := e.store.Get(receiptKey)
		if err != nil {
			return Case{}, false, err
		}
		if !ok {
			return Case{}, false, storage.ErrCorrupt
		}
		var previous receipt
		if json.Unmarshal(stored, &previous) != nil || previous.RequestDigest != requestDigest {
			return Case{}, false, ErrIdempotency
		}
		current, err := e.Get(request.GuildID, previous.Case.Number)
		if err != nil || current.ActorID != previous.Case.ActorID || current.TargetID != previous.Case.TargetID {
			return Case{}, false, storage.ErrCorrupt
		}
		return current, true, nil
	}
	return recorded, false, nil
}

// Complete changes a pending case to a final outcome. Repeating the same
// outcome is idempotent; attempting to change a final outcome is rejected.
// Callers must use StatusUnknown when the external action result is ambiguous.
func (e *Engine) Complete(guildID, actorID, idempotencyKey string, outcome Status) (Case, bool, error) {
	if e == nil || e.store == nil || !validID(guildID) || !validID(actorID) || !validID(idempotencyKey) ||
		(outcome != StatusSucceeded && outcome != StatusFailed && outcome != StatusUnknown) {
		return Case{}, false, ErrInvalidRequest
	}
	transactionID := "moderation-complete:" + hash(e.scope+"\x00"+guildID+"\x00"+idempotencyKey)
	requestDigest := digest([]byte(actorID + "\x00" + string(outcome)))
	receiptKey := e.key("receipt:" + hash(guildID+"\x00"+idempotencyKey))
	var result Case
	var duplicate bool
	now := e.now().UTC().Truncate(time.Millisecond)
	if now.UnixMilli() <= 0 {
		return Case{}, false, ErrInvalidRequest
	}
	commit, err := e.store.Transact(transactionID, requestDigest, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		encoded, ok := tx.Get(receiptKey)
		if !ok {
			return nil, ErrNotFound
		}
		var saved receipt
		if json.Unmarshal(encoded, &saved) != nil || saved.Case.GuildID != guildID || saved.Case.Number == 0 {
			return nil, storage.ErrCorrupt
		}
		if saved.Case.ActorID != actorID {
			return nil, ErrInvalidTransition
		}
		result = normalizeCase(saved.Case)
		caseKey := e.caseKey(guildID, result.Number)
		storedCase, ok := tx.Get(caseKey)
		if !ok {
			return nil, storage.ErrCorrupt
		}
		var indexed Case
		if json.Unmarshal(storedCase, &indexed) != nil || indexed.GuildID != guildID || indexed.Number != result.Number {
			return nil, storage.ErrCorrupt
		}
		indexed = normalizeCase(indexed)
		if indexed.Status != result.Status || indexed.ActorID != result.ActorID || indexed.TargetID != result.TargetID ||
			indexed.Action != result.Action || indexed.PurgeLimit != result.PurgeLimit {
			return nil, storage.ErrCorrupt
		}
		if result.ResolutionOutcome != "" {
			return nil, ErrInvalidTransition
		}
		if result.Status != StatusPending {
			if result.Status != outcome {
				return nil, ErrInvalidTransition
			}
			duplicate = true
			return []storage.Mutation{{Key: receiptKey, Value: encoded}}, nil
		}
		result.Status = outcome
		result.CompletedAt = now
		caseBytes, err := json.Marshal(result)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		saved.Case = result
		receiptBytes, err := json.Marshal(saved)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		return []storage.Mutation{{Key: caseKey, Value: caseBytes}, {Key: receiptKey, Value: receiptBytes}}, nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return Case{}, false, ErrInvalidTransition
	}
	if err != nil {
		return Case{}, false, err
	}
	if commit.Duplicate {
		encoded, ok, err := e.store.Get(receiptKey)
		if err != nil {
			return Case{}, false, err
		}
		if !ok {
			return Case{}, false, storage.ErrCorrupt
		}
		var saved receipt
		if json.Unmarshal(encoded, &saved) != nil || saved.Case.GuildID != guildID || saved.Case.ActorID != actorID || saved.Case.Status != outcome {
			return Case{}, false, storage.ErrCorrupt
		}
		current, err := e.Get(guildID, saved.Case.Number)
		if err != nil || current.ActorID != saved.Case.ActorID || current.Status != outcome {
			return Case{}, false, storage.ErrCorrupt
		}
		return current, true, nil
	}
	return result, duplicate, nil
}

// Resolve appends a moderator's evidence-based review to a pending or unknown
// case. It preserves the original execution status and never performs or
// retries a Discord action. A case can be reviewed only once.
func (e *Engine) Resolve(guildID string, number uint64, moderatorID string, outcome Status,
	note, idempotencyKey string) (Case, bool, error) {
	if e == nil || e.store == nil || !validID(guildID) || number == 0 || !validID(moderatorID) ||
		(outcome != StatusSucceeded && outcome != StatusFailed) || !validID(idempotencyKey) ||
		!utf8.ValidString(note) || strings.TrimSpace(note) != note || len(note) == 0 || len(note) > maxReasonBytes ||
		strings.IndexFunc(note, func(r rune) bool { return r < 0x20 && r != '\n' && r != '\t' }) >= 0 {
		return Case{}, false, ErrInvalidRequest
	}
	transactionID := "moderation-resolve:" + hash(e.scope+"\x00"+guildID+"\x00"+fmt.Sprint(number)+"\x00"+idempotencyKey)
	requestDigest := digest([]byte(moderatorID + "\x00" + string(outcome) + "\x00" + note))
	caseKey := e.caseKey(guildID, number)
	var result Case
	commit, err := e.store.Transact(transactionID, requestDigest, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		encoded, exists := tx.Get(caseKey)
		if !exists {
			return nil, ErrNotFound
		}
		current, decodeErr := decodeCase(encoded, guildID, number)
		if decodeErr != nil {
			return nil, storage.ErrCorrupt
		}
		if current.Status != StatusPending && current.Status != StatusUnknown || current.ResolutionOutcome != "" {
			return nil, ErrInvalidTransition
		}
		current.ResolutionOutcome, current.ResolvedBy, current.ResolutionNote = outcome, moderatorID, note
		current.ResolvedAt = e.now().UTC().Truncate(time.Millisecond)
		if current.ResolvedAt.UnixMilli() <= 0 || current.ResolvedAt.Before(current.CreatedAt) ||
			current.Status == StatusUnknown && current.ResolvedAt.Before(current.CompletedAt) {
			return nil, ErrInvalidRequest
		}
		result = current
		updated, marshalErr := json.Marshal(current)
		if marshalErr != nil {
			return nil, storage.ErrCorrupt
		}
		return []storage.Mutation{{Key: caseKey, Value: updated}}, nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return Case{}, false, ErrIdempotency
	}
	if err != nil {
		return Case{}, false, err
	}
	if commit.Duplicate {
		current, getErr := e.Get(guildID, number)
		if getErr != nil || current.ResolvedBy != moderatorID || current.ResolutionOutcome != outcome || current.ResolutionNote != note {
			return Case{}, false, storage.ErrCorrupt
		}
		return current, true, nil
	}
	return result, false, nil
}

// Record stores a moderation outcome that the caller has already confirmed.
// It preserves the legacy API by reserving the case and immediately completing it.
func (e *Engine) Record(request Request) (Case, bool, error) {
	started, duplicate, err := e.Begin(request)
	if err != nil {
		return Case{}, false, err
	}
	if started.Status == StatusSucceeded {
		return started, true, nil
	}
	completed, completionDuplicate, err := e.Complete(request.GuildID, request.ActorID, request.IdempotencyKey, StatusSucceeded)
	if err != nil {
		return Case{}, false, err
	}
	return completed, duplicate || completionDuplicate, nil
}

// Get returns one case by its guild-scoped number.
func (e *Engine) Get(guildID string, number uint64) (Case, error) {
	if e == nil || e.store == nil || !validID(guildID) || number == 0 {
		return Case{}, ErrInvalidRequest
	}
	encoded, ok, err := e.store.Get(e.caseKey(guildID, number))
	if err != nil {
		return Case{}, err
	}
	if !ok {
		return Case{}, ErrNotFound
	}
	result, err := decodeCase(encoded, guildID, number)
	if err != nil {
		return Case{}, storage.ErrCorrupt
	}
	return result, nil
}

const maxRecentCases = 20

// Recent returns the newest cases for one guild from one consistent store view.
// It reads at most limit case records and fails closed if a numbered record is
// missing or malformed; callers never receive a silently incomplete page.
func (e *Engine) Recent(guildID string, limit int) ([]Case, error) {
	if e == nil || e.store == nil || !validID(guildID) || limit < 1 || limit > maxRecentCases {
		return nil, ErrInvalidRequest
	}
	result := make([]Case, 0, limit)
	err := e.store.View(func(tx storage.ReadTx) error {
		var counter struct {
			Number uint64 `json:"number"`
		}
		encoded, exists := tx.Get(e.key("counter:" + guildID))
		if !exists {
			return nil
		}
		if json.Unmarshal(encoded, &counter) != nil || counter.Number == 0 {
			return storage.ErrCorrupt
		}
		for number := counter.Number; number > 0 && len(result) < limit; number-- {
			encoded, exists := tx.Get(e.caseKey(guildID, number))
			if !exists {
				return storage.ErrCorrupt
			}
			item, err := decodeCase(encoded, guildID, number)
			if err != nil {
				return storage.ErrCorrupt
			}
			result = append(result, item)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

func decodeCase(encoded []byte, guildID string, number uint64) (Case, error) {
	var result Case
	if len(encoded) == 0 || len(encoded) > 2048 || json.Unmarshal(encoded, &result) != nil ||
		result.GuildID != guildID || result.Number != number || !validID(result.ActorID) ||
		!validID(result.TargetID) || !validAction(result.Action) || !utf8.ValidString(result.Reason) ||
		len(result.Reason) > maxReasonBytes || result.CreatedAt.IsZero() {
		return Case{}, storage.ErrCorrupt
	}
	result = normalizeCase(result)
	if !validStatus(result.Status) || (result.Status == StatusPending && !result.CompletedAt.IsZero()) ||
		(result.Status != StatusPending && result.CompletedAt.IsZero()) ||
		(result.Action == ActionTimeout && (result.Duration <= 0 || result.Duration > int64(maxTimeout/time.Millisecond))) ||
		(result.Action != ActionTimeout && result.Duration != 0) ||
		(result.Action == ActionPurge && (result.PurgeLimit < 1 || result.PurgeLimit > 100)) ||
		(result.Action != ActionPurge && result.PurgeLimit != 0) {
		return Case{}, storage.ErrCorrupt
	}
	if result.ResolutionOutcome == "" {
		if result.ResolvedBy != "" || result.ResolutionNote != "" || !result.ResolvedAt.IsZero() {
			return Case{}, storage.ErrCorrupt
		}
	} else if (result.Status != StatusPending && result.Status != StatusUnknown) ||
		(result.ResolutionOutcome != StatusSucceeded && result.ResolutionOutcome != StatusFailed) ||
		!validID(result.ResolvedBy) || !utf8.ValidString(result.ResolutionNote) || len(result.ResolutionNote) == 0 ||
		strings.TrimSpace(result.ResolutionNote) != result.ResolutionNote || len(result.ResolutionNote) > maxReasonBytes ||
		result.ResolvedAt.IsZero() || result.ResolvedAt.Before(result.CreatedAt) ||
		(result.Status == StatusUnknown && result.ResolvedAt.Before(result.CompletedAt)) {
		return Case{}, storage.ErrCorrupt
	}
	return result, nil
}

func normalizeCase(result Case) Case {
	if result.Status == "" {
		result.Status = StatusSucceeded
		result.CompletedAt = result.CreatedAt
	}
	return result
}

func validStatus(status Status) bool {
	switch status {
	case StatusPending, StatusSucceeded, StatusFailed, StatusUnknown:
		return true
	default:
		return false
	}
}

func (e *Engine) key(suffix string) string {
	return "moderation:v1:" + e.scope + ":" + suffix
}

func (e *Engine) caseKey(guildID string, number uint64) string {
	return e.key(fmt.Sprintf("case:%s:%020d", guildID, number))
}

func validAction(action Action) bool {
	switch action {
	case ActionWarn, ActionTimeout, ActionTimeoutClear, ActionKick, ActionBan, ActionUnban, ActionPurge:
		return true
	default:
		return false
	}
}

func validID(value string) bool {
	if len(value) == 0 || len(value) > 64 {
		return false
	}
	for i, r := range value {
		if !((r >= 'A' && r <= 'Z') || (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') ||
			(i > 0 && (r == '_' || r == '.' || r == ':' || r == '-'))) {
			return false
		}
	}
	return true
}

func digest(value []byte) string {
	sum := sha256.Sum256(value)
	return hex.EncodeToString(sum[:])
}

func hash(value string) string { return digest([]byte(value)) }
