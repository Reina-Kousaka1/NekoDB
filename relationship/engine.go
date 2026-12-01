// Package relationship stores the current guild-scoped relationship state.
package relationship

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"regexp"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

var (
	ErrInvalid      = errors.New("invalid relationship request")
	ErrConflict     = errors.New("a participant already has an active relationship")
	ErrNoProposal   = errors.New("no matching pending proposal")
	ErrNotMarried   = errors.New("no matching active relationship")
	ErrIdempotency  = errors.New("relationship idempotency key conflicts")
	ErrStateCorrupt = errors.New("relationship state is corrupt")
)

var safeID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}$`)

// Relationship is the current pending or accepted relationship in one guild.
// Ended relationships are removed; permanent idempotency receipts retain only
// the result needed to answer a replay of the original request.
type Relationship struct {
	ID          string    `json:"id"`
	GuildID     string    `json:"guild_id"`
	ProposerID  string    `json:"proposer_id"`
	RecipientID string    `json:"recipient_id"`
	Status      string    `json:"status"`
	ProposedAt  time.Time `json:"proposed_at"`
	RespondedAt time.Time `json:"responded_at,omitempty"`
	EndedAt     time.Time `json:"ended_at,omitempty"`
}

// Result describes one relationship action or the caller's current state.
type Result struct {
	Relationship *Relationship `json:"relationship,omitempty"`
	Found        bool          `json:"found"`
	Duplicate    bool          `json:"-"`
}

type memberRef struct {
	RelationshipID string `json:"relationship_id"`
}

type storedResult struct {
	Fingerprint string `json:"fingerprint"`
	Result      Result `json:"result"`
}

// Engine performs atomic, guild-isolated relationship transitions.
type Engine struct {
	store *storage.Store
	scope string
	now   func() time.Time
}

// New constructs a relationship engine scoped to one authenticated application
// and namespace. Guild and user IDs remain separate from that storage scope.
func New(store *storage.Store, applicationID, namespace string) (*Engine, error) {
	if store == nil || !safeID.MatchString(applicationID) || !safeID.MatchString(namespace) {
		return nil, ErrInvalid
	}
	return &Engine{store: store, scope: applicationID + "\x00" + namespace, now: time.Now}, nil
}

// Get returns only the caller's current pending or accepted relationship.
func (e *Engine) Get(guildID, userID string) (Result, error) {
	if !e.validIdentity(guildID, userID) {
		return Result{}, ErrInvalid
	}
	encoded, exists, err := e.store.Get(e.memberKey(guildID, userID))
	if err != nil {
		return Result{}, err
	}
	if !exists {
		return Result{}, nil
	}
	var ref memberRef
	if json.Unmarshal(encoded, &ref) != nil || !safeID.MatchString(ref.RelationshipID) {
		return Result{}, storage.ErrCorrupt
	}
	result, found, err := e.readRelationship(guildID, ref.RelationshipID)
	if err != nil {
		return Result{}, err
	}
	if !found || (result.ProposerID != userID && result.RecipientID != userID) ||
		(result.Status != "pending" && result.Status != "married") {
		return Result{}, storage.ErrCorrupt
	}
	return Result{Relationship: &result, Found: true}, nil
}

// Change applies propose, accept, decline, cancel, or divorce atomically.
// Only the proposer can cancel, only the recipient can accept or decline, and
// either participant may end an accepted relationship. requestID must be a
// stable idempotency key for the caller's logical action.
func (e *Engine) Change(guildID, actorID, targetID, action, requestID string) (Result, error) {
	if !e.validIdentity(guildID, actorID) || !safeID.MatchString(requestID) {
		return Result{}, ErrInvalid
	}
	switch action {
	case "propose":
		if !e.validIdentity(guildID, targetID) || actorID == targetID {
			return Result{}, ErrInvalid
		}
	case "accept", "decline", "cancel", "divorce":
		if targetID != "" && (!e.validIdentity(guildID, targetID) || actorID == targetID) {
			return Result{}, ErrInvalid
		}
	default:
		return Result{}, ErrInvalid
	}
	now := e.now().UTC().Truncate(time.Millisecond)
	if now.UnixMilli() <= 0 {
		return Result{}, ErrInvalid
	}
	fingerprint := digest(struct {
		Operation string `json:"operation"`
		Scope     string `json:"scope"`
		GuildID   string `json:"guild_id"`
		ActorID   string `json:"actor_id"`
		TargetID  string `json:"target_id"`
		Action    string `json:"action"`
	}{"relationship.v1", e.scope, guildID, actorID, targetID, action})
	txID := "relationship:" + digest(e.scope+"\x00"+guildID+"\x00"+actorID+"\x00"+requestID)
	receiptKey := e.key("receipt:" + txID)
	var result Result
	receipt, err := e.store.Transact(txID, fingerprint, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		mutations := make([]storage.Mutation, 0, 5)
		actor, actorFound, err := e.readActive(tx, guildID, actorID)
		if err != nil {
			return nil, err
		}
		if actorFound {
			peer, peerFound, peerErr := e.readActive(tx, guildID, other(actor, actorID))
			if peerErr != nil {
				return nil, peerErr
			}
			if !peerFound || peer.ID != actor.ID {
				return nil, storage.ErrCorrupt
			}
		}
		var targetFound bool
		if targetID != "" {
			_, targetFound, err = e.readActive(tx, guildID, targetID)
			if err != nil {
				return nil, err
			}
		}

		switch action {
		case "propose":
			if actorFound || targetFound {
				return nil, ErrConflict
			}
			relationshipID := digest(txID)
			relationship := Relationship{ID: relationshipID, GuildID: guildID, ProposerID: actorID,
				RecipientID: targetID, Status: "pending", ProposedAt: now}
			encoded, marshalErr := json.Marshal(relationship)
			if marshalErr != nil {
				return nil, storage.ErrCorrupt
			}
			ref, marshalErr := json.Marshal(memberRef{RelationshipID: relationshipID})
			if marshalErr != nil {
				return nil, storage.ErrCorrupt
			}
			mutations = append(mutations, storage.Mutation{Key: e.relationshipKey(guildID, relationshipID), Value: encoded},
				storage.Mutation{Key: e.memberKey(guildID, actorID), Value: ref},
				storage.Mutation{Key: e.memberKey(guildID, targetID), Value: ref})
			result = Result{Relationship: &relationship, Found: true}
		case "accept", "decline", "cancel":
			if !actorFound || actor.Status != "pending" {
				return nil, ErrNoProposal
			}
			if targetID != "" && targetID != other(actor, actorID) {
				return nil, ErrNoProposal
			}
			if action == "accept" || action == "decline" {
				if actor.RecipientID != actorID {
					return nil, ErrNoProposal
				}
			} else if actor.ProposerID != actorID {
				return nil, ErrNoProposal
			}
			status := "married"
			if action != "accept" {
				status = action + "led"
				if action == "decline" {
					status = "declined"
				}
			}
			actor.Status = status
			actor.RespondedAt = now
			if action != "accept" {
				actor.EndedAt = now
				mutations = append(mutations,
					storage.Mutation{Key: e.memberKey(guildID, actor.ProposerID), Delete: true},
					storage.Mutation{Key: e.memberKey(guildID, actor.RecipientID), Delete: true},
					storage.Mutation{Key: e.relationshipKey(guildID, actor.ID), Delete: true})
			}
			result = Result{Relationship: &actor, Found: true}
			if action == "accept" {
				updated, marshalErr := json.Marshal(actor)
				if marshalErr != nil {
					return nil, storage.ErrCorrupt
				}
				mutations = append(mutations, storage.Mutation{Key: e.relationshipKey(guildID, actor.ID), Value: updated})
			}
		case "divorce":
			if !actorFound || actor.Status != "married" || (targetID != "" && targetID != other(actor, actorID)) {
				return nil, ErrNotMarried
			}
			actor.Status = "divorced"
			actor.EndedAt = now
			mutations = append(mutations,
				storage.Mutation{Key: e.memberKey(guildID, actor.ProposerID), Delete: true},
				storage.Mutation{Key: e.memberKey(guildID, actor.RecipientID), Delete: true},
				storage.Mutation{Key: e.relationshipKey(guildID, actor.ID), Delete: true})
			result = Result{Relationship: &actor, Found: true}
		}
		stored, marshalErr := json.Marshal(storedResult{Fingerprint: fingerprint, Result: result})
		if marshalErr != nil {
			return nil, storage.ErrCorrupt
		}
		mutations = append(mutations, storage.Mutation{Key: receiptKey, Value: stored})
		return mutations, nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return Result{}, ErrIdempotency
	}
	if err != nil {
		if errors.Is(err, storage.ErrCorrupt) {
			return Result{}, ErrStateCorrupt
		}
		return Result{}, err
	}
	if receipt.Duplicate {
		return e.loadReceipt(receiptKey, fingerprint)
	}
	return result, nil
}

func (e *Engine) readActive(tx storage.ReadTx, guildID, userID string) (Relationship, bool, error) {
	encoded, exists := tx.Get(e.memberKey(guildID, userID))
	if !exists {
		return Relationship{}, false, nil
	}
	var ref memberRef
	if json.Unmarshal(encoded, &ref) != nil || !safeID.MatchString(ref.RelationshipID) {
		return Relationship{}, false, storage.ErrCorrupt
	}
	encoded, exists = tx.Get(e.relationshipKey(guildID, ref.RelationshipID))
	if !exists {
		return Relationship{}, false, storage.ErrCorrupt
	}
	var relationship Relationship
	if json.Unmarshal(encoded, &relationship) != nil || relationship.ID != ref.RelationshipID || relationship.GuildID != guildID ||
		(relationship.ProposerID != userID && relationship.RecipientID != userID) ||
		(relationship.Status != "pending" && relationship.Status != "married") || relationship.ProposedAt.IsZero() {
		return Relationship{}, false, storage.ErrCorrupt
	}
	return relationship, true, nil
}

func (e *Engine) readRelationship(guildID, id string) (Relationship, bool, error) {
	encoded, exists, err := e.store.Get(e.relationshipKey(guildID, id))
	if err != nil || !exists {
		return Relationship{}, exists, err
	}
	var relationship Relationship
	if json.Unmarshal(encoded, &relationship) != nil || relationship.ID != id || relationship.GuildID != guildID ||
		(relationship.Status != "pending" && relationship.Status != "married") || relationship.ProposedAt.IsZero() {
		return Relationship{}, false, storage.ErrCorrupt
	}
	return relationship, true, nil
}

func (e *Engine) loadReceipt(key, fingerprint string) (Result, error) {
	encoded, exists, err := e.store.Get(key)
	if err != nil || !exists {
		return Result{}, ErrStateCorrupt
	}
	var stored storedResult
	if json.Unmarshal(encoded, &stored) != nil || stored.Fingerprint != fingerprint || stored.Result.Found != (stored.Result.Relationship != nil) {
		return Result{}, ErrStateCorrupt
	}
	stored.Result.Duplicate = true
	return stored.Result, nil
}

func (e *Engine) validIdentity(guildID, userID string) bool {
	return e != nil && e.store != nil && len(e.scope) <= 129 && safeID.MatchString(guildID) && safeID.MatchString(userID)
}

func (e *Engine) key(value string) string { return "relationship:v1:" + digest(e.scope) + ":" + value }
func (e *Engine) memberKey(guildID, userID string) string {
	return e.key("member:" + guildID + ":" + userID)
}
func (e *Engine) relationshipKey(guildID, id string) string {
	return e.key("current:" + guildID + ":" + id)
}

func other(relationship Relationship, userID string) string {
	if relationship.ProposerID == userID {
		return relationship.RecipientID
	}
	return relationship.ProposerID
}

func digest(value any) string {
	var data []byte
	switch typed := value.(type) {
	case string:
		data = []byte(typed)
	default:
		data, _ = json.Marshal(typed)
	}
	hash := sha256.Sum256(data)
	return hex.EncodeToString(hash[:])
}
