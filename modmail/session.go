// Package modmail stores bounded, guild-scoped Modmail sessions and optionally
// retained transcripts. Transcript bodies are separately scoped and encrypted
// by the underlying NekoDB storage engine.
package modmail

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

var (
	ErrInvalidRequest = errors.New("invalid Modmail session request")
	ErrNotFound       = errors.New("Modmail session not found")
	ErrClosed         = errors.New("Modmail session is closed")
	ErrAssigned       = errors.New("Modmail session is assigned to another staff member")
	ErrIdempotency    = errors.New("Modmail request identifier was reused")
)

const maxSessionEvents = 32

type State string

const (
	StateOpen   State = "open"
	StateClosed State = "closed"
)

type Action string

const (
	ActionReceive Action = "receive"
	ActionAssign  Action = "assign"
	ActionRelease Action = "release"
	ActionClose   Action = "close"
	ActionReopen  Action = "reopen"
)

type Event struct {
	Action Action    `json:"action"`
	Actor  string    `json:"actor_id"`
	At     time.Time `json:"at"`
}

// Session is the current per-member conversation state plus a bounded audit
// tail. It contains identifiers and timestamps only, never private message text.
type Session struct {
	GuildID      string    `json:"guild_id"`
	MemberID     string    `json:"member_id"`
	Generation   uint64    `json:"generation"`
	State        State     `json:"state"`
	AssignedTo   string    `json:"assigned_to,omitempty"`
	CreatedAt    time.Time `json:"created_at"`
	UpdatedAt    time.Time `json:"updated_at"`
	ClosedAt     time.Time `json:"closed_at,omitempty"`
	RecentEvents []Event   `json:"recent_events"`
}

type Engine struct {
	store *storage.Store
	scope string
	now   func() time.Time
}

func NewScoped(store *storage.Store, scope string) (*Engine, error) {
	return NewScopedWithClock(store, scope, time.Now)
}

func NewScopedWithClock(store *storage.Store, scope string, now func() time.Time) (*Engine, error) {
	if store == nil || strings.TrimSpace(scope) == "" || len(scope) > 256 || now == nil {
		return nil, ErrInvalidRequest
	}
	return &Engine{store: store, scope: hash(scope), now: now}, nil
}

// Get reads one member's current session without exposing message content.
func (e *Engine) Get(guildID, memberID string) (Session, bool, error) {
	if e == nil || e.store == nil || !validID(guildID) || !validID(memberID) {
		return Session{}, false, ErrInvalidRequest
	}
	data, found, err := e.store.Get(e.sessionKey(guildID, memberID))
	if err != nil || !found {
		return Session{}, found, err
	}
	var session Session
	if json.Unmarshal(data, &session) != nil || !validSession(session, guildID, memberID) {
		return Session{}, false, storage.ErrCorrupt
	}
	return cloneSession(session), true, nil
}

// Transition applies one idempotent session action. Receive opens or reopens a
// session; staff actions require a currently open session except Reopen.
func (e *Engine) Transition(guildID, actorID, memberID string, action Action, requestID string) (Session, bool, error) {
	if e == nil || e.store == nil || !validID(guildID) || !validID(actorID) || !validID(memberID) ||
		!validID(requestID) || (action != ActionReceive && action != ActionAssign && action != ActionRelease &&
		action != ActionClose && action != ActionReopen) ||
		(action == ActionReceive && actorID != memberID) || (action != ActionReceive && actorID == memberID) {
		return Session{}, false, ErrInvalidRequest
	}
	now := e.now().UTC().Truncate(time.Millisecond)
	if now.UnixMilli() <= 0 {
		return Session{}, false, ErrInvalidRequest
	}
	key := e.sessionKey(guildID, memberID)
	requestDigest := digest(guildID + "\x00" + actorID + "\x00" + memberID + "\x00" + string(action))
	transactionID := "modmail:" + hash(e.scope+"\x00"+guildID+"\x00"+requestID)
	var updated Session
	commit, err := e.store.Transact(transactionID, requestDigest, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		encoded, found := tx.Get(key)
		if !found && action != ActionReceive {
			return nil, ErrNotFound
		}
		if found {
			if json.Unmarshal(encoded, &updated) != nil || !validSession(updated, guildID, memberID) {
				return nil, storage.ErrCorrupt
			}
		} else {
			updated = Session{GuildID: guildID, MemberID: memberID, Generation: 0, State: StateClosed,
				RecentEvents: []Event{}}
		}
		switch action {
		case ActionReceive:
			if updated.State == StateClosed {
				if updated.Generation == ^uint64(0) {
					return nil, storage.ErrLimit
				}
				updated.Generation++
				updated.CreatedAt = now
				updated.ClosedAt = time.Time{}
				updated.AssignedTo = ""
				updated.State = StateOpen
			}
		case ActionAssign:
			if updated.State != StateOpen {
				return nil, ErrClosed
			}
			if updated.AssignedTo != "" && updated.AssignedTo != actorID {
				return nil, ErrAssigned
			}
			updated.AssignedTo = actorID
		case ActionRelease:
			if updated.State != StateOpen {
				return nil, ErrClosed
			}
			if updated.AssignedTo != actorID {
				return nil, ErrAssigned
			}
			updated.AssignedTo = ""
		case ActionClose:
			if updated.State != StateOpen {
				return nil, ErrClosed
			}
			updated.State = StateClosed
			updated.ClosedAt = now
			updated.AssignedTo = ""
		case ActionReopen:
			if updated.State != StateClosed {
				return nil, ErrInvalidRequest
			}
			if updated.Generation == ^uint64(0) {
				return nil, storage.ErrLimit
			}
			updated.Generation++
			updated.State = StateOpen
			updated.CreatedAt = now
			updated.ClosedAt = time.Time{}
			updated.AssignedTo = ""
		}
		updated.UpdatedAt = now
		updated.RecentEvents = append(updated.RecentEvents, Event{Action: action, Actor: actorID, At: now})
		if len(updated.RecentEvents) > maxSessionEvents {
			updated.RecentEvents = append([]Event(nil), updated.RecentEvents[len(updated.RecentEvents)-maxSessionEvents:]...)
		}
		data, marshalErr := json.Marshal(updated)
		if marshalErr != nil {
			return nil, storage.ErrCorrupt
		}
		return []storage.Mutation{{Key: key, Value: data}}, nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return Session{}, false, ErrIdempotency
	}
	if errors.Is(err, ErrClosed) || errors.Is(err, ErrAssigned) || errors.Is(err, ErrNotFound) || errors.Is(err, ErrInvalidRequest) {
		return Session{}, false, err
	}
	if err != nil {
		return Session{}, false, err
	}
	if commit.Duplicate {
		current, found, getErr := e.Get(guildID, memberID)
		if getErr != nil {
			return Session{}, true, getErr
		}
		if !found {
			return Session{}, true, storage.ErrCorrupt
		}
		return current, true, nil
	}
	return cloneSession(updated), false, nil
}

func (e *Engine) sessionKey(guildID, memberID string) string {
	return "modmail/v1/session/" + hash(e.scope+"\x00"+guildID+"\x00"+memberID)
}

func validSession(session Session, guildID, memberID string) bool {
	if session.GuildID != guildID || session.MemberID != memberID || session.Generation == 0 ||
		(session.State != StateOpen && session.State != StateClosed) || session.CreatedAt.IsZero() ||
		session.UpdatedAt.Before(session.CreatedAt) || len(session.RecentEvents) > maxSessionEvents {
		return false
	}
	if (session.State == StateOpen && !session.ClosedAt.IsZero()) ||
		(session.State == StateClosed && (session.ClosedAt.IsZero() || session.ClosedAt.After(session.UpdatedAt))) {
		return false
	}
	if session.AssignedTo != "" && !validID(session.AssignedTo) {
		return false
	}
	for _, event := range session.RecentEvents {
		if !validID(event.Actor) || event.At.IsZero() || event.At.After(session.UpdatedAt) ||
			(event.Action != ActionReceive && event.Action != ActionAssign && event.Action != ActionRelease &&
				event.Action != ActionClose && event.Action != ActionReopen) {
			return false
		}
	}
	return true
}

func cloneSession(session Session) Session {
	session.RecentEvents = append([]Event(nil), session.RecentEvents...)
	return session
}

func validID(value string) bool {
	if value == "" || len(value) > 20 {
		return false
	}
	for _, digit := range value {
		if digit < '0' || digit > '9' {
			return false
		}
	}
	return true
}

func digest(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}

func hash(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}
