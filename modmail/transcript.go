package modmail

import (
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

const (
	maxTranscriptContentBytes = 12 << 10
	maxTranscriptPage         = 8
	maxTranscriptPrunePage    = 256
	maxTranscriptEntries      = 128
	MinTranscriptRetention    = 24 * time.Hour
	MaxTranscriptRetention    = 365 * 24 * time.Hour
)

var ErrTranscriptUnavailable = errors.New("Modmail transcript is unavailable")
var errNoExpiredTranscriptEntries = errors.New("no expired Modmail transcript entries")

// TranscriptEntry is one encrypted, guild-scoped Modmail message record.
// Attachment URLs and Discord credentials are never stored.
type TranscriptEntry struct {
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

// TranscriptPage is a bounded page of messages and an opaque continuation key.
type TranscriptPage struct {
	Entries []TranscriptEntry
	Cursor  string
	More    bool
}

// TranscriptEngine stores private message bodies with an explicit retention
// deadline. Callers must enforce staff authorization before reading a page.
type TranscriptEngine struct {
	store *storage.Store
	scope string
	now   func() time.Time
}

func NewTranscriptEngine(store *storage.Store, scope string, now func() time.Time) (*TranscriptEngine, error) {
	if store == nil || strings.TrimSpace(scope) == "" || len(scope) > 256 || now == nil {
		return nil, ErrInvalidRequest
	}
	return &TranscriptEngine{store: store, scope: hash(scope), now: now}, nil
}

// Append records a delivered member message or staff reply exactly once.
func (e *TranscriptEngine) Append(guildID, memberID string, generation uint64, messageID, actorID, direction, content string,
	retention time.Duration, requestID string) (bool, error) {
	if e == nil || e.store == nil || !validID(guildID) || !validID(memberID) || generation == 0 ||
		!validID(messageID) || !validID(actorID) || (direction != "member" && direction != "staff") ||
		!validTranscriptContent(content) ||
		retention < MinTranscriptRetention || retention > MaxTranscriptRetention || !validID(requestID) {
		return false, ErrInvalidRequest
	}
	now := e.now().UTC().Truncate(time.Millisecond)
	if now.IsZero() || now.UnixMilli() <= 0 {
		return false, ErrInvalidRequest
	}
	entry := TranscriptEntry{GuildID: guildID, MemberID: memberID, Generation: generation,
		MessageID: messageID, ActorID: actorID, Direction: direction, Content: content,
		CreatedAt: now, ExpiresAt: now.Add(retention)}
	data, err := json.Marshal(entry)
	if err != nil {
		return false, ErrInvalidRequest
	}
	key := e.entryKey(guildID, memberID, generation, messageID)
	sessionKey := e.sessionKey(guildID, memberID)
	digestValue := digest(guildID + "\x00" + memberID + "\x00" + messageID + "\x00" + actorID + "\x00" + direction + "\x00" + content)
	transactionID := "modmail-transcript:" + hash(e.scope+"\x00"+guildID+"\x00"+memberID+"\x00"+decimal(generation)+"\x00"+requestID)
	commit, err := e.store.Transact(transactionID, digestValue, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		encodedSession, found := tx.Get(sessionKey)
		if !found {
			return nil, ErrNotFound
		}
		var session Session
		if json.Unmarshal(encodedSession, &session) != nil || !validSession(session, guildID, memberID) ||
			session.State != StateOpen || session.Generation != generation {
			return nil, ErrTranscriptUnavailable
		}
		if previous, exists := tx.Get(key); exists {
			var old TranscriptEntry
			if json.Unmarshal(previous, &old) != nil || !validTranscriptEntry(old, guildID, memberID, generation) {
				return nil, storage.ErrCorrupt
			}
			if !old.ExpiresAt.After(now) {
				return nil, ErrTranscriptUnavailable
			}
			if old.ActorID != actorID || old.Direction != direction || old.Content != content || old.MessageID != messageID {
				return nil, ErrIdempotency
			}
			return []storage.Mutation{{Key: key, Value: previous}}, nil
		}
		entries, _, more, scanErr := tx.Scan(e.sessionPrefix(guildID, memberID, generation), "", maxTranscriptEntries+1)
		if scanErr != nil {
			return nil, scanErr
		}
		if more {
			return nil, storage.ErrLimit
		}
		live := 0
		for _, existing := range entries {
			var record TranscriptEntry
			if json.Unmarshal(existing.Value, &record) != nil || !validTranscriptEntry(record, guildID, memberID, generation) {
				return nil, storage.ErrCorrupt
			}
			if record.ExpiresAt.After(now) {
				live++
			}
		}
		if live >= maxTranscriptEntries {
			return nil, storage.ErrLimit
		}
		mutations := make([]storage.Mutation, 0, len(entries)+1)
		for _, existing := range entries {
			var record TranscriptEntry
			if json.Unmarshal(existing.Value, &record) != nil || !validTranscriptEntry(record, guildID, memberID, generation) {
				return nil, storage.ErrCorrupt
			}
			if !record.ExpiresAt.After(now) {
				mutations = append(mutations, storage.Mutation{Key: existing.Key, Delete: true})
			}
		}
		mutations = append(mutations, storage.Mutation{Key: key, Value: data})
		return mutations, nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) || errors.Is(err, ErrIdempotency) {
		return false, ErrIdempotency
	}
	if err != nil {
		return false, err
	}
	return commit.Duplicate, nil
}

// Read returns only unexpired messages for one exact guild/member/session.
func (e *TranscriptEngine) Read(guildID, memberID string, generation uint64, cursor string, limit int) (TranscriptPage, error) {
	if e == nil || e.store == nil || !validID(guildID) || !validID(memberID) || generation == 0 ||
		limit < 1 || limit > maxTranscriptPage {
		return TranscriptPage{}, ErrInvalidRequest
	}
	prefix := e.sessionPrefix(guildID, memberID, generation)
	if cursor != "" && !strings.HasPrefix(cursor, prefix) {
		return TranscriptPage{}, ErrInvalidRequest
	}
	entries, _, more, err := e.store.Scan(prefix, cursor, limit+1)
	if err != nil {
		return TranscriptPage{}, err
	}
	now := e.now().UTC()
	page := TranscriptPage{Entries: make([]TranscriptEntry, 0, limit), Cursor: cursor}
	for index, stored := range entries {
		var entry TranscriptEntry
		if json.Unmarshal(stored.Value, &entry) != nil || !validTranscriptEntry(entry, guildID, memberID, generation) ||
			stored.Key != e.entryKey(guildID, memberID, generation, entry.MessageID) {
			return TranscriptPage{}, storage.ErrCorrupt
		}
		page.Cursor = stored.Key
		if entry.ExpiresAt.After(now) {
			page.Entries = append(page.Entries, entry)
		}
		if len(page.Entries) == limit {
			page.More = more || index < len(entries)-1
			break
		}
	}
	if len(entries) == 0 {
		page.Cursor = ""
	}
	if len(entries) > 0 && len(page.Entries) < limit {
		page.More = more
	}
	return page, nil
}

// Prune removes expired transcript records in one bounded guild-scoped page.
func (e *TranscriptEngine) Prune(guildID, cursor, requestID string, limit int) (TranscriptPage, int, error) {
	if e == nil || e.store == nil || !validID(guildID) || !validID(requestID) ||
		limit < 1 || limit > maxTranscriptPrunePage {
		return TranscriptPage{}, 0, ErrInvalidRequest
	}
	prefix := e.guildPrefix(guildID)
	if cursor != "" && !strings.HasPrefix(cursor, prefix) {
		return TranscriptPage{}, 0, ErrInvalidRequest
	}
	cutoff := e.now().UTC()
	entries, next, more, err := e.store.Scan(prefix, cursor, limit)
	if err != nil {
		return TranscriptPage{}, 0, err
	}
	page := TranscriptPage{Entries: []TranscriptEntry{}, Cursor: next, More: more}
	var expired []string
	for _, stored := range entries {
		var entry TranscriptEntry
		if json.Unmarshal(stored.Value, &entry) != nil || !validTranscriptEntry(entry, guildID, entry.MemberID, entry.Generation) ||
			stored.Key != e.entryKey(guildID, entry.MemberID, entry.Generation, entry.MessageID) {
			return TranscriptPage{}, 0, storage.ErrCorrupt
		}
		if !entry.ExpiresAt.After(cutoff) {
			expired = append(expired, stored.Key)
		}
	}
	if len(expired) == 0 {
		return page, 0, nil
	}
	pruned := 0
	transactionID := "modmail-prune:" + hash(e.scope+"\x00"+guildID+"\x00"+requestID)
	digestValue := digest(guildID + "\x00" + cursor + "\x00" + strconv.Itoa(limit))
	commit, err := e.store.Transact(transactionID, digestValue, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		current, currentNext, currentMore, scanErr := tx.Scan(prefix, cursor, limit)
		if scanErr != nil {
			return nil, scanErr
		}
		page = TranscriptPage{Entries: []TranscriptEntry{}, Cursor: currentNext, More: currentMore}
		mutations := make([]storage.Mutation, 0, len(current))
		pruned = 0
		for _, stored := range current {
			var entry TranscriptEntry
			if json.Unmarshal(stored.Value, &entry) != nil || !validTranscriptEntry(entry, guildID, entry.MemberID, entry.Generation) ||
				stored.Key != e.entryKey(guildID, entry.MemberID, entry.Generation, entry.MessageID) {
				return nil, storage.ErrCorrupt
			}
			if !entry.ExpiresAt.After(cutoff) {
				mutations = append(mutations, storage.Mutation{Key: stored.Key, Delete: true})
				pruned++
			}
		}
		if len(mutations) == 0 {
			return nil, errNoExpiredTranscriptEntries
		}
		return mutations, nil
	})
	if errors.Is(err, errNoExpiredTranscriptEntries) {
		return page, 0, nil
	}
	if err != nil {
		return TranscriptPage{}, 0, err
	}
	if commit.Duplicate {
		_, next, more, err := e.store.Scan(prefix, cursor, limit)
		if err != nil {
			return TranscriptPage{}, 0, err
		}
		return TranscriptPage{Entries: []TranscriptEntry{}, Cursor: next, More: more}, 0, nil
	}
	return page, pruned, nil
}

func (e *TranscriptEngine) guildPrefix(guildID string) string {
	return "modmail/v1/transcript/" + e.scope + "/" + guildID + "/"
}

func (e *TranscriptEngine) sessionPrefix(guildID, memberID string, generation uint64) string {
	return e.guildPrefix(guildID) + memberID + "/" + decimal(generation) + "/"
}

func (e *TranscriptEngine) entryKey(guildID, memberID string, generation uint64, messageID string) string {
	return e.sessionPrefix(guildID, memberID, generation) + messageID
}

func (e *TranscriptEngine) sessionKey(guildID, memberID string) string {
	return "modmail/v1/session/" + hash(e.scope+"\x00"+guildID+"\x00"+memberID)
}

func validTranscriptEntry(entry TranscriptEntry, guildID, memberID string, generation uint64) bool {
	return validID(entry.GuildID) && validID(entry.MemberID) && entry.GuildID == guildID && entry.MemberID == memberID &&
		entry.Generation != 0 && entry.Generation == generation &&
		validID(entry.MessageID) && validID(entry.ActorID) && (entry.Direction == "member" || entry.Direction == "staff") &&
		((entry.Direction == "member" && entry.ActorID == memberID) || (entry.Direction == "staff" && entry.ActorID != memberID)) &&
		validTranscriptContent(entry.Content) &&
		!entry.CreatedAt.IsZero() && entry.ExpiresAt.Sub(entry.CreatedAt) >= MinTranscriptRetention &&
		entry.ExpiresAt.Sub(entry.CreatedAt) <= MaxTranscriptRetention
}

func validTranscriptContent(content string) bool {
	if !utf8.ValidString(content) || len(content) == 0 || len(content) > maxTranscriptContentBytes {
		return false
	}
	for _, char := range content {
		if unicode.IsControl(char) && char != '\n' && char != '\r' && char != '\t' {
			return false
		}
	}
	return true
}

func decimal(value uint64) string {
	if value == 0 {
		return "0"
	}
	var buffer [20]byte
	index := len(buffer)
	for value > 0 {
		index--
		buffer[index] = byte('0' + value%10)
		value /= 10
	}
	return string(buffer[index:])
}
