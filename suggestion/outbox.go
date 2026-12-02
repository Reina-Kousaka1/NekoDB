// Package suggestion stores bounded, encrypted suggestion-delivery records.
package suggestion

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
	ErrInvalid  = errors.New("invalid suggestion delivery")
	ErrConflict = errors.New("suggestion request conflicts with a recorded delivery")
	ErrFull     = errors.New("suggestion delivery queue is full")
	ErrClaim    = errors.New("suggestion delivery claim is no longer valid")
)

const (
	MaxPending       = 128
	MaxRetained      = 256
	MaxContentBytes  = 6 << 10
	MinRetention     = 24 * time.Hour
	DefaultRetention = 7 * 24 * time.Hour
	MaxRetention     = 30 * 24 * time.Hour
	ClaimLease       = 2 * time.Minute
	maxMaintenance   = 64
)

// Message contains only the data needed to deliver one suggestion.
type Message struct {
	GuildID   string    `json:"guild_id"`
	RequestID string    `json:"request_id"`
	UserID    string    `json:"user_id"`
	ChannelID string    `json:"channel_id"`
	Content   string    `json:"content,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}

// Item is a durable delivery receipt. Content is erased after confirmed delivery.
type Item struct {
	Message          Message   `json:"message"`
	State            string    `json:"state"`
	Digest           string    `json:"digest"`
	CreatedAt        time.Time `json:"created_at"`
	ExpiresAt        time.Time `json:"expires_at"`
	ClaimID          string    `json:"claim_id,omitempty"`
	ClaimUntil       time.Time `json:"claim_until,omitempty"`
	DiscordMessageID string    `json:"discord_message_id,omitempty"`
	DeliveredAt      time.Time `json:"delivered_at,omitempty"`
}

// Outbox persists suggestion deliveries in the authenticated encrypted store.
type Outbox struct {
	store     *storage.Store
	scope     string
	now       func() time.Time
	retention time.Duration
}

func New(store *storage.Store, scope string, now func() time.Time, retention time.Duration) (*Outbox, error) {
	if store == nil || strings.TrimSpace(scope) == "" || len(scope) > 256 || now == nil ||
		retention < MinRetention || retention > MaxRetention {
		return nil, ErrInvalid
	}
	return &Outbox{store: store, scope: hash(scope), now: now, retention: retention}, nil
}

// Enqueue atomically stores a suggestion and its idempotency receipt.
func (o *Outbox) Enqueue(message Message) (bool, error) {
	if o == nil || o.store == nil || !validMessage(message) {
		return false, ErrInvalid
	}
	now := o.now().UTC().Truncate(time.Millisecond)
	if now.UnixMilli() <= 0 {
		return false, ErrInvalid
	}
	message.CreatedAt = now
	digest, err := messageDigest(message)
	if err != nil {
		return false, ErrInvalid
	}
	txID := "suggestion-outbox-enqueue:" + hash(o.scope+"\x00"+message.GuildID+"\x00"+message.RequestID)
	duplicate := false
	receipt, err := o.store.TransactWithReceiptTTL(txID, digest, o.retention, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		duplicate = false
		itemKey := o.itemKey(message.GuildID, message.RequestID)
		if data, found := tx.Get(itemKey); found {
			var prior Item
			if json.Unmarshal(data, &prior) != nil || !validItem(prior) {
				return nil, storage.ErrCorrupt
			}
			if prior.Digest != digest {
				return nil, ErrConflict
			}
			duplicate = true
			return []storage.Mutation{{Key: itemKey, Value: data}}, nil
		}
		items, _, more, scanErr := tx.Scan(o.itemPrefix(message.GuildID), "", MaxRetained+1)
		if scanErr != nil {
			return nil, scanErr
		}
		if more || len(items) >= MaxRetained {
			return nil, ErrFull
		}
		pending, _, more, scanErr := tx.Scan(o.pendingPrefix(message.GuildID), "", MaxPending+1)
		if scanErr != nil {
			return nil, scanErr
		}
		if more || len(pending) >= MaxPending {
			return nil, ErrFull
		}
		item := Item{Message: message, State: "pending", Digest: digest, CreatedAt: now, ExpiresAt: now.Add(o.retention)}
		data, err := json.Marshal(item)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		return []storage.Mutation{{Key: itemKey, Value: data}, {Key: o.pendingKey(message.GuildID, now, message.RequestID), Value: []byte(message.RequestID)},
			{Key: o.expiryKey(message.GuildID, item.ExpiresAt, message.RequestID), Value: []byte(message.RequestID)}}, nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return false, ErrConflict
	}
	return duplicate || receipt.Duplicate, err
}

// Get returns a single guild-scoped delivery receipt.
func (o *Outbox) Get(guildID, requestID string) (Item, bool, error) {
	if o == nil || o.store == nil || !validIdentifier(guildID) || !validIdentifier(requestID) {
		return Item{}, false, ErrInvalid
	}
	data, found, err := o.store.Get(o.itemKey(guildID, requestID))
	if err != nil || !found {
		return Item{}, found, err
	}
	var item Item
	if json.Unmarshal(data, &item) != nil || !validItem(item) || item.Message.GuildID != guildID || item.Message.RequestID != requestID {
		return Item{}, false, storage.ErrCorrupt
	}
	return item, true, nil
}

// ClaimNext leases the oldest pending suggestion. Expired claims are never silently requeued.
func (o *Outbox) ClaimNext(guildID, claimID string) (Item, bool, error) {
	if o == nil || o.store == nil || !validIdentifier(guildID) || !validIdentifier(claimID) {
		return Item{}, false, ErrInvalid
	}
	now := o.now().UTC().Truncate(time.Millisecond)
	if id, found, err := o.store.Get(o.claimKey(guildID, claimID)); err != nil {
		return Item{}, false, err
	} else if found {
		if len(id) == 0 {
			return Item{}, false, nil
		}
		item, ok, err := o.Get(guildID, string(id))
		if err != nil || !ok || item.State != "claimed" || item.ClaimID != claimID || !item.ClaimUntil.After(now) {
			return Item{}, false, ErrClaim
		}
		return item, true, nil
	}
	var selected Item
	txID := "suggestion-outbox-claim:" + hash(o.scope+"\x00"+guildID+"\x00"+claimID)
	_, err := o.store.TransactWithReceiptTTL(txID, hash(txID), o.retention, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		selected = Item{}
		if id, found := tx.Get(o.claimKey(guildID, claimID)); found {
			if len(id) == 0 {
				return []storage.Mutation{{Key: o.claimKey(guildID, claimID), Value: []byte{}}}, nil
			}
			return nil, ErrClaim
		}
		for i := 0; i < maxMaintenance; i++ {
			entries, _, _, err := tx.Scan(o.pendingPrefix(guildID), "", 1)
			if err != nil {
				return nil, err
			}
			if len(entries) == 0 {
				return []storage.Mutation{{Key: o.claimKey(guildID, claimID), Value: []byte{}}}, nil
			}
			id := string(entries[0].Value)
			key := o.itemKey(guildID, id)
			data, found := tx.Get(key)
			var item Item
			if !found || json.Unmarshal(data, &item) != nil || !validItem(item) || item.State != "pending" {
				return nil, storage.ErrCorrupt
			}
			if !item.ExpiresAt.After(now) {
				item.State = "expired"
				item.Message.Content = ""
				updated, _ := json.Marshal(item)
				return []storage.Mutation{{Key: entries[0].Key, Delete: true}, {Key: key, Value: updated}}, nil
			}
			item.State = "claimed"
			item.ClaimID = claimID
			item.ClaimUntil = now.Add(ClaimLease)
			updated, err := json.Marshal(item)
			if err != nil {
				return nil, storage.ErrCorrupt
			}
			selected = item
			return []storage.Mutation{{Key: entries[0].Key, Delete: true}, {Key: key, Value: updated}, {Key: o.claimKey(guildID, claimID), Value: []byte(id)},
				{Key: o.claimExpiryKey(guildID, item.ClaimUntil, id), Value: []byte(id)}}, nil
		}
		return nil, storage.ErrLimit
	})
	if err != nil {
		return Item{}, false, err
	}
	if selected.Message.RequestID == "" {
		id, found, err := o.store.Get(o.claimKey(guildID, claimID))
		if err != nil || !found || len(id) == 0 {
			return Item{}, false, err
		}
		selected, found, err = o.Get(guildID, string(id))
		if err != nil || !found {
			return Item{}, false, ErrClaim
		}
	}
	return selected, selected.Message.RequestID != "", nil
}

// Complete records a confirmed Discord post and erases its suggestion text.
func (o *Outbox) Complete(guildID, requestID, claimID, discordMessageID string) error {
	return o.finish(guildID, requestID, claimID, "delivered", discordMessageID)
}

// MarkUnknown records an ambiguous Discord outcome. It must not be retried automatically.
func (o *Outbox) MarkUnknown(guildID, requestID, claimID string) error {
	return o.finish(guildID, requestID, claimID, "unknown", "")
}

// Release is allowed only when the caller can prove that no Discord send occurred.
func (o *Outbox) Release(guildID, requestID, claimID string) error {
	return o.mutateClaim(guildID, requestID, claimID, "release", "")
}

func (o *Outbox) finish(guildID, requestID, claimID, state, messageID string) error {
	if (state == "delivered" && !validIdentifier(messageID)) || (state == "unknown" && messageID != "") {
		return ErrInvalid
	}
	return o.mutateClaim(guildID, requestID, claimID, state, messageID)
}

func (o *Outbox) mutateClaim(guildID, requestID, claimID, action, messageID string) error {
	if o == nil || o.store == nil || !validIdentifier(guildID) || !validIdentifier(requestID) || !validIdentifier(claimID) {
		return ErrInvalid
	}
	txID := "suggestion-outbox-" + action + ":" + hash(o.scope+"\x00"+guildID+"\x00"+requestID+"\x00"+claimID)
	_, err := o.store.TransactWithReceiptTTL(txID, hash(txID+"\x00"+messageID), o.retention, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		key := o.itemKey(guildID, requestID)
		data, found := tx.Get(key)
		var item Item
		if !found || json.Unmarshal(data, &item) != nil || !validItem(item) || item.State != "claimed" || item.ClaimID != claimID {
			return nil, ErrClaim
		}
		mutations := []storage.Mutation{{Key: o.claimKey(guildID, claimID), Delete: true}, {Key: o.claimExpiryKey(guildID, item.ClaimUntil, requestID), Delete: true}}
		switch action {
		case "release":
			item.State = "pending"
			item.ClaimID = ""
			item.ClaimUntil = time.Time{}
			updated, _ := json.Marshal(item)
			mutations = append(mutations, storage.Mutation{Key: key, Value: updated}, storage.Mutation{Key: o.pendingKey(guildID, item.CreatedAt, requestID), Value: []byte(requestID)})
		case "delivered":
			item.State = "delivered"
			item.Message.Content = ""
			item.DiscordMessageID = messageID
			item.DeliveredAt = o.now().UTC().Truncate(time.Millisecond)
			item.ClaimID = ""
			item.ClaimUntil = time.Time{}
			updated, _ := json.Marshal(item)
			mutations = append(mutations, storage.Mutation{Key: key, Value: updated})
		case "unknown":
			item.State = "unknown"
			item.ClaimID = ""
			item.ClaimUntil = time.Time{}
			updated, _ := json.Marshal(item)
			mutations = append(mutations, storage.Mutation{Key: key, Value: updated})
		default:
			return nil, ErrInvalid
		}
		return mutations, nil
	})
	return err
}

// RecoverExpiredClaims changes abandoned claims to unknown and never replays their payloads.
func (o *Outbox) RecoverExpiredClaims(guildID, requestID string, limit int) (int, error) {
	if o == nil || o.store == nil || !validIdentifier(guildID) || !validIdentifier(requestID) || limit < 1 || limit > maxMaintenance {
		return 0, ErrInvalid
	}
	now := o.now().UTC().Truncate(time.Millisecond)
	eligible := false
	if err := o.store.View(func(tx storage.ReadTx) error {
		entries, _, _, scanErr := tx.Scan(o.claimExpiryPrefix(guildID), "", limit)
		if scanErr != nil {
			return scanErr
		}
		for _, entry := range entries {
			if expiredClaimKey(entry.Key, now) {
				eligible = true
				break
			}
		}
		return nil
	}); err != nil || !eligible {
		return 0, err
	}
	count := 0
	txID := "suggestion-outbox-recover:" + hash(o.scope+"\x00"+guildID+"\x00"+requestID)
	_, err := o.store.TransactWithReceiptTTL(txID, hash(txID+fmt.Sprint(now.UnixMilli())), o.retention, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		count = 0
		entries, _, _, err := tx.Scan(o.claimExpiryPrefix(guildID), "", limit)
		if err != nil {
			return nil, err
		}
		mutations := make([]storage.Mutation, 0, len(entries)*3)
		for _, entry := range entries {
			if !expiredClaimKey(entry.Key, now) {
				break
			}
			id := string(entry.Value)
			key := o.itemKey(guildID, id)
			data, found := tx.Get(key)
			var item Item
			if !found || json.Unmarshal(data, &item) != nil || item.State != "claimed" || item.ClaimUntil.After(now) {
				return nil, storage.ErrCorrupt
			}
			mutations = append(mutations, storage.Mutation{Key: entry.Key, Delete: true}, storage.Mutation{Key: o.claimKey(guildID, item.ClaimID), Delete: true})
			item.State = "unknown"
			item.ClaimID = ""
			item.ClaimUntil = time.Time{}
			updated, _ := json.Marshal(item)
			mutations = append(mutations, storage.Mutation{Key: key, Value: updated})
			count++
		}
		return mutations, nil
	})
	if errors.Is(err, storage.ErrInvalidMutation) && count == 0 {
		return 0, nil
	}
	return count, err
}

// PruneExpired removes expired records and indexes in one bounded transaction.
func (o *Outbox) PruneExpired(guildID, requestID string, limit int) (int, error) {
	if o == nil || o.store == nil || !validIdentifier(guildID) || !validIdentifier(requestID) || limit < 1 || limit > maxMaintenance {
		return 0, ErrInvalid
	}
	now := o.now().UTC().Truncate(time.Millisecond)
	eligible := false
	if err := o.store.View(func(tx storage.ReadTx) error {
		entries, _, _, scanErr := tx.Scan(o.expiryPrefix(guildID), "", limit)
		if scanErr != nil {
			return scanErr
		}
		for _, entry := range entries {
			if !expiredKey(entry.Key, now) {
				break
			}
			id := string(entry.Value)
			data, found := tx.Get(o.itemKey(guildID, id))
			var item Item
			if !found || json.Unmarshal(data, &item) != nil || !validItem(item) {
				return storage.ErrCorrupt
			}
			if !item.ExpiresAt.After(now) && !(item.State == "claimed" && item.ClaimUntil.After(now)) {
				eligible = true
				break
			}
		}
		return nil
	}); err != nil || !eligible {
		return 0, err
	}
	count := 0
	txID := "suggestion-outbox-prune:" + hash(o.scope+"\x00"+guildID+"\x00"+requestID)
	_, err := o.store.TransactWithReceiptTTL(txID, hash(txID+fmt.Sprint(now.UnixMilli())), o.retention, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		count = 0
		entries, _, _, err := tx.Scan(o.expiryPrefix(guildID), "", limit)
		if err != nil {
			return nil, err
		}
		mutations := make([]storage.Mutation, 0, len(entries)*4)
		for _, entry := range entries {
			if !expiredKey(entry.Key, now) {
				break
			}
			id := string(entry.Value)
			key := o.itemKey(guildID, id)
			data, found := tx.Get(key)
			var item Item
			if !found || json.Unmarshal(data, &item) != nil || !validItem(item) {
				return nil, storage.ErrCorrupt
			}
			if item.ExpiresAt.After(now) || item.State == "claimed" && item.ClaimUntil.After(now) {
				continue
			}
			mutations = append(mutations, storage.Mutation{Key: entry.Key, Delete: true}, storage.Mutation{Key: key, Delete: true})
			if item.State == "pending" {
				mutations = append(mutations, storage.Mutation{Key: o.pendingKey(guildID, item.CreatedAt, id), Delete: true})
			}
			if item.State == "claimed" {
				mutations = append(mutations, storage.Mutation{Key: o.claimKey(guildID, item.ClaimID), Delete: true}, storage.Mutation{Key: o.claimExpiryKey(guildID, item.ClaimUntil, id), Delete: true})
			}
			count++
		}
		return mutations, nil
	})
	if errors.Is(err, storage.ErrInvalidMutation) && count == 0 {
		return 0, nil
	}
	return count, err
}

func validMessage(m Message) bool {
	return validIdentifier(m.GuildID) && validIdentifier(m.RequestID) && validIdentifier(m.UserID) && validIdentifier(m.ChannelID) && utf8.ValidString(m.Content) && strings.TrimSpace(m.Content) != "" && len(m.Content) > 0 && len(m.Content) <= MaxContentBytes && utf8.RuneCountInString(m.Content) >= 8 && utf8.RuneCountInString(m.Content) <= 1500 && m.CreatedAt.UnixMilli() > 0
}
func validItem(i Item) bool {
	digestBytes, digestErr := hex.DecodeString(i.Digest)
	if !validIdentifier(i.Message.GuildID) || !validIdentifier(i.Message.RequestID) || !validIdentifier(i.Message.UserID) || !validIdentifier(i.Message.ChannelID) ||
		i.CreatedAt.IsZero() || !i.ExpiresAt.After(i.CreatedAt) || i.ExpiresAt.Sub(i.CreatedAt) < MinRetention || i.ExpiresAt.Sub(i.CreatedAt) > MaxRetention ||
		digestErr != nil || len(digestBytes) != sha256.Size || !i.CreatedAt.Equal(i.Message.CreatedAt) {
		return false
	}
	if i.State == "pending" || i.State == "claimed" || i.State == "unknown" {
		digest, err := messageDigest(i.Message)
		if err != nil || digest != i.Digest {
			return false
		}
	}
	switch i.State {
	case "pending", "claimed", "unknown":
		return validMessage(i.Message)
	case "delivered":
		return i.Message.Content == "" && validIdentifier(i.DiscordMessageID) && !i.DeliveredAt.Before(i.CreatedAt)
	case "expired":
		return i.Message.Content == ""
	default:
		return false
	}
}

func messageDigest(message Message) (string, error) {
	encoded, err := json.Marshal(struct {
		GuildID   string `json:"guild_id"`
		RequestID string `json:"request_id"`
		UserID    string `json:"user_id"`
		ChannelID string `json:"channel_id"`
		Content   string `json:"content"`
	}{message.GuildID, message.RequestID, message.UserID, message.ChannelID, message.Content})
	if err != nil {
		return "", err
	}
	return hash(string(encoded)), nil
}
func validIdentifier(s string) bool {
	if s == "" || len(s) > 128 {
		return false
	}
	for _, r := range s {
		if !(r >= 'a' && r <= 'z') && !(r >= 'A' && r <= 'Z') && !(r >= '0' && r <= '9') && r != '-' && r != '_' && r != '.' {
			return false
		}
	}
	return true
}
func hash(s string) string { sum := sha256.Sum256([]byte(s)); return hex.EncodeToString(sum[:]) }
func (o *Outbox) itemKey(g, r string) string {
	return "suggestion/v1/outbox/" + o.scope + "/" + g + "/item/" + r
}
func (o *Outbox) itemPrefix(g string) string {
	return "suggestion/v1/outbox/" + o.scope + "/" + g + "/item/"
}
func (o *Outbox) pendingPrefix(g string) string {
	return "suggestion/v1/outbox/" + o.scope + "/" + g + "/pending/"
}
func (o *Outbox) pendingKey(g string, t time.Time, id string) string {
	return o.pendingPrefix(g) + fmt.Sprintf("%019d", t.UnixMilli()) + "/" + id
}
func (o *Outbox) claimKey(g, c string) string {
	return "suggestion/v1/outbox/" + o.scope + "/" + g + "/claim/" + c
}
func (o *Outbox) claimExpiryPrefix(g string) string {
	return "suggestion/v1/outbox/" + o.scope + "/" + g + "/claim-expiry/"
}
func (o *Outbox) claimExpiryKey(g string, t time.Time, id string) string {
	return o.claimExpiryPrefix(g) + fmt.Sprintf("%019d", t.UnixMilli()) + "/" + id
}
func (o *Outbox) expiryPrefix(g string) string {
	return "suggestion/v1/outbox/" + o.scope + "/" + g + "/expiry/"
}
func (o *Outbox) expiryKey(g string, t time.Time, id string) string {
	return o.expiryPrefix(g) + fmt.Sprintf("%019d", t.UnixMilli()) + "/" + id
}
func expiredKey(key string, now time.Time) bool {
	marker := "/expiry/"
	i := strings.LastIndex(key, marker)
	if i < 0 {
		return false
	}
	var ms int64
	if _, err := fmt.Sscanf(strings.SplitN(key[i+len(marker):], "/", 2)[0], "%d", &ms); err != nil {
		return false
	}
	return ms <= now.UnixMilli()
}
func expiredClaimKey(key string, now time.Time) bool {
	marker := "/claim-expiry/"
	i := strings.LastIndex(key, marker)
	if i < 0 {
		return false
	}
	var ms int64
	if _, err := fmt.Sscanf(strings.SplitN(key[i+len(marker):], "/", 2)[0], "%d", &ms); err != nil {
		return false
	}
	return ms <= now.UnixMilli()
}
