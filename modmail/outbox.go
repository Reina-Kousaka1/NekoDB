package modmail

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

var (
	ErrOutboxConflict = errors.New("Modmail outbox request conflicts with an existing message")
	ErrOutboxFull     = errors.New("Modmail delivery queue is full")
	ErrOutboxClaim    = errors.New("Modmail delivery claim is missing or no longer valid")
)

const (
	MaxPendingDeliveries   = 256
	MaxRetainedDeliveries  = 512
	MaxDeliveryContent     = 8 << 10
	MaxDeliveryUsername    = 128
	MaxDeliveryAttach      = 10
	MaxDeliveryName        = 256
	MaxDeliveryURL         = 2048
	MinOutboxRetention     = 24 * time.Hour
	DefaultOutboxRetention = 30 * 24 * time.Hour
	MaxOutboxRetention     = 365 * 24 * time.Hour
	// OutboxRetention keeps the historical default for source compatibility.
	OutboxRetention    = DefaultOutboxRetention
	DeliveryClaimLease = 2 * time.Minute
	maxOutboxPrune     = 64
)

type DeliveryAttachment struct {
	Name string `json:"name"`
	URL  string `json:"url"`
}

// DeliveryMessage is private content retained temporarily by the encrypted
// store so an accepted queued delivery can resume after a process restart.
type DeliveryMessage struct {
	GuildID     string               `json:"guild_id"`
	MessageID   string               `json:"message_id"`
	MemberID    string               `json:"member_id"`
	Username    string               `json:"username"`
	Content     string               `json:"content,omitempty"`
	Timestamp   time.Time            `json:"timestamp"`
	Attachments []DeliveryAttachment `json:"attachments,omitempty"`
}

type DeliveryItem struct {
	Message          DeliveryMessage `json:"message"`
	State            string          `json:"state"`
	ContentDigest    string          `json:"content_digest"`
	EnqueuedAt       time.Time       `json:"enqueued_at"`
	ExpiresAt        time.Time       `json:"expires_at"`
	ClaimID          string          `json:"claim_id,omitempty"`
	ClaimUntil       time.Time       `json:"claim_until,omitempty"`
	ChannelID        string          `json:"channel_id,omitempty"`
	ChannelMessageID string          `json:"channel_message_id,omitempty"`
	DeliveredAt      time.Time       `json:"delivered_at,omitempty"`
}

type Outbox struct {
	store     *storage.Store
	scope     string
	now       func() time.Time
	retention time.Duration
}

func NewOutbox(store *storage.Store, scope string, now func() time.Time) (*Outbox, error) {
	return NewOutboxWithRetention(store, scope, now, DefaultOutboxRetention)
}

// NewOutboxWithRetention creates an encrypted Modmail delivery queue with a
// bounded retention period. Its receipts use the same period.
func NewOutboxWithRetention(store *storage.Store, scope string, now func() time.Time, retention time.Duration) (*Outbox, error) {
	if store == nil || strings.TrimSpace(scope) == "" || len(scope) > 256 || now == nil ||
		retention < MinOutboxRetention || retention > MaxOutboxRetention {
		return nil, ErrInvalidRequest
	}
	return &Outbox{store: store, scope: hash(scope), now: now, retention: retention}, nil
}

// Enqueue durably records a member message before any Discord delivery attempt.
// Its receipt and payload expire after the configured retention; this API therefore
// requires a checkpoint-v3 store with bounded receipt retention enabled.
func (o *Outbox) Enqueue(message DeliveryMessage) (bool, error) {
	if o == nil || o.store == nil || !validDeliveryMessage(message) {
		return false, ErrInvalidRequest
	}
	now := o.now().UTC().Truncate(time.Millisecond)
	if now.UnixMilli() <= 0 {
		return false, ErrInvalidRequest
	}
	encoded, err := json.Marshal(message)
	if err != nil || len(encoded) > MaxDeliveryContent+MaxDeliveryAttach*(MaxDeliveryName+MaxDeliveryURL+32)+1024 {
		return false, ErrInvalidRequest
	}
	digest := sha256.Sum256(encoded)
	digestHex := hex.EncodeToString(digest[:])
	txID := "modmail-outbox-enqueue:" + hash(o.scope+"\x00"+message.GuildID+"\x00"+message.MessageID)
	var duplicate bool
	receipt, err := o.store.TransactWithReceiptTTL(txID, digestHex, o.retention, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		duplicate = false
		itemKey := o.itemKey(message.GuildID, message.MessageID)
		if priorBytes, found := tx.Get(itemKey); found {
			var prior DeliveryItem
			if json.Unmarshal(priorBytes, &prior) != nil || prior.Message.GuildID != message.GuildID || prior.Message.MessageID != message.MessageID {
				return nil, storage.ErrCorrupt
			}
			if prior.ContentDigest != digestHex {
				return nil, ErrOutboxConflict
			}
			duplicate = true
			// Receipts expire after the configured retention while delivered records may
			// remain until pruning. Re-commit the same value so a replay after
			// receipt expiry remains an idempotent operation instead of an empty
			// transaction (which storage correctly rejects).
			return []storage.Mutation{{Key: itemKey, Value: priorBytes}}, nil
		}
		retained, _, retainedMore, scanErr := tx.Scan(o.itemPrefix(message.GuildID), "", MaxRetainedDeliveries+1)
		if scanErr != nil {
			return nil, scanErr
		}
		if retainedMore || len(retained) >= MaxRetainedDeliveries {
			return nil, ErrOutboxFull
		}
		pending, _, more, scanErr := tx.Scan(o.pendingPrefix(message.GuildID), "", MaxPendingDeliveries+1)
		if scanErr != nil {
			return nil, scanErr
		}
		if more || len(pending) >= MaxPendingDeliveries {
			return nil, ErrOutboxFull
		}
		item := DeliveryItem{Message: message, State: "pending", ContentDigest: digestHex,
			EnqueuedAt: now, ExpiresAt: now.Add(o.retention)}
		itemBytes, marshalErr := json.Marshal(item)
		if marshalErr != nil {
			return nil, storage.ErrCorrupt
		}
		return []storage.Mutation{
			{Key: itemKey, Value: itemBytes},
			{Key: o.pendingKey(message.GuildID, now, message.MessageID), Value: []byte(message.MessageID)},
			{Key: o.expiryKey(message.GuildID, item.ExpiresAt, message.MessageID), Value: []byte(message.MessageID)},
		}, nil
	})
	if errors.Is(err, storage.ErrReceiptRetentionRequiresCheckpoint) {
		return false, err
	}
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return false, ErrOutboxConflict
	}
	if errors.Is(err, ErrOutboxFull) || errors.Is(err, ErrOutboxConflict) || errors.Is(err, storage.ErrCorrupt) {
		return false, err
	}
	return duplicate || receipt.Duplicate, err
}

// Get returns one retained delivery item to the owning application. The
// payload, when present, is read only from the authenticated encrypted store.
func (o *Outbox) Get(guildID, messageID string) (DeliveryItem, bool, error) {
	if o == nil || o.store == nil || !validID(guildID) || !validID(messageID) {
		return DeliveryItem{}, false, ErrInvalidRequest
	}
	data, found, err := o.store.Get(o.itemKey(guildID, messageID))
	if err != nil || !found {
		return DeliveryItem{}, found, err
	}
	var item DeliveryItem
	if json.Unmarshal(data, &item) != nil || item.Message.GuildID != guildID || item.Message.MessageID != messageID ||
		!validDeliveryItem(item) {
		return DeliveryItem{}, false, storage.ErrCorrupt
	}
	return item, true, nil
}

// ClaimNext leases the oldest pending item. A retry with the same claimID
// returns the same in-flight item. Expired claims are never requeued implicitly.
func (o *Outbox) ClaimNext(guildID, claimID string) (DeliveryItem, bool, error) {
	if o == nil || o.store == nil || !validID(guildID) || !validOutboxToken(claimID) {
		return DeliveryItem{}, false, ErrInvalidRequest
	}
	now := o.now().UTC().Truncate(time.Millisecond)
	if messageID, found, err := o.store.Get(o.claimKey(guildID, claimID)); err != nil {
		return DeliveryItem{}, false, err
	} else if found {
		if len(messageID) == 0 {
			return DeliveryItem{}, false, nil
		}
		data, itemFound, getErr := o.store.Get(o.itemKey(guildID, string(messageID)))
		var item DeliveryItem
		if getErr != nil || !itemFound || json.Unmarshal(data, &item) != nil || item.ClaimID != claimID || item.State != "claimed" {
			return DeliveryItem{}, false, ErrOutboxClaim
		}
		if !item.ClaimUntil.After(now) {
			return DeliveryItem{}, false, ErrOutboxClaim
		}
		return item, true, nil
	}
	available := false
	if err := o.store.View(func(tx storage.ReadTx) error {
		entries, _, _, scanErr := tx.Scan(o.pendingPrefix(guildID), "", 1)
		available = len(entries) != 0
		return scanErr
	}); err != nil || !available {
		return DeliveryItem{}, false, err
	}
	txID := "modmail-outbox-claim:" + hash(o.scope+"\x00"+guildID+"\x00"+claimID)
	digest := digest(guildID + "\x00" + claimID)
	var selected DeliveryItem
	_, err := o.store.TransactWithReceiptTTL(txID, digest, o.retention, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		selected = DeliveryItem{}
		claimKey := o.claimKey(guildID, claimID)
		if messageIDBytes, found := tx.Get(claimKey); found {
			if len(messageIDBytes) == 0 {
				return []storage.Mutation{{Key: claimKey, Value: []byte{}}}, nil
			}
			itemBytes, exists := tx.Get(o.itemKey(guildID, string(messageIDBytes)))
			if !exists || json.Unmarshal(itemBytes, &selected) != nil || selected.ClaimID != claimID || selected.State != "claimed" {
				return nil, ErrOutboxClaim
			}
			return []storage.Mutation{{Key: claimKey, Value: messageIDBytes}}, nil
		}
		for skipped := 0; skipped < maxOutboxPrune; skipped++ {
			entries, _, more, scanErr := tx.Scan(o.pendingPrefix(guildID), "", 1)
			if scanErr != nil {
				return nil, scanErr
			}
			if len(entries) == 0 {
				if more {
					return nil, storage.ErrCorrupt
				}
				// Persist an empty claim result so concurrent workers and retries
				// with this request identity agree that this claim found no work.
				return []storage.Mutation{{Key: claimKey, Value: []byte{}}}, nil
			}
			messageID := string(entries[0].Value)
			itemKey := o.itemKey(guildID, messageID)
			itemBytes, exists := tx.Get(itemKey)
			var item DeliveryItem
			if !exists || json.Unmarshal(itemBytes, &item) != nil || item.Message.GuildID != guildID || item.Message.MessageID != messageID || item.State != "pending" {
				return nil, storage.ErrCorrupt
			}
			if !item.ExpiresAt.After(now) {
				item.State = "expired"
				item.Message.Content = ""
				item.Message.Attachments = nil
				updated, marshalErr := json.Marshal(item)
				if marshalErr != nil {
					return nil, storage.ErrCorrupt
				}
				return []storage.Mutation{{Key: entries[0].Key, Delete: true}, {Key: itemKey, Value: updated}}, nil
			}
			item.State = "claimed"
			item.ClaimID = claimID
			item.ClaimUntil = now.Add(DeliveryClaimLease)
			updated, marshalErr := json.Marshal(item)
			if marshalErr != nil {
				return nil, storage.ErrCorrupt
			}
			selected = item
			return []storage.Mutation{{Key: entries[0].Key, Delete: true}, {Key: itemKey, Value: updated},
				{Key: o.claimKey(guildID, claimID), Value: []byte(messageID)},
				{Key: o.claimExpiryKey(guildID, item.ClaimUntil, messageID), Value: []byte(messageID)}}, nil
		}
		return nil, storage.ErrLimit
	})
	if err != nil {
		return DeliveryItem{}, false, err
	}
	if selected.Message.MessageID == "" {
		// Transact returns a duplicate receipt without invoking the callback.
		// Recover the item by the stable claim mapping after an ambiguous reply.
		messageID, found, getErr := o.store.Get(o.claimKey(guildID, claimID))
		if getErr != nil || !found || len(messageID) == 0 {
			return DeliveryItem{}, false, getErr
		}
		data, found, getErr := o.store.Get(o.itemKey(guildID, string(messageID)))
		if getErr != nil || !found || json.Unmarshal(data, &selected) != nil || selected.ClaimID != claimID || selected.State != "claimed" {
			return DeliveryItem{}, false, ErrOutboxClaim
		}
	}
	return selected, selected.Message.MessageID != "", nil
}

// Complete records a confirmed Discord post and erases the queued message body.
func (o *Outbox) Complete(guildID, messageID, claimID, channelID, channelMessageID string) error {
	return o.finishClaim(guildID, messageID, claimID, "delivered", channelID, channelMessageID)
}

// MarkUnknown preserves the payload for bounded manual reconciliation and
// prevents an ambiguous Discord send from being retried automatically.
func (o *Outbox) MarkUnknown(guildID, messageID, claimID string) error {
	return o.finishClaim(guildID, messageID, claimID, "unknown", "", "")
}

// Release returns a claim to pending only when the caller knows no Discord send occurred.
func (o *Outbox) Release(guildID, messageID, claimID string) error {
	if o == nil || o.store == nil || !validID(guildID) || !validID(messageID) || !validOutboxToken(claimID) {
		return ErrInvalidRequest
	}
	txID := "modmail-outbox-release:" + hash(o.scope+"\x00"+guildID+"\x00"+messageID+"\x00"+claimID)
	digest := digest(txID)
	_, err := o.store.TransactWithReceiptTTL(txID, digest, o.retention, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		itemKey := o.itemKey(guildID, messageID)
		data, found := tx.Get(itemKey)
		var item DeliveryItem
		if !found || json.Unmarshal(data, &item) != nil || item.State != "claimed" || item.ClaimID != claimID {
			return nil, ErrOutboxClaim
		}
		claimUntil := item.ClaimUntil
		item.State, item.ClaimID, item.ClaimUntil = "pending", "", time.Time{}
		updated, marshalErr := json.Marshal(item)
		if marshalErr != nil {
			return nil, storage.ErrCorrupt
		}
		return []storage.Mutation{{Key: itemKey, Value: updated}, {Key: o.pendingKey(guildID, item.EnqueuedAt, messageID), Value: []byte(messageID)},
			{Key: o.claimKey(guildID, claimID), Delete: true}, {Key: o.claimExpiryKey(guildID, claimUntil, messageID), Delete: true}}, nil
	})
	return err
}

func (o *Outbox) finishClaim(guildID, messageID, claimID, state, channelID, channelMessageID string) error {
	if o == nil || o.store == nil || !validID(guildID) || !validID(messageID) || !validOutboxToken(claimID) ||
		(state != "delivered" && state != "unknown") || (state == "delivered" && (!validID(channelID) || !validID(channelMessageID))) ||
		(state == "unknown" && (channelID != "" || channelMessageID != "")) {
		return ErrInvalidRequest
	}
	now := o.now().UTC().Truncate(time.Millisecond)
	txID := "modmail-outbox-" + state + ":" + hash(o.scope+"\x00"+guildID+"\x00"+messageID+"\x00"+claimID)
	requestDigest := digest(txID + "\x00" + channelID + "\x00" + channelMessageID)
	_, err := o.store.TransactWithReceiptTTL(txID, requestDigest, o.retention, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		itemKey := o.itemKey(guildID, messageID)
		data, found := tx.Get(itemKey)
		var item DeliveryItem
		if !found || json.Unmarshal(data, &item) != nil || item.State != "claimed" || item.ClaimID != claimID {
			return nil, ErrOutboxClaim
		}
		mutations := []storage.Mutation{{Key: o.claimKey(guildID, claimID), Delete: true},
			{Key: o.claimExpiryKey(guildID, item.ClaimUntil, messageID), Delete: true}}
		item.State, item.ClaimID, item.ClaimUntil = state, "", time.Time{}
		if state == "delivered" {
			item.Message.Content = ""
			item.Message.Attachments = nil
			item.ChannelID, item.ChannelMessageID, item.DeliveredAt = channelID, channelMessageID, now
		}
		updated, marshalErr := json.Marshal(item)
		if marshalErr != nil {
			return nil, storage.ErrCorrupt
		}
		mutations = append(mutations, storage.Mutation{Key: itemKey, Value: updated})
		return mutations, nil
	})
	return err
}

// RecoverExpiredClaims converts expired leases to unknown, never back to pending.
func (o *Outbox) RecoverExpiredClaims(guildID, requestID string, limit int) (int, error) {
	if o == nil || o.store == nil || !validID(guildID) || !validOutboxToken(requestID) || limit < 1 || limit > maxOutboxPrune {
		return 0, ErrInvalidRequest
	}
	now := o.now().UTC().Truncate(time.Millisecond)
	eligible := false
	if err := o.store.View(func(tx storage.ReadTx) error {
		entries, _, _, scanErr := tx.Scan(o.claimExpiryPrefix(guildID), "", limit)
		for _, entry := range entries {
			if expiredClaimKey(entry.Key, now) {
				eligible = true
				break
			}
		}
		return scanErr
	}); err != nil || !eligible {
		return 0, err
	}
	txID := "modmail-outbox-recover:" + hash(o.scope+"\x00"+guildID+"\x00"+requestID)
	var recovered int
	_, err := o.store.TransactWithReceiptTTL(txID, digest(txID+fmt.Sprint(now.UnixMilli())), o.retention, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		recovered = 0
		entries, _, _, scanErr := tx.Scan(o.claimExpiryPrefix(guildID), "", limit)
		if scanErr != nil {
			return nil, scanErr
		}
		mutations := make([]storage.Mutation, 0, len(entries)*2)
		for _, entry := range entries {
			messageID := string(entry.Value)
			if !expiredClaimKey(entry.Key, now) {
				break
			}
			itemKey := o.itemKey(guildID, messageID)
			data, found := tx.Get(itemKey)
			var item DeliveryItem
			if !found || json.Unmarshal(data, &item) != nil || item.State != "claimed" || item.Message.MessageID != messageID {
				return nil, storage.ErrCorrupt
			}
			if item.ClaimUntil.After(now) {
				return nil, storage.ErrCorrupt
			}
			claimKey := o.claimKey(guildID, item.ClaimID)
			item.State, item.ClaimID, item.ClaimUntil = "unknown", "", time.Time{}
			updated, marshalErr := json.Marshal(item)
			if marshalErr != nil {
				return nil, storage.ErrCorrupt
			}
			mutations = append(mutations, storage.Mutation{Key: entry.Key, Delete: true},
				storage.Mutation{Key: claimKey, Delete: true}, storage.Mutation{Key: itemKey, Value: updated})
			recovered++
		}
		return mutations, nil
	})
	return recovered, err
}

// PruneExpired deletes only expired outbox payloads and their indexes in a bounded transaction.
func (o *Outbox) PruneExpired(guildID, requestID string, limit int) (int, error) {
	if o == nil || o.store == nil || !validID(guildID) || !validOutboxToken(requestID) || limit < 1 || limit > maxOutboxPrune {
		return 0, ErrInvalidRequest
	}
	now := o.now().UTC().Truncate(time.Millisecond)
	eligible := false
	if err := o.store.View(func(tx storage.ReadTx) error {
		entries, _, _, scanErr := tx.Scan(o.expiryPrefix(guildID), "", limit)
		for _, entry := range entries {
			if !expiredKey(entry.Key, now) {
				break
			}
			messageID := string(entry.Value)
			data, found := tx.Get(o.itemKey(guildID, messageID))
			var item DeliveryItem
			if !found || json.Unmarshal(data, &item) != nil || item.Message.GuildID != guildID || item.Message.MessageID != messageID {
				return storage.ErrCorrupt
			}
			if item.State != "claimed" || !item.ClaimUntil.After(now) {
				eligible = true
				break
			}
		}
		return scanErr
	}); err != nil || !eligible {
		return 0, err
	}
	txID := "modmail-outbox-prune:" + hash(o.scope+"\x00"+guildID+"\x00"+requestID)
	var pruned int
	_, err := o.store.TransactWithReceiptTTL(txID, digest(txID+fmt.Sprint(now.UnixMilli())), o.retention, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		pruned = 0
		entries, _, _, scanErr := tx.Scan(o.expiryPrefix(guildID), "", limit)
		if scanErr != nil {
			return nil, scanErr
		}
		mutations := make([]storage.Mutation, 0, len(entries)*3)
		for _, entry := range entries {
			if !expiredKey(entry.Key, now) {
				break
			}
			messageID := string(entry.Value)
			itemKey := o.itemKey(guildID, messageID)
			data, found := tx.Get(itemKey)
			if !found {
				return nil, storage.ErrCorrupt
			}
			var item DeliveryItem
			if json.Unmarshal(data, &item) != nil || item.Message.GuildID != guildID || item.Message.MessageID != messageID || item.ExpiresAt.After(now) {
				return nil, storage.ErrCorrupt
			}
			if item.State == "claimed" && item.ClaimUntil.After(now) {
				continue
			}
			mutations = append(mutations, storage.Mutation{Key: entry.Key, Delete: true}, storage.Mutation{Key: itemKey, Delete: true})
			if item.State == "pending" {
				mutations = append(mutations, storage.Mutation{Key: o.pendingKey(guildID, item.EnqueuedAt, messageID), Delete: true})
			}
			if item.State == "claimed" {
				mutations = append(mutations, storage.Mutation{Key: o.claimKey(guildID, item.ClaimID), Delete: true},
					storage.Mutation{Key: o.claimExpiryKey(guildID, item.ClaimUntil, messageID), Delete: true})
			}
			pruned++
		}
		return mutations, nil
	})
	if errors.Is(err, storage.ErrInvalidMutation) && pruned == 0 {
		// A concurrent cleanup may have removed the last eligible item after
		// the read-only preflight. That is an idempotent no-op, not corruption.
		return 0, nil
	}
	return pruned, err
}

func validDeliveryMessage(message DeliveryMessage) bool {
	if !validID(message.GuildID) || !validID(message.MessageID) || !validID(message.MemberID) ||
		strings.TrimSpace(message.Username) == "" || len(message.Username) > MaxDeliveryUsername || !utf8.ValidString(message.Username) ||
		!utf8.ValidString(message.Content) || len(message.Content) > MaxDeliveryContent || len(message.Attachments) > MaxDeliveryAttach || message.Timestamp.IsZero() {
		return false
	}
	if strings.TrimSpace(message.Content) == "" && len(message.Attachments) == 0 {
		return false
	}
	for _, attachment := range message.Attachments {
		parsed, err := url.ParseRequestURI(attachment.URL)
		if err != nil || parsed.Scheme != "https" || parsed.Host == "" || parsed.User != nil || parsed.Fragment != "" ||
			len(attachment.Name) == 0 || len(attachment.Name) > MaxDeliveryName || !utf8.ValidString(attachment.Name) ||
			len(attachment.URL) > MaxDeliveryURL || !utf8.ValidString(attachment.URL) {
			return false
		}
	}
	return true
}

func validDeliveryItem(item DeliveryItem) bool {
	digestBytes, digestErr := hex.DecodeString(item.ContentDigest)
	if !validID(item.Message.GuildID) || !validID(item.Message.MessageID) || !validID(item.Message.MemberID) ||
		strings.TrimSpace(item.Message.Username) == "" || len(item.Message.Username) > MaxDeliveryUsername ||
		!utf8.ValidString(item.Message.Username) || item.Message.Timestamp.IsZero() || digestErr != nil || len(digestBytes) != sha256.Size ||
		!item.EnqueuedAt.After(time.Time{}) || !item.ExpiresAt.After(item.EnqueuedAt) ||
		item.ExpiresAt.Sub(item.EnqueuedAt) < MinOutboxRetention || item.ExpiresAt.Sub(item.EnqueuedAt) > MaxOutboxRetention {
		return false
	}
	switch item.State {
	case "pending":
		return validDeliveryMessage(item.Message) && item.ClaimID == "" && item.ClaimUntil.IsZero() &&
			item.ChannelID == "" && item.ChannelMessageID == "" && item.DeliveredAt.IsZero()
	case "claimed":
		return validDeliveryMessage(item.Message) && validOutboxToken(item.ClaimID) && item.ClaimUntil.After(item.EnqueuedAt) &&
			item.ChannelID == "" && item.ChannelMessageID == "" && item.DeliveredAt.IsZero()
	case "unknown":
		return validDeliveryMessage(item.Message) && item.ClaimID == "" && item.ClaimUntil.IsZero() &&
			item.ChannelID == "" && item.ChannelMessageID == "" && item.DeliveredAt.IsZero()
	case "delivered":
		return item.Message.Content == "" && len(item.Message.Attachments) == 0 && item.ClaimID == "" && item.ClaimUntil.IsZero() &&
			validID(item.ChannelID) && validID(item.ChannelMessageID) && !item.DeliveredAt.Before(item.EnqueuedAt)
	case "expired":
		return item.Message.Content == "" && len(item.Message.Attachments) == 0 && item.ClaimID == "" && item.ClaimUntil.IsZero() &&
			item.ChannelID == "" && item.ChannelMessageID == "" && item.DeliveredAt.IsZero()
	default:
		return false
	}
}

func validOutboxToken(value string) bool {
	if value == "" || len(value) > 64 {
		return false
	}
	for _, r := range value {
		if !(r >= 'a' && r <= 'z') && !(r >= 'A' && r <= 'Z') && !(r >= '0' && r <= '9') && r != '-' && r != '_' {
			return false
		}
	}
	return true
}

func (o *Outbox) itemKey(guildID, messageID string) string {
	return "modmail/v1/outbox/" + o.scope + "/" + guildID + "/item/" + messageID
}

func (o *Outbox) itemPrefix(guildID string) string {
	return "modmail/v1/outbox/" + o.scope + "/" + guildID + "/item/"
}

func (o *Outbox) pendingPrefix(guildID string) string {
	return "modmail/v1/outbox/" + o.scope + "/" + guildID + "/pending/"
}

func (o *Outbox) pendingKey(guildID string, at time.Time, messageID string) string {
	return o.pendingPrefix(guildID) + fmt.Sprintf("%019d", at.UnixMilli()) + "/" + messageID
}

func (o *Outbox) claimKey(guildID, claimID string) string {
	return "modmail/v1/outbox/" + o.scope + "/" + guildID + "/claim/" + claimID
}

func (o *Outbox) claimExpiryPrefix(guildID string) string {
	return "modmail/v1/outbox/" + o.scope + "/" + guildID + "/claim-expiry/"
}

func (o *Outbox) claimExpiryKey(guildID string, at time.Time, messageID string) string {
	return o.claimExpiryPrefix(guildID) + fmt.Sprintf("%019d", at.UnixMilli()) + "/" + messageID
}

func (o *Outbox) expiryPrefix(guildID string) string {
	return "modmail/v1/outbox/" + o.scope + "/" + guildID + "/expiry/"
}

func (o *Outbox) expiryKey(guildID string, at time.Time, messageID string) string {
	return o.expiryPrefix(guildID) + fmt.Sprintf("%019d", at.UnixMilli()) + "/" + messageID
}

func expiredKey(key string, now time.Time) bool {
	parts := strings.Split(key[strings.LastIndex(key, "/expiry/")+len("/expiry/"):], "/")
	if len(parts) < 2 {
		return false
	}
	var expiry int64
	if _, err := fmt.Sscanf(parts[0], "%d", &expiry); err != nil {
		return false
	}
	return expiry <= now.UnixMilli()
}

func expiredClaimKey(key string, now time.Time) bool {
	marker := "/claim-expiry/"
	index := strings.LastIndex(key, marker)
	if index < 0 {
		return false
	}
	parts := strings.Split(key[index+len(marker):], "/")
	if len(parts) < 2 {
		return false
	}
	var expiry int64
	if _, err := fmt.Sscanf(parts[0], "%d", &expiry); err != nil {
		return false
	}
	return expiry <= now.UnixMilli()
}
