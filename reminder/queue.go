// Package reminder implements an encrypted, durable queue for scheduled Discord reminders.
package reminder

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

var (
	ErrInvalidRequest = errors.New("reminder request is invalid")
	ErrConflict       = errors.New("reminder identity conflicts with an existing request")
	ErrLimit          = errors.New("reminder limit reached")
	ErrClaim          = errors.New("reminder claim is missing or no longer valid")
)

const (
	MaxTextBytes         = 500
	MaxPendingPerMember  = 32
	MaxRetainedPerMember = 64
	MaxRetainedAge       = 30 * 24 * time.Hour
	MinDelay             = time.Minute
	MaxDelay             = 365 * 24 * time.Hour
	ClaimLease           = 2 * time.Minute
	maxBatch             = 64
)

type Item struct {
	GuildID       string    `json:"guild_id"`
	UserID        string    `json:"user_id"`
	ID            string    `json:"id"`
	Text          string    `json:"text,omitempty"`
	PayloadDigest string    `json:"payload_digest"`
	DueAt         time.Time `json:"due_at"`
	CreatedAt     time.Time `json:"created_at"`
	ExpiresAt     time.Time `json:"expires_at"`
	State         string    `json:"state"`
	ClaimID       string    `json:"claim_id,omitempty"`
	ClaimUntil    time.Time `json:"claim_until,omitempty"`
	DeliveredAt   time.Time `json:"delivered_at,omitempty"`
}

type Queue struct {
	store *storage.Store
	scope string
	now   func() time.Time
}

func New(store *storage.Store, scope string, now func() time.Time) (*Queue, error) {
	if store == nil || strings.TrimSpace(scope) == "" || len(scope) > 256 || now == nil {
		return nil, ErrInvalidRequest
	}
	return &Queue{store: store, scope: digest(scope), now: now}, nil
}

// Create persists one reminder and its due index atomically. The ID is supplied by
// the caller and must remain stable when retrying the same Discord interaction.
func (q *Queue) Create(guildID, userID, id, text string, dueAt time.Time) (bool, error) {
	if q == nil || q.store == nil || !validID(guildID) || !validID(userID) || !validID(id) ||
		!validText(text) {
		return false, ErrInvalidRequest
	}
	now := q.now().UTC().Truncate(time.Millisecond)
	dueAt = dueAt.UTC().Truncate(time.Millisecond)
	payloadDigest := digest(guildID + "\x00" + userID + "\x00" + id + "\x00" + text + "\x00" + dueAt.Format(time.RFC3339Nano))
	if prior, found, readErr := q.readItemKey(q.itemKey(guildID, userID, id)); readErr != nil {
		return false, readErr
	} else if found {
		if prior.PayloadDigest != payloadDigest {
			return false, ErrConflict
		}
		return true, nil
	}
	if !now.After(time.Time{}) || dueAt.Before(now.Add(MinDelay)) || dueAt.After(now.Add(MaxDelay)) {
		return false, ErrInvalidRequest
	}
	item := Item{GuildID: guildID, UserID: userID, ID: id, Text: text, DueAt: dueAt,
		CreatedAt: now, ExpiresAt: dueAt.Add(MaxRetainedAge), State: "pending"}
	item.PayloadDigest = payloadDigest
	encoded, err := json.Marshal(item)
	if err != nil {
		return false, ErrInvalidRequest
	}
	txID := q.txID("create", guildID, userID, id)
	var duplicate bool
	_, err = q.store.TransactWithReceiptTTL(txID, digest(string(encoded)), MaxRetainedAge, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		duplicate = false
		itemKey := q.itemKey(guildID, userID, id)
		if priorBytes, found := tx.Get(itemKey); found {
			var prior Item
			if json.Unmarshal(priorBytes, &prior) != nil || !validItem(prior) {
				return nil, storage.ErrCorrupt
			}
			if prior.PayloadDigest != item.PayloadDigest {
				return nil, ErrConflict
			}
			duplicate = true
			return []storage.Mutation{{Key: itemKey, Value: priorBytes}}, nil
		}
		retained, _, more, scanErr := tx.Scan(q.memberPrefix(guildID, userID), "", MaxRetainedPerMember+1)
		if scanErr != nil {
			return nil, scanErr
		}
		if more || len(retained) >= MaxRetainedPerMember {
			return nil, ErrLimit
		}
		pending := 0
		for _, entry := range retained {
			var prior Item
			if json.Unmarshal(entry.Value, &prior) != nil || !validItem(prior) {
				return nil, storage.ErrCorrupt
			}
			if prior.State == "pending" || prior.State == "claimed" {
				pending++
			}
		}
		if pending >= MaxPendingPerMember {
			return nil, ErrLimit
		}
		return []storage.Mutation{{Key: itemKey, Value: encoded},
			{Key: q.dueKey(item), Value: []byte(itemKey)}, {Key: q.expiryKey(item), Value: []byte(itemKey)}}, nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return false, ErrConflict
	}
	if err != nil {
		return false, err
	}
	return duplicate, nil
}

// List returns bounded history for one member, newest scheduled item first.
func (q *Queue) List(guildID, userID string, limit int) ([]Item, error) {
	if q == nil || q.store == nil || !validID(guildID) || !validID(userID) || limit < 1 || limit > 20 {
		return nil, ErrInvalidRequest
	}
	var items []Item
	err := q.store.View(func(tx storage.ReadTx) error {
		entries, _, more, err := tx.Scan(q.memberPrefix(guildID, userID), "", MaxRetainedPerMember+1)
		if err != nil {
			return err
		}
		if more {
			return storage.ErrCorrupt
		}
		for _, entry := range entries {
			var item Item
			if json.Unmarshal(entry.Value, &item) != nil || !validItem(item) {
				return storage.ErrCorrupt
			}
			items = append(items, item)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Slice(items, func(left, right int) bool { return items[left].DueAt.After(items[right].DueAt) })
	if len(items) > limit {
		items = items[:limit]
	}
	return items, nil
}

// Cancel changes only an owner's still-pending reminder and removes its due index
// in the same commit. Claimed or ambiguous deliveries cannot be canceled.
func (q *Queue) Cancel(guildID, userID, id, requestID string) (bool, error) {
	if q == nil || q.store == nil || !validID(guildID) || !validID(userID) || !validID(id) || !validID(requestID) {
		return false, ErrInvalidRequest
	}
	txID := q.txID("cancel", guildID, userID, requestID)
	var changed bool
	_, err := q.store.TransactWithReceiptTTL(txID, digest(id), MaxRetainedAge, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		changed = false
		key := q.itemKey(guildID, userID, id)
		data, found := tx.Get(key)
		if !found {
			return nil, ErrInvalidRequest
		}
		var item Item
		if json.Unmarshal(data, &item) != nil || !validItem(item) {
			return nil, storage.ErrCorrupt
		}
		if item.State != "pending" {
			return []storage.Mutation{{Key: key, Value: data}}, nil
		}
		item.State, item.Text = "cancelled", ""
		updated, marshalErr := json.Marshal(item)
		if marshalErr != nil {
			return nil, storage.ErrCorrupt
		}
		changed = true
		return []storage.Mutation{{Key: key, Value: updated}, {Key: q.dueKey(item), Delete: true}}, nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return false, ErrConflict
	}
	return changed, err
}

// ClaimDue leases the oldest due reminder. An expired or ambiguous delivery is
// never silently returned to the queue, preventing automatic duplicate DMs.
func (q *Queue) ClaimDue(claimID string) (Item, bool, error) {
	if q == nil || q.store == nil || !validID(claimID) {
		return Item{}, false, ErrInvalidRequest
	}
	now := q.now().UTC().Truncate(time.Millisecond)
	claimKey := q.claimKey(claimID)
	if ref, found, err := q.store.Get(claimKey); err != nil {
		return Item{}, false, err
	} else if found {
		if len(ref) == 0 {
			return Item{}, false, nil
		}
		item, found, getErr := q.readItemKey(string(ref))
		if getErr != nil || !found || item.State != "claimed" || item.ClaimID != claimID || !item.ClaimUntil.After(now) {
			return Item{}, false, ErrClaim
		}
		return item, true, nil
	}
	var selected Item
	_, err := q.store.TransactWithReceiptTTL(q.txID("claim", claimID), digest(claimID), MaxRetainedAge, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		selected = Item{}
		if ref, found := tx.Get(claimKey); found {
			if len(ref) == 0 {
				return []storage.Mutation{{Key: claimKey, Value: []byte{}}}, nil
			}
			data, exists := tx.Get(string(ref))
			if !exists || json.Unmarshal(data, &selected) != nil || selected.State != "claimed" || selected.ClaimID != claimID {
				return nil, storage.ErrCorrupt
			}
			return []storage.Mutation{{Key: claimKey, Value: ref}}, nil
		}
		entries, _, _, scanErr := tx.Scan(q.duePrefix(), "", maxBatch)
		if scanErr != nil {
			return nil, scanErr
		}
		mutations := make([]storage.Mutation, 0, maxBatch*2+1)
		for _, entry := range entries {
			if dueMillis(entry.Key) > now.UnixMilli() {
				break
			}
			data, found := tx.Get(string(entry.Value))
			if !found || json.Unmarshal(data, &selected) != nil || !validItem(selected) || selected.State != "pending" || q.dueKey(selected) != entry.Key {
				return nil, storage.ErrCorrupt
			}
			if !selected.ExpiresAt.After(now) {
				selected.State, selected.Text = "expired", ""
				updated, marshalErr := json.Marshal(selected)
				if marshalErr != nil {
					return nil, storage.ErrCorrupt
				}
				mutations = append(mutations, storage.Mutation{Key: entry.Key, Delete: true},
					storage.Mutation{Key: string(entry.Value), Value: updated})
				selected = Item{}
				continue
			}
			selected.State, selected.ClaimID, selected.ClaimUntil = "claimed", claimID, now.Add(ClaimLease)
			updated, marshalErr := json.Marshal(selected)
			if marshalErr != nil {
				return nil, storage.ErrCorrupt
			}
			mutations = append(mutations, storage.Mutation{Key: entry.Key, Delete: true},
				storage.Mutation{Key: q.itemKey(selected.GuildID, selected.UserID, selected.ID), Value: updated},
				storage.Mutation{Key: claimKey, Value: entry.Value}, storage.Mutation{Key: q.claimExpiryKey(selected), Value: entry.Value})
			return mutations, nil
		}
		selected = Item{}
		return append(mutations, storage.Mutation{Key: claimKey, Value: []byte{}}), nil
	})
	if err != nil {
		return Item{}, false, err
	}
	return selected, selected.ID != "", nil
}

// Complete records a successful DM and removes its private text from storage.
func (q *Queue) Complete(guildID, userID, id, claimID string, deliveredAt time.Time) error {
	return q.finish(guildID, userID, id, claimID, "delivered", deliveredAt)
}

// MarkUnknown preserves the reminder text for review without retrying an
// ambiguous Discord send.
func (q *Queue) MarkUnknown(guildID, userID, id, claimID string) error {
	return q.finish(guildID, userID, id, claimID, "unknown", time.Time{})
}

// Release may be called only after a definite failure before Discord accepted
// the DM. It makes the reminder eligible for a later claim.
func (q *Queue) Release(guildID, userID, id, claimID string) error {
	if q == nil || q.store == nil || !validID(guildID) || !validID(userID) || !validID(id) || !validID(claimID) {
		return ErrInvalidRequest
	}
	txID := q.txID("release", guildID, userID, id+"\x00"+claimID)
	_, err := q.store.TransactWithReceiptTTL(txID, digest(txID), MaxRetainedAge, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		key := q.itemKey(guildID, userID, id)
		data, found := tx.Get(key)
		var item Item
		if !found || json.Unmarshal(data, &item) != nil || item.State != "claimed" || item.ClaimID != claimID {
			return nil, ErrClaim
		}
		claimExpiry := q.claimExpiryKey(item)
		item.State, item.ClaimID, item.ClaimUntil = "pending", "", time.Time{}
		updated, marshalErr := json.Marshal(item)
		if marshalErr != nil {
			return nil, storage.ErrCorrupt
		}
		return []storage.Mutation{{Key: key, Value: updated}, {Key: q.dueKey(item), Value: []byte(key)},
			{Key: q.claimKey(claimID), Delete: true}, {Key: claimExpiry, Delete: true}}, nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return ErrConflict
	}
	return err
}

// RecoverExpiredClaims converts expired claims to unknown and never requeues them.
func (q *Queue) RecoverExpiredClaims(requestID string, limit int) (int, error) {
	if q == nil || q.store == nil || !validID(requestID) || limit < 1 || limit > maxBatch {
		return 0, ErrInvalidRequest
	}
	now := q.now().UTC().Truncate(time.Millisecond)
	txID := q.txID("recover", requestID)
	var count int
	_, err := q.store.TransactWithReceiptTTL(txID, digest(txID+fmt.Sprint(now.UnixMilli())), MaxRetainedAge, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		count = 0
		entries, _, _, scanErr := tx.Scan(q.claimExpiryPrefix(), "", limit)
		if scanErr != nil {
			return nil, scanErr
		}
		mutations := make([]storage.Mutation, 0, len(entries)*3)
		for _, entry := range entries {
			if dueMillis(entry.Key) > now.UnixMilli() {
				break
			}
			itemKey := string(entry.Value)
			data, found := tx.Get(itemKey)
			var item Item
			if !found || json.Unmarshal(data, &item) != nil || item.State != "claimed" || !validItem(item) || !item.ClaimUntil.Before(now) {
				return nil, storage.ErrCorrupt
			}
			mutations = append(mutations, storage.Mutation{Key: entry.Key, Delete: true},
				storage.Mutation{Key: q.claimKey(item.ClaimID), Delete: true})
			item.State, item.ClaimID, item.ClaimUntil = "unknown", "", time.Time{}
			updated, marshalErr := json.Marshal(item)
			if marshalErr != nil {
				return nil, storage.ErrCorrupt
			}
			mutations = append(mutations, storage.Mutation{Key: itemKey, Value: updated})
			count++
		}
		if len(mutations) == 0 {
			return []storage.Mutation{{Key: q.maintenanceKey("recover", requestID), Value: []byte("0")}}, nil
		}
		return mutations, nil
	})
	return count, err
}

// PruneExpired physically removes reminder records only after their delivery
// retention expires. Active claims are always retained for their claim owner.
func (q *Queue) PruneExpired(requestID string, limit int) (int, error) {
	if q == nil || q.store == nil || !validID(requestID) || limit < 1 || limit > maxBatch {
		return 0, ErrInvalidRequest
	}
	now := q.now().UTC().Truncate(time.Millisecond)
	txID := q.txID("prune", requestID)
	var count int
	_, err := q.store.TransactWithReceiptTTL(txID, digest(txID+fmt.Sprint(now.UnixMilli())), MaxRetainedAge, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		count = 0
		entries, _, _, scanErr := tx.Scan(q.expiryPrefix(), "", limit)
		if scanErr != nil {
			return nil, scanErr
		}
		mutations := make([]storage.Mutation, 0, len(entries)*4)
		for _, entry := range entries {
			if dueMillis(entry.Key) > now.UnixMilli() {
				break
			}
			itemKey := string(entry.Value)
			data, found := tx.Get(itemKey)
			var item Item
			if !found || json.Unmarshal(data, &item) != nil || !validItem(item) || q.expiryKey(item) != entry.Key {
				return nil, storage.ErrCorrupt
			}
			if item.State == "claimed" && item.ClaimUntil.After(now) {
				continue
			}
			mutations = append(mutations, storage.Mutation{Key: entry.Key, Delete: true}, storage.Mutation{Key: itemKey, Delete: true})
			if item.State == "pending" {
				mutations = append(mutations, storage.Mutation{Key: q.dueKey(item), Delete: true})
			}
			if item.State == "claimed" {
				mutations = append(mutations, storage.Mutation{Key: q.claimKey(item.ClaimID), Delete: true},
					storage.Mutation{Key: q.claimExpiryKey(item), Delete: true})
			}
			count++
		}
		if len(mutations) == 0 {
			return []storage.Mutation{{Key: q.maintenanceKey("prune", requestID), Value: []byte("0")}}, nil
		}
		return mutations, nil
	})
	return count, err
}

func (q *Queue) finish(guildID, userID, id, claimID, state string, deliveredAt time.Time) error {
	if q == nil || q.store == nil || !validID(guildID) || !validID(userID) || !validID(id) || !validID(claimID) ||
		(state != "delivered" && state != "unknown") || (state == "delivered" && !deliveredAt.After(time.Time{})) {
		return ErrInvalidRequest
	}
	txID := q.txID(state, guildID, userID, id+"\x00"+claimID)
	digestValue := digest(txID + deliveredAt.UTC().Format(time.RFC3339Nano))
	_, err := q.store.TransactWithReceiptTTL(txID, digestValue, MaxRetainedAge, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		key := q.itemKey(guildID, userID, id)
		data, found := tx.Get(key)
		var item Item
		if !found || json.Unmarshal(data, &item) != nil || !validItem(item) || item.State != "claimed" || item.ClaimID != claimID {
			return nil, ErrClaim
		}
		mutations := []storage.Mutation{{Key: q.claimKey(claimID), Delete: true}, {Key: q.claimExpiryKey(item), Delete: true}}
		item.State, item.ClaimID, item.ClaimUntil = state, "", time.Time{}
		if state == "delivered" {
			item.Text, item.DeliveredAt = "", deliveredAt.UTC().Truncate(time.Millisecond)
		}
		updated, marshalErr := json.Marshal(item)
		if marshalErr != nil {
			return nil, storage.ErrCorrupt
		}
		mutations = append(mutations, storage.Mutation{Key: key, Value: updated})
		return mutations, nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return ErrConflict
	}
	return err
}

func (q *Queue) readItemKey(key string) (Item, bool, error) {
	data, found, err := q.store.Get(key)
	if err != nil || !found {
		return Item{}, found, err
	}
	var item Item
	if json.Unmarshal(data, &item) != nil || !validItem(item) {
		return Item{}, false, storage.ErrCorrupt
	}
	return item, true, nil
}

func validItem(item Item) bool {
	if !validID(item.GuildID) || !validID(item.UserID) || !validID(item.ID) || !item.CreatedAt.After(time.Time{}) ||
		!item.DueAt.After(item.CreatedAt) || !item.ExpiresAt.After(item.DueAt) || item.ExpiresAt.Sub(item.DueAt) != MaxRetainedAge {
		return false
	}
	digestBytes, digestErr := hex.DecodeString(item.PayloadDigest)
	if digestErr != nil || len(digestBytes) != sha256.Size {
		return false
	}
	switch item.State {
	case "pending":
		return validText(item.Text) && item.ClaimID == "" && item.ClaimUntil.IsZero() && item.DeliveredAt.IsZero()
	case "claimed":
		return validText(item.Text) && validID(item.ClaimID) && item.ClaimUntil.After(item.CreatedAt) && item.DeliveredAt.IsZero()
	case "unknown":
		return validText(item.Text) && item.ClaimID == "" && item.ClaimUntil.IsZero() && item.DeliveredAt.IsZero()
	case "delivered":
		return item.Text == "" && item.ClaimID == "" && item.ClaimUntil.IsZero() && item.DeliveredAt.After(item.CreatedAt)
	case "cancelled":
		return item.Text == "" && item.ClaimID == "" && item.ClaimUntil.IsZero() && item.DeliveredAt.IsZero()
	case "expired":
		return item.Text == "" && item.ClaimID == "" && item.ClaimUntil.IsZero() && item.DeliveredAt.IsZero()
	default:
		return false
	}
}

func validText(value string) bool {
	return strings.TrimSpace(value) != "" && len(value) <= MaxTextBytes && utf8.ValidString(value) &&
		!strings.Contains(value, "\x00")
}

func validID(value string) bool {
	if value == "" || len(value) > 128 || strings.TrimSpace(value) != value || !utf8.ValidString(value) {
		return false
	}
	for _, r := range value {
		if r < 0x21 || r == 0x7f || r == '/' || r == '\\' {
			return false
		}
	}
	return true
}

func digest(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}

func (q *Queue) txID(parts ...string) string {
	return "reminder-v1:" + digest(q.scope+"\x00"+strings.Join(parts, "\x00"))
}

func (q *Queue) itemKey(guildID, userID, id string) string {
	return "reminder/v1/" + q.scope + "/member/" + digest(guildID+"\x00"+userID) + "/item/" + digest(id)
}

func (q *Queue) memberPrefix(guildID, userID string) string {
	return "reminder/v1/" + q.scope + "/member/" + digest(guildID+"\x00"+userID) + "/item/"
}

func (q *Queue) duePrefix() string { return "reminder/v1/" + q.scope + "/due/" }

func (q *Queue) dueKey(item Item) string {
	return q.duePrefix() + fmt.Sprintf("%019d", item.DueAt.UnixMilli()) + "/" + digest(item.GuildID+"\x00"+item.UserID+"\x00"+item.ID)
}

func (q *Queue) claimKey(claimID string) string {
	return "reminder/v1/" + q.scope + "/claim/" + digest(claimID)
}
func (q *Queue) claimExpiryPrefix() string { return "reminder/v1/" + q.scope + "/claim-expiry/" }
func (q *Queue) claimExpiryKey(item Item) string {
	return q.claimExpiryPrefix() + fmt.Sprintf("%019d", item.ClaimUntil.UnixMilli()) + "/" + digest(item.ID)
}
func (q *Queue) expiryPrefix() string { return "reminder/v1/" + q.scope + "/expiry/" }
func (q *Queue) expiryKey(item Item) string {
	return q.expiryPrefix() + fmt.Sprintf("%019d", item.ExpiresAt.UnixMilli()) + "/" + digest(item.GuildID+"\x00"+item.UserID+"\x00"+item.ID)
}
func (q *Queue) maintenanceKey(action, requestID string) string {
	return "reminder/v1/" + q.scope + "/maintenance/" + action + "/" + digest(requestID)
}

func dueMillis(key string) int64 {
	const prefixLength = len("reminder/v1/")
	parts := strings.Split(key[prefixLength:], "/")
	if len(parts) < 3 {
		return 0
	}
	var value int64
	if _, err := fmt.Sscanf(parts[2], "%d", &value); err != nil {
		return 0
	}
	return value
}
