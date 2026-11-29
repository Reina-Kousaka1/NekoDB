package economy

import (
	"encoding/json"
	"errors"
	"sort"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

const maxWardrobePresets = 10

var (
	ErrWardrobePresetNotFound = errors.New("wardrobe preset was not found")
	ErrWardrobePresetLimit    = errors.New("wardrobe preset limit reached")
)

// WardrobePreset is one saved, guild-scoped outfit consisting of equipped slots.
type WardrobePreset struct {
	Name    string          `json:"name"`
	Items   []WardrobeEntry `json:"items"`
	SavedAt time.Time       `json:"saved_at"`
}

// WardrobePresetResult describes a saved, deleted, or applied outfit operation.
type WardrobePresetResult struct {
	GuildID   string          `json:"guild_id"`
	UserID    string          `json:"user_id"`
	Name      string          `json:"name"`
	Items     []WardrobeEntry `json:"items"`
	At        time.Time       `json:"at"`
	Deleted   bool            `json:"deleted,omitempty"`
	Duplicate bool            `json:"-"`
}

type persistedWardrobePreset struct {
	Fingerprint string               `json:"fingerprint"`
	Result      WardrobePresetResult `json:"result"`
}

// ListWardrobePresets returns at most ten validated presets, sorted by name.
func (e *Engine) ListWardrobePresets(guildID, userID string) ([]WardrobePreset, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(userID) {
		return nil, ErrInvalidRequest
	}
	prefix := e.key("wardrobe-preset:" + guildID + ":" + userID + ":")
	presets := make([]WardrobePreset, 0, maxWardrobePresets)
	err := e.store.View(func(tx storage.ReadTx) error {
		rows, _, more, err := tx.Scan(prefix, "", maxWardrobePresets+1)
		if err != nil {
			return err
		}
		if more || len(rows) > maxWardrobePresets {
			return ErrWardrobePresetLimit
		}
		for _, row := range rows {
			var preset WardrobePreset
			if json.Unmarshal(row.Value, &preset) != nil || !validWardrobePresetName(preset.Name) ||
				row.Key != prefix+preset.Name || preset.SavedAt.IsZero() || len(preset.Items) > 16 ||
				!validWardrobeItems(preset.Items) {
				return storage.ErrCorrupt
			}
			presets = append(presets, preset)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Slice(presets, func(i, j int) bool { return presets[i].Name < presets[j].Name })
	return presets, nil
}

// SaveWardrobePreset atomically snapshots the user's current guild wardrobe.
func (e *Engine) SaveWardrobePreset(guildID, userID, name, requestID string) (WardrobePresetResult, error) {
	return e.mutateWardrobePreset(guildID, userID, name, requestID, "save", nil, 0)
}

// DeleteWardrobePreset atomically removes one saved guild-scoped preset.
func (e *Engine) DeleteWardrobePreset(guildID, userID, name, requestID string) (WardrobePresetResult, error) {
	return e.mutateWardrobePreset(guildID, userID, name, requestID, "delete", nil, 0)
}

// ApplyWardrobePreset replaces all equipped slots after validating each saved
// item against the current allowlist and the member's inventory in this guild.
func (e *Engine) ApplyWardrobePreset(guildID, userID, name, requestID string, allowed []WardrobeEntry, definitionVersion uint64) (WardrobePresetResult, error) {
	return e.mutateWardrobePreset(guildID, userID, name, requestID, "apply", allowed, definitionVersion)
}

func (e *Engine) mutateWardrobePreset(guildID, userID, name, requestID, action string,
	allowed []WardrobeEntry, definitionVersion uint64) (WardrobePresetResult, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(userID) ||
		!validWardrobePresetName(name) || !safeID.MatchString(requestID) ||
		(action != "save" && action != "delete" && action != "apply") {
		return WardrobePresetResult{}, ErrInvalidRequest
	}
	if action == "apply" {
		seenIDs, seenSlots := make(map[string]struct{}, len(allowed)), make(map[string]struct{}, len(allowed))
		if len(allowed) == 0 || len(allowed) > 64 {
			return WardrobePresetResult{}, ErrInvalidRequest
		}
		for _, item := range allowed {
			if !ValidWardrobeSlot(item.Slot) || !safeID.MatchString(item.ItemID) || !validProductName(item.Name) {
				return WardrobePresetResult{}, ErrInvalidRequest
			}
			if _, exists := seenIDs[item.ItemID]; exists {
				return WardrobePresetResult{}, ErrInvalidRequest
			}
			if _, exists := seenSlots[item.Slot]; exists {
				return WardrobePresetResult{}, ErrInvalidRequest
			}
			seenIDs[item.ItemID], seenSlots[item.Slot] = struct{}{}, struct{}{}
		}
	}
	txID := "wardrobe-preset:" + hashID(e.scope+"\x00"+guildID+"\x00"+userID+"\x00"+requestID)
	fingerprint := requestFingerprintScoped(e.scope, guildID, userID, "wardrobe-preset:v1:"+action+":"+name)
	receiptKey := e.key("wardrobe-preset-receipt:" + hashID(txID))
	presetKey := e.key("wardrobe-preset:" + guildID + ":" + userID + ":" + name)
	wardrobePrefix := e.key("wardrobe:" + guildID + ":" + userID + ":")
	now := e.now().UTC().Truncate(time.Millisecond)
	if now.UnixMilli() <= 0 {
		return WardrobePresetResult{}, ErrInvalidRequest
	}
	result := WardrobePresetResult{GuildID: guildID, UserID: userID, Name: name, At: now, Items: make([]WardrobeEntry, 0)}
	receipt, err := e.store.Transact(txID, fingerprint, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		var mutations []storage.Mutation
		switch action {
		case "save":
			rows, _, more, err := tx.Scan(wardrobePrefix, "", 17)
			if err != nil {
				return nil, err
			}
			if more || len(rows) > 16 {
				return nil, ErrInventoryFull
			}
			for _, row := range rows {
				var item WardrobeEntry
				if json.Unmarshal(row.Value, &item) != nil || !validWardrobeItems([]WardrobeEntry{item}) || row.Key != wardrobePrefix+item.Slot {
					return nil, storage.ErrCorrupt
				}
				result.Items = append(result.Items, item)
			}
			sort.Slice(result.Items, func(i, j int) bool { return result.Items[i].Slot < result.Items[j].Slot })
			if _, exists := tx.Get(presetKey); !exists {
				rows, _, more, err := tx.Scan(e.key("wardrobe-preset:"+guildID+":"+userID+":"), "", maxWardrobePresets+1)
				if err != nil {
					return nil, err
				}
				if more || len(rows) >= maxWardrobePresets {
					return nil, ErrWardrobePresetLimit
				}
			}
			encoded, err := json.Marshal(WardrobePreset{Name: name, Items: result.Items, SavedAt: now})
			if err != nil {
				return nil, storage.ErrCorrupt
			}
			mutations = append(mutations, storage.Mutation{Key: presetKey, Value: encoded})
		case "delete":
			if _, exists := tx.Get(presetKey); !exists {
				return nil, ErrWardrobePresetNotFound
			}
			result.Deleted = true
			mutations = append(mutations, storage.Mutation{Key: presetKey, Delete: true})
		case "apply":
			encoded, exists := tx.Get(presetKey)
			if !exists {
				return nil, ErrWardrobePresetNotFound
			}
			var preset WardrobePreset
			if json.Unmarshal(encoded, &preset) != nil || preset.Name != name || preset.SavedAt.IsZero() || !validWardrobeItems(preset.Items) || len(preset.Items) > 16 {
				return nil, storage.ErrCorrupt
			}
			allowedByID := make(map[string]WardrobeEntry, len(allowed))
			for _, item := range allowed {
				allowedByID[item.ItemID] = item
			}
			for _, item := range preset.Items {
				configured, ok := allowedByID[item.ItemID]
				if !ok || configured.Slot != item.Slot || configured.Name != item.Name {
					return nil, ErrItemNotFound
				}
				inventoryKey := e.key("inventory:" + guildID + ":" + userID + ":" + hashID(item.ItemID))
				inventoryBytes, owned := tx.Get(inventoryKey)
				var inventory inventoryRecord
				if !owned || json.Unmarshal(inventoryBytes, &inventory) != nil || inventory.ItemID != item.ItemID || inventory.Quantity <= 0 {
					return nil, ErrItemNotOwned
				}
			}
			current, _, more, err := tx.Scan(wardrobePrefix, "", 17)
			if err != nil {
				return nil, err
			}
			if more || len(current) > 16 {
				return nil, ErrInventoryFull
			}
			for _, row := range current {
				var equipped WardrobeEntry
				if json.Unmarshal(row.Value, &equipped) != nil || !validWardrobeItems([]WardrobeEntry{equipped}) || row.Key != wardrobePrefix+equipped.Slot {
					return nil, storage.ErrCorrupt
				}
				mutations = append(mutations, storage.Mutation{Key: row.Key, Delete: true})
			}
			for _, item := range preset.Items {
				item.EquippedAt = now
				item.DefinitionVersion = definitionVersion
				itemBytes, err := json.Marshal(item)
				if err != nil {
					return nil, storage.ErrCorrupt
				}
				mutations = append(mutations, storage.Mutation{Key: wardrobePrefix + item.Slot, Value: itemBytes})
				result.Items = append(result.Items, item)
			}
		}
		resultBytes, err := json.Marshal(result)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		historyKey := e.key("wardrobe-preset-history:" + hashID(txID))
		mutations = append(mutations, storage.Mutation{Key: historyKey, Value: resultBytes})
		receiptBytes, err := json.Marshal(persistedWardrobePreset{Fingerprint: fingerprint, Result: result})
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		mutations = append(mutations, storage.Mutation{Key: receiptKey, Value: receiptBytes})
		return mutations, nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return WardrobePresetResult{}, ErrIdempotency
	}
	if err != nil {
		return WardrobePresetResult{}, err
	}
	if receipt.Duplicate {
		encoded, exists, err := e.store.Get(receiptKey)
		if err != nil || !exists {
			return WardrobePresetResult{}, storage.ErrCorrupt
		}
		var prior persistedWardrobePreset
		if json.Unmarshal(encoded, &prior) != nil || prior.Fingerprint != fingerprint || prior.Result.GuildID != guildID ||
			prior.Result.UserID != userID || prior.Result.Name != name || prior.Result.Deleted != (action == "delete") {
			return WardrobePresetResult{}, ErrIdempotency
		}
		prior.Result.Duplicate = true
		return prior.Result, nil
	}
	return result, nil
}

func validWardrobePresetName(name string) bool {
	if len(name) == 0 || len(name) > 24 || name[0] < 'a' || name[0] > 'z' {
		return false
	}
	for i := 1; i < len(name); i++ {
		c := name[i]
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

func validWardrobeItems(items []WardrobeEntry) bool {
	if len(items) > 16 {
		return false
	}
	seenSlot := make(map[string]struct{}, len(items))
	seenItem := make(map[string]struct{}, len(items))
	for _, item := range items {
		if !ValidWardrobeSlot(item.Slot) || !safeID.MatchString(item.ItemID) || !validProductName(item.Name) || item.EquippedAt.IsZero() {
			return false
		}
		if _, exists := seenSlot[item.Slot]; exists {
			return false
		}
		seenSlot[item.Slot] = struct{}{}
		if _, exists := seenItem[item.ItemID]; exists {
			return false
		}
		seenItem[item.ItemID] = struct{}{}
	}
	for i := 1; i < len(items); i++ {
		if items[i-1].Slot >= items[i].Slot {
			return false
		}
	}
	return true
}
