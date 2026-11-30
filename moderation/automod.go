package moderation

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

var (
	ErrAutoModConfigConflict = errors.New("AutoMod configuration version conflicts")
	ErrAutoModRuleDisabled   = errors.New("AutoMod guild or rule is disabled")
)

const (
	maxAutoModRules   = 3
	maxAutoModEvents  = 1_000
	autoModReceiptTTL = 30 * 24 * time.Hour
)

type AutoModRuleID string

const (
	AutoModRuleMentionBurst    AutoModRuleID = "mention-burst"
	AutoModRuleRepeatedMessage AutoModRuleID = "repeated-message"
	AutoModRuleInviteLink      AutoModRuleID = "invite-link"
)

// AutoModRule is a detection-only guild rule. NekoDB stores policy; it never
// performs moderation actions.
type AutoModRule struct {
	ID        AutoModRuleID `json:"id"`
	Enabled   bool          `json:"enabled"`
	Threshold int           `json:"threshold"`
	WindowMS  int64         `json:"window_ms,omitempty"`
}

// AutoModConfig is versioned, guild-scoped detection policy. Configurations
// default to disabled and contain no message content or secrets.
type AutoModConfig struct {
	GuildID string        `json:"guild_id"`
	Version uint64        `json:"version"`
	Enabled bool          `json:"enabled"`
	Rules   []AutoModRule `json:"rules"`
	Updated time.Time     `json:"updated_at,omitempty"`
}

// AutoModEvent is a privacy-minimal detection record. Raw message content and
// content digests are never stored.
type AutoModEvent struct {
	GuildID    string        `json:"guild_id"`
	Ordinal    uint64        `json:"ordinal"`
	MessageID  string        `json:"message_id"`
	ChannelID  string        `json:"channel_id"`
	UserID     string        `json:"user_id"`
	RuleID     AutoModRuleID `json:"rule_id"`
	ObservedAt time.Time     `json:"observed_at"`
}

type autoModRing struct {
	Next  uint64 `json:"next"`
	Count uint64 `json:"count"`
}

// ConfigureAutoMod atomically updates one guild's detection policy. expectedVersion
// is zero only when creating the first configuration.
func (e *Engine) ConfigureAutoMod(config AutoModConfig, expectedVersion uint64, idempotencyKey string) (AutoModConfig, bool, error) {
	if e == nil || e.store == nil || !validID(config.GuildID) || !validID(idempotencyKey) || !validAutoModConfig(config) {
		return AutoModConfig{}, false, ErrInvalidRequest
	}
	config.Rules = append([]AutoModRule(nil), config.Rules...)
	sort.Slice(config.Rules, func(i, j int) bool { return config.Rules[i].ID < config.Rules[j].ID })
	config.Updated = e.now().UTC().Truncate(time.Millisecond)
	if config.Updated.UnixMilli() <= 0 {
		return AutoModConfig{}, false, ErrInvalidRequest
	}
	request := struct {
		Config          AutoModConfig `json:"config"`
		ExpectedVersion uint64        `json:"expected_version"`
	}{Config: config, ExpectedVersion: expectedVersion}
	request.Config.Version = 0
	request.Config.Updated = time.Time{}
	requestDigest := digestJSON(request)
	txID := "automod-config:" + hash(e.scope+"\x00"+config.GuildID+"\x00"+idempotencyKey)
	key := e.autoModConfigKey(config.GuildID)
	var saved AutoModConfig
	commit, err := e.store.Transact(txID, requestDigest, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		var current AutoModConfig
		encoded, exists := tx.Get(key)
		if exists {
			if json.Unmarshal(encoded, &current) != nil || !validAutoModConfig(current) || current.GuildID != config.GuildID || current.Version == 0 {
				return nil, storage.ErrCorrupt
			}
		}
		if current.Version != expectedVersion {
			return nil, ErrAutoModConfigConflict
		}
		if current.Version == ^uint64(0) {
			return nil, storage.ErrLimit
		}
		config.Version = current.Version + 1
		saved = config
		value, marshalErr := json.Marshal(saved)
		if marshalErr != nil {
			return nil, storage.ErrCorrupt
		}
		return []storage.Mutation{{Key: key, Value: value}}, nil
	})
	if err != nil {
		if errors.Is(err, storage.ErrIdempotencyConflict) {
			return AutoModConfig{}, false, ErrIdempotency
		}
		return AutoModConfig{}, false, err
	}
	if err := e.store.View(func(tx storage.ReadTx) error {
		encoded, exists := tx.Get(key)
		if !exists || json.Unmarshal(encoded, &saved) != nil || !validAutoModConfig(saved) || saved.GuildID != config.GuildID {
			return storage.ErrCorrupt
		}
		return nil
	}); err != nil {
		return AutoModConfig{}, false, err
	}
	return saved, commit.Duplicate, nil
}

// GetAutoModConfig returns a disabled version-zero policy when the guild has
// never configured detection.
func (e *Engine) GetAutoModConfig(guildID string) (AutoModConfig, error) {
	if e == nil || e.store == nil || !validID(guildID) {
		return AutoModConfig{}, ErrInvalidRequest
	}
	result := AutoModConfig{GuildID: guildID, Rules: []AutoModRule{}}
	err := e.store.View(func(tx storage.ReadTx) error {
		encoded, exists := tx.Get(e.autoModConfigKey(guildID))
		if !exists {
			return nil
		}
		if len(encoded) == 0 || len(encoded) > 2048 || json.Unmarshal(encoded, &result) != nil ||
			!validAutoModConfig(result) || result.GuildID != guildID || result.Version == 0 || result.Updated.IsZero() {
			return storage.ErrCorrupt
		}
		return nil
	})
	if err != nil {
		return AutoModConfig{}, err
	}
	return result, nil
}

// RecordAutoModDetection atomically records a matching detection only while
// the guild and its rule are enabled. The per-guild history is a fixed ring;
// retry receipts expire after thirty days and require a checkpoint-v3 store.
func (e *Engine) RecordAutoModDetection(event AutoModEvent) (AutoModEvent, bool, error) {
	if e == nil || e.store == nil || !validAutoModEvent(event) {
		return AutoModEvent{}, false, ErrInvalidRequest
	}
	event.ObservedAt = event.ObservedAt.UTC().Truncate(time.Millisecond)
	if event.ObservedAt.UnixMilli() <= 0 {
		return AutoModEvent{}, false, ErrInvalidRequest
	}
	requestDigest := digestJSON(event)
	txID := "automod-event:" + hash(e.scope+"\x00"+event.GuildID+"\x00"+event.MessageID+"\x00"+string(event.RuleID))
	configKey := e.autoModConfigKey(event.GuildID)
	ringKey := e.autoModRingKey(event.GuildID)
	var recorded AutoModEvent
	receipt, err := e.store.TransactWithReceiptTTL(txID, requestDigest, autoModReceiptTTL, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		var config AutoModConfig
		encoded, exists := tx.Get(configKey)
		if !exists || len(encoded) == 0 || len(encoded) > 2048 || json.Unmarshal(encoded, &config) != nil ||
			!validAutoModConfig(config) || config.GuildID != event.GuildID || config.Version == 0 {
			return nil, ErrAutoModRuleDisabled
		}
		if !config.Enabled || !autoModRuleEnabled(config, event.RuleID) {
			return nil, ErrAutoModRuleDisabled
		}
		var ring autoModRing
		if encoded, exists = tx.Get(ringKey); exists {
			if len(encoded) == 0 || len(encoded) > 128 || json.Unmarshal(encoded, &ring) != nil ||
				ring.Count > maxAutoModEvents || ring.Next < ring.Count {
				return nil, storage.ErrCorrupt
			}
		}
		if ring.Next == ^uint64(0) {
			return nil, storage.ErrLimit
		}
		ring.Next++
		if ring.Count < maxAutoModEvents {
			ring.Count++
		}
		event.Ordinal = ring.Next
		recorded = event
		ringBytes, marshalErr := json.Marshal(ring)
		if marshalErr != nil {
			return nil, storage.ErrCorrupt
		}
		eventBytes, marshalErr := json.Marshal(event)
		if marshalErr != nil {
			return nil, storage.ErrCorrupt
		}
		slot := (ring.Next - 1) % maxAutoModEvents
		return []storage.Mutation{{Key: ringKey, Value: ringBytes}, {Key: e.autoModEventKey(event.GuildID, slot), Value: eventBytes}}, nil
	})
	if err != nil {
		if errors.Is(err, storage.ErrIdempotencyConflict) {
			return AutoModEvent{}, false, ErrIdempotency
		}
		return AutoModEvent{}, false, err
	}
	if receipt.Duplicate {
		events, listErr := e.RecentAutoModDetections(event.GuildID, maxAutoModEvents)
		if listErr != nil {
			return AutoModEvent{}, true, listErr
		}
		for _, existing := range events {
			if existing.MessageID == event.MessageID && existing.RuleID == event.RuleID {
				return existing, true, nil
			}
		}
		// The fixed history ring may have evicted the original row before its
		// 30-day idempotency receipt expires. The receipt still prevents a second
		// write; return the submitted event without claiming a history ordinal.
		return event, true, nil
	}
	return recorded, false, nil
}

// RecentAutoModDetections returns up to maxAutoModEvents newest ring entries.
func (e *Engine) RecentAutoModDetections(guildID string, limit int) ([]AutoModEvent, error) {
	if e == nil || e.store == nil || !validID(guildID) || limit < 1 || limit > maxAutoModEvents {
		return nil, ErrInvalidRequest
	}
	result := make([]AutoModEvent, 0, limit)
	err := e.store.View(func(tx storage.ReadTx) error {
		encoded, exists := tx.Get(e.autoModRingKey(guildID))
		if !exists {
			return nil
		}
		var ring autoModRing
		if len(encoded) == 0 || len(encoded) > 128 || json.Unmarshal(encoded, &ring) != nil ||
			ring.Count > maxAutoModEvents || ring.Next < ring.Count {
			return storage.ErrCorrupt
		}
		count := ring.Count
		if count > uint64(limit) {
			count = uint64(limit)
		}
		for offset := uint64(0); offset < count; offset++ {
			ordinal := ring.Next - offset
			slot := (ordinal - 1) % maxAutoModEvents
			encoded, exists := tx.Get(e.autoModEventKey(guildID, slot))
			if !exists {
				return storage.ErrCorrupt
			}
			var event AutoModEvent
			if len(encoded) == 0 || len(encoded) > 1024 || json.Unmarshal(encoded, &event) != nil ||
				!validAutoModEvent(event) || event.GuildID != guildID || event.Ordinal != ordinal {
				return storage.ErrCorrupt
			}
			result = append(result, event)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

func (e *Engine) autoModConfigKey(guildID string) string {
	return e.key("automod:config:" + guildID)
}

func (e *Engine) autoModRingKey(guildID string) string {
	return e.key("automod:ring:" + guildID)
}

func (e *Engine) autoModEventKey(guildID string, slot uint64) string {
	return e.key(fmt.Sprintf("automod:event:%s:%04d", guildID, slot))
}

func validAutoModConfig(config AutoModConfig) bool {
	if !validID(config.GuildID) || len(config.Rules) > maxAutoModRules || config.Version == 0 && !config.Updated.IsZero() {
		return false
	}
	seen := make(map[AutoModRuleID]struct{}, len(config.Rules))
	for _, rule := range config.Rules {
		if _, duplicate := seen[rule.ID]; duplicate {
			return false
		}
		seen[rule.ID] = struct{}{}
		switch rule.ID {
		case AutoModRuleMentionBurst:
			if rule.Threshold < 3 || rule.Threshold > 10 || rule.WindowMS != 0 {
				return false
			}
		case AutoModRuleRepeatedMessage:
			if rule.Threshold < 2 || rule.Threshold > 10 || rule.WindowMS < int64(time.Second/time.Millisecond) || rule.WindowMS > int64(10*time.Minute/time.Millisecond) {
				return false
			}
		case AutoModRuleInviteLink:
			if rule.Threshold != 1 || rule.WindowMS != 0 {
				return false
			}
		default:
			return false
		}
	}
	return config.Version == 0 || !config.Updated.IsZero()
}

func validAutoModEvent(event AutoModEvent) bool {
	return validID(event.GuildID) && validID(event.MessageID) && validID(event.ChannelID) && validID(event.UserID) &&
		(event.RuleID == AutoModRuleMentionBurst || event.RuleID == AutoModRuleRepeatedMessage || event.RuleID == AutoModRuleInviteLink) &&
		!event.ObservedAt.IsZero()
}

func autoModRuleEnabled(config AutoModConfig, ruleID AutoModRuleID) bool {
	for _, rule := range config.Rules {
		if rule.ID == ruleID {
			return rule.Enabled
		}
	}
	return false
}

func digestJSON(value any) string {
	encoded, _ := json.Marshal(value)
	return digest(encoded)
}
