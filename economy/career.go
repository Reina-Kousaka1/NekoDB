package economy

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

const (
	maxCareerTracks        = 3
	maxCareerActions       = 8
	maxCareerPrerequisites = 8
)

var (
	ErrCareerNotFound     = errors.New("career is not configured")
	ErrCareerNotSelected  = errors.New("career is not selected")
	ErrCareerActionLocked = errors.New("career action has not been unlocked")
)

// CareerActionConfig describes one bounded, data-only career practice action.
type CareerActionConfig struct {
	Code           string
	Name           string
	Experience     int64
	Reward         int64
	Cooldown       time.Duration
	RequiredLevel  uint64
	RequiredItemID string
	Prerequisites  []CareerPrerequisite
}

// CareerPrerequisite identifies a practice action that must already be
// completed before another action can be used.
type CareerPrerequisite struct {
	CareerCode string `json:"career_code"`
	ActionCode string `json:"action_code"`
}

// CareerTrackConfig defines one career and its available practice actions.
type CareerTrackConfig struct {
	Code    string
	Name    string
	Actions []CareerActionConfig
}

// CareerConfig defines the tracks and how often a member may change careers.
type CareerConfig struct {
	DefinitionVersion uint64
	SwitchCooldown    time.Duration
	Tracks            []CareerTrackConfig
}

// CareerProgress is a guild-scoped career view with readiness for each action.
type CareerProgress struct {
	Code       string                 `json:"code"`
	Name       string                 `json:"name"`
	Experience int64                  `json:"experience"`
	Level      uint64                 `json:"level"`
	Selected   bool                   `json:"selected"`
	Actions    []CareerActionProgress `json:"actions"`
}

// CareerActionProgress reports configured rewards and the remaining cooldown.
type CareerActionProgress struct {
	Code                 string               `json:"code"`
	Name                 string               `json:"name"`
	Experience           int64                `json:"experience"`
	Reward               int64                `json:"reward"`
	RequiredLevel        uint64               `json:"required_level"`
	RequiredItemID       string               `json:"required_item_id,omitempty"`
	Prerequisites        []CareerPrerequisite `json:"prerequisites,omitempty"`
	MissingPrerequisites []CareerPrerequisite `json:"missing_prerequisites,omitempty"`
	PrerequisitesMet     bool                 `json:"prerequisites_met"`
	ItemEquipped         bool                 `json:"item_equipped"`
	Unlocked             bool                 `json:"unlocked"`
	Cooldown             time.Duration        `json:"cooldown"`
	CooldownRemaining    time.Duration        `json:"cooldown_remaining"`
	Available            bool                 `json:"available"`
}

// CareerProfile is one consistent guild-scoped view of a member's careers.
type CareerProfile struct {
	GuildID       string           `json:"guild_id"`
	UserID        string           `json:"user_id"`
	SelectedCode  string           `json:"selected_code,omitempty"`
	SelectedAt    time.Time        `json:"selected_at,omitempty"`
	SwitchReadyAt time.Time        `json:"switch_ready_at,omitempty"`
	Careers       []CareerProgress `json:"careers"`
}

// CareerResult records an idempotent selection or practice action.
type CareerResult struct {
	GuildID           string    `json:"guild_id"`
	UserID            string    `json:"user_id"`
	CareerCode        string    `json:"career_code"`
	CareerName        string    `json:"career_name"`
	ActionCode        string    `json:"action_code,omitempty"`
	ActionName        string    `json:"action_name,omitempty"`
	ExperienceAwarded int64     `json:"experience_awarded,omitempty"`
	ExperienceTotal   int64     `json:"experience_total,omitempty"`
	Level             uint64    `json:"level"`
	Reward            int64     `json:"reward,omitempty"`
	Balance           int64     `json:"balance,omitempty"`
	CompletedAt       time.Time `json:"completed_at"`
	DefinitionVersion uint64    `json:"definition_version"`
	Duplicate         bool      `json:"-"`
}

type careerSelectionRecord struct {
	CareerCode string    `json:"career_code"`
	SelectedAt time.Time `json:"selected_at"`
}

type careerProgressRecord struct {
	Experience int64            `json:"experience"`
	Practiced  map[string]int64 `json:"practiced,omitempty"`
}

type persistedCareerResult struct {
	Fingerprint string       `json:"fingerprint"`
	Result      CareerResult `json:"result"`
}

// ValidateCareerConfig rejects unsafe or unbounded career definitions.
func ValidateCareerConfig(config CareerConfig) error {
	if config.DefinitionVersion == 0 || config.SwitchCooldown < 0 || config.SwitchCooldown > maxCooldown ||
		len(config.Tracks) == 0 || len(config.Tracks) > maxCareerTracks {
		return ErrInvalidRequest
	}
	seenTracks := make(map[string]struct{}, len(config.Tracks))
	actionsByTrack := make(map[string]map[string]struct{}, len(config.Tracks))
	for _, track := range config.Tracks {
		if !safeID.MatchString(track.Code) || !safeCareerName(track.Name) || len(track.Actions) == 0 || len(track.Actions) > maxCareerActions {
			return ErrInvalidRequest
		}
		if _, exists := seenTracks[track.Code]; exists {
			return ErrInvalidRequest
		}
		seenTracks[track.Code] = struct{}{}
		seenActions := make(map[string]struct{}, len(track.Actions))
		for _, action := range track.Actions {
			if !safeID.MatchString(action.Code) || !safeCareerName(action.Name) || action.Experience <= 0 || action.Reward < 0 || action.RequiredLevel > 1_000_000 ||
				(action.RequiredItemID != "" && !safeID.MatchString(action.RequiredItemID)) ||
				action.Cooldown < time.Minute || action.Cooldown > maxCooldown || len(action.Prerequisites) > maxCareerPrerequisites {
				return ErrInvalidRequest
			}
			if _, exists := seenActions[action.Code]; exists {
				return ErrInvalidRequest
			}
			seenActions[action.Code] = struct{}{}
		}
		actionsByTrack[track.Code] = seenActions
	}
	dependencies := make(map[careerActionRef][]careerActionRef)
	for _, track := range config.Tracks {
		for _, action := range track.Actions {
			node := careerActionRef{CareerCode: track.Code, ActionCode: action.Code}
			seenPrerequisites := make(map[careerActionRef]struct{}, len(action.Prerequisites))
			for _, prerequisite := range action.Prerequisites {
				ref := careerActionRef{CareerCode: prerequisite.CareerCode, ActionCode: prerequisite.ActionCode}
				if !safeID.MatchString(ref.CareerCode) || !safeID.MatchString(ref.ActionCode) || ref == node {
					return ErrInvalidRequest
				}
				if _, ok := actionsByTrack[ref.CareerCode][ref.ActionCode]; !ok {
					return ErrInvalidRequest
				}
				if _, duplicate := seenPrerequisites[ref]; duplicate {
					return ErrInvalidRequest
				}
				seenPrerequisites[ref] = struct{}{}
				dependencies[node] = append(dependencies[node], ref)
			}
		}
	}
	states := make(map[careerActionRef]uint8, len(dependencies))
	var visit func(careerActionRef) bool
	visit = func(node careerActionRef) bool {
		switch states[node] {
		case 1:
			return false
		case 2:
			return true
		}
		states[node] = 1
		for _, dependency := range dependencies[node] {
			if !visit(dependency) {
				return false
			}
		}
		states[node] = 2
		return true
	}
	for node := range dependencies {
		if !visit(node) {
			return ErrInvalidRequest
		}
	}
	return nil
}

type careerActionRef struct {
	CareerCode string
	ActionCode string
}

func safeCareerName(value string) bool {
	return value != "" && len(value) <= 64 && utf8.ValidString(value) && strings.TrimSpace(value) == value &&
		!strings.ContainsAny(value, "@<>") &&
		strings.IndexFunc(value, unicode.IsControl) < 0
}

// CareerSnapshot returns a consistent guild-scoped profile without writing data.
func (e *Engine) CareerSnapshot(guildID, userID string, config CareerConfig) (CareerProfile, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(userID) || ValidateCareerConfig(config) != nil {
		return CareerProfile{}, ErrInvalidRequest
	}
	profile := CareerProfile{GuildID: guildID, UserID: userID, Careers: make([]CareerProgress, 0, len(config.Tracks))}
	now := e.now().UTC()
	selectionKey := e.key("career-selection:" + guildID + ":" + userID)
	err := e.store.View(func(tx storage.ReadTx) error {
		if encoded, exists := tx.Get(selectionKey); exists {
			var selected careerSelectionRecord
			if json.Unmarshal(encoded, &selected) != nil || !safeID.MatchString(selected.CareerCode) || selected.SelectedAt.IsZero() {
				return storage.ErrCorrupt
			}
			if !careerCodeConfigured(config, selected.CareerCode) {
				return storage.ErrCorrupt
			}
			profile.SelectedCode, profile.SelectedAt = selected.CareerCode, selected.SelectedAt
			profile.SwitchReadyAt = selected.SelectedAt.Add(config.SwitchCooldown)
		}
		var equippedItems map[string]bool
		needsEquipment := false
		for _, track := range config.Tracks {
			for _, action := range track.Actions {
				needsEquipment = needsEquipment || action.RequiredItemID != ""
			}
		}
		if needsEquipment {
			var scanErr error
			equippedItems, scanErr = readCareerEquippedItems(tx, e.key("wardrobe:"+guildID+":"+userID+":"))
			if scanErr != nil {
				return scanErr
			}
		}
		records := make(map[string]careerProgressRecord, len(config.Tracks))
		for _, track := range config.Tracks {
			key := e.key("career-progress:" + guildID + ":" + userID + ":" + track.Code)
			var record careerProgressRecord
			if encoded, exists := tx.Get(key); exists {
				if json.Unmarshal(encoded, &record) != nil || !validCareerProgressRecord(track, record) {
					return storage.ErrCorrupt
				}
			}
			records[track.Code] = record
		}
		for _, track := range config.Tracks {
			record := records[track.Code]
			progress := CareerProgress{Code: track.Code, Name: track.Name, Level: ExperienceLevel(record.Experience),
				Selected: track.Code == profile.SelectedCode, Actions: make([]CareerActionProgress, 0, len(track.Actions))}
			progress.Experience, progress.Level = record.Experience, ExperienceLevel(record.Experience)
			for _, action := range track.Actions {
				requiredLevel := action.RequiredLevel
				if requiredLevel == 0 {
					requiredLevel = 1
				}
				itemEquipped := action.RequiredItemID == "" || equippedItems[action.RequiredItemID]
				missingPrerequisites := make([]CareerPrerequisite, 0, len(action.Prerequisites))
				for _, prerequisite := range action.Prerequisites {
					if records[prerequisite.CareerCode].Practiced[prerequisite.ActionCode] == 0 {
						missingPrerequisites = append(missingPrerequisites, prerequisite)
					}
				}
				unlocked := progress.Level >= requiredLevel && itemEquipped && len(missingPrerequisites) == 0
				actionProgress := CareerActionProgress{Code: action.Code, Name: action.Name, Experience: action.Experience,
					Reward: action.Reward, RequiredLevel: requiredLevel, RequiredItemID: action.RequiredItemID,
					Prerequisites: append([]CareerPrerequisite(nil), action.Prerequisites...), MissingPrerequisites: missingPrerequisites,
					PrerequisitesMet: len(missingPrerequisites) == 0, ItemEquipped: itemEquipped, Unlocked: unlocked, Cooldown: action.Cooldown,
					Available: track.Code == profile.SelectedCode && unlocked}
				if last := record.Practiced[action.Code]; last > 0 {
					remaining := time.UnixMilli(last).Add(action.Cooldown).Sub(now)
					if remaining > 0 {
						actionProgress.CooldownRemaining = remaining
						actionProgress.Available = false
					}
				}
				progress.Actions = append(progress.Actions, actionProgress)
			}
			profile.Careers = append(profile.Careers, progress)
		}
		return nil
	})
	if err != nil {
		return CareerProfile{}, err
	}
	return profile, nil
}

// SelectCareer changes a member's active career with durable idempotency.
func (e *Engine) SelectCareer(guildID, userID, careerCode, requestID string, config CareerConfig) (CareerResult, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(userID) ||
		!safeID.MatchString(requestID) || ValidateCareerConfig(config) != nil {
		return CareerResult{}, ErrInvalidRequest
	}
	track, ok := findCareer(config, careerCode)
	if !ok {
		return CareerResult{}, ErrCareerNotFound
	}
	txID, fingerprint := careerRequest(e.scope, guildID, userID, "select", careerCode, requestID)
	receiptKey := e.key("career-selection-receipt:" + hashID(txID))
	selectionKey := e.key("career-selection:" + guildID + ":" + userID)
	now := e.now().UTC().Truncate(time.Millisecond)
	if now.UnixMilli() <= 0 {
		return CareerResult{}, ErrInvalidRequest
	}
	var result CareerResult
	receipt, err := e.store.Transact(txID, fingerprint, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		var selected careerSelectionRecord
		if encoded, exists := tx.Get(selectionKey); exists {
			if json.Unmarshal(encoded, &selected) != nil || !careerCodeConfigured(config, selected.CareerCode) || selected.SelectedAt.IsZero() {
				return nil, storage.ErrCorrupt
			}
			if selected.CareerCode == careerCode {
				result = CareerResult{GuildID: guildID, UserID: userID, CareerCode: careerCode, CareerName: track.Name,
					Level: 1, CompletedAt: selected.SelectedAt, DefinitionVersion: config.DefinitionVersion}
				receiptBytes, marshalErr := json.Marshal(persistedCareerResult{Fingerprint: fingerprint, Result: result})
				if marshalErr != nil {
					return nil, storage.ErrCorrupt
				}
				return []storage.Mutation{{Key: receiptKey, Value: receiptBytes}}, nil
			}
			if selected.CareerCode != careerCode && now.Before(selected.SelectedAt.Add(config.SwitchCooldown)) {
				return nil, ErrCooldown
			}
		}
		selected = careerSelectionRecord{CareerCode: careerCode, SelectedAt: now}
		encoded, marshalErr := json.Marshal(selected)
		if marshalErr != nil {
			return nil, storage.ErrCorrupt
		}
		result = CareerResult{GuildID: guildID, UserID: userID, CareerCode: careerCode, CareerName: track.Name,
			Level: 1, CompletedAt: now, DefinitionVersion: config.DefinitionVersion}
		receiptBytes, marshalErr := json.Marshal(persistedCareerResult{Fingerprint: fingerprint, Result: result})
		if marshalErr != nil {
			return nil, storage.ErrCorrupt
		}
		return []storage.Mutation{{Key: selectionKey, Value: encoded}, {Key: receiptKey, Value: receiptBytes}}, nil
	})
	return e.finishCareerResult(receipt, receiptKey, fingerprint, guildID, userID, result, err)
}

// PracticeCareer atomically awards career experience and the configured virtual currency.
func (e *Engine) PracticeCareer(guildID, userID, actionCode, requestID string, config CareerConfig) (CareerResult, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(userID) ||
		!safeID.MatchString(actionCode) || !safeID.MatchString(requestID) || ValidateCareerConfig(config) != nil {
		return CareerResult{}, ErrInvalidRequest
	}
	txID, fingerprint := careerRequest(e.scope, guildID, userID, "practice", actionCode, requestID)
	receiptKey := e.key("career-practice-receipt:" + hashID(txID))
	selectionKey := e.key("career-selection:" + guildID + ":" + userID)
	now := e.now().UTC().Truncate(time.Millisecond)
	if now.UnixMilli() <= 0 {
		return CareerResult{}, ErrInvalidRequest
	}
	var result CareerResult
	receipt, err := e.store.Transact(txID, fingerprint, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		var selected careerSelectionRecord
		encodedSelection, exists := tx.Get(selectionKey)
		if !exists || json.Unmarshal(encodedSelection, &selected) != nil || selected.SelectedAt.IsZero() {
			return nil, ErrCareerNotSelected
		}
		track, configured := findCareer(config, selected.CareerCode)
		if !configured {
			return nil, storage.ErrCorrupt
		}
		var action CareerActionConfig
		found := false
		for _, candidate := range track.Actions {
			if candidate.Code == actionCode {
				action, found = candidate, true
				break
			}
		}
		if !found {
			return nil, ErrCareerNotFound
		}
		progressKey := e.key("career-progress:" + guildID + ":" + userID + ":" + track.Code)
		var progress careerProgressRecord
		if encoded, exists := tx.Get(progressKey); exists {
			if json.Unmarshal(encoded, &progress) != nil || !validCareerProgressRecord(track, progress) {
				return nil, storage.ErrCorrupt
			}
		}
		for _, prerequisite := range action.Prerequisites {
			prerequisiteTrack, ok := findCareer(config, prerequisite.CareerCode)
			if !ok {
				return nil, storage.ErrCorrupt
			}
			prerequisiteProgress := progress
			if prerequisite.CareerCode != track.Code {
				prerequisiteKey := e.key("career-progress:" + guildID + ":" + userID + ":" + prerequisite.CareerCode)
				prerequisiteProgress = careerProgressRecord{}
				if encoded, exists := tx.Get(prerequisiteKey); exists {
					if json.Unmarshal(encoded, &prerequisiteProgress) != nil || !validCareerProgressRecord(prerequisiteTrack, prerequisiteProgress) {
						return nil, storage.ErrCorrupt
					}
				}
			}
			if prerequisiteProgress.Practiced[prerequisite.ActionCode] == 0 {
				return nil, ErrCareerActionLocked
			}
		}
		requiredLevel := action.RequiredLevel
		if requiredLevel == 0 {
			requiredLevel = 1
		}
		if ExperienceLevel(progress.Experience) < requiredLevel {
			return nil, ErrCareerActionLocked
		}
		if action.RequiredItemID != "" {
			equipped, scanErr := readCareerEquippedItems(tx, e.key("wardrobe:"+guildID+":"+userID+":"))
			if scanErr != nil {
				return nil, scanErr
			}
			if !equipped[action.RequiredItemID] {
				return nil, ErrCareerActionLocked
			}
		}
		if progress.Practiced == nil {
			progress.Practiced = make(map[string]int64, len(track.Actions))
		}
		if previous := progress.Practiced[actionCode]; previous > 0 && now.Before(time.UnixMilli(previous).Add(action.Cooldown)) {
			return nil, ErrCooldown
		}
		if progress.Experience > math.MaxInt64-action.Experience {
			return nil, ErrOverflow
		}
		var current account
		accountKey := e.key("account:" + guildID + ":" + userID)
		if encoded, exists := tx.Get(accountKey); exists && json.Unmarshal(encoded, &current) != nil {
			return nil, storage.ErrCorrupt
		}
		if invalidAccount(current) || current.Balance > math.MaxInt64-action.Reward {
			if invalidAccount(current) {
				return nil, storage.ErrCorrupt
			}
			return nil, ErrOverflow
		}
		current.Balance += action.Reward
		progress.Experience += action.Experience
		progress.Practiced[actionCode] = now.UnixMilli()
		result = CareerResult{GuildID: guildID, UserID: userID, CareerCode: track.Code, CareerName: track.Name,
			ActionCode: action.Code, ActionName: action.Name, ExperienceAwarded: action.Experience,
			ExperienceTotal: progress.Experience, Level: ExperienceLevel(progress.Experience), Reward: action.Reward,
			Balance: current.Balance, CompletedAt: now, DefinitionVersion: config.DefinitionVersion}
		accountBytes, marshalErr := json.Marshal(current)
		if marshalErr != nil {
			return nil, storage.ErrCorrupt
		}
		progressBytes, marshalErr := json.Marshal(progress)
		if marshalErr != nil {
			return nil, storage.ErrCorrupt
		}
		receiptBytes, marshalErr := json.Marshal(persistedCareerResult{Fingerprint: fingerprint, Result: result})
		if marshalErr != nil {
			return nil, storage.ErrCorrupt
		}
		mutations := []storage.Mutation{{Key: accountKey, Value: accountBytes}, {Key: progressKey, Value: progressBytes},
			{Key: receiptKey, Value: receiptBytes}}
		if action.Reward > 0 {
			ledger, ledgerErr := e.ledgerMutations(tx, LedgerEntry{ID: hashID(txID), GuildID: guildID, UserID: userID,
				Kind: "career", WalletDelta: action.Reward, WalletBalance: current.Balance, BankBalance: current.BankBalance,
				Reference: hashID(txID), OccurredAt: now})
			if ledgerErr != nil {
				return nil, ledgerErr
			}
			mutations = append(mutations, ledger...)
		}
		return mutations, nil
	})
	return e.finishCareerResult(receipt, receiptKey, fingerprint, guildID, userID, result, err)
}

func readCareerEquippedItems(tx storage.ReadTx, prefix string) (map[string]bool, error) {
	rows, _, more, err := tx.Scan(prefix, "", 17)
	if err != nil {
		return nil, err
	}
	if more || len(rows) > 16 {
		return nil, ErrInventoryFull
	}
	equipped := make(map[string]bool, len(rows))
	for _, row := range rows {
		var item WardrobeEntry
		if json.Unmarshal(row.Value, &item) != nil || !safeWardrobeSlot.MatchString(item.Slot) ||
			!safeID.MatchString(item.ItemID) || !validProductName(item.Name) || item.EquippedAt.IsZero() ||
			row.Key != prefix+item.Slot {
			return nil, storage.ErrCorrupt
		}
		equipped[item.ItemID] = true
	}
	return equipped, nil
}

func (e *Engine) finishCareerResult(receipt storage.Receipt, receiptKey, fingerprint, guildID, userID string,
	result CareerResult, err error) (CareerResult, error) {
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return CareerResult{}, ErrIdempotency
	}
	if err != nil {
		return CareerResult{}, err
	}
	if !receipt.Duplicate {
		return result, nil
	}
	encoded, found, err := e.store.Get(receiptKey)
	if err != nil {
		return CareerResult{}, err
	}
	if !found {
		return CareerResult{}, storage.ErrCorrupt
	}
	var prior persistedCareerResult
	if json.Unmarshal(encoded, &prior) != nil || prior.Fingerprint != fingerprint || prior.Result.GuildID != guildID ||
		prior.Result.UserID != userID || prior.Result.DefinitionVersion == 0 || prior.Result.CompletedAt.IsZero() {
		return CareerResult{}, storage.ErrCorrupt
	}
	prior.Result.Duplicate = true
	return prior.Result, nil
}

func careerRequest(scope, guildID, userID, operation, action, requestID string) (string, string) {
	values, _ := json.Marshal(struct {
		Scope, GuildID, UserID, Operation, Action string
	}{scope, guildID, userID, operation, action})
	digest := sha256.Sum256(values)
	fingerprint := hex.EncodeToString(digest[:])
	return "career:" + hashID(scope+"\x00"+guildID+"\x00"+userID+"\x00"+operation+"\x00"+requestID), fingerprint
}

func careerCodeConfigured(config CareerConfig, code string) bool {
	_, ok := findCareer(config, code)
	return ok
}

func careerActionConfigured(track CareerTrackConfig, code string) bool {
	for _, action := range track.Actions {
		if action.Code == code {
			return true
		}
	}
	return false
}

func validCareerProgressRecord(track CareerTrackConfig, record careerProgressRecord) bool {
	if record.Experience < 0 || len(record.Practiced) > maxCareerActions {
		return false
	}
	for action, at := range record.Practiced {
		if !safeID.MatchString(action) || at <= 0 || !careerActionConfigured(track, action) {
			return false
		}
	}
	return true
}

func findCareer(config CareerConfig, code string) (CareerTrackConfig, bool) {
	for _, track := range config.Tracks {
		if track.Code == code {
			return track, true
		}
	}
	return CareerTrackConfig{}, false
}
