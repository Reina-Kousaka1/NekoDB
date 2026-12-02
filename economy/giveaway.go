package economy

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"math/big"
	"sort"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

const (
	maxGiveawayReward       = int64(1_000_000_000)
	maxActiveGiveaways      = 50
	maxGiveawayParticipants = 5000
	maxGiveawayTitleBytes   = 160
	maxGiveawayListPageSize = 20
	giveawayEscrowAccount   = "system:giveaway-escrow:v1"
)

var (
	ErrGiveawayNotFound = errors.New("economy giveaway was not found")
	ErrGiveawayNotOpen  = errors.New("economy giveaway is not open")
	ErrGiveawayNotOwner = errors.New("economy giveaway action requires its creator")
	ErrGiveawayFull     = errors.New("guild has reached its active giveaway limit")
	ErrGiveawayJoined   = errors.New("member has already entered this giveaway")
	ErrGiveawayEntries  = errors.New("giveaway has reached its participant limit")
)

// GiveawayConfig bounds guild-scoped NekoCoin prizes and records the stored definition version.
type GiveawayConfig struct {
	MaxReward         int64
	DefinitionVersion uint64
}

// GiveawayResult describes one giveaway without exposing its participant list.
type GiveawayResult struct {
	Action            string           `json:"action"`
	GuildID           string           `json:"guild_id"`
	GiveawayID        string           `json:"giveaway_id"`
	CreatorID         string           `json:"creator_id"`
	Title             string           `json:"title"`
	State             string           `json:"state"`
	Reward            int64            `json:"reward"`
	Participants      uint32           `json:"participants"`
	WinnerID          string           `json:"winner_id,omitempty"`
	WalletBalance     int64            `json:"wallet_balance,omitempty"`
	UpdatedAt         time.Time        `json:"updated_at"`
	DefinitionVersion uint64           `json:"definition_version,omitempty"`
	Duplicate         bool             `json:"-"`
	Giveaways         []GiveawayResult `json:"giveaways,omitempty"`
}

type giveawayRecord struct {
	GiveawayResult
	ParticipantIDs []string `json:"participant_ids"`
}

type persistedGiveaway struct {
	Fingerprint string         `json:"fingerprint"`
	Result      GiveawayResult `json:"result"`
}

// Giveaway atomically escrows a creator-funded prize, accepts one entry per
// member, and selects and pays one winner when the creator ends the giveaway.
// Mutations are guild-scoped, durably idempotent and serialized by NekoDB's
// transaction store. Cryptographic selection failure aborts without mutation.
func (e *Engine) Giveaway(action, guildID, userID, giveawayID, title string, amount int64,
	config GiveawayConfig, requestID string) (GiveawayResult, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(userID) {
		return GiveawayResult{}, ErrInvalidRequest
	}
	if action == "list" {
		if giveawayID != "" || title != "" || amount != 0 {
			return GiveawayResult{}, ErrInvalidRequest
		}
		items, err := e.ListGiveaways(guildID, "", maxGiveawayListPageSize)
		return GiveawayResult{Action: "list", GuildID: guildID, Giveaways: items}, err
	}
	if action == "status" {
		if !validGiveawayID(giveawayID) || title != "" || amount != 0 {
			return GiveawayResult{}, ErrInvalidRequest
		}
		result, err := e.GiveawayStatus(guildID, giveawayID)
		result.Action = "status"
		return result, err
	}
	if !safeID.MatchString(requestID) || config.MaxReward < 1 || config.MaxReward > maxGiveawayReward || config.DefinitionVersion == 0 {
		return GiveawayResult{}, ErrInvalidRequest
	}
	if (action == "create" && (!validGiveawayTitle(title) || amount < 1 || amount > config.MaxReward || giveawayID != "")) ||
		(action != "create" && (amount != 0 || title != "" || !validGiveawayID(giveawayID))) {
		return GiveawayResult{}, ErrInvalidRequest
	}
	switch action {
	case "create", "enter", "end", "cancel":
	default:
		return GiveawayResult{}, ErrInvalidRequest
	}
	txID := "giveaway:" + hashID(e.scope+"\x00"+guildID+"\x00"+userID+"\x00"+requestID)
	fingerprintData, _ := json.Marshal(struct {
		Version    uint64         `json:"version"`
		Scope      string         `json:"scope"`
		GuildID    string         `json:"guild_id"`
		UserID     string         `json:"user_id"`
		Action     string         `json:"action"`
		GiveawayID string         `json:"giveaway_id"`
		Title      string         `json:"title"`
		Amount     int64          `json:"amount"`
		Config     GiveawayConfig `json:"config"`
	}{1, e.scope, guildID, userID, action, giveawayID, title, amount, config})
	digest := sha256.Sum256(fingerprintData)
	fingerprint := hex.EncodeToString(digest[:])
	receiptKey := e.key("giveaway-receipt:" + hashID(txID))
	now := e.now().UTC().Truncate(time.Millisecond)
	if now.UnixMilli() <= 0 {
		return GiveawayResult{}, ErrInvalidRequest
	}
	var result GiveawayResult
	receipt, err := e.store.Transact(txID, fingerprint, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		mutations := make([]storage.Mutation, 0, 8)
		if action == "create" {
			prefix := e.key("giveaway-active:" + guildID + ":")
			active, _, _, scanErr := tx.Scan(prefix, "", maxActiveGiveaways+1)
			if scanErr != nil {
				return nil, scanErr
			}
			if len(active) >= maxActiveGiveaways {
				return nil, ErrGiveawayFull
			}
			id := hashID(txID)[:16]
			recordKey := e.key("giveaway:" + guildID + ":" + id)
			if _, exists := tx.Get(recordKey); exists {
				return nil, storage.ErrTransactionConflict
			}
			ownerKey, escrowKey := e.key("account:"+guildID+":"+userID), e.key("account:"+guildID+":"+giveawayEscrowAccount)
			owner, err := readAccount(tx, ownerKey)
			if err != nil {
				return nil, err
			}
			escrow, err := readAccount(tx, escrowKey)
			if err != nil {
				return nil, err
			}
			if owner.Balance < amount {
				return nil, ErrInsufficient
			}
			if escrow.Balance > math.MaxInt64-amount {
				return nil, ErrOverflow
			}
			owner.Balance -= amount
			escrow.Balance += amount
			result = GiveawayResult{Action: action, GuildID: guildID, GiveawayID: id, CreatorID: userID, Title: title,
				State: "open", Reward: amount, UpdatedAt: now, DefinitionVersion: config.DefinitionVersion, WalletBalance: owner.Balance}
			recordData, marshalErr := json.Marshal(giveawayRecord{GiveawayResult: result, ParticipantIDs: []string{}})
			if marshalErr != nil {
				return nil, storage.ErrCorrupt
			}
			activeValue, _ := json.Marshal(id)
			ownerData, _ := json.Marshal(owner)
			escrowData, _ := json.Marshal(escrow)
			mutations = append(mutations, storage.Mutation{Key: recordKey, Value: recordData}, storage.Mutation{Key: prefix + id, Value: activeValue},
				storage.Mutation{Key: ownerKey, Value: ownerData}, storage.Mutation{Key: escrowKey, Value: escrowData})
			ownerLedger, ledgerErr := e.ledgerMutations(tx, LedgerEntry{ID: hashID(txID + "\x00owner"), GuildID: guildID, UserID: userID,
				Kind: "giveaway-escrow", WalletDelta: -amount, WalletBalance: owner.Balance, BankBalance: owner.BankBalance,
				LoanBalance: owner.LoanBalance, CounterpartyID: giveawayEscrowAccount, Reference: id, OccurredAt: now})
			if ledgerErr != nil {
				return nil, ledgerErr
			}
			escrowLedger, ledgerErr := e.ledgerMutations(tx, LedgerEntry{ID: hashID(txID + "\x00escrow"), GuildID: guildID, UserID: giveawayEscrowAccount,
				Kind: "giveaway-escrow", WalletDelta: amount, WalletBalance: escrow.Balance, BankBalance: escrow.BankBalance,
				LoanBalance: escrow.LoanBalance, CounterpartyID: userID, Reference: id, OccurredAt: now})
			if ledgerErr != nil {
				return nil, ledgerErr
			}
			mutations = append(mutations, ownerLedger...)
			mutations = append(mutations, escrowLedger...)
		} else {
			recordKey := e.key("giveaway:" + guildID + ":" + giveawayID)
			data, exists := tx.Get(recordKey)
			if !exists {
				return nil, ErrGiveawayNotFound
			}
			var record giveawayRecord
			if json.Unmarshal(data, &record) != nil || !validGiveawayRecord(record, guildID, giveawayID) {
				return nil, storage.ErrCorrupt
			}
			result = record.GiveawayResult
			result.Action, result.DefinitionVersion = action, config.DefinitionVersion
			operationWalletBalance := int64(0)
			switch action {
			case "enter":
				if record.State != "open" {
					return nil, ErrGiveawayNotOpen
				}
				i := sort.SearchStrings(record.ParticipantIDs, userID)
				if i < len(record.ParticipantIDs) && record.ParticipantIDs[i] == userID {
					return nil, ErrGiveawayJoined
				}
				if len(record.ParticipantIDs) >= maxGiveawayParticipants {
					return nil, ErrGiveawayEntries
				}
				record.ParticipantIDs = append(record.ParticipantIDs, "")
				copy(record.ParticipantIDs[i+1:], record.ParticipantIDs[i:])
				record.ParticipantIDs[i] = userID
				record.Participants = uint32(len(record.ParticipantIDs))
			case "end":
				if record.CreatorID != userID {
					return nil, ErrGiveawayNotOwner
				}
				if record.State != "open" {
					return nil, ErrGiveawayNotOpen
				}
				record.State = "complete"
				if len(record.ParticipantIDs) > 0 {
					index, drawErr := rand.Int(rand.Reader, big.NewInt(int64(len(record.ParticipantIDs))))
					if drawErr != nil {
						return nil, drawErr
					}
					record.WinnerID = record.ParticipantIDs[index.Int64()]
				}
			case "cancel":
				if record.CreatorID != userID {
					return nil, ErrGiveawayNotOwner
				}
				if record.State != "open" {
					return nil, ErrGiveawayNotOpen
				}
				record.State = "cancelled"
			}
			if action == "end" && record.WinnerID != "" || action == "end" && len(record.ParticipantIDs) == 0 || action == "cancel" {
				ownerKey := e.key("account:" + guildID + ":" + record.CreatorID)
				escrowKey := e.key("account:" + guildID + ":" + giveawayEscrowAccount)
				owner, accountErr := readAccount(tx, ownerKey)
				if accountErr != nil {
					return nil, accountErr
				}
				escrow, accountErr := readAccount(tx, escrowKey)
				if accountErr != nil {
					return nil, accountErr
				}
				if escrow.Balance < record.Reward {
					return nil, storage.ErrCorrupt
				}
				counterparty, kind := record.WinnerID, "giveaway-award"
				var winner account
				if record.WinnerID == "" {
					if owner.Balance > math.MaxInt64-record.Reward {
						return nil, ErrOverflow
					}
					owner.Balance += record.Reward
					counterparty, kind = giveawayEscrowAccount, "giveaway-release"
					ownerData, _ := json.Marshal(owner)
					mutations = append(mutations, storage.Mutation{Key: ownerKey, Value: ownerData})
					operationWalletBalance = owner.Balance
				} else {
					winnerKey := e.key("account:" + guildID + ":" + record.WinnerID)
					winner, accountErr = readAccount(tx, winnerKey)
					if accountErr != nil {
						return nil, accountErr
					}
					if winner.Balance > math.MaxInt64-record.Reward {
						return nil, ErrOverflow
					}
					winner.Balance += record.Reward
					winnerData, _ := json.Marshal(winner)
					mutations = append(mutations, storage.Mutation{Key: winnerKey, Value: winnerData})
					operationWalletBalance = winner.Balance
				}
				escrow.Balance -= record.Reward
				escrowData, _ := json.Marshal(escrow)
				mutations = append(mutations, storage.Mutation{Key: escrowKey, Value: escrowData})
				debit, ledgerErr := e.ledgerMutations(tx, LedgerEntry{ID: hashID(txID + "\x00escrow"), GuildID: guildID,
					UserID: giveawayEscrowAccount, Kind: kind, WalletDelta: -record.Reward, WalletBalance: escrow.Balance,
					BankBalance: escrow.BankBalance, LoanBalance: escrow.LoanBalance, CounterpartyID: counterparty,
					Reference: giveawayID, OccurredAt: now})
				if ledgerErr != nil {
					return nil, ledgerErr
				}
				mutations = append(mutations, debit...)
				if record.WinnerID == "" {
					credit, ledgerErr := e.ledgerMutations(tx, LedgerEntry{ID: hashID(txID + "\x00owner"), GuildID: guildID,
						UserID: record.CreatorID, Kind: kind, WalletDelta: record.Reward, WalletBalance: owner.Balance,
						BankBalance: owner.BankBalance, LoanBalance: owner.LoanBalance, CounterpartyID: giveawayEscrowAccount,
						Reference: giveawayID, OccurredAt: now})
					if ledgerErr != nil {
						return nil, ledgerErr
					}
					mutations = append(mutations, credit...)
				} else {
					credit, ledgerErr := e.ledgerMutations(tx, LedgerEntry{ID: hashID(txID + "\x00winner"), GuildID: guildID,
						UserID: record.WinnerID, Kind: kind, WalletDelta: record.Reward, WalletBalance: winner.Balance,
						BankBalance: winner.BankBalance, LoanBalance: winner.LoanBalance, CounterpartyID: giveawayEscrowAccount,
						Reference: giveawayID, OccurredAt: now})
					if ledgerErr != nil {
						return nil, ledgerErr
					}
					mutations = append(mutations, credit...)
				}
			}
			record.UpdatedAt = now
			record.Participants = uint32(len(record.ParticipantIDs))
			result = record.GiveawayResult
			result.Action = action
			result.DefinitionVersion = config.DefinitionVersion
			if operationWalletBalance != 0 {
				result.WalletBalance = operationWalletBalance
			}
			record.GiveawayResult = result
			recordData, marshalErr := json.Marshal(record)
			if marshalErr != nil {
				return nil, storage.ErrCorrupt
			}
			mutations = append(mutations, storage.Mutation{Key: recordKey, Value: recordData})
			if record.State != "open" {
				mutations = append(mutations, storage.Mutation{Key: e.key("giveaway-active:" + guildID + ":" + giveawayID), Delete: true})
			}
		}
		receiptData, marshalErr := json.Marshal(persistedGiveaway{Fingerprint: fingerprint, Result: result})
		if marshalErr != nil {
			return nil, storage.ErrCorrupt
		}
		mutations = append(mutations, storage.Mutation{Key: receiptKey, Value: receiptData})
		return mutations, nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return GiveawayResult{}, ErrIdempotency
	}
	if err != nil {
		return GiveawayResult{}, err
	}
	if receipt.Duplicate {
		encoded, found, readErr := e.store.Get(receiptKey)
		if readErr != nil {
			return GiveawayResult{}, readErr
		}
		if !found {
			return GiveawayResult{}, storage.ErrCorrupt
		}
		var prior persistedGiveaway
		if json.Unmarshal(encoded, &prior) != nil || prior.Fingerprint != fingerprint {
			return GiveawayResult{}, storage.ErrCorrupt
		}
		prior.Result.Duplicate = true
		return prior.Result, nil
	}
	return result, nil
}

func readAccount(tx storage.ReadTx, key string) (account, error) {
	var value account
	data, exists := tx.Get(key)
	if exists && (json.Unmarshal(data, &value) != nil || invalidAccount(value)) {
		return account{}, storage.ErrCorrupt
	}
	return value, nil
}

func validGiveawayID(id string) bool {
	return len(id) == 16 && func() bool { _, err := hex.DecodeString(id); return err == nil }()
}

func validGiveawayTitle(title string) bool {
	if title == "" || len(title) > maxGiveawayTitleBytes || !utf8.ValidString(title) || strings.TrimSpace(title) != title {
		return false
	}
	for _, r := range title {
		if unicode.IsControl(r) {
			return false
		}
	}
	return true
}

func validGiveawayRecord(record giveawayRecord, guildID, id string) bool {
	r := record.GiveawayResult
	if r.GuildID != guildID || r.GiveawayID != id || !safeID.MatchString(r.CreatorID) || !validGiveawayTitle(r.Title) ||
		r.Reward < 1 || r.Reward > maxGiveawayReward || r.DefinitionVersion == 0 || r.UpdatedAt.IsZero() || len(record.ParticipantIDs) > maxGiveawayParticipants ||
		r.Participants != uint32(len(record.ParticipantIDs)) {
		return false
	}
	switch r.State {
	case "open", "complete", "cancelled":
	default:
		return false
	}
	for i, userID := range record.ParticipantIDs {
		if !safeID.MatchString(userID) || i > 0 && record.ParticipantIDs[i-1] >= userID {
			return false
		}
	}
	if r.State == "complete" && len(record.ParticipantIDs) > 0 {
		found := false
		for _, id := range record.ParticipantIDs {
			if id == r.WinnerID {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	if r.State != "complete" && r.WinnerID != "" {
		return false
	}
	return true
}

// GiveawayStatus returns one validated guild-scoped giveaway without changing it.
func (e *Engine) GiveawayStatus(guildID, giveawayID string) (GiveawayResult, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !validGiveawayID(giveawayID) {
		return GiveawayResult{}, ErrInvalidRequest
	}
	data, found, err := e.store.Get(e.key("giveaway:" + guildID + ":" + giveawayID))
	if err != nil {
		return GiveawayResult{}, err
	}
	if !found {
		return GiveawayResult{}, ErrGiveawayNotFound
	}
	var record giveawayRecord
	if json.Unmarshal(data, &record) != nil || !validGiveawayRecord(record, guildID, giveawayID) {
		return GiveawayResult{}, storage.ErrCorrupt
	}
	return record.GiveawayResult, nil
}

// ListGiveaways returns a bounded page of active guild-scoped giveaways.
func (e *Engine) ListGiveaways(guildID, after string, limit int) ([]GiveawayResult, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || limit < 1 || limit > maxGiveawayListPageSize || after != "" && !validGiveawayID(after) {
		return nil, ErrInvalidRequest
	}
	prefix := e.key("giveaway-active:" + guildID + ":")
	rows, _, more, err := e.store.Scan(prefix, prefix+after, limit+1)
	if err != nil {
		return nil, err
	}
	if more || len(rows) > limit {
		rows = rows[:limit]
	}
	items := make([]GiveawayResult, 0, len(rows))
	for _, row := range rows {
		id := strings.TrimPrefix(row.Key, prefix)
		var indexed string
		if json.Unmarshal(row.Value, &indexed) != nil || indexed != id || !validGiveawayID(id) {
			return nil, storage.ErrCorrupt
		}
		item, readErr := e.GiveawayStatus(guildID, id)
		if readErr != nil || item.State != "open" {
			return nil, storage.ErrCorrupt
		}
		item.Action = "list"
		items = append(items, item)
	}
	return items, nil
}
