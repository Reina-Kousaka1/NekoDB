package economy

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

const (
	maxBountyReward       = int64(1_000_000_000)
	maxActiveBounties     = 100
	maxBountyDescription  = 240
	maxBountyEvents       = 33 // Includes one terminal cancel after the non-terminal transition budget.
	maxBountyListPageSize = 20
	bountyEscrowAccount   = "system:bounty-escrow:v1"
)

var (
	ErrBountyNotFound  = errors.New("economy bounty was not found")
	ErrBountyNotOpen   = errors.New("economy bounty is not open")
	ErrBountyNotOwner  = errors.New("economy bounty action requires its creator")
	ErrBountySelfClaim = errors.New("bounty creators cannot claim their own task")
	ErrBountyFull      = errors.New("guild has reached its active bounty limit")
	ErrBountyHistory   = errors.New("economy bounty has reached its transition limit")
)

// BountyConfig bounds the amount a server can place in escrow.
type BountyConfig struct {
	MaxReward         int64
	DefinitionVersion uint64
}

// BountyEvent is one durable state transition, without Discord message data.
type BountyEvent struct {
	Action     string    `json:"action"`
	ActorID    string    `json:"actor_id"`
	At         time.Time `json:"at"`
	ClaimantID string    `json:"claimant_id,omitempty"`
}

// BountyResult describes the current bounty and the result of one operation.
type BountyResult struct {
	Action            string         `json:"action"`
	GuildID           string         `json:"guild_id"`
	BountyID          string         `json:"bounty_id"`
	CreatorID         string         `json:"creator_id"`
	ClaimantID        string         `json:"claimant_id,omitempty"`
	Description       string         `json:"description"`
	State             string         `json:"state"`
	Reward            int64          `json:"reward"`
	WalletBalance     int64          `json:"wallet_balance,omitempty"`
	UpdatedAt         time.Time      `json:"updated_at"`
	DefinitionVersion uint64         `json:"definition_version,omitempty"`
	Duplicate         bool           `json:"-"`
	Bounties          []BountyResult `json:"bounties,omitempty"`
}

type bountyRecord struct {
	BountyResult
	Events []BountyEvent `json:"events"`
}

type persistedBounty struct {
	Fingerprint string       `json:"fingerprint"`
	Result      BountyResult `json:"result"`
}

// Bounty executes a guild-scoped bounty operation. Create escrows the reward
// immediately; approve releases it to the claimant atomically. Only the
// creator may approve, decline, or cancel. An approved bounty cannot be paid
// twice, and all mutations carry durable idempotency receipts.
func (e *Engine) Bounty(action, guildID, userID, bountyID, description string, amount int64,
	config BountyConfig, requestID string) (BountyResult, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(userID) {
		return BountyResult{}, ErrInvalidRequest
	}
	if action == "list" {
		if bountyID != "" || description != "" || amount != 0 {
			return BountyResult{}, ErrInvalidRequest
		}
		items, err := e.ListBounties(guildID, "", maxBountyListPageSize)
		return BountyResult{Action: "list", GuildID: guildID, Bounties: items}, err
	}
	if action == "status" {
		if !validBountyID(bountyID) || description != "" || amount != 0 {
			return BountyResult{}, ErrInvalidRequest
		}
		result, err := e.BountyStatus(guildID, bountyID)
		result.Action = "status"
		return result, err
	}
	if !safeID.MatchString(requestID) || config.MaxReward < 1 || config.MaxReward > maxBountyReward || config.DefinitionVersion == 0 {
		return BountyResult{}, ErrInvalidRequest
	}
	if (action == "create" && (!validBountyDescription(description) || amount < 1 || amount > config.MaxReward || bountyID != "")) ||
		(action != "create" && (amount != 0 || description != "" || !validBountyID(bountyID))) {
		return BountyResult{}, ErrInvalidRequest
	}
	switch action {
	case "create", "claim", "approve", "decline", "cancel":
	default:
		return BountyResult{}, ErrInvalidRequest
	}

	txID := "bounty:" + hashID(e.scope+"\x00"+guildID+"\x00"+userID+"\x00"+requestID)
	fingerprintData, _ := json.Marshal(struct {
		Version     uint64       `json:"version"`
		Scope       string       `json:"scope"`
		GuildID     string       `json:"guild_id"`
		UserID      string       `json:"user_id"`
		Action      string       `json:"action"`
		BountyID    string       `json:"bounty_id"`
		Description string       `json:"description"`
		Amount      int64        `json:"amount"`
		Config      BountyConfig `json:"config"`
	}{1, e.scope, guildID, userID, action, bountyID, description, amount, config})
	digest := sha256.Sum256(fingerprintData)
	fingerprint := hex.EncodeToString(digest[:])
	receiptKey := e.key("bounty-receipt:" + hashID(txID))
	now := e.now().UTC().Truncate(time.Millisecond)
	if now.UnixMilli() <= 0 {
		return BountyResult{}, ErrInvalidRequest
	}
	var result BountyResult
	receipt, err := e.store.Transact(txID, fingerprint, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		var mutations []storage.Mutation
		if action == "create" {
			prefix := e.key("bounty-active:" + guildID + ":")
			active, _, _, scanErr := tx.Scan(prefix, "", maxActiveBounties+1)
			if scanErr != nil {
				return nil, scanErr
			}
			if len(active) >= maxActiveBounties {
				return nil, ErrBountyFull
			}
			id := hashID(txID)[:16]
			recordKey := e.key("bounty:" + guildID + ":" + id)
			if _, exists := tx.Get(recordKey); exists {
				return nil, storage.ErrTransactionConflict
			}
			ownerKey, escrowKey := e.key("account:"+guildID+":"+userID), e.key("account:"+guildID+":"+bountyEscrowAccount)
			var owner, escrow account
			if data, exists := tx.Get(ownerKey); exists && json.Unmarshal(data, &owner) != nil {
				return nil, storage.ErrCorrupt
			}
			if data, exists := tx.Get(escrowKey); exists && json.Unmarshal(data, &escrow) != nil {
				return nil, storage.ErrCorrupt
			}
			if invalidAccount(owner) || invalidAccount(escrow) {
				return nil, storage.ErrCorrupt
			}
			if owner.Balance < amount {
				return nil, ErrInsufficient
			}
			if escrow.Balance > math.MaxInt64-amount {
				return nil, ErrOverflow
			}
			owner.Balance -= amount
			escrow.Balance += amount
			result = BountyResult{Action: action, GuildID: guildID, BountyID: id, CreatorID: userID,
				Description: description, State: "open", Reward: amount, WalletBalance: owner.Balance,
				UpdatedAt: now, DefinitionVersion: config.DefinitionVersion}
			recordView := result
			recordView.WalletBalance = 0
			record := bountyRecord{BountyResult: recordView, Events: []BountyEvent{{Action: action, ActorID: userID, At: now}}}
			resultData, marshalErr := json.Marshal(record)
			if marshalErr != nil {
				return nil, storage.ErrCorrupt
			}
			activeValue, _ := json.Marshal(id)
			ownerData, _ := json.Marshal(owner)
			escrowData, _ := json.Marshal(escrow)
			mutations = append(mutations, storage.Mutation{Key: recordKey, Value: resultData},
				storage.Mutation{Key: prefix + id, Value: activeValue},
				storage.Mutation{Key: ownerKey, Value: ownerData}, storage.Mutation{Key: escrowKey, Value: escrowData})
			ownerLedger, ledgerErr := e.ledgerMutations(tx, LedgerEntry{ID: hashID(txID + "\x00owner"), GuildID: guildID,
				UserID: userID, Kind: "bounty-escrow", WalletDelta: -amount, WalletBalance: owner.Balance,
				BankBalance: owner.BankBalance, LoanBalance: owner.LoanBalance, CounterpartyID: bountyEscrowAccount,
				Reference: id, OccurredAt: now})
			if ledgerErr != nil {
				return nil, ledgerErr
			}
			escrowLedger, ledgerErr := e.ledgerMutations(tx, LedgerEntry{ID: hashID(txID + "\x00escrow"), GuildID: guildID,
				UserID: bountyEscrowAccount, Kind: "bounty-escrow", WalletDelta: amount, WalletBalance: escrow.Balance,
				BankBalance: escrow.BankBalance, LoanBalance: escrow.LoanBalance, CounterpartyID: userID,
				Reference: id, OccurredAt: now})
			if ledgerErr != nil {
				return nil, ledgerErr
			}
			mutations = append(mutations, ownerLedger...)
			mutations = append(mutations, escrowLedger...)
		} else {
			recordKey := e.key("bounty:" + guildID + ":" + bountyID)
			data, exists := tx.Get(recordKey)
			if !exists {
				return nil, ErrBountyNotFound
			}
			var record bountyRecord
			if json.Unmarshal(data, &record) != nil || !validBountyRecord(record, guildID, bountyID) {
				return nil, storage.ErrCorrupt
			}
			if len(record.Events) >= maxBountyEvents || len(record.Events) >= maxBountyEvents-1 && action != "cancel" {
				return nil, ErrBountyHistory
			}
			result = record.BountyResult
			result.Action, result.DefinitionVersion = action, config.DefinitionVersion
			operationWalletBalance := int64(0)
			eventClaimantID := record.ClaimantID
			switch action {
			case "claim":
				if record.State != "open" {
					return nil, ErrBountyNotOpen
				}
				if record.CreatorID == userID {
					return nil, ErrBountySelfClaim
				}
				record.State, record.ClaimantID = "claimed", userID
			case "approve":
				if record.CreatorID != userID {
					return nil, ErrBountyNotOwner
				}
				if record.State != "claimed" || record.ClaimantID == "" {
					return nil, ErrBountyNotOpen
				}
				escrowKey, claimantKey := e.key("account:"+guildID+":"+bountyEscrowAccount), e.key("account:"+guildID+":"+record.ClaimantID)
				var escrow, claimant account
				if encoded, found := tx.Get(escrowKey); found && json.Unmarshal(encoded, &escrow) != nil {
					return nil, storage.ErrCorrupt
				}
				if encoded, found := tx.Get(claimantKey); found && json.Unmarshal(encoded, &claimant) != nil {
					return nil, storage.ErrCorrupt
				}
				if invalidAccount(escrow) || invalidAccount(claimant) || escrow.Balance < record.Reward {
					return nil, storage.ErrCorrupt
				}
				if claimant.Balance > math.MaxInt64-record.Reward {
					return nil, ErrOverflow
				}
				escrow.Balance -= record.Reward
				claimant.Balance += record.Reward
				escrowData, _ := json.Marshal(escrow)
				claimantData, _ := json.Marshal(claimant)
				mutations = append(mutations, storage.Mutation{Key: escrowKey, Value: escrowData},
					storage.Mutation{Key: claimantKey, Value: claimantData})
				debitLedger, ledgerErr := e.ledgerMutations(tx, LedgerEntry{ID: hashID(txID + "\x00escrow"), GuildID: guildID,
					UserID: bountyEscrowAccount, Kind: "bounty-award", WalletDelta: -record.Reward,
					WalletBalance: escrow.Balance, BankBalance: escrow.BankBalance, LoanBalance: escrow.LoanBalance,
					CounterpartyID: record.ClaimantID, Reference: bountyID, OccurredAt: now})
				if ledgerErr != nil {
					return nil, ledgerErr
				}
				creditLedger, ledgerErr := e.ledgerMutations(tx, LedgerEntry{ID: hashID(txID + "\x00claimant"), GuildID: guildID,
					UserID: record.ClaimantID, Kind: "bounty-award", WalletDelta: record.Reward,
					WalletBalance: claimant.Balance, BankBalance: claimant.BankBalance, LoanBalance: claimant.LoanBalance,
					CounterpartyID: userID, Reference: bountyID, OccurredAt: now})
				if ledgerErr != nil {
					return nil, ledgerErr
				}
				mutations = append(mutations, debitLedger...)
				mutations = append(mutations, creditLedger...)
				record.State = "approved"
				operationWalletBalance = claimant.Balance
			case "decline":
				if record.CreatorID != userID {
					return nil, ErrBountyNotOwner
				}
				if record.State != "claimed" {
					return nil, ErrBountyNotOpen
				}
				eventClaimantID = record.ClaimantID
				record.State, record.ClaimantID = "open", ""
			case "cancel":
				if record.CreatorID != userID {
					return nil, ErrBountyNotOwner
				}
				if record.State != "open" && record.State != "claimed" {
					return nil, ErrBountyNotOpen
				}
				escrowKey, ownerKey := e.key("account:"+guildID+":"+bountyEscrowAccount), e.key("account:"+guildID+":"+userID)
				var escrow, owner account
				if encoded, found := tx.Get(escrowKey); found && json.Unmarshal(encoded, &escrow) != nil {
					return nil, storage.ErrCorrupt
				}
				if encoded, found := tx.Get(ownerKey); found && json.Unmarshal(encoded, &owner) != nil {
					return nil, storage.ErrCorrupt
				}
				if invalidAccount(escrow) || invalidAccount(owner) || escrow.Balance < record.Reward {
					return nil, storage.ErrCorrupt
				}
				if owner.Balance > math.MaxInt64-record.Reward {
					return nil, ErrOverflow
				}
				escrow.Balance -= record.Reward
				owner.Balance += record.Reward
				escrowData, _ := json.Marshal(escrow)
				ownerData, _ := json.Marshal(owner)
				mutations = append(mutations, storage.Mutation{Key: escrowKey, Value: escrowData}, storage.Mutation{Key: ownerKey, Value: ownerData})
				debitLedger, ledgerErr := e.ledgerMutations(tx, LedgerEntry{ID: hashID(txID + "\x00escrow"), GuildID: guildID,
					UserID: bountyEscrowAccount, Kind: "bounty-release", WalletDelta: -record.Reward, WalletBalance: escrow.Balance,
					BankBalance: escrow.BankBalance, LoanBalance: escrow.LoanBalance, CounterpartyID: userID, Reference: bountyID, OccurredAt: now})
				if ledgerErr != nil {
					return nil, ledgerErr
				}
				creditLedger, ledgerErr := e.ledgerMutations(tx, LedgerEntry{ID: hashID(txID + "\x00owner"), GuildID: guildID,
					UserID: userID, Kind: "bounty-release", WalletDelta: record.Reward, WalletBalance: owner.Balance,
					BankBalance: owner.BankBalance, LoanBalance: owner.LoanBalance, CounterpartyID: bountyEscrowAccount, Reference: bountyID, OccurredAt: now})
				if ledgerErr != nil {
					return nil, ledgerErr
				}
				mutations = append(mutations, debitLedger...)
				mutations = append(mutations, creditLedger...)
				record.State, record.ClaimantID, operationWalletBalance = "cancelled", "", owner.Balance
			}
			record.UpdatedAt = now
			record.Events = append(record.Events, BountyEvent{Action: action, ActorID: userID, At: now, ClaimantID: eventClaimantID})
			result = record.BountyResult
			result.Action, result.DefinitionVersion = action, config.DefinitionVersion
			result.WalletBalance = operationWalletBalance
			recordData, marshalErr := json.Marshal(record)
			if marshalErr != nil {
				return nil, storage.ErrCorrupt
			}
			mutations = append(mutations, storage.Mutation{Key: recordKey, Value: recordData})
			activeKey := e.key("bounty-active:" + guildID + ":" + bountyID)
			if record.State == "approved" || record.State == "cancelled" {
				mutations = append(mutations, storage.Mutation{Key: activeKey, Delete: true})
			}
		}
		receiptData, marshalErr := json.Marshal(persistedBounty{Fingerprint: fingerprint, Result: result})
		if marshalErr != nil {
			return nil, storage.ErrCorrupt
		}
		mutations = append(mutations, storage.Mutation{Key: receiptKey, Value: receiptData})
		return mutations, nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return BountyResult{}, ErrIdempotency
	}
	if err != nil {
		return BountyResult{}, err
	}
	if receipt.Duplicate {
		encoded, found, readErr := e.store.Get(receiptKey)
		if readErr != nil {
			return BountyResult{}, readErr
		}
		if !found {
			return BountyResult{}, storage.ErrCorrupt
		}
		var prior persistedBounty
		if json.Unmarshal(encoded, &prior) != nil || prior.Fingerprint != fingerprint {
			return BountyResult{}, storage.ErrCorrupt
		}
		prior.Result.Duplicate = true
		return prior.Result, nil
	}
	return result, nil
}

// BountyStatus reads one guild-scoped bounty without changing its state.
func (e *Engine) BountyStatus(guildID, bountyID string) (BountyResult, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !validBountyID(bountyID) {
		return BountyResult{}, ErrInvalidRequest
	}
	data, found, err := e.store.Get(e.key("bounty:" + guildID + ":" + bountyID))
	if err != nil {
		return BountyResult{}, err
	}
	if !found {
		return BountyResult{}, ErrBountyNotFound
	}
	var record bountyRecord
	if json.Unmarshal(data, &record) != nil || !validBountyRecord(record, guildID, bountyID) {
		return BountyResult{}, storage.ErrCorrupt
	}
	return record.BountyResult, nil
}

// ListBounties returns the bounded active guild list in stable ID order.
func (e *Engine) ListBounties(guildID, after string, limit int) ([]BountyResult, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || limit < 1 || limit > maxBountyListPageSize || after != "" && !validBountyID(after) {
		return nil, ErrInvalidRequest
	}
	prefix := e.key("bounty-active:" + guildID + ":")
	rows, _, more, err := e.store.Scan(prefix, prefix+after, limit+1)
	if err != nil {
		return nil, err
	}
	if more || len(rows) > limit {
		rows = rows[:limit]
	}
	result := make([]BountyResult, 0, len(rows))
	for _, row := range rows {
		id := strings.TrimPrefix(row.Key, prefix)
		var indexedID string
		if json.Unmarshal(row.Value, &indexedID) != nil || indexedID != id || !validBountyID(id) {
			return nil, storage.ErrCorrupt
		}
		item, err := e.BountyStatus(guildID, id)
		if err != nil || item.State != "open" && item.State != "claimed" {
			return nil, storage.ErrCorrupt
		}
		item.Action = "list"
		result = append(result, item)
	}
	return result, nil
}

func validBountyID(id string) bool {
	if len(id) != 16 {
		return false
	}
	_, err := hex.DecodeString(id)
	return err == nil
}

func validBountyDescription(description string) bool {
	text := strings.TrimSpace(description)
	if text != description || utf8.RuneCountInString(text) < 8 || utf8.RuneCountInString(text) > maxBountyDescription || !utf8.ValidString(text) {
		return false
	}
	for _, r := range text {
		if r < 0x20 && r != '\n' && r != '\t' || r == 0x7f {
			return false
		}
	}
	return true
}

func validBountyRecord(record bountyRecord, guildID, id string) bool {
	r := record.BountyResult
	if r.GuildID != guildID || r.BountyID != id || !safeID.MatchString(r.CreatorID) || !validBountyDescription(r.Description) ||
		r.Reward < 1 || r.Reward > maxBountyReward || r.UpdatedAt.IsZero() || len(record.Events) == 0 || len(record.Events) > maxBountyEvents {
		return false
	}
	switch r.State {
	case "open", "claimed", "approved", "cancelled":
	default:
		return false
	}
	if r.State == "claimed" && (!safeID.MatchString(r.ClaimantID) || r.ClaimantID == r.CreatorID) {
		return false
	}
	if r.State != "claimed" && r.State != "approved" && r.ClaimantID != "" {
		return false
	}
	for _, event := range record.Events {
		if event.Action != "create" && event.Action != "claim" && event.Action != "approve" && event.Action != "decline" && event.Action != "cancel" ||
			!safeID.MatchString(event.ActorID) || event.At.IsZero() || event.ClaimantID != "" && !safeID.MatchString(event.ClaimantID) {
			return false
		}
	}
	return true
}
