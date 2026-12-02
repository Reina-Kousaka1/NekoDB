package economy

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

const maxLedgerPageSize = 19

// MaxLedgerReconciliationEntries bounds the memory and read work of a full
// per-wallet audit. A wallet whose ledger exceeds this limit must be audited
// through a future streaming/offline verifier rather than partially accepted.
const MaxLedgerReconciliationEntries = 100_000

var (
	ErrLedgerMismatch        = errors.New("economy ledger does not match account state")
	ErrLedgerBaselineUnknown = errors.New("account predates the available ledger")
	ErrLedgerAuditLimit      = fmt.Errorf("%w: economy ledger exceeds reconciliation limit", storage.ErrLimit)
)

// Auditor exposes read-only economy integrity checks without constructing a
// reward-capable Engine.
type Auditor struct {
	store *storage.Store
	scope string
}

// NewAuditor creates a read-only wallet auditor. Pass an empty scope for the
// original unscoped layout, or the same applicationID + NUL + namespace value
// used by NewScoped.
func NewAuditor(store *storage.Store, scope string) (*Auditor, error) {
	if store == nil || len(scope) > 256 {
		return nil, ErrInvalidRequest
	}
	if scope != "" {
		scope = hashID(scope)
	}
	return &Auditor{store: store, scope: scope}, nil
}

// ReconcileWallet performs the read-only consistency check for one wallet.
func (a *Auditor) ReconcileWallet(guildID, userID string) (WalletReconciliation, error) {
	if a == nil || a.store == nil {
		return WalletReconciliation{}, ErrInvalidRequest
	}
	engine := Engine{store: a.store, scope: a.scope}
	return engine.ReconcileWallet(guildID, userID)
}

// WalletReconciliation contains only aggregate audit evidence. It does not
// expose individual ledger records or transaction references.
type WalletReconciliation struct {
	GuildID       string
	UserID        string
	LedgerEntries uint64
	WalletBalance int64
	BankBalance   int64
	LoanBalance   int64
	Consistent    bool
}

// ReconcileWallet checks one guild-scoped wallet against its complete ledger
// and sequence counter from a single consistent store view. It verifies every
// sequence from 1 through the persisted counter, the balance chain, and the
// current account. Missing legacy history is reported as an unknown baseline;
// it is never silently treated as a successful reconciliation.
func (e *Engine) ReconcileWallet(guildID, userID string) (WalletReconciliation, error) {
	result := WalletReconciliation{GuildID: guildID, UserID: userID}
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(userID) {
		return WalletReconciliation{}, ErrInvalidRequest
	}
	err := e.store.View(func(tx storage.ReadTx) error {
		var current account
		if encoded, exists := tx.Get(e.key("account:" + guildID + ":" + userID)); exists {
			if json.Unmarshal(encoded, &current) != nil || invalidAccount(current) {
				return storage.ErrCorrupt
			}
		}
		result.WalletBalance = current.Balance
		result.BankBalance = current.BankBalance
		result.LoanBalance = current.LoanBalance

		var latest uint64
		if encoded, exists := tx.Get(e.key("ledger-sequence:" + guildID + ":" + userID)); exists {
			if len(encoded) != 8 {
				return storage.ErrCorrupt
			}
			latest = binary.BigEndian.Uint64(encoded)
		}
		if latest > MaxLedgerReconciliationEntries {
			return ErrLedgerAuditLimit
		}
		prefix := e.key("ledger:" + guildID + ":" + userID + ":")
		entries := make([]LedgerEntry, 0, latest)
		after := ""
		for {
			page, next, more, scanErr := tx.Scan(prefix, after, 1_000)
			if scanErr != nil {
				return scanErr
			}
			for _, row := range page {
				var entry LedgerEntry
				if json.Unmarshal(row.Value, &entry) != nil || entry.GuildID != guildID || entry.UserID != userID ||
					entry.Sequence == 0 || entry.ID == "" || entry.Reference == "" || entry.OccurredAt.IsZero() ||
					entry.WalletBalance < 0 || entry.BankBalance < 0 || !validLedgerKind(entry.Kind) || !validLedgerDetails(entry) ||
					row.Key != ledgerKey(prefix, entry.Sequence) {
					return storage.ErrCorrupt
				}
				if len(entries) == MaxLedgerReconciliationEntries {
					return ErrLedgerAuditLimit
				}
				entries = append(entries, entry)
			}
			if !more {
				break
			}
			if next == "" || next == after {
				return storage.ErrCorrupt
			}
			after = next
		}
		result.LedgerEntries = uint64(len(entries))
		if uint64(len(entries)) != latest {
			if latest == 0 && len(entries) == 0 && (current.Balance != 0 || current.BankBalance != 0 || current.LoanBalance != 0) {
				return ErrLedgerBaselineUnknown
			}
			return storage.ErrCorrupt
		}
		if latest == 0 {
			if current.Balance != 0 || current.BankBalance != 0 || current.LoanBalance != 0 {
				return ErrLedgerBaselineUnknown
			}
			result.Consistent = true
			return nil
		}

		wallet, bank, loan := current.Balance, current.BankBalance, current.LoanBalance
		seenIDs := make(map[string]struct{}, len(entries))
		expectedSequence := latest
		for _, entry := range entries { // Storage order is newest first.
			if entry.Sequence != expectedSequence {
				return storage.ErrCorrupt
			}
			if _, duplicate := seenIDs[entry.ID]; duplicate {
				return storage.ErrCorrupt
			}
			seenIDs[entry.ID] = struct{}{}
			if entry.WalletBalance != wallet || entry.BankBalance != bank || entry.LoanBalance != loan {
				return ErrLedgerMismatch
			}
			var ok bool
			wallet, ok = previousBalance(entry.WalletBalance, entry.WalletDelta)
			if !ok {
				return storage.ErrCorrupt
			}
			bank, ok = previousBalance(entry.BankBalance, entry.BankDelta)
			if !ok {
				return storage.ErrCorrupt
			}
			loan, ok = previousBalance(entry.LoanBalance, entry.LoanDelta)
			if !ok {
				return storage.ErrCorrupt
			}
			expectedSequence--
		}
		if expectedSequence != 0 || wallet < 0 || bank < 0 || loan < 0 {
			return storage.ErrCorrupt
		}
		if wallet != 0 || bank != 0 || loan != 0 {
			return ErrLedgerBaselineUnknown
		}
		result.Consistent = true
		return nil
	})
	if err != nil {
		return result, err
	}
	return result, nil
}

func previousBalance(balance, delta int64) (int64, bool) {
	if delta > 0 && balance < delta {
		return 0, false
	}
	if delta < 0 && balance > math.MaxInt64+delta {
		return 0, false
	}
	previous := balance - delta
	return previous, previous >= 0
}

// LedgerEntry is one wallet's durable view of a committed virtual-currency
// operation. Transfers produce one balanced entry for each participant.
type LedgerEntry struct {
	Sequence       uint64    `json:"sequence"`
	ID             string    `json:"id"`
	GuildID        string    `json:"guild_id"`
	UserID         string    `json:"user_id"`
	Kind           string    `json:"kind"`
	WalletDelta    int64     `json:"wallet_delta"`
	BankDelta      int64     `json:"bank_delta,omitempty"`
	LoanDelta      int64     `json:"loan_delta,omitempty"`
	WalletBalance  int64     `json:"wallet_balance"`
	BankBalance    int64     `json:"bank_balance"`
	LoanBalance    int64     `json:"loan_balance,omitempty"`
	CounterpartyID string    `json:"counterparty_id,omitempty"`
	AssetID        string    `json:"asset_id,omitempty"`
	Shares         int64     `json:"shares,omitempty"`
	ActorID        string    `json:"actor_id,omitempty"`
	Reason         string    `json:"reason,omitempty"`
	Reference      string    `json:"reference"`
	OccurredAt     time.Time `json:"occurred_at"`
}

// LedgerPage returns a bounded, newest-first page for exactly one guild wallet.
// The opaque cursor is the last returned storage key; newly appended entries
// sort before it and therefore do not shift subsequent pages.
func (e *Engine) LedgerPage(guildID, userID, cursor string, limit int) ([]LedgerEntry, string, bool, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(userID) ||
		limit < 1 || limit > maxLedgerPageSize {
		return nil, "", false, ErrInvalidRequest
	}
	prefix := e.key("ledger:" + guildID + ":" + userID + ":")
	if cursor != "" {
		if !strings.HasPrefix(cursor, prefix) || len(cursor) != len(prefix)+20 {
			return nil, "", false, ErrInvalidRequest
		}
		if _, err := strconv.ParseUint(cursor[len(prefix):], 10, 64); err != nil {
			return nil, "", false, ErrInvalidRequest
		}
	}
	rows, _, scanMore, err := e.store.Scan(prefix, cursor, limit+1)
	if err != nil {
		return nil, "", false, err
	}
	more := scanMore || len(rows) > limit
	if len(rows) > limit {
		rows = rows[:limit]
	}
	entries := make([]LedgerEntry, len(rows))
	for i, row := range rows {
		var entry LedgerEntry
		if json.Unmarshal(row.Value, &entry) != nil || entry.GuildID != guildID || entry.UserID != userID ||
			entry.Sequence == 0 || entry.ID == "" || entry.Reference == "" || entry.OccurredAt.IsZero() ||
			entry.WalletBalance < 0 || entry.BankBalance < 0 || !validLedgerKind(entry.Kind) || !validLedgerDetails(entry) ||
			row.Key != ledgerKey(prefix, entry.Sequence) {
			return nil, "", false, storage.ErrCorrupt
		}
		entries[i] = entry
	}
	next := ""
	if more && len(rows) > 0 {
		next = rows[len(rows)-1].Key
	}
	return entries, next, more, nil
}

func (e *Engine) ledgerMutations(tx storage.ReadTx, entry LedgerEntry) ([]storage.Mutation, error) {
	if e == nil || !safeID.MatchString(entry.GuildID) || !safeID.MatchString(entry.UserID) ||
		entry.ID == "" || entry.Reference == "" || entry.OccurredAt.IsZero() || !validLedgerKind(entry.Kind) || !validLedgerDetails(entry) ||
		entry.WalletBalance < 0 || entry.BankBalance < 0 {
		return nil, ErrInvalidRequest
	}
	counterKey := e.key("ledger-sequence:" + entry.GuildID + ":" + entry.UserID)
	var sequence uint64
	if encoded, exists := tx.Get(counterKey); exists {
		if len(encoded) != 8 {
			return nil, storage.ErrCorrupt
		}
		sequence = binary.BigEndian.Uint64(encoded)
	}
	if sequence == math.MaxUint64 {
		return nil, ErrOverflow
	}
	sequence++
	entry.Sequence = sequence
	encoded, err := json.Marshal(entry)
	if err != nil {
		return nil, storage.ErrCorrupt
	}
	var counter [8]byte
	binary.BigEndian.PutUint64(counter[:], sequence)
	prefix := e.key("ledger:" + entry.GuildID + ":" + entry.UserID + ":")
	return []storage.Mutation{{Key: counterKey, Value: counter[:]},
		{Key: ledgerKey(prefix, sequence), Value: encoded}}, nil
}

func ledgerKey(prefix string, sequence uint64) string {
	return prefix + fmt.Sprintf("%020d", math.MaxUint64-sequence)
}

func validLedgerKind(kind string) bool {
	switch kind {
	case "daily", "reward", "career", "purchase", "refund", "transfer", "robbery", "bank", "slots", "coinflip", "rockpaperscissors", "adjustment",
		"stock-buy", "stock-sell", "stock-dividend", "crypto-buy", "crypto-sell",
		"market-list", "market-cancel", "market-buy", "market-sale", "loan-borrow", "loan-repay", "work-upgrade",
		"bounty-escrow", "bounty-award", "bounty-release", "giveaway-escrow", "giveaway-award", "giveaway-release", "company-found", "company-revenue", "company-upgrade",
		"property-purchase", "property-income", "mining-rig-buy", "mining-electricity", "achievement-reward":
		return true
	default:
		return false
	}
}

func validLedgerDetails(entry LedgerEntry) bool {
	if entry.Kind == "loan-borrow" || entry.Kind == "loan-repay" {
		return entry.LoanDelta != 0 && entry.LoanBalance >= 0 && entry.AssetID == "" && entry.Shares == 0 &&
			entry.ActorID == "" && entry.Reason == "" &&
			(entry.Kind != "loan-borrow" || (entry.LoanDelta > 0 && entry.WalletDelta > 0 && entry.LoanDelta >= entry.WalletDelta)) &&
			(entry.Kind != "loan-repay" || (entry.LoanDelta < 0 && entry.WalletDelta == entry.LoanDelta))
	}
	if entry.LoanDelta != 0 || entry.LoanBalance != 0 {
		return false
	}
	if entry.Kind == "stock-buy" || entry.Kind == "stock-sell" || entry.Kind == "crypto-buy" || entry.Kind == "crypto-sell" {
		return stockAssetID.MatchString(entry.AssetID) && entry.Shares > 0 && entry.Shares <= maxMarketShareCount &&
			entry.ActorID == "" && entry.Reason == ""
	}
	if entry.AssetID != "" || entry.Shares != 0 {
		return false
	}
	if entry.Kind == "adjustment" {
		return safeID.MatchString(entry.ActorID) && entry.Reason != "" && len(entry.Reason) <= 256 &&
			utf8.ValidString(entry.Reason) && strings.TrimSpace(entry.Reason) == entry.Reason &&
			strings.IndexFunc(entry.Reason, unicode.IsControl) < 0
	}
	return entry.ActorID == "" && entry.Reason == ""
}
