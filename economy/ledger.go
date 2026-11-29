package economy

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

const maxLedgerPageSize = 19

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
	WalletBalance  int64     `json:"wallet_balance"`
	BankBalance    int64     `json:"bank_balance"`
	CounterpartyID string    `json:"counterparty_id,omitempty"`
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
			entry.WalletBalance < 0 || entry.BankBalance < 0 || !validLedgerKind(entry.Kind) ||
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
		entry.ID == "" || entry.Reference == "" || entry.OccurredAt.IsZero() || !validLedgerKind(entry.Kind) ||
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
	case "daily", "reward", "purchase", "refund", "transfer", "bank":
		return true
	default:
		return false
	}
}
