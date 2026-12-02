package economy

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

// LoanConfig is the guild-scoped, operator-provisioned limit and one-time
// flat interest rate for a virtual NekoCoin loan.
type LoanConfig struct {
	MaxPrincipal      int64
	InterestBPS       uint16
	DefinitionVersion uint64
}

type persistedLoan struct {
	Fingerprint string     `json:"fingerprint"`
	Result      LoanResult `json:"result"`
}

// LoanStatus returns a consistent current wallet and debt view without
// changing state or recording a transaction.
func (e *Engine) LoanStatus(guildID, userID string) (LoanResult, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(userID) {
		return LoanResult{}, ErrInvalidRequest
	}
	var result LoanResult
	err := e.store.View(func(tx storage.ReadTx) error {
		var current account
		if encoded, found := tx.Get(e.key("account:" + guildID + ":" + userID)); found {
			if json.Unmarshal(encoded, &current) != nil || invalidAccount(current) {
				return storage.ErrCorrupt
			}
		}
		result = LoanResult{Action: "status", GuildID: guildID, UserID: userID,
			DebtBalance: current.LoanBalance, WalletBalance: current.Balance}
		return nil
	})
	return result, err
}

// Loan executes a guild-scoped borrow or repayment. The account, receipt,
// transaction history, and wallet ledger entry share one WAL commit.
func (e *Engine) Loan(action, guildID, userID string, amount int64, config LoanConfig,
	requestID string) (LoanResult, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(userID) ||
		!safeID.MatchString(requestID) || config.MaxPrincipal <= 0 || config.InterestBPS > 10_000 ||
		config.DefinitionVersion == 0 || amount <= 0 || amount > config.MaxPrincipal ||
		(action != "borrow" && action != "repay") {
		return LoanResult{}, ErrInvalidRequest
	}
	txID := "loan:" + hashID(e.scope+"\x00"+guildID+"\x00"+userID+"\x00"+requestID)
	fingerprintBytes, _ := json.Marshal(struct {
		Version uint64     `json:"version"`
		Scope   string     `json:"scope"`
		Guild   string     `json:"guild"`
		User    string     `json:"user"`
		Action  string     `json:"action"`
		Amount  int64      `json:"amount"`
		Config  LoanConfig `json:"config"`
	}{1, e.scope, guildID, userID, action, amount, config})
	digest := sha256.Sum256(fingerprintBytes)
	fingerprint := hex.EncodeToString(digest[:])
	receiptKey := e.key("loan-receipt:" + hashID(txID))
	historyKey := e.key("loan-history:" + hashID(txID))
	accountKey := e.key("account:" + guildID + ":" + userID)
	now := e.now().UTC().Truncate(time.Millisecond)
	if now.UnixMilli() <= 0 {
		return LoanResult{}, ErrInvalidRequest
	}
	var result LoanResult
	receipt, err := e.store.Transact(txID, fingerprint, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		var current account
		if encoded, exists := tx.Get(accountKey); exists && json.Unmarshal(encoded, &current) != nil {
			return nil, storage.ErrCorrupt
		}
		if invalidAccount(current) {
			return nil, storage.ErrCorrupt
		}
		loanDelta, walletDelta := int64(0), int64(0)
		kind, fee := "loan-borrow", int64(0)
		switch action {
		case "borrow":
			if current.LoanBalance != 0 {
				return nil, ErrLoanOutstanding
			}
			if config.InterestBPS != 0 && amount > math.MaxInt64/int64(config.InterestBPS) {
				return nil, ErrOverflow
			}
			if config.InterestBPS != 0 {
				product := amount * int64(config.InterestBPS)
				fee = product / 10_000
				if product%10_000 != 0 {
					fee++
				}
			}
			if amount > math.MaxInt64-fee || current.Balance > math.MaxInt64-amount {
				return nil, ErrOverflow
			}
			loanDelta, walletDelta = amount+fee, amount
			current.LoanBalance += loanDelta
			current.Balance += walletDelta
		case "repay":
			kind = "loan-repay"
			if current.LoanBalance == 0 || amount > current.LoanBalance {
				return nil, ErrLoanNoDebt
			}
			if current.Balance < amount {
				return nil, ErrInsufficient
			}
			loanDelta, walletDelta = -amount, -amount
			current.LoanBalance -= amount
			current.Balance -= amount
		}
		result = LoanResult{Action: action, GuildID: guildID, UserID: userID, Amount: amount, Fee: fee,
			DebtBalance: current.LoanBalance, WalletBalance: current.Balance, TransactedAt: now,
			DefinitionVersion: config.DefinitionVersion}
		accountData, marshalErr := json.Marshal(current)
		if marshalErr != nil {
			return nil, storage.ErrCorrupt
		}
		receiptData, marshalErr := json.Marshal(persistedLoan{Fingerprint: fingerprint, Result: result})
		if marshalErr != nil {
			return nil, storage.ErrCorrupt
		}
		ledger, ledgerErr := e.ledgerMutations(tx, LedgerEntry{ID: hashID(txID), GuildID: guildID, UserID: userID,
			Kind: kind, WalletDelta: walletDelta, LoanDelta: loanDelta, WalletBalance: current.Balance,
			BankBalance: current.BankBalance, LoanBalance: current.LoanBalance, Reference: hashID(txID), OccurredAt: now})
		if ledgerErr != nil {
			return nil, ledgerErr
		}
		mutations := []storage.Mutation{{Key: accountKey, Value: accountData}, {Key: receiptKey, Value: receiptData},
			{Key: historyKey, Value: receiptData}}
		return append(mutations, ledger...), nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return LoanResult{}, ErrIdempotency
	}
	if err != nil {
		return LoanResult{}, err
	}
	if receipt.Duplicate {
		encoded, found, readErr := e.store.Get(receiptKey)
		if readErr != nil {
			return LoanResult{}, readErr
		}
		if !found {
			return LoanResult{}, storage.ErrCorrupt
		}
		var prior persistedLoan
		if json.Unmarshal(encoded, &prior) != nil || prior.Fingerprint != fingerprint {
			return LoanResult{}, storage.ErrCorrupt
		}
		prior.Result.Duplicate = true
		return prior.Result, nil
	}
	return result, nil
}
