package economy

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

const maxCryptoAssets = 16
const maxCryptoUnits = int64(1_000_000_000)

var (
	ErrCryptoInsufficientUnits = errors.New("virtual cryptocurrency holdings are insufficient")
	cryptoAssetID              = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,31}$`)
)

// CryptoDefinition defines a virtual token with a fixed, operator-configured
// exchange rate. It does not represent a real cryptocurrency or price feed.
type CryptoDefinition struct {
	ID             string `json:"id"`
	Name           string `json:"name"`
	PriceNekoCoins int64  `json:"price_nekocoins"`
}

// CryptoHolding is one member's guild-scoped balance of a virtual token.
type CryptoHolding struct {
	AssetID string `json:"asset_id"`
	Name    string `json:"name"`
	Units   int64  `json:"units"`
}

// CryptoQuote describes an operator-configured virtual exchange rate.
type CryptoQuote struct {
	AssetID        string `json:"asset_id"`
	Name           string `json:"name"`
	PriceNekoCoins int64  `json:"price_nekocoins"`
}

// CryptoResult is a bounded result for a virtual market action.
type CryptoResult struct {
	Action            string          `json:"action"`
	GuildID           string          `json:"guild_id"`
	UserID            string          `json:"user_id"`
	AssetID           string          `json:"asset_id,omitempty"`
	Units             int64           `json:"units,omitempty"`
	UnitPrice         int64           `json:"unit_price_nekocoins,omitempty"`
	Total             int64           `json:"total_nekocoins,omitempty"`
	NekoCoinBalance   int64           `json:"nekocoins_balance,omitempty"`
	Holding           int64           `json:"holding_units,omitempty"`
	Holdings          []CryptoHolding `json:"holdings,omitempty"`
	Quotes            []CryptoQuote   `json:"quotes,omitempty"`
	TransactedAt      time.Time       `json:"transacted_at"`
	DefinitionVersion uint64          `json:"definition_version,omitempty"`
	Duplicate         bool            `json:"-"`
}

type cryptoPosition struct {
	AssetID string `json:"asset_id"`
	Units   int64  `json:"units"`
}

type persistedCryptoResult struct {
	Fingerprint string       `json:"fingerprint"`
	Result      CryptoResult `json:"result"`
}

// CryptoMarket performs a guild-isolated virtual token read or trade. The
// configured exchange rate is fixed until an operator publishes a new
// definition; NekoCoins remain the sole wallet currency.
func (e *Engine) CryptoMarket(guildID, userID, action, assetID string, units int64,
	assets []CryptoDefinition, requestID string, definitionVersion uint64) (CryptoResult, error) {
	mutating := action == "buy" || action == "sell"
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(userID) ||
		(mutating && !safeID.MatchString(requestID)) || (!mutating && requestID != "" && !safeID.MatchString(requestID)) ||
		!ValidateCryptoDefinitions(assets) {
		return CryptoResult{}, ErrInvalidRequest
	}
	assets = append([]CryptoDefinition(nil), assets...)
	sort.Slice(assets, func(i, j int) bool { return assets[i].ID < assets[j].ID })
	assetIndex := -1
	for i := range assets {
		if assets[i].ID == assetID {
			assetIndex = i
			break
		}
	}
	switch action {
	case "market", "wallet":
		if assetID != "" || units != 0 {
			return CryptoResult{}, ErrInvalidRequest
		}
	case "buy", "sell":
		if assetIndex < 0 || units < 1 || units > maxCryptoUnits {
			return CryptoResult{}, ErrInvalidRequest
		}
	default:
		return CryptoResult{}, ErrInvalidRequest
	}
	now := e.now().UTC().Truncate(time.Millisecond)
	if now.UnixMilli() <= 0 {
		return CryptoResult{}, ErrInvalidRequest
	}
	if action == "market" {
		result := CryptoResult{Action: action, GuildID: guildID, UserID: userID, TransactedAt: now, DefinitionVersion: definitionVersion}
		for _, asset := range assets {
			result.Quotes = append(result.Quotes, CryptoQuote{AssetID: asset.ID, Name: asset.Name, PriceNekoCoins: asset.PriceNekoCoins})
		}
		return result, nil
	}
	if action == "wallet" {
		return e.cryptoWallet(guildID, userID, assets, now, definitionVersion)
	}
	txID := "crypto-market:" + hashID(e.scope+"\x00"+guildID+"\x00"+userID+"\x00"+requestID)
	definitionBytes, err := json.Marshal(assets)
	if err != nil {
		return CryptoResult{}, ErrInvalidRequest
	}
	fingerprintBytes := []byte(strings.Join([]string{"crypto-market:v1", e.scope, guildID, userID, action, assetID,
		strconv.FormatInt(units, 10), strconv.FormatUint(definitionVersion, 10), string(definitionBytes)}, "\x00"))
	digest := sha256.Sum256(fingerprintBytes)
	fingerprint := hex.EncodeToString(digest[:])
	receiptKey := e.key("crypto-market-receipt:" + hashID(txID))
	var result CryptoResult
	receipt, err := e.store.Transact(txID, fingerprint, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		mutations := make([]storage.Mutation, 0, len(assets)+4)
		result = CryptoResult{Action: action, GuildID: guildID, UserID: userID, AssetID: assetID, Units: units,
			TransactedAt: now, DefinitionVersion: definitionVersion}
		accountKey := e.key("account:" + guildID + ":" + userID)
		var accountState account
		if encoded, found := tx.Get(accountKey); found && json.Unmarshal(encoded, &accountState) != nil {
			return nil, storage.ErrCorrupt
		}
		if invalidAccount(accountState) {
			return nil, storage.ErrCorrupt
		}
		result.NekoCoinBalance = accountState.Balance
		prefix := e.key("crypto-position:" + guildID + ":" + userID + ":")
		definition := assets[assetIndex]
		result.UnitPrice = definition.PriceNekoCoins
		if units > math.MaxInt64/result.UnitPrice {
			return nil, ErrOverflow
		}
		result.Total = definition.PriceNekoCoins * units
		positionKey := prefix + hashID(assetID)
		var position cryptoPosition
		if encoded, found := tx.Get(positionKey); found && (json.Unmarshal(encoded, &position) != nil ||
			position.AssetID != assetID || position.Units <= 0 || position.Units > maxCryptoUnits) {
			return nil, storage.ErrCorrupt
		}
		walletDelta, ledgerKind := -result.Total, "crypto-buy"
		if action == "buy" {
			if accountState.Balance < result.Total {
				return nil, ErrInsufficient
			}
			if position.Units == 0 {
				rows, _, more, scanErr := tx.Scan(prefix, "", maxCryptoAssets+1)
				if scanErr != nil || more || len(rows) >= maxCryptoAssets {
					return nil, storage.ErrLimit
				}
			}
			if position.Units > maxCryptoUnits-units {
				return nil, ErrOverflow
			}
			position.AssetID, position.Units = assetID, position.Units+units
			accountState.Balance -= result.Total
		} else {
			if position.Units < units {
				return nil, ErrCryptoInsufficientUnits
			}
			if accountState.Balance > math.MaxInt64-result.Total {
				return nil, ErrOverflow
			}
			position.Units -= units
			accountState.Balance += result.Total
			walletDelta, ledgerKind = result.Total, "crypto-sell"
		}
		accountBytes, marshalErr := json.Marshal(accountState)
		if marshalErr != nil {
			return nil, storage.ErrCorrupt
		}
		mutations = append(mutations, storage.Mutation{Key: accountKey, Value: accountBytes})
		if position.Units == 0 {
			mutations = append(mutations, storage.Mutation{Key: positionKey, Delete: true})
		} else {
			positionBytes, marshalErr := json.Marshal(position)
			if marshalErr != nil {
				return nil, storage.ErrCorrupt
			}
			mutations = append(mutations, storage.Mutation{Key: positionKey, Value: positionBytes})
		}
		ledger, ledgerErr := e.ledgerMutations(tx, LedgerEntry{ID: hashID(txID), GuildID: guildID, UserID: userID,
			Kind: ledgerKind, WalletDelta: walletDelta, WalletBalance: accountState.Balance, BankBalance: accountState.BankBalance,
			AssetID: assetID, Shares: units, Reference: hashID(txID), OccurredAt: now})
		if ledgerErr != nil {
			return nil, ledgerErr
		}
		mutations = append(mutations, ledger...)
		result.NekoCoinBalance, result.Holding = accountState.Balance, position.Units
		resultBytes, marshalErr := json.Marshal(persistedCryptoResult{Fingerprint: fingerprint, Result: result})
		if marshalErr != nil {
			return nil, storage.ErrCorrupt
		}
		mutations = append(mutations, storage.Mutation{Key: receiptKey, Value: resultBytes})
		return mutations, nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return CryptoResult{}, ErrIdempotency
	}
	if err != nil {
		return CryptoResult{}, err
	}
	if receipt.Duplicate {
		encoded, found, readErr := e.store.Get(receiptKey)
		if readErr != nil || !found {
			if readErr != nil {
				return CryptoResult{}, readErr
			}
			return CryptoResult{}, storage.ErrCorrupt
		}
		var saved persistedCryptoResult
		if json.Unmarshal(encoded, &saved) != nil || saved.Fingerprint != fingerprint || saved.Result.Action != action ||
			saved.Result.GuildID != guildID || saved.Result.UserID != userID {
			return CryptoResult{}, storage.ErrCorrupt
		}
		saved.Result.Duplicate = true
		return saved.Result, nil
	}
	return result, nil
}

func (e *Engine) cryptoWallet(guildID, userID string, assets []CryptoDefinition, now time.Time, version uint64) (CryptoResult, error) {
	result := CryptoResult{Action: "wallet", GuildID: guildID, UserID: userID, TransactedAt: now, DefinitionVersion: version}
	err := e.store.View(func(tx storage.ReadTx) error {
		var current account
		if encoded, found := tx.Get(e.key("account:" + guildID + ":" + userID)); found && json.Unmarshal(encoded, &current) != nil {
			return storage.ErrCorrupt
		}
		if invalidAccount(current) {
			return storage.ErrCorrupt
		}
		result.NekoCoinBalance = current.Balance
		prefix := e.key("crypto-position:" + guildID + ":" + userID + ":")
		rows, _, more, err := tx.Scan(prefix, "", maxCryptoAssets+1)
		if err != nil || more || len(rows) > maxCryptoAssets {
			return storage.ErrCorrupt
		}
		for _, row := range rows {
			var position cryptoPosition
			if json.Unmarshal(row.Value, &position) != nil || position.Units <= 0 || position.Units > maxCryptoUnits ||
				row.Key != prefix+hashID(position.AssetID) {
				return storage.ErrCorrupt
			}
			definition, found := findCryptoDefinition(assets, position.AssetID)
			if !found {
				return storage.ErrCorrupt
			}
			result.Holdings = append(result.Holdings, CryptoHolding{AssetID: position.AssetID, Name: definition.Name, Units: position.Units})
		}
		sort.Slice(result.Holdings, func(i, j int) bool { return result.Holdings[i].AssetID < result.Holdings[j].AssetID })
		return nil
	})
	if err != nil {
		return CryptoResult{}, err
	}
	return result, nil
}

// ValidateCryptoDefinitions validates a bounded, server-owned virtual-token catalog.
func ValidateCryptoDefinitions(assets []CryptoDefinition) bool {
	if len(assets) == 0 || len(assets) > maxCryptoAssets {
		return false
	}
	seen := make(map[string]struct{}, len(assets))
	for _, asset := range assets {
		if !cryptoAssetID.MatchString(asset.ID) || !validProductName(asset.Name) || asset.PriceNekoCoins < 1 || asset.PriceNekoCoins > 1_000_000_000 {
			return false
		}
		if _, found := seen[asset.ID]; found {
			return false
		}
		seen[asset.ID] = struct{}{}
	}
	return true
}

func findCryptoDefinition(assets []CryptoDefinition, id string) (CryptoDefinition, bool) {
	for _, asset := range assets {
		if asset.ID == id {
			return asset, true
		}
	}
	return CryptoDefinition{}, false
}
