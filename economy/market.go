package economy

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"math/big"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

const (
	maxMarketAssets       = 16
	maxMarketShareCount   = int64(1_000_000_000)
	maxMarketSharePrice   = int64(1_000_000_000)
	maxMarketDailyMoveBPS = int64(2_000)
	maxMarketDividendBPS  = uint16(1_000)
)

var (
	ErrMarketInsufficientShares = errors.New("investment share balance is insufficient")
	ErrMarketClockRegression    = errors.New("market clock moved behind its committed UTC day")
	ErrDividendAlreadyClaimed   = errors.New("daily market dividend was already claimed")
	ErrNoDividend               = errors.New("portfolio has no configured dividend")
	stockAssetID                = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,31}$`)
)

// StockDefinition configures one entirely virtual NekoCoin market asset.
// Prices move once per UTC day by a cryptographically selected, bounded
// percentage. Definitions are server-owned and never represent real securities.
type StockDefinition struct {
	ID              string `json:"id"`
	Name            string `json:"name"`
	InitialPrice    int64  `json:"initial_price"`
	MinimumPrice    int64  `json:"minimum_price"`
	MaximumPrice    int64  `json:"maximum_price"`
	MaxDailyMoveBPS int64  `json:"max_daily_move_bps"`
	DividendBPS     uint16 `json:"dividend_bps,omitempty"`
}

// StockQuote is one guild-scoped virtual market price.
type StockQuote struct {
	AssetID string    `json:"asset_id"`
	Name    string    `json:"name"`
	Price   int64     `json:"price"`
	AsOf    time.Time `json:"as_of"`
	Change  int64     `json:"change"`
	GuildID string    `json:"guild_id"`
}

// StockPosition is a member's number of shares in one guild.
type StockPosition struct {
	AssetID string `json:"asset_id"`
	Name    string `json:"name"`
	Shares  int64  `json:"shares"`
}

// StockResult is the durable result of a quote, portfolio read, or trade.
type StockResult struct {
	Action            string          `json:"action"`
	GuildID           string          `json:"guild_id"`
	UserID            string          `json:"user_id"`
	AssetID           string          `json:"asset_id,omitempty"`
	Shares            int64           `json:"shares,omitempty"`
	UnitPrice         int64           `json:"unit_price,omitempty"`
	Total             int64           `json:"total,omitempty"`
	Balance           int64           `json:"balance,omitempty"`
	Position          int64           `json:"position,omitempty"`
	Dividend          int64           `json:"dividend,omitempty"`
	DividendDay       string          `json:"dividend_day,omitempty"`
	Quotes            []StockQuote    `json:"quotes,omitempty"`
	Portfolio         []StockPosition `json:"portfolio,omitempty"`
	TransactedAt      time.Time       `json:"transacted_at"`
	DefinitionVersion uint64          `json:"definition_version,omitempty"`
	Duplicate         bool            `json:"-"`
}

type stockPriceRecord struct {
	AssetID string    `json:"asset_id"`
	Price   int64     `json:"price"`
	Day     string    `json:"day"`
	AsOf    time.Time `json:"as_of"`
}

type stockPositionRecord struct {
	AssetID string `json:"asset_id"`
	Shares  int64  `json:"shares"`
}

type persistedStockResult struct {
	Fingerprint string      `json:"fingerprint"`
	Result      StockResult `json:"result"`
}

// StockMarket executes guild-isolated stock operations using the wallet and
// ledger already owned by NekoDB. action is quote, portfolio, buy, sell, or
// dividend. Quotes, trades, and dividend payouts share one UTC daily tick; the
// tick and mutation commit in the same durable transaction.
func (e *Engine) StockMarket(guildID, userID, action, assetID string, shares int64,
	assets []StockDefinition, requestID string, definitionVersion uint64) (StockResult, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(userID) ||
		!safeID.MatchString(requestID) || !ValidateStockDefinitions(assets) {
		return StockResult{}, ErrInvalidRequest
	}
	assets = append([]StockDefinition(nil), assets...)
	sort.Slice(assets, func(i, j int) bool { return assets[i].ID < assets[j].ID })
	assetIndex := -1
	for i := range assets {
		if assets[i].ID == assetID {
			assetIndex = i
			break
		}
	}
	switch action {
	case "quote", "portfolio", "dividend":
		if assetID != "" || shares != 0 {
			return StockResult{}, ErrInvalidRequest
		}
	case "buy", "sell":
		if assetIndex < 0 || shares < 1 || shares > maxMarketShareCount {
			return StockResult{}, ErrInvalidRequest
		}
	default:
		return StockResult{}, ErrInvalidRequest
	}
	now := e.now().UTC().Truncate(time.Millisecond)
	if now.UnixMilli() <= 0 {
		return StockResult{}, ErrInvalidRequest
	}
	day := now.Format("2006-01-02")
	txID := "stock-market:" + hashID(e.scope+"\x00"+guildID+"\x00"+userID+"\x00"+requestID)
	definitionBytes, err := json.Marshal(assets)
	if err != nil {
		return StockResult{}, ErrInvalidRequest
	}
	fingerprintBytes := []byte(strings.Join([]string{"stock-market:v1", e.scope, guildID, userID, action, assetID,
		strconv.FormatInt(shares, 10), strconv.FormatUint(definitionVersion, 10), string(definitionBytes)}, "\x00"))
	fingerprintDigest := sha256.Sum256(fingerprintBytes)
	fingerprint := hex.EncodeToString(fingerprintDigest[:])
	receiptKey := e.key("stock-market-receipt:" + hashID(txID))
	var result StockResult
	receipt, err := e.store.Transact(txID, fingerprint, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		var mutations []storage.Mutation
		result = StockResult{Action: action, GuildID: guildID, UserID: userID, AssetID: assetID, Shares: shares,
			TransactedAt: now, DefinitionVersion: definitionVersion}
		quotes := make([]StockQuote, len(assets))
		priceByID := make(map[string]int64, len(assets))
		for i, definition := range assets {
			key := e.key("stock-price:" + guildID + ":" + definition.ID)
			var state stockPriceRecord
			encoded, found := tx.Get(key)
			if found && (json.Unmarshal(encoded, &state) != nil || state.AssetID != definition.ID ||
				state.Price < definition.MinimumPrice || state.Price > definition.MaximumPrice ||
				state.Day == "" || state.AsOf.IsZero() || state.AsOf.UTC().Format("2006-01-02") != state.Day) {
				return nil, storage.ErrCorrupt
			}
			if found && state.Day > day {
				return nil, ErrMarketClockRegression
			}
			previousPrice := state.Price
			if !found {
				state = stockPriceRecord{AssetID: definition.ID, Price: definition.InitialPrice, Day: day, AsOf: now}
				previousPrice = definition.InitialPrice
				stateBytes, marshalErr := json.Marshal(state)
				if marshalErr != nil {
					return nil, storage.ErrCorrupt
				}
				mutations = append(mutations, storage.Mutation{Key: key, Value: stateBytes})
			} else if state.Day != day {
				draw, drawErr := e.marketDraw(definition.MaxDailyMoveBPS * 2)
				if drawErr != nil || draw > definition.MaxDailyMoveBPS*2 {
					return nil, ErrInvalidRequest
				}
				movement := draw - definition.MaxDailyMoveBPS
				base := state.Price
				if base == 0 {
					base = definition.InitialPrice
				}
				price, ok := scaledPrice(base, 10_000+movement)
				if !ok {
					return nil, ErrOverflow
				}
				if price < definition.MinimumPrice {
					price = definition.MinimumPrice
				}
				if price > definition.MaximumPrice {
					price = definition.MaximumPrice
				}
				state.Price, state.Day, state.AsOf = price, day, now
				stateBytes, marshalErr := json.Marshal(state)
				if marshalErr != nil {
					return nil, storage.ErrCorrupt
				}
				mutations = append(mutations, storage.Mutation{Key: key, Value: stateBytes})
			}
			quotes[i] = StockQuote{AssetID: definition.ID, Name: definition.Name, Price: state.Price,
				AsOf: state.AsOf, Change: state.Price - previousPrice, GuildID: guildID}
			priceByID[definition.ID] = state.Price
		}
		result.Quotes = quotes
		switch action {
		case "quote":
		case "portfolio":
			prefix := e.key("stock-position:" + guildID + ":" + userID + ":")
			rows, _, more, scanErr := tx.Scan(prefix, "", maxMarketAssets+1)
			if scanErr != nil || more || len(rows) > maxMarketAssets {
				return nil, storage.ErrCorrupt
			}
			for _, row := range rows {
				var position stockPositionRecord
				if json.Unmarshal(row.Value, &position) != nil || position.Shares <= 0 ||
					row.Key != prefix+hashID(position.AssetID) {
					return nil, storage.ErrCorrupt
				}
				definition, ok := findStockDefinition(assets, position.AssetID)
				if !ok {
					return nil, storage.ErrCorrupt
				}
				result.Portfolio = append(result.Portfolio, StockPosition{AssetID: position.AssetID, Name: definition.Name, Shares: position.Shares})
			}
		case "dividend":
			lastKey := e.key("stock-dividend-last:" + guildID + ":" + userID)
			if encoded, found := tx.Get(lastKey); found {
				var last struct {
					Day string `json:"day"`
				}
				if json.Unmarshal(encoded, &last) != nil {
					return nil, storage.ErrCorrupt
				}
				parsedDay, parseErr := time.Parse("2006-01-02", last.Day)
				if parseErr != nil || parsedDay.Format("2006-01-02") != last.Day {
					return nil, storage.ErrCorrupt
				}
				if last.Day > day {
					return nil, ErrMarketClockRegression
				}
				if last.Day == day {
					return nil, ErrDividendAlreadyClaimed
				}
			}
			prefix := e.key("stock-position:" + guildID + ":" + userID + ":")
			rows, _, more, scanErr := tx.Scan(prefix, "", maxMarketAssets+1)
			if scanErr != nil || more || len(rows) > maxMarketAssets {
				return nil, storage.ErrCorrupt
			}
			for _, row := range rows {
				var position stockPositionRecord
				if json.Unmarshal(row.Value, &position) != nil || position.Shares <= 0 ||
					row.Key != prefix+hashID(position.AssetID) {
					return nil, storage.ErrCorrupt
				}
				definition, ok := findStockDefinition(assets, position.AssetID)
				if !ok {
					return nil, storage.ErrCorrupt
				}
				if definition.DividendBPS == 0 {
					continue
				}
				price := priceByID[position.AssetID]
				if price > math.MaxInt64/position.Shares {
					return nil, ErrOverflow
				}
				value := price * position.Shares
				payout := value/10_000*int64(definition.DividendBPS) +
					value%10_000*int64(definition.DividendBPS)/10_000
				if payout > math.MaxInt64-result.Dividend {
					return nil, ErrOverflow
				}
				result.Dividend += payout
			}
			if result.Dividend <= 0 {
				return nil, ErrNoDividend
			}
			accountKey := e.key("account:" + guildID + ":" + userID)
			var current account
			if encoded, found := tx.Get(accountKey); found && json.Unmarshal(encoded, &current) != nil {
				return nil, storage.ErrCorrupt
			}
			if invalidAccount(current) {
				return nil, storage.ErrCorrupt
			}
			if current.Balance > math.MaxInt64-result.Dividend {
				return nil, ErrOverflow
			}
			current.Balance += result.Dividend
			result.Balance, result.DividendDay = current.Balance, day
			accountBytes, marshalErr := json.Marshal(current)
			if marshalErr != nil {
				return nil, storage.ErrCorrupt
			}
			lastBytes, marshalErr := json.Marshal(struct {
				Day string `json:"day"`
			}{Day: day})
			if marshalErr != nil {
				return nil, storage.ErrCorrupt
			}
			mutations = append(mutations, storage.Mutation{Key: accountKey, Value: accountBytes},
				storage.Mutation{Key: lastKey, Value: lastBytes})
			ledger, ledgerErr := e.ledgerMutations(tx, LedgerEntry{ID: hashID(txID), GuildID: guildID, UserID: userID,
				Kind: "stock-dividend", WalletDelta: result.Dividend, WalletBalance: current.Balance,
				BankBalance: current.BankBalance, Reference: day, OccurredAt: now})
			if ledgerErr != nil {
				return nil, ledgerErr
			}
			mutations = append(mutations, ledger...)
		case "buy", "sell":
			unitPrice := priceByID[assetID]
			if unitPrice > math.MaxInt64/shares {
				return nil, ErrOverflow
			}
			total := unitPrice * shares
			accountKey := e.key("account:" + guildID + ":" + userID)
			var current account
			if encoded, found := tx.Get(accountKey); found && json.Unmarshal(encoded, &current) != nil {
				return nil, storage.ErrCorrupt
			}
			if invalidAccount(current) {
				return nil, storage.ErrCorrupt
			}
			positionKey := e.key("stock-position:" + guildID + ":" + userID + ":" + hashID(assetID))
			var position stockPositionRecord
			if encoded, found := tx.Get(positionKey); found && (json.Unmarshal(encoded, &position) != nil ||
				position.AssetID != assetID || position.Shares <= 0 || position.Shares > maxMarketShareCount) {
				return nil, storage.ErrCorrupt
			}
			walletDelta := -total
			ledgerKind := "stock-buy"
			if action == "buy" {
				if current.Balance < total {
					return nil, ErrInsufficient
				}
				if position.Shares > maxMarketShareCount-shares {
					return nil, ErrOverflow
				}
				position.AssetID, position.Shares = assetID, position.Shares+shares
				current.Balance -= total
			} else {
				if position.Shares < shares {
					return nil, ErrMarketInsufficientShares
				}
				if current.Balance > math.MaxInt64-total {
					return nil, ErrOverflow
				}
				position.Shares -= shares
				current.Balance += total
				walletDelta = total
				ledgerKind = "stock-sell"
			}
			accountBytes, marshalErr := json.Marshal(current)
			if marshalErr != nil {
				return nil, storage.ErrCorrupt
			}
			mutations = append(mutations, storage.Mutation{Key: accountKey, Value: accountBytes})
			if position.Shares == 0 {
				mutations = append(mutations, storage.Mutation{Key: positionKey, Delete: true})
			} else {
				positionBytes, marshalErr := json.Marshal(position)
				if marshalErr != nil {
					return nil, storage.ErrCorrupt
				}
				mutations = append(mutations, storage.Mutation{Key: positionKey, Value: positionBytes})
			}
			ledger, ledgerErr := e.ledgerMutations(tx, LedgerEntry{ID: hashID(txID), GuildID: guildID, UserID: userID,
				Kind: ledgerKind, WalletDelta: walletDelta, WalletBalance: current.Balance, BankBalance: current.BankBalance,
				AssetID: assetID, Shares: shares,
				Reference: hashID(txID), OccurredAt: now})
			if ledgerErr != nil {
				return nil, ledgerErr
			}
			mutations = append(mutations, ledger...)
			result.UnitPrice, result.Total, result.Balance, result.Position = unitPrice, total, current.Balance, position.Shares
		}
		sort.Slice(result.Portfolio, func(i, j int) bool { return result.Portfolio[i].AssetID < result.Portfolio[j].AssetID })
		resultBytes, marshalErr := json.Marshal(persistedStockResult{Fingerprint: fingerprint, Result: result})
		if marshalErr != nil {
			return nil, storage.ErrCorrupt
		}
		mutations = append(mutations, storage.Mutation{Key: receiptKey, Value: resultBytes})
		return mutations, nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return StockResult{}, ErrIdempotency
	}
	if err != nil {
		return StockResult{}, err
	}
	if receipt.Duplicate {
		encoded, found, readErr := e.store.Get(receiptKey)
		if readErr != nil || !found {
			if readErr != nil {
				return StockResult{}, readErr
			}
			return StockResult{}, storage.ErrCorrupt
		}
		var saved persistedStockResult
		if json.Unmarshal(encoded, &saved) != nil || saved.Fingerprint != fingerprint || saved.Result.Action != action ||
			saved.Result.GuildID != guildID || saved.Result.UserID != userID {
			return StockResult{}, storage.ErrCorrupt
		}
		saved.Result.Duplicate = true
		return saved.Result, nil
	}
	return result, nil
}

// ValidateStockDefinitions checks the bounded server-owned virtual asset list.
func ValidateStockDefinitions(assets []StockDefinition) bool {
	if len(assets) == 0 || len(assets) > maxMarketAssets {
		return false
	}
	seen := make(map[string]struct{}, len(assets))
	for _, asset := range assets {
		if !stockAssetID.MatchString(asset.ID) || !validProductName(asset.Name) || asset.InitialPrice < 1 ||
			asset.MinimumPrice < 1 || asset.MaximumPrice < asset.MinimumPrice || asset.MaximumPrice > maxMarketSharePrice ||
			asset.InitialPrice < asset.MinimumPrice || asset.InitialPrice > asset.MaximumPrice ||
			asset.MaxDailyMoveBPS < 0 || asset.MaxDailyMoveBPS > maxMarketDailyMoveBPS || asset.DividendBPS > maxMarketDividendBPS {
			return false
		}
		if _, found := seen[asset.ID]; found {
			return false
		}
		seen[asset.ID] = struct{}{}
	}
	return true
}

func findStockDefinition(assets []StockDefinition, id string) (StockDefinition, bool) {
	for _, asset := range assets {
		if asset.ID == id {
			return asset, true
		}
	}
	return StockDefinition{}, false
}

func scaledPrice(price, multiplier int64) (int64, bool) {
	if price < 1 || multiplier < 1 {
		return 0, false
	}
	if price > math.MaxInt64/multiplier {
		return 0, false
	}
	return price * multiplier / 10_000, true
}

func secureMarketDraw(maxInclusive int64) (int64, error) {
	if maxInclusive < 0 || maxInclusive > maxMarketDailyMoveBPS*2 {
		return 0, ErrInvalidRequest
	}
	limit := new(big.Int).SetInt64(maxInclusive + 1)
	value, err := rand.Int(rand.Reader, limit)
	if err != nil {
		return 0, err
	}
	return value.Int64(), nil
}
