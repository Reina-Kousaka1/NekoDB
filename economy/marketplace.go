package economy

import (
	"encoding/json"
	"errors"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

const (
	maxMarketListingsPerGuild = 500
	maxMarketPageSize         = 25
	maxMarketQuantity         = 10_000
)

var (
	ErrMarketListingNotFound = errors.New("marketplace listing was not found")
	ErrMarketOwnListing      = errors.New("members cannot buy their own marketplace listing")
	ErrMarketQuantity        = errors.New("marketplace quantity is unavailable")
	ErrMarketFull            = errors.New("guild marketplace has reached its listing limit")
)

// MarketListing is one guild-scoped offer whose quantity is held in escrow by
// NekoDB until it is purchased or cancelled by its owner.
type MarketListing struct {
	ID        string    `json:"id"`
	GuildID   string    `json:"guild_id"`
	SellerID  string    `json:"seller_id"`
	ItemID    string    `json:"item_id"`
	Name      string    `json:"name"`
	UnitPrice int64     `json:"unit_price"`
	Quantity  int64     `json:"quantity"`
	CreatedAt time.Time `json:"created_at"`
}

// MarketListingResult records the durable result of creating or cancelling a
// guild marketplace offer.
type MarketListingResult struct {
	Listing   MarketListing `json:"listing"`
	Cancelled bool          `json:"cancelled,omitempty"`
	Duplicate bool          `json:"-"`
}

// MarketPurchaseResult records one atomic transfer of escrowed inventory and
// virtual currency between two members in the same guild.
type MarketPurchaseResult struct {
	GuildID       string    `json:"guild_id"`
	BuyerID       string    `json:"buyer_id"`
	SellerID      string    `json:"seller_id"`
	ListingID     string    `json:"listing_id"`
	ItemID        string    `json:"item_id"`
	Name          string    `json:"name"`
	Quantity      int64     `json:"quantity"`
	UnitPrice     int64     `json:"unit_price"`
	Total         int64     `json:"total"`
	BuyerBalance  int64     `json:"buyer_balance"`
	SellerBalance int64     `json:"seller_balance"`
	PurchasedAt   time.Time `json:"purchased_at"`
	Duplicate     bool      `json:"-"`
}

type persistedMarketListingResult struct {
	Fingerprint string              `json:"fingerprint"`
	Result      MarketListingResult `json:"result"`
}

type persistedMarketPurchaseResult struct {
	Fingerprint string               `json:"fingerprint"`
	Result      MarketPurchaseResult `json:"result"`
}

func marketListingKey(engine *Engine, guildID, listingID string) string {
	return engine.key("market-listing:" + guildID + ":" + hashID(listingID))
}

func marketListingPrefix(engine *Engine, guildID string) string {
	return engine.key("market-listing:" + guildID + ":")
}

func marketRequestID(engine *Engine, kind, guildID, userID, requestID string) string {
	return kind + ":" + hashID(engine.scope+"\x00"+guildID+"\x00"+userID+"\x00"+requestID)
}

// CreateMarketListing escrows a member's owned item quantity and publishes a
// fixed-price offer atomically. The returned listing ID is stable for the
// request ID, and replaying the same request cannot escrow items twice.
func (e *Engine) CreateMarketListing(guildID, sellerID, itemID, name string, quantity, unitPrice int64,
	requestID string) (MarketListingResult, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(sellerID) ||
		!safeID.MatchString(itemID) || !safeID.MatchString(requestID) || !validProductName(name) ||
		quantity < 1 || quantity > maxMarketQuantity || unitPrice < 1 {
		return MarketListingResult{}, ErrInvalidRequest
	}
	txID := marketRequestID(e, "market-list", guildID, sellerID, requestID)
	fingerprint := requestFingerprintScoped(e.scope, guildID, sellerID,
		"market-list:v1:"+itemID+":"+name+":"+strconv.FormatInt(quantity, 10)+":"+strconv.FormatInt(unitPrice, 10))
	receiptKey := e.key("market-list-receipt:" + hashID(txID))
	listingID := hashID(txID)
	listingKey := marketListingKey(e, guildID, listingID)
	inventoryPrefix := e.key("inventory:" + guildID + ":" + sellerID + ":")
	inventoryKey := inventoryPrefix + hashID(itemID)
	now := e.now().UTC().Truncate(time.Millisecond)
	if now.UnixMilli() <= 0 {
		return MarketListingResult{}, ErrInvalidRequest
	}
	var result MarketListingResult
	receipt, err := e.store.Transact(txID, fingerprint, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		if _, exists := tx.Get(listingKey); exists {
			return nil, storage.ErrCorrupt
		}
		rows, _, more, err := tx.Scan(marketListingPrefix(e, guildID), "", maxMarketListingsPerGuild+1)
		if err != nil {
			return nil, err
		}
		if more || len(rows) >= maxMarketListingsPerGuild {
			return nil, ErrMarketFull
		}
		var owned inventoryRecord
		encoded, exists := tx.Get(inventoryKey)
		if !exists || json.Unmarshal(encoded, &owned) != nil || owned.ItemID != itemID || owned.Quantity < quantity {
			return nil, ErrItemNotOwned
		}
		wardrobePrefix := e.key("wardrobe:" + guildID + ":" + sellerID + ":")
		wardrobeRows, _, wardrobeMore, err := tx.Scan(wardrobePrefix, "", 17)
		if err != nil || wardrobeMore || len(wardrobeRows) > 16 {
			return nil, storage.ErrCorrupt
		}
		equipped := int64(0)
		for _, row := range wardrobeRows {
			var entry WardrobeEntry
			if json.Unmarshal(row.Value, &entry) != nil || !safeWardrobeSlot.MatchString(entry.Slot) ||
				!safeID.MatchString(entry.ItemID) || !validProductName(entry.Name) || entry.EquippedAt.IsZero() ||
				row.Key != wardrobePrefix+entry.Slot {
				return nil, storage.ErrCorrupt
			}
			if entry.ItemID == itemID {
				equipped++
			}
		}
		if owned.Quantity-quantity < equipped {
			return nil, ErrItemEquipped
		}
		owned.Quantity -= quantity
		listing := MarketListing{ID: listingID, GuildID: guildID, SellerID: sellerID, ItemID: itemID,
			Name: name, UnitPrice: unitPrice, Quantity: quantity, CreatedAt: now}
		result.Listing = listing
		listingBytes, err := json.Marshal(listing)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		resultBytes, err := json.Marshal(persistedMarketListingResult{Fingerprint: fingerprint, Result: result})
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		accountKey := e.key("account:" + guildID + ":" + sellerID)
		var seller account
		if accountBytes, ok := tx.Get(accountKey); ok && json.Unmarshal(accountBytes, &seller) != nil {
			return nil, storage.ErrCorrupt
		}
		if invalidAccount(seller) {
			return nil, storage.ErrCorrupt
		}
		ledger, err := e.ledgerMutations(tx, LedgerEntry{ID: hashID(txID), GuildID: guildID, UserID: sellerID,
			Kind: "market-list", WalletBalance: seller.Balance, BankBalance: seller.BankBalance,
			Reference: listingID, OccurredAt: now})
		if err != nil {
			return nil, err
		}
		mutations := []storage.Mutation{
			{Key: listingKey, Value: listingBytes},
			{Key: receiptKey, Value: resultBytes},
		}
		if owned.Quantity == 0 {
			mutations = append(mutations, storage.Mutation{Key: inventoryKey, Delete: true})
		} else {
			inventoryBytes, marshalErr := json.Marshal(owned)
			if marshalErr != nil {
				return nil, storage.ErrCorrupt
			}
			mutations = append(mutations, storage.Mutation{Key: inventoryKey, Value: inventoryBytes})
		}
		return append(mutations, ledger...), nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return MarketListingResult{}, ErrIdempotency
	}
	if errors.Is(err, ErrMarketFull) || errors.Is(err, ErrItemNotOwned) || errors.Is(err, ErrItemEquipped) {
		return MarketListingResult{}, err
	}
	if err != nil {
		return MarketListingResult{}, err
	}
	return marketListingResultAfterReplay(e, receiptKey, fingerprint, receipt.Duplicate)
}

func marketListingResultAfterReplay(e *Engine, key, fingerprint string, duplicate bool) (MarketListingResult, error) {
	encoded, found, err := e.store.Get(key)
	if err != nil {
		return MarketListingResult{}, err
	}
	if !found {
		return MarketListingResult{}, storage.ErrCorrupt
	}
	var persisted persistedMarketListingResult
	if json.Unmarshal(encoded, &persisted) != nil || persisted.Fingerprint != fingerprint || !validMarketListing(persisted.Result.Listing) {
		return MarketListingResult{}, storage.ErrCorrupt
	}
	persisted.Result.Duplicate = duplicate
	return persisted.Result, nil
}

// BuyMarketListing atomically debits the buyer, credits the seller, transfers
// escrowed inventory, updates the offer, and writes both ledger entries.
func (e *Engine) BuyMarketListing(guildID, buyerID, listingID string, quantity int64, requestID string) (MarketPurchaseResult, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(buyerID) ||
		!safeID.MatchString(listingID) || !safeID.MatchString(requestID) || quantity < 1 || quantity > maxMarketQuantity {
		return MarketPurchaseResult{}, ErrInvalidRequest
	}
	txID := marketRequestID(e, "market-buy", guildID, buyerID, requestID)
	fingerprint := requestFingerprintScoped(e.scope, guildID, buyerID,
		"market-buy:v1:"+listingID+":"+strconv.FormatInt(quantity, 10))
	receiptKey := e.key("market-buy-receipt:" + hashID(txID))
	listingKey := marketListingKey(e, guildID, listingID)
	now := e.now().UTC().Truncate(time.Millisecond)
	if now.UnixMilli() <= 0 {
		return MarketPurchaseResult{}, ErrInvalidRequest
	}
	var result MarketPurchaseResult
	receipt, err := e.store.Transact(txID, fingerprint, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		encodedListing, exists := tx.Get(listingKey)
		if !exists {
			return nil, ErrMarketListingNotFound
		}
		var listing MarketListing
		if json.Unmarshal(encodedListing, &listing) != nil || !validMarketListing(listing) || listing.ID != listingID || listing.GuildID != guildID {
			return nil, storage.ErrCorrupt
		}
		if listing.SellerID == buyerID {
			return nil, ErrMarketOwnListing
		}
		if quantity > listing.Quantity || listing.UnitPrice > math.MaxInt64/quantity {
			return nil, ErrMarketQuantity
		}
		total := listing.UnitPrice * quantity
		buyerKey := e.key("account:" + guildID + ":" + buyerID)
		sellerKey := e.key("account:" + guildID + ":" + listing.SellerID)
		var buyer, seller account
		if encoded, ok := tx.Get(buyerKey); ok && json.Unmarshal(encoded, &buyer) != nil {
			return nil, storage.ErrCorrupt
		}
		if encoded, ok := tx.Get(sellerKey); ok && json.Unmarshal(encoded, &seller) != nil {
			return nil, storage.ErrCorrupt
		}
		if invalidAccount(buyer) || invalidAccount(seller) {
			return nil, storage.ErrCorrupt
		}
		if buyer.Balance < total {
			return nil, ErrInsufficient
		}
		if seller.Balance > math.MaxInt64-total {
			return nil, ErrOverflow
		}
		inventoryPrefix := e.key("inventory:" + guildID + ":" + buyerID + ":")
		inventoryKey := inventoryPrefix + hashID(listing.ItemID)
		var owned inventoryRecord
		inventoryBytes, hasItem := tx.Get(inventoryKey)
		if hasItem && (json.Unmarshal(inventoryBytes, &owned) != nil || owned.ItemID != listing.ItemID || owned.Quantity <= 0) {
			return nil, storage.ErrCorrupt
		}
		if quantity > math.MaxInt64-owned.Quantity {
			return nil, ErrOverflow
		}
		entries, _, more, err := tx.Scan(inventoryPrefix, "", maxInventoryItems+1)
		if err != nil {
			return nil, err
		}
		if more || !hasItem && len(entries) >= maxInventoryItems {
			return nil, ErrInventoryFull
		}
		buyer.Balance -= total
		seller.Balance += total
		owned.ItemID = listing.ItemID
		owned.Quantity += quantity
		listing.Quantity -= quantity
		result = MarketPurchaseResult{GuildID: guildID, BuyerID: buyerID, SellerID: listing.SellerID, ListingID: listingID,
			ItemID: listing.ItemID, Name: listing.Name, Quantity: quantity, UnitPrice: listing.UnitPrice, Total: total,
			BuyerBalance: buyer.Balance, SellerBalance: seller.Balance, PurchasedAt: now}
		buyerBytes, err := json.Marshal(buyer)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		sellerBytes, err := json.Marshal(seller)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		inventoryUpdated, err := json.Marshal(owned)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		resultBytes, err := json.Marshal(persistedMarketPurchaseResult{Fingerprint: fingerprint, Result: result})
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		buyerLedger, err := e.ledgerMutations(tx, LedgerEntry{ID: hashID(txID) + ":buyer", GuildID: guildID, UserID: buyerID,
			Kind: "market-buy", WalletDelta: -total, WalletBalance: buyer.Balance, BankBalance: buyer.BankBalance,
			Reference: hashID(txID), OccurredAt: now})
		if err != nil {
			return nil, err
		}
		sellerLedger, err := e.ledgerMutations(tx, LedgerEntry{ID: hashID(txID) + ":seller", GuildID: guildID, UserID: listing.SellerID,
			Kind: "market-sale", WalletDelta: total, WalletBalance: seller.Balance, BankBalance: seller.BankBalance,
			Reference: hashID(txID), OccurredAt: now})
		if err != nil {
			return nil, err
		}
		mutations := []storage.Mutation{
			{Key: buyerKey, Value: buyerBytes}, {Key: sellerKey, Value: sellerBytes},
			{Key: inventoryKey, Value: inventoryUpdated}, {Key: receiptKey, Value: resultBytes},
		}
		if listing.Quantity == 0 {
			mutations = append(mutations, storage.Mutation{Key: listingKey, Delete: true})
		} else {
			listingUpdated, marshalErr := json.Marshal(listing)
			if marshalErr != nil {
				return nil, storage.ErrCorrupt
			}
			mutations = append(mutations, storage.Mutation{Key: listingKey, Value: listingUpdated})
		}
		mutations = append(mutations, buyerLedger...)
		mutations = append(mutations, sellerLedger...)
		return mutations, nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return MarketPurchaseResult{}, ErrIdempotency
	}
	if errors.Is(err, ErrMarketListingNotFound) || errors.Is(err, ErrMarketOwnListing) || errors.Is(err, ErrMarketQuantity) ||
		errors.Is(err, ErrInsufficient) || errors.Is(err, ErrOverflow) || errors.Is(err, ErrInventoryFull) {
		return MarketPurchaseResult{}, err
	}
	if err != nil {
		return MarketPurchaseResult{}, err
	}
	encoded, found, err := e.store.Get(receiptKey)
	if err != nil {
		return MarketPurchaseResult{}, err
	}
	if !found {
		return MarketPurchaseResult{}, storage.ErrCorrupt
	}
	var persisted persistedMarketPurchaseResult
	if json.Unmarshal(encoded, &persisted) != nil || persisted.Fingerprint != fingerprint ||
		persisted.Result.GuildID != guildID || persisted.Result.BuyerID != buyerID || persisted.Result.ListingID != listingID {
		return MarketPurchaseResult{}, storage.ErrCorrupt
	}
	persisted.Result.Duplicate = receipt.Duplicate
	return persisted.Result, nil
}

// CancelMarketListing returns all remaining escrowed items to their owner and
// removes the offer in one idempotent transaction.
func (e *Engine) CancelMarketListing(guildID, sellerID, listingID, requestID string) (MarketListingResult, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(sellerID) ||
		!safeID.MatchString(listingID) || !safeID.MatchString(requestID) {
		return MarketListingResult{}, ErrInvalidRequest
	}
	txID := marketRequestID(e, "market-cancel", guildID, sellerID, requestID)
	fingerprint := requestFingerprintScoped(e.scope, guildID, sellerID, "market-cancel:v1:"+listingID)
	receiptKey := e.key("market-cancel-receipt:" + hashID(txID))
	listingKey := marketListingKey(e, guildID, listingID)
	now := e.now().UTC().Truncate(time.Millisecond)
	if now.UnixMilli() <= 0 {
		return MarketListingResult{}, ErrInvalidRequest
	}
	var result MarketListingResult
	receipt, err := e.store.Transact(txID, fingerprint, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		encodedListing, exists := tx.Get(listingKey)
		if !exists {
			return nil, ErrMarketListingNotFound
		}
		var listing MarketListing
		if json.Unmarshal(encodedListing, &listing) != nil || !validMarketListing(listing) || listing.ID != listingID || listing.GuildID != guildID {
			return nil, storage.ErrCorrupt
		}
		if listing.SellerID != sellerID {
			return nil, ErrMarketListingNotFound
		}
		inventoryPrefix := e.key("inventory:" + guildID + ":" + sellerID + ":")
		inventoryKey := inventoryPrefix + hashID(listing.ItemID)
		var owned inventoryRecord
		inventoryBytes, hasItem := tx.Get(inventoryKey)
		if hasItem && (json.Unmarshal(inventoryBytes, &owned) != nil || owned.ItemID != listing.ItemID || owned.Quantity <= 0) {
			return nil, storage.ErrCorrupt
		}
		if listing.Quantity > math.MaxInt64-owned.Quantity {
			return nil, ErrOverflow
		}
		entries, _, more, err := tx.Scan(inventoryPrefix, "", maxInventoryItems+1)
		if err != nil {
			return nil, err
		}
		if more || !hasItem && len(entries) >= maxInventoryItems {
			return nil, ErrInventoryFull
		}
		owned.ItemID = listing.ItemID
		owned.Quantity += listing.Quantity
		result = MarketListingResult{Listing: listing, Cancelled: true}
		accountKey := e.key("account:" + guildID + ":" + sellerID)
		var seller account
		if accountBytes, ok := tx.Get(accountKey); ok && json.Unmarshal(accountBytes, &seller) != nil {
			return nil, storage.ErrCorrupt
		}
		if invalidAccount(seller) {
			return nil, storage.ErrCorrupt
		}
		ledger, err := e.ledgerMutations(tx, LedgerEntry{ID: hashID(txID), GuildID: guildID, UserID: sellerID,
			Kind: "market-cancel", WalletBalance: seller.Balance, BankBalance: seller.BankBalance,
			Reference: hashID(txID), OccurredAt: now})
		if err != nil {
			return nil, err
		}
		resultBytes, err := json.Marshal(persistedMarketListingResult{Fingerprint: fingerprint, Result: result})
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		inventoryUpdated, err := json.Marshal(owned)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		mutations := []storage.Mutation{
			{Key: listingKey, Delete: true}, {Key: inventoryKey, Value: inventoryUpdated}, {Key: receiptKey, Value: resultBytes},
		}
		return append(mutations, ledger...), nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return MarketListingResult{}, ErrIdempotency
	}
	if errors.Is(err, ErrMarketListingNotFound) || errors.Is(err, ErrOverflow) || errors.Is(err, ErrInventoryFull) {
		return MarketListingResult{}, err
	}
	if err != nil {
		return MarketListingResult{}, err
	}
	return marketListingResultAfterReplay(e, receiptKey, fingerprint, receipt.Duplicate)
}

// ListMarketListings returns one bounded page of active guild offers. The
// opaque cursor carries the previous sort key, so deleting its listing between
// pages does not invalidate continuation.
func (e *Engine) ListMarketListings(guildID, cursor string, limit int) ([]MarketListing, string, bool, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) ||
		limit < 1 || limit > maxMarketPageSize {
		return nil, "", false, ErrInvalidRequest
	}
	var cursorAt int64
	cursorID := ""
	if cursor != "" {
		var valid bool
		cursorAt, cursorID, valid = parseMarketCursor(cursor)
		if !valid {
			return nil, "", false, ErrInvalidRequest
		}
	}
	prefix := marketListingPrefix(e, guildID)
	var result []MarketListing
	err := e.store.View(func(tx storage.ReadTx) error {
		rows, _, hasMore, err := tx.Scan(prefix, "", maxMarketListingsPerGuild+1)
		if err != nil {
			return err
		}
		if hasMore || len(rows) > maxMarketListingsPerGuild {
			return storage.ErrCorrupt
		}
		result = make([]MarketListing, 0, len(rows))
		for _, row := range rows {
			var listing MarketListing
			if json.Unmarshal(row.Value, &listing) != nil || !validMarketListing(listing) || listing.GuildID != guildID ||
				row.Key != marketListingKey(e, guildID, listing.ID) {
				return storage.ErrCorrupt
			}
			result = append(result, listing)
		}
		return nil
	})
	if err != nil {
		return nil, "", false, err
	}
	sort.Slice(result, func(i, j int) bool {
		if result[i].CreatedAt.Equal(result[j].CreatedAt) {
			return result[i].ID < result[j].ID
		}
		return result[i].CreatedAt.After(result[j].CreatedAt)
	})
	start := 0
	if cursor != "" {
		start = len(result)
		for i := range result {
			createdAt := result[i].CreatedAt.UnixMilli()
			if createdAt < cursorAt || createdAt == cursorAt && result[i].ID > cursorID {
				start = i
				break
			}
		}
	}
	if start > len(result) {
		start = len(result)
	}
	end := min(start+limit, len(result))
	page := append([]MarketListing(nil), result[start:end]...)
	more := end < len(result)
	next := ""
	if more && len(page) > 0 {
		next = marketCursor(page[len(page)-1])
	}
	return page, next, more, nil
}

func marketCursor(listing MarketListing) string {
	return strconv.FormatInt(listing.CreatedAt.UnixMilli(), 10) + ":" + listing.ID
}

func parseMarketCursor(value string) (int64, string, bool) {
	timestamp, listingID, found := strings.Cut(value, ":")
	if !found || len(timestamp) == 0 || len(timestamp) > 13 || len(listingID) != 64 || !safeID.MatchString(listingID) {
		return 0, "", false
	}
	at, err := strconv.ParseInt(timestamp, 10, 64)
	if err != nil || at <= 0 {
		return 0, "", false
	}
	return at, listingID, true
}

func validMarketListing(listing MarketListing) bool {
	return safeID.MatchString(listing.ID) && safeID.MatchString(listing.GuildID) && safeID.MatchString(listing.SellerID) &&
		safeID.MatchString(listing.ItemID) && validProductName(listing.Name) && listing.UnitPrice > 0 &&
		listing.Quantity > 0 && listing.Quantity <= maxMarketQuantity && !listing.CreatedAt.IsZero()
}
