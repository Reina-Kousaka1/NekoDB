package v1

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestValidCatalogPreviewURL(t *testing.T) {
	valid := []string{"", "https://cdn.example.test/items/moon-bow.png", "https://example.test/preview"}
	for _, value := range valid {
		if !ValidCatalogPreviewURL(value) {
			t.Errorf("valid preview URL %q was rejected", value)
		}
	}
	invalid := []string{
		"http://cdn.example.test/item.png",
		"https://user:password@cdn.example.test/item.png",
		"https://cdn.example.test/item.png?token=secret",
		"https://cdn.example.test/item.png#preview",
		"https://cdn.example.test/@everyone.png",
		"https://cdn.example.test:8443/item.png",
		"https://cdn.example.test/bad path.png",
		"https://",
		strings.Repeat("a", 513),
	}
	for _, value := range invalid {
		if ValidCatalogPreviewURL(value) {
			t.Errorf("invalid preview URL %q was accepted", value)
		}
	}
}

func TestVectorSearchFilterValidation(t *testing.T) {
	after := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	before := after.Add(time.Hour)
	threshold := 0.7
	request := Request{Version: Version, RequestID: "search", Operation: "vector-search-filtered", Namespace: "nekotori",
		GuildID: "guild", VectorCollection: "items", Vector: []float32{1, 0}, VectorMetric: "cosine", VectorTopK: 5,
		VectorMinScore: &threshold, VectorUpdatedAfter: &after, VectorUpdatedBefore: &before,
		VectorMetadataFilter: map[string]string{"module": "storage"}}
	if err := ValidateRequest(request); err != nil {
		t.Fatalf("valid vector filters rejected: %v", err)
	}
	request.Operation = "vector-get"
	if err := ValidateRequest(request); err == nil {
		t.Fatal("vector filters were accepted on a non-search operation")
	}
	request.Operation = "vector-search-filtered"
	request.VectorMetric = "l2"
	if err := ValidateRequest(request); err == nil {
		t.Fatal("minimum similarity threshold was accepted for L2")
	}
	request.VectorMinScore = nil
	maxDistance := 1.0
	request.VectorMaxDistance = &maxDistance
	if err := ValidateRequest(request); err != nil {
		t.Fatalf("valid L2 distance filter rejected: %v", err)
	}
	request.VectorUpdatedAfter = &before
	if err := ValidateRequest(request); err == nil {
		t.Fatal("reversed time range was accepted")
	}
	request = Request{Version: Version, RequestID: "upsert", Operation: "vector-upsert-metadata", Namespace: "nekotori",
		GuildID: "guild", VectorCollection: "items", VectorID: "record", Vector: []float32{1, 0}, IdempotencyKey: "idem",
		VectorMetadata: map[string]string{"severity": "high"}}
	if err := ValidateRequest(request); err != nil {
		t.Fatalf("valid vector metadata rejected: %v", err)
	}
	request.Operation = "vector-upsert"
	if err := ValidateRequest(request); err == nil {
		t.Fatal("metadata was accepted on the legacy vector-upsert operation")
	}
	request.Operation = "vector-upsert-metadata"
	request.VectorMetadata = map[string]string{strings.Repeat("k", MaxVectorMetadataKeyBytes+1): "value"}
	if err := ValidateRequest(request); err == nil {
		t.Fatal("oversized metadata key was accepted")
	}
}

func TestRequestFrameRoundTripAndStrictVersioning(t *testing.T) {
	request := Request{Version: Version, RequestID: "r1", Operation: "economy-transfer", Namespace: "test",
		GuildID: "guild-1", UserID: "user-1", RecipientID: "user-2", Amount: 75, IdempotencyKey: "idem-1"}
	var frame bytes.Buffer
	if err := WriteRequest(&frame, request); err != nil {
		t.Fatal(err)
	}
	decoded, err := ReadRequest(&frame)
	if err != nil || decoded.RequestID != request.RequestID || decoded.Operation != request.Operation ||
		decoded.Namespace != request.Namespace || decoded.GuildID != request.GuildID || decoded.UserID != request.UserID ||
		decoded.RecipientID != request.RecipientID || decoded.Amount != request.Amount ||
		decoded.IdempotencyKey != request.IdempotencyKey {
		t.Fatalf("decoded=%+v err=%v", decoded, err)
	}
	request.Version++
	if err := WriteRequest(&bytes.Buffer{}, request); !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("unsupported version error=%v", err)
	}
}

func TestStockMarketRequestAndResponseRoundTrip(t *testing.T) {
	request := Request{Version: Version, RequestID: "stock-buy", Operation: "command-execute", Command: "stocks",
		Namespace: "nekotori", GuildID: "guild-1", UserID: "user-1", StockAction: "buy", ItemID: "moon",
		Quantity: 3, IdempotencyKey: "stock-buy-key"}
	var requestFrame bytes.Buffer
	if err := WriteRequest(&requestFrame, request); err != nil {
		t.Fatal(err)
	}
	decodedRequest, err := ReadRequest(&requestFrame)
	if err != nil || decodedRequest.StockAction != "buy" || decodedRequest.ItemID != "moon" || decodedRequest.Quantity != 3 {
		t.Fatalf("stock request=%+v err=%v", decodedRequest, err)
	}
	response := Response{Version: Version, RequestID: request.RequestID, OK: true, CommandResult: &CommandResult{
		Name: "stocks", Kind: "economy.stockmarket.v1", StockMarket: &StockMarketResult{Action: "buy", GuildID: "guild-1",
			UserID: "user-1", AssetID: "moon", Shares: 3, UnitPrice: 10, Total: 30, Balance: 70, Position: 3,
			Dividend: 12, DividendDay: "2026-12-01",
			TransactedAt: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC), DefinitionVersion: 1}}}
	var responseFrame bytes.Buffer
	if err := WriteResponse(&responseFrame, response); err != nil {
		t.Fatal(err)
	}
	decodedResponse, err := ReadResponse(&responseFrame)
	if err != nil || decodedResponse.CommandResult == nil || decodedResponse.CommandResult.StockMarket == nil ||
		decodedResponse.CommandResult.StockMarket.Total != 30 || decodedResponse.CommandResult.StockMarket.Position != 3 ||
		decodedResponse.CommandResult.StockMarket.Dividend != 12 || decodedResponse.CommandResult.StockMarket.DividendDay != "2026-12-01" {
		t.Fatalf("stock response=%+v err=%v", decodedResponse, err)
	}
	request.Operation = "health"
	if err := ValidateRequest(request); !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("non-command operation accepted stock action: %v", err)
	}
}

func TestCryptoMarketRequestAndResponseRoundTrip(t *testing.T) {
	request := Request{Version: Version, RequestID: "crypto-buy", Operation: "command-execute", Command: "crypto",
		Namespace: "nekotori", GuildID: "guild-1", UserID: "user-1", CryptoAction: "buy", ItemID: "moonstone",
		Quantity: 3, IdempotencyKey: "crypto-buy-key"}
	var frame bytes.Buffer
	if err := WriteRequest(&frame, request); err != nil {
		t.Fatal(err)
	}
	decoded, err := ReadRequest(&frame)
	if err != nil || decoded.CryptoAction != "buy" || decoded.ItemID != "moonstone" || decoded.Quantity != 3 {
		t.Fatalf("crypto request=%+v err=%v", decoded, err)
	}
	response := Response{Version: Version, RequestID: request.RequestID, OK: true, CommandResult: &CommandResult{
		Name: "crypto", Kind: "economy.crypto.v1", CryptoMarket: &CryptoMarketResult{Action: "buy", GuildID: "guild-1",
			UserID: "user-1", AssetID: "moonstone", Units: 3, UnitPrice: 10, Total: 30, NekoCoinBalance: 70,
			Holding: 3, TransactedAt: time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC), DefinitionVersion: 1}}}
	frame.Reset()
	if err := WriteResponse(&frame, response); err != nil {
		t.Fatal(err)
	}
	decodedResponse, err := ReadResponse(&frame)
	if err != nil || decodedResponse.CommandResult == nil || decodedResponse.CommandResult.CryptoMarket == nil ||
		decodedResponse.CommandResult.CryptoMarket.NekoCoinBalance != 70 || decodedResponse.CommandResult.CryptoMarket.Holding != 3 {
		t.Fatalf("crypto response=%+v err=%v", decodedResponse, err)
	}
	request.Operation = "health"
	if err := ValidateRequest(request); !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("non-command operation accepted crypto action: %v", err)
	}
}

func TestWorkUpgradeRequestAndResponseRoundTrip(t *testing.T) {
	request := Request{Version: Version, RequestID: "upgrade-buy", Operation: "command-execute", Command: "upgrade",
		Namespace: "nekotori", GuildID: "guild-1", UserID: "user-1", UpgradeAction: "buy", IdempotencyKey: "upgrade-buy-key"}
	var frame bytes.Buffer
	if err := WriteRequest(&frame, request); err != nil {
		t.Fatal(err)
	}
	decoded, err := ReadRequest(&frame)
	if err != nil || decoded.UpgradeAction != "buy" {
		t.Fatalf("upgrade request=%+v err=%v", decoded, err)
	}
	response := Response{Version: Version, RequestID: request.RequestID, OK: true, CommandResult: &CommandResult{
		Name: "upgrade", Kind: "economy.upgrade.v1", Upgrade: &UpgradeResult{Action: "buy", GuildID: "guild-1",
			UserID: "user-1", Level: 1, MaxLevel: 5, BonusPerLevelBPS: 500, Cost: 250, NextCost: 350,
			Balance: 750, TransactedAt: time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC), DefinitionVersion: 1}}}
	frame.Reset()
	if err := WriteResponse(&frame, response); err != nil {
		t.Fatal(err)
	}
	decodedResponse, err := ReadResponse(&frame)
	if err != nil || decodedResponse.CommandResult == nil || decodedResponse.CommandResult.Upgrade == nil ||
		decodedResponse.CommandResult.Upgrade.Cost != 250 || decodedResponse.CommandResult.Upgrade.Level != 1 {
		t.Fatalf("upgrade response=%+v err=%v", decodedResponse.CommandResult, err)
	}
	request.UpgradeAction = "status"
	request.Operation = "health"
	if ValidateRequest(request) == nil {
		t.Fatal("accepted upgrade fields on non-command operation")
	}
}

func TestPersonaResponseLocaleRoundTripAndBounds(t *testing.T) {
	request := Request{Version: Version, RequestID: "persona-locale", Operation: "command-execute", Command: "persona-mention",
		Namespace: "nekotori", GuildID: "guild-1", UserID: "user-1", ResponseContext: "mention", ResponseLocale: "de-CH"}
	var frame bytes.Buffer
	if err := WriteRequest(&frame, request); err != nil {
		t.Fatal(err)
	}
	decoded, err := ReadRequest(&frame)
	if err != nil || decoded.ResponseLocale != "de-CH" {
		t.Fatalf("decoded locale=%q err=%v", decoded.ResponseLocale, err)
	}
	request.ResponseLocale = strings.Repeat("a", 36)
	if err := ValidateRequest(request); !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("oversized response locale validation error=%v", err)
	}
}

func TestRelationshipActionAndResultRoundTrip(t *testing.T) {
	request := Request{Version: Version, RequestID: "relationship-propose", Operation: "command-execute",
		Command: "relationship", Namespace: "nekotori", GuildID: "123456789012345678", UserID: "223456789012345678",
		RecipientID: "323456789012345678", RelationshipAction: "propose", IdempotencyKey: "relationship-request"}
	var frame bytes.Buffer
	if err := WriteRequest(&frame, request); err != nil {
		t.Fatal(err)
	}
	decoded, err := ReadRequest(&frame)
	if err != nil || decoded.RelationshipAction != request.RelationshipAction || decoded.RecipientID != request.RecipientID {
		t.Fatalf("relationship request round trip=%+v err=%v", decoded, err)
	}

	response := Response{Version: Version, RequestID: request.RequestID, OK: true, CommandResult: &CommandResult{
		Name: "relationship", Kind: "social.relationship.v1", Relationship: &RelationshipResult{
			ID: "relationship-id", GuildID: request.GuildID, ProposerID: request.UserID, RecipientID: request.RecipientID,
			Status: "pending", ProposedAt: time.Unix(1_800_000_000, 0).UTC(),
		},
	}}
	frame.Reset()
	if err := WriteResponse(&frame, response); err != nil {
		t.Fatal(err)
	}
	decodedResponse, err := ReadResponse(&frame)
	if err != nil || decodedResponse.CommandResult == nil || decodedResponse.CommandResult.Relationship == nil ||
		decodedResponse.CommandResult.Relationship.Status != "pending" || decodedResponse.CommandResult.Relationship.ProposerID != request.UserID {
		t.Fatalf("relationship response round trip=%+v err=%v", decodedResponse, err)
	}

	request.RelationshipAction = strings.Repeat("a", 17)
	if err := ValidateRequest(request); !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("oversized relationship action validation error=%v", err)
	}
}

func TestStorageStatsPreserveHardCapacityBounds(t *testing.T) {
	response := Response{Version: Version, RequestID: "stats-1", OK: true, Stats: &StorageStats{
		Sequence: 9, LiveKeys: 4, Receipts: 9, WALBytes: 4096,
		MaxLiveKeys: 250_000, MaxReceipts: 100_000, MaxWALBytes: 256 << 20, Ready: true,
	}}
	var frame bytes.Buffer
	if err := WriteResponse(&frame, response); err != nil {
		t.Fatal(err)
	}
	decoded, err := ReadResponse(&frame)
	if err != nil || decoded.Stats == nil || decoded.Stats.MaxLiveKeys != response.Stats.MaxLiveKeys ||
		decoded.Stats.MaxReceipts != response.Stats.MaxReceipts || decoded.Stats.MaxWALBytes != response.Stats.MaxWALBytes {
		t.Fatalf("decoded storage capacity stats=%+v err=%v", decoded.Stats, err)
	}
}

func TestPurchaseItemIDIsRoundTrippedAndBounded(t *testing.T) {
	request := Request{Version: Version, RequestID: "purchase-1", Operation: "command-execute",
		Command: "buy", Namespace: "nekotori", GuildID: "guild-1", UserID: "user-1",
		ItemID: "tea-cup"}
	var frame bytes.Buffer
	if err := WriteRequest(&frame, request); err != nil {
		t.Fatal(err)
	}
	decoded, err := ReadRequest(&frame)
	if err != nil || decoded.ItemID != request.ItemID {
		t.Fatalf("decoded item=%q err=%v", decoded.ItemID, err)
	}
	request.ItemID = string(bytes.Repeat([]byte("x"), 33))
	if err := WriteRequest(&bytes.Buffer{}, request); !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("oversized item ID error=%v", err)
	}
}

func TestCommandDefinitionRoundTripsCatalogRotation(t *testing.T) {
	definition := CommandDefinition{Name: "buy", Version: 2, Kind: "economy.purchase.v1", Enabled: true,
		Rotation: &CatalogRotation{IntervalMS: 86_400_000, Count: 3},
		Products: []CatalogProduct{{ID: "moon-bow", Name: "Moon Bow", Price: 25, RotationWeight: 4}}}
	encoded, err := json.Marshal(definition)
	if err != nil {
		t.Fatal(err)
	}
	var decoded CommandDefinition
	if err := json.Unmarshal(encoded, &decoded); err != nil || decoded.Rotation == nil || *decoded.Rotation != *definition.Rotation ||
		len(decoded.Products) != 1 || decoded.Products[0].RotationWeight != 4 {
		t.Fatalf("rotation definition round trip=%+v err=%v", decoded, err)
	}
}

func TestSlotsDefinitionAndResultRoundTrip(t *testing.T) {
	definition := CommandDefinition{Name: "slots", Version: 3, Kind: "economy.slots.v1", Enabled: true,
		CooldownMS: 60_000, MaxBet: 250, SlotSymbols: []SlotSymbol{{ID: "moon", Name: "Moon", Weight: 2, PayoutMultiplier: 20_000},
			{ID: "star", Name: "Star", Weight: 3, PayoutMultiplier: 10_000}, {ID: "bell", Name: "Bell", Weight: 1}}}
	encoded, err := json.Marshal(definition)
	if err != nil {
		t.Fatal(err)
	}
	var decoded CommandDefinition
	if err := json.Unmarshal(encoded, &decoded); err != nil || decoded.MaxBet != definition.MaxBet ||
		len(decoded.SlotSymbols) != 3 || decoded.SlotSymbols[0] != definition.SlotSymbols[0] {
		t.Fatalf("slots definition round trip=%+v err=%v", decoded, err)
	}
	response := Response{Version: Version, RequestID: "slots-result", OK: true, CommandResult: &CommandResult{
		Name: "slots", DefinitionVersion: 3, Kind: "economy.slots.v1", Duplicate: true,
		Slots: &SlotsResult{GuildID: "123456789012345678", UserID: "223456789012345678", Bet: 25, Payout: 50, Net: 25,
			Balance: 75, Symbols: [3]string{"moon", "moon", "moon"}, PlayedAt: time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC), DefinitionVersion: 3}}}
	frame := bytes.Buffer{}
	if err := WriteResponse(&frame, response); err != nil {
		t.Fatal(err)
	}
	decodedResponse, err := ReadResponse(&frame)
	if err != nil || decodedResponse.CommandResult == nil || decodedResponse.CommandResult.Slots == nil ||
		!decodedResponse.CommandResult.Duplicate || decodedResponse.CommandResult.Slots.Payout != 50 ||
		decodedResponse.CommandResult.Slots.Symbols != [3]string{"moon", "moon", "moon"} {
		t.Fatalf("slots response round trip=%+v err=%v", decodedResponse.CommandResult, err)
	}
}

func TestCoinflipDefinitionRequestAndResultRoundTrip(t *testing.T) {
	definition := CommandDefinition{Name: "coinflip", Version: 4, Kind: "economy.coinflip.v1", Enabled: true,
		CooldownMS: 60_000, MaxBet: 500}
	encoded, err := json.Marshal(definition)
	if err != nil {
		t.Fatal(err)
	}
	var decoded CommandDefinition
	if err := json.Unmarshal(encoded, &decoded); err != nil || decoded.Name != definition.Name || decoded.MaxBet != definition.MaxBet {
		t.Fatalf("coinflip definition round trip=%+v err=%v", decoded, err)
	}
	request := Request{Version: Version, RequestID: "coinflip-request", Operation: "command-execute", Command: "coinflip",
		Namespace: "nekotori", GuildID: "123456789012345678", UserID: "223456789012345678", ItemID: "heads", Amount: 25,
		IdempotencyKey: "coinflip-idempotency"}
	var requestFrame bytes.Buffer
	if err := WriteRequest(&requestFrame, request); err != nil {
		t.Fatal(err)
	}
	decodedRequest, err := ReadRequest(&requestFrame)
	if err != nil || decodedRequest.ItemID != request.ItemID || decodedRequest.Amount != request.Amount || decodedRequest.IdempotencyKey != request.IdempotencyKey {
		t.Fatalf("coinflip request round trip=%+v err=%v", decodedRequest, err)
	}
	response := Response{Version: Version, RequestID: request.RequestID, OK: true, CommandResult: &CommandResult{
		Name: "coinflip", DefinitionVersion: 4, Kind: "economy.coinflip.v1", Coinflip: &CoinflipResult{
			GuildID: request.GuildID, UserID: request.UserID, Choice: "heads", Outcome: "heads", Won: true, Bet: 25,
			Payout: 50, Net: 25, Balance: 75, PlayedAt: time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC), DefinitionVersion: 4}}}
	var responseFrame bytes.Buffer
	if err := WriteResponse(&responseFrame, response); err != nil {
		t.Fatal(err)
	}
	decodedResponse, err := ReadResponse(&responseFrame)
	if err != nil || decodedResponse.CommandResult == nil || decodedResponse.CommandResult.Coinflip == nil ||
		!decodedResponse.CommandResult.Coinflip.Won || decodedResponse.CommandResult.Coinflip.Payout != 50 {
		t.Fatalf("coinflip response round trip=%+v err=%v", decodedResponse.CommandResult, err)
	}
}

func TestRPSDefinitionRequestAndResultRoundTrip(t *testing.T) {
	definition := CommandDefinition{Name: "rockpaperscissors", Version: 2, Kind: "economy.rockpaperscissors.v1", Enabled: true,
		CooldownMS: 60_000, MaxBet: 500}
	encoded, err := json.Marshal(definition)
	if err != nil {
		t.Fatal(err)
	}
	var decoded CommandDefinition
	if err := json.Unmarshal(encoded, &decoded); err != nil || decoded.Name != definition.Name || decoded.MaxBet != definition.MaxBet {
		t.Fatalf("RPS definition round trip=%+v err=%v", decoded, err)
	}
	request := Request{Version: Version, RequestID: "rps-request", Operation: "command-execute", Command: "rockpaperscissors",
		Namespace: "nekotori", GuildID: "123456789012345678", UserID: "223456789012345678", ItemID: "rock", Amount: 25,
		IdempotencyKey: "rps-idempotency"}
	var requestFrame bytes.Buffer
	if err := WriteRequest(&requestFrame, request); err != nil {
		t.Fatal(err)
	}
	decodedRequest, err := ReadRequest(&requestFrame)
	if err != nil || decodedRequest.ItemID != "rock" || decodedRequest.Amount != 25 || decodedRequest.IdempotencyKey != request.IdempotencyKey {
		t.Fatalf("RPS request round trip=%+v err=%v", decodedRequest, err)
	}
	response := Response{Version: Version, RequestID: request.RequestID, OK: true, CommandResult: &CommandResult{
		Name: request.Command, DefinitionVersion: 2, Kind: definition.Kind, RockPaperScissors: &RockPaperScissorsResult{
			GuildID: request.GuildID, UserID: request.UserID, Choice: "rock", Outcome: "scissors", Won: true, Bet: 25,
			Payout: 50, Net: 25, Balance: 75, PlayedAt: time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC), DefinitionVersion: 2}}}
	var responseFrame bytes.Buffer
	if err := WriteResponse(&responseFrame, response); err != nil {
		t.Fatal(err)
	}
	decodedResponse, err := ReadResponse(&responseFrame)
	if err != nil || decodedResponse.CommandResult == nil || decodedResponse.CommandResult.RockPaperScissors == nil ||
		!decodedResponse.CommandResult.RockPaperScissors.Won || decodedResponse.CommandResult.RockPaperScissors.Payout != 50 {
		t.Fatalf("RPS response round trip=%+v err=%v", decodedResponse.CommandResult, err)
	}
}

func TestBankCommandFieldsRoundTrip(t *testing.T) {
	request := Request{Version: Version, RequestID: "bank-request", Operation: "command-execute",
		Command: "bank", Namespace: "nekotori", GuildID: "guild-1", UserID: "user-1",
		BankAction: "deposit", Amount: 25, IdempotencyKey: "bank-idempotency"}
	var requestFrame bytes.Buffer
	if err := WriteRequest(&requestFrame, request); err != nil {
		t.Fatal(err)
	}
	decodedRequest, err := ReadRequest(&requestFrame)
	if err != nil || decodedRequest.BankAction != request.BankAction || decodedRequest.Amount != request.Amount {
		t.Fatalf("decoded request=%+v err=%v", decodedRequest, err)
	}
	response := Response{Version: Version, RequestID: request.RequestID, OK: true,
		CommandResult: &CommandResult{Name: "bank", DefinitionVersion: 1, Kind: "economy.bank.v1",
			Bank: &BankResult{Action: "deposit", GuildID: "guild-1", UserID: "user-1", Amount: 25,
				WalletBalance: 75, BankBalance: 25, TransactedAt: time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC),
				DefinitionVersion: 1}}}
	var responseFrame bytes.Buffer
	if err := WriteResponse(&responseFrame, response); err != nil {
		t.Fatal(err)
	}
	decodedResponse, err := ReadResponse(&responseFrame)
	if err != nil || decodedResponse.CommandResult == nil || decodedResponse.CommandResult.Bank == nil ||
		decodedResponse.CommandResult.Bank.BankBalance != 25 {
		t.Fatalf("decoded response=%+v err=%v", decodedResponse, err)
	}
}

func TestLoanCommandFieldsRoundTrip(t *testing.T) {
	request := Request{Version: Version, RequestID: "loan-request", Operation: "command-execute",
		Command: "loan", Namespace: "nekotori", GuildID: "guild-1", UserID: "user-1",
		LoanAction: "borrow", Amount: 250, IdempotencyKey: "loan-idempotency"}
	var frame bytes.Buffer
	if err := WriteRequest(&frame, request); err != nil {
		t.Fatal(err)
	}
	decoded, err := ReadRequest(&frame)
	if err != nil || decoded.LoanAction != request.LoanAction || decoded.Amount != request.Amount {
		t.Fatalf("loan request=%+v err=%v", decoded, err)
	}
	response := Response{Version: Version, RequestID: request.RequestID, OK: true,
		CommandResult: &CommandResult{Name: "loan", Kind: "economy.loan.v1", Loan: &LoanResult{
			Action: "borrow", GuildID: request.GuildID, UserID: request.UserID, Amount: 250, Fee: 13,
			DebtBalance: 263, WalletBalance: 250, TransactedAt: time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC), DefinitionVersion: 1}}}
	frame.Reset()
	if err := WriteResponse(&frame, response); err != nil {
		t.Fatal(err)
	}
	decodedResponse, err := ReadResponse(&frame)
	if err != nil || decodedResponse.CommandResult == nil || decodedResponse.CommandResult.Loan == nil ||
		decodedResponse.CommandResult.Loan.DebtBalance != 263 || decodedResponse.CommandResult.Loan.Fee != 13 {
		t.Fatalf("loan response=%+v err=%v", decodedResponse.CommandResult, err)
	}
}

func TestBountyCommandFieldsRoundTrip(t *testing.T) {
	request := Request{Version: Version, RequestID: "bounty-request", Operation: "command-execute", Command: "bounty",
		BountyAction: "create", BountyDescription: "Find the missing moonstone.", Amount: 250, IdempotencyKey: "bounty-create"}
	var encoded bytes.Buffer
	if err := WriteRequest(&encoded, request); err != nil {
		t.Fatal(err)
	}
	decoded, err := ReadRequest(&encoded)
	if err != nil || decoded.BountyAction != request.BountyAction || decoded.BountyDescription != request.BountyDescription || decoded.Amount != request.Amount {
		t.Fatalf("decoded=%+v err=%v", decoded, err)
	}
	response := Response{Version: Version, RequestID: request.RequestID, OK: true, CommandResult: &CommandResult{
		Name: "bounty", Kind: "economy.bounty.v1", Bounty: &BountyResult{Action: "create", GuildID: "guild", BountyID: "0123456789abcdef", State: "open", Reward: 250},
	}}
	encoded.Reset()
	if err := WriteResponse(&encoded, response); err != nil {
		t.Fatal(err)
	}
	decodedResponse, err := ReadResponse(&encoded)
	if err != nil || decodedResponse.CommandResult == nil || decodedResponse.CommandResult.Bounty == nil || decodedResponse.CommandResult.Bounty.Reward != 250 {
		t.Fatalf("response=%+v err=%v", decodedResponse, err)
	}
}

func TestGiveawayCommandFieldsRoundTrip(t *testing.T) {
	request := Request{Version: Version, RequestID: "giveaway-request", Operation: "command-execute", Command: "giveaway",
		GiveawayAction: "create", GiveawayTitle: "A small community prize", Amount: 250, IdempotencyKey: "giveaway-create"}
	var frame bytes.Buffer
	if err := WriteRequest(&frame, request); err != nil {
		t.Fatal(err)
	}
	decoded, err := ReadRequest(&frame)
	if err != nil || decoded.GiveawayAction != request.GiveawayAction || decoded.GiveawayTitle != request.GiveawayTitle || decoded.Amount != request.Amount {
		t.Fatalf("decoded=%+v err=%v", decoded, err)
	}
	response := Response{Version: Version, RequestID: request.RequestID, OK: true, CommandResult: &CommandResult{
		Name: "giveaway", Kind: "economy.giveaway.v1", Giveaway: &GiveawayResult{Action: "create", GuildID: "guild",
			GiveawayID: "0123456789abcdef", State: "open", Reward: 250}}}
	frame.Reset()
	if err := WriteResponse(&frame, response); err != nil {
		t.Fatal(err)
	}
	decodedResponse, err := ReadResponse(&frame)
	if err != nil || decodedResponse.CommandResult == nil || decodedResponse.CommandResult.Giveaway == nil || decodedResponse.CommandResult.Giveaway.Reward != 250 {
		t.Fatalf("response=%+v err=%v", decodedResponse, err)
	}
}

func TestCompanyCommandFieldsRoundTrip(t *testing.T) {
	request := Request{Version: Version, RequestID: "company-request", Operation: "command-execute", Command: "firma",
		Namespace: "nekotori", GuildID: "123456789012345678", UserID: "223456789012345678",
		CompanyAction: "found", CompanyName: "Moonlight Tea", IdempotencyKey: "company-found-1"}
	var frame bytes.Buffer
	if err := WriteRequest(&frame, request); err != nil {
		t.Fatal(err)
	}
	decoded, err := ReadRequest(&frame)
	if err != nil || decoded.CompanyAction != "found" || decoded.CompanyName != "Moonlight Tea" {
		t.Fatalf("company request=%+v err=%v", decoded, err)
	}
	response := Response{Version: Version, RequestID: request.RequestID, OK: true, CommandResult: &CommandResult{
		Name: "firma", Kind: "economy.company.v1", Company: &CompanyResult{Action: "found", GuildID: request.GuildID,
			OwnerID: request.UserID, Name: "Moonlight Tea", FoundingCost: 250, Balance: 750, DailyRevenue: 40,
			Level: 1, UpgradeCost: 500, NextUpgradeCost: 600,
			FoundedAt: time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC), NextCollectionAt: time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC), DefinitionVersion: 1}}}
	frame.Reset()
	if err := WriteResponse(&frame, response); err != nil {
		t.Fatal(err)
	}
	decodedResponse, err := ReadResponse(&frame)
	if err != nil || decodedResponse.CommandResult == nil || decodedResponse.CommandResult.Company == nil ||
		decodedResponse.CommandResult.Company.Name != "Moonlight Tea" || decodedResponse.CommandResult.Company.Balance != 750 ||
		decodedResponse.CommandResult.Company.DailyRevenue != 40 || decodedResponse.CommandResult.Company.Level != 1 ||
		decodedResponse.CommandResult.Company.UpgradeCost != 500 || decodedResponse.CommandResult.Company.NextUpgradeCost != 600 {
		t.Fatalf("company response=%+v err=%v", decodedResponse.CommandResult, err)
	}
	request.Operation = "health"
	if err := ValidateRequest(request); !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("company fields on non-command operation err=%v", err)
	}
}

func TestCompanyPortfolioProtocolRoundTrip(t *testing.T) {
	definition := CommandDefinition{Name: "firma", Version: 2, Kind: "economy.company.v1", Enabled: true,
		CompanyAssets: []CompanyAssetDefinition{{ID: "tea-shop", Name: "Tea Shop", FoundingCost: 100, DailyRevenue: 20,
			UpgradeBaseCost: 30, UpgradeCostStep: 10, RevenuePerLevel: 5, MaxLevel: 2}}}
	definitionBytes, err := json.Marshal(definition)
	if err != nil {
		t.Fatal(err)
	}
	var decodedDefinition CommandDefinition
	decoder := json.NewDecoder(bytes.NewReader(definitionBytes))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&decodedDefinition); err != nil || len(decodedDefinition.CompanyAssets) != 1 ||
		decodedDefinition.CompanyAssets[0].ID != "tea-shop" || decodedDefinition.CompanyAssets[0].UpgradeBaseCost != 30 {
		t.Fatalf("company definition=%+v err=%v", decodedDefinition, err)
	}
	request := Request{Version: Version, RequestID: "company-portfolio-request", Operation: "command-execute", Command: "firma",
		Namespace: "nekotori", GuildID: "123456789012345678", UserID: "223456789012345678",
		CompanyAction: "found", CompanyID: "tea-shop", CompanyName: "Moonlight Tea", IdempotencyKey: "company-portfolio-found"}
	var frame bytes.Buffer
	if err := WriteRequest(&frame, request); err != nil {
		t.Fatal(err)
	}
	decoded, err := ReadRequest(&frame)
	if err != nil || decoded.CompanyAction != "found" || decoded.CompanyID != "tea-shop" || decoded.CompanyName != "Moonlight Tea" {
		t.Fatalf("company portfolio request=%+v err=%v", decoded, err)
	}
	portfolio := &CompanyPortfolioResult{Action: "found", GuildID: request.GuildID, OwnerID: request.UserID,
		CompanyID: "tea-shop", CompanyName: "Moonlight Tea", FoundingCost: 100, Balance: 900, DefinitionVersion: 2,
		Assets: []CompanyAssetState{{ID: "tea-shop", Name: "Tea Shop", CompanyName: "Moonlight Tea",
			FoundingCost: 100, DailyRevenue: 20, Owned: true, FoundedAt: time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)}}}
	response := Response{Version: Version, RequestID: request.RequestID, OK: true, CommandResult: &CommandResult{
		Name: "firma", Kind: "economy.company.v1", CompanyPortfolio: portfolio}}
	frame.Reset()
	if err := WriteResponse(&frame, response); err != nil {
		t.Fatal(err)
	}
	decodedResponse, err := ReadResponse(&frame)
	if err != nil || decodedResponse.CommandResult == nil || decodedResponse.CommandResult.CompanyPortfolio == nil ||
		decodedResponse.CommandResult.CompanyPortfolio.Assets[0].ID != "tea-shop" ||
		decodedResponse.CommandResult.CompanyPortfolio.Balance != 900 {
		t.Fatalf("company portfolio response=%+v err=%v", decodedResponse.CommandResult, err)
	}
	request.Operation = "health"
	if err := ValidateRequest(request); !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("company portfolio fields on non-command operation err=%v", err)
	}
}

func TestPropertyCommandFieldsRoundTrip(t *testing.T) {
	request := Request{Version: Version, RequestID: "property-request", Operation: "command-execute", Command: "immobilie",
		Namespace: "nekotori", GuildID: "123456789012345678", UserID: "223456789012345678",
		PropertyAction: "buy", PropertyID: "cottage", IdempotencyKey: "property-buy-1"}
	var frame bytes.Buffer
	if err := WriteRequest(&frame, request); err != nil {
		t.Fatal(err)
	}
	decoded, err := ReadRequest(&frame)
	if err != nil || decoded.PropertyAction != "buy" || decoded.PropertyID != "cottage" {
		t.Fatalf("property request=%+v err=%v", decoded, err)
	}
	response := Response{Version: Version, RequestID: request.RequestID, OK: true, CommandResult: &CommandResult{
		Name: "immobilie", Kind: "economy.property.v1", Property: &PropertyResult{Action: "buy", GuildID: request.GuildID,
			OwnerID: request.UserID, PurchaseCost: 200, Balance: 800, PurchasedAt: time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC),
			NextCollectionAt: time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC), DefinitionVersion: 1}}}
	frame.Reset()
	if err := WriteResponse(&frame, response); err != nil {
		t.Fatal(err)
	}
	decodedResponse, err := ReadResponse(&frame)
	if err != nil || decodedResponse.CommandResult == nil || decodedResponse.CommandResult.Property == nil ||
		decodedResponse.CommandResult.Property.PurchaseCost != 200 || decodedResponse.CommandResult.Property.Balance != 800 {
		t.Fatalf("property response=%+v err=%v", decodedResponse.CommandResult, err)
	}
	request.Operation = "health"
	if err := ValidateRequest(request); !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("property fields on non-command operation err=%v", err)
	}
	portfolioRequest := Request{Version: Version, RequestID: "property-portfolio-request", Operation: "command-execute", Command: "immobilie",
		Namespace: "nekotori", GuildID: request.GuildID, UserID: request.UserID, PropertyAction: "buy", PropertyID: "cottage",
		IdempotencyKey: "property-portfolio-buy-1"}
	frame.Reset()
	if err := WriteRequest(&frame, portfolioRequest); err != nil {
		t.Fatal(err)
	}
	decoded, err = ReadRequest(&frame)
	if err != nil || decoded.PropertyID != "cottage" {
		t.Fatalf("portfolio property request=%+v err=%v", decoded, err)
	}
	portfolioResponse := Response{Version: Version, RequestID: portfolioRequest.RequestID, OK: true, CommandResult: &CommandResult{
		Name: "immobilie", Kind: "economy.property.v1", PropertyPortfolio: &PropertyPortfolioResult{Action: "buy", GuildID: request.GuildID,
			OwnerID: request.UserID, PropertyID: "cottage", PurchaseCost: 200, Balance: 800, DefinitionVersion: 2,
			Assets: []PropertyAssetState{{ID: "cottage", Name: "Moon Cottage", PurchaseCost: 200, DailyIncome: 25, Owned: true,
				PurchasedAt: time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)}}}}}
	frame.Reset()
	if err := WriteResponse(&frame, portfolioResponse); err != nil {
		t.Fatal(err)
	}
	decodedResponse, err = ReadResponse(&frame)
	if err != nil || decodedResponse.CommandResult == nil || decodedResponse.CommandResult.PropertyPortfolio == nil ||
		len(decodedResponse.CommandResult.PropertyPortfolio.Assets) != 1 || !decodedResponse.CommandResult.PropertyPortfolio.Assets[0].Owned {
		t.Fatalf("property portfolio response=%+v err=%v", decodedResponse.CommandResult, err)
	}
}

func TestMiningRigCommandFieldsRoundTrip(t *testing.T) {
	request := Request{Version: Version, RequestID: "rig-request", Operation: "command-execute", Command: "rig",
		Namespace: "nekotori", GuildID: "123456789012345678", UserID: "223456789012345678",
		MiningRigAction: "build", IdempotencyKey: "rig-build-1"}
	var frame bytes.Buffer
	if err := WriteRequest(&frame, request); err != nil {
		t.Fatal(err)
	}
	decoded, err := ReadRequest(&frame)
	if err != nil || decoded.MiningRigAction != "build" {
		t.Fatalf("mining rig request=%+v err=%v", decoded, err)
	}
	response := Response{Version: Version, RequestID: request.RequestID, OK: true, CommandResult: &CommandResult{
		Name: "rig", Kind: "economy.mining-rig.v1", MiningRig: &MiningRigResult{Action: "build", GuildID: request.GuildID,
			OwnerID: request.UserID, AssetID: "moonstone", WalletBalance: 800, Cost: 200,
			PurchasedAt: time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC), DefinitionVersion: 1}}}
	frame.Reset()
	if err := WriteResponse(&frame, response); err != nil {
		t.Fatal(err)
	}
	decodedResponse, err := ReadResponse(&frame)
	if err != nil || decodedResponse.CommandResult == nil || decodedResponse.CommandResult.MiningRig == nil ||
		decodedResponse.CommandResult.MiningRig.AssetID != "moonstone" || decodedResponse.CommandResult.MiningRig.WalletBalance != 800 {
		t.Fatalf("mining rig response=%+v err=%v", decodedResponse.CommandResult, err)
	}
	request.Operation = "health"
	if err := ValidateRequest(request); !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("mining rig fields on non-command operation err=%v", err)
	}
}

func TestPrestigeCommandRequestIsBoundedToCommandExecution(t *testing.T) {
	request := Request{Version: Version, RequestID: "prestige-request", Operation: "command-execute", Command: "prestige",
		Namespace: "nekotori", GuildID: "123456789012345678", UserID: "223456789012345678",
		PrestigeAction: "claim", IdempotencyKey: "prestige-claim-1"}
	var frame bytes.Buffer
	if err := WriteRequest(&frame, request); err != nil {
		t.Fatal(err)
	}
	decoded, err := ReadRequest(&frame)
	if err != nil || decoded.PrestigeAction != "claim" {
		t.Fatalf("prestige request=%+v err=%v", decoded, err)
	}
	request.Operation = "health"
	if err := ValidateRequest(request); !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("prestige fields on non-command operation err=%v", err)
	}
}

func TestAchievementsCommandRequestDefinitionAndResponseRoundTrip(t *testing.T) {
	request := Request{Version: Version, RequestID: "achievement-request", Operation: "command-execute", Command: "achievements",
		Namespace: "nekotori", GuildID: "123456789012345678", UserID: "223456789012345678",
		AchievementAction: "claim", AchievementID: "first-steps", IdempotencyKey: "achievement-request"}
	var frame bytes.Buffer
	if err := WriteRequest(&frame, request); err != nil {
		t.Fatal(err)
	}
	decoded, err := ReadRequest(&frame)
	if err != nil || decoded.AchievementAction != "claim" || decoded.AchievementID != "first-steps" {
		t.Fatalf("achievement request=%+v err=%v", decoded, err)
	}
	frame.Reset()
	definition := CommandDefinition{Name: "achievements", Version: 2, Kind: "economy.achievements.v1", Enabled: true,
		Achievements: []AchievementDefinition{{ID: "first-steps", Name: "First Steps", RequiredExperience: 10, RewardNekoCoins: 40}}}
	encodedDefinition, err := json.Marshal(definition)
	if err != nil {
		t.Fatal(err)
	}
	if err := WriteRequest(&frame, Request{Version: Version, RequestID: "register-achievements", Operation: "command-register",
		TargetApplicationID: "nekotori", Namespace: "economy", Command: "achievements", Value: encodedDefinition}); err != nil {
		t.Fatal(err)
	}
	decodedDefinition, err := ReadRequest(&frame)
	if err != nil {
		t.Fatal(err)
	}
	var got CommandDefinition
	if err := json.Unmarshal(decodedDefinition.Value, &got); err != nil || len(got.Achievements) != 1 || got.Achievements[0].ID != "first-steps" {
		t.Fatalf("achievement definition=%+v err=%v", got, err)
	}
	frame.Reset()
	response := Response{Version: Version, RequestID: request.RequestID, OK: true, CommandResult: &CommandResult{
		Name: "achievements", Kind: "economy.achievements.v1", Achievements: &AchievementsResult{Action: "claim",
			GuildID: request.GuildID, UserID: request.UserID, AchievementID: "first-steps", RewardNekoCoins: 40, Balance: 40,
			DefinitionVersion: 2}}}
	if err := WriteResponse(&frame, response); err != nil {
		t.Fatal(err)
	}
	decodedResponse, err := ReadResponse(&frame)
	if err != nil || decodedResponse.CommandResult == nil || decodedResponse.CommandResult.Achievements == nil ||
		decodedResponse.CommandResult.Achievements.Balance != 40 {
		t.Fatalf("achievement response=%+v err=%v", decodedResponse.CommandResult, err)
	}
}

func TestMarketplaceRequestAndResponseRoundTripAndBounds(t *testing.T) {
	request := Request{Version: Version, RequestID: "market-buy", Operation: "command-execute", Command: "market",
		Namespace: "nekotori", GuildID: "123456789012345678", UserID: "223456789012345678",
		MarketplaceAction: "buy", ListingID: "market-listing-1", Quantity: 2, IdempotencyKey: "market-buy-1"}
	var frame bytes.Buffer
	if err := WriteRequest(&frame, request); err != nil {
		t.Fatal(err)
	}
	decoded, err := ReadRequest(&frame)
	if err != nil || decoded.MarketplaceAction != request.MarketplaceAction || decoded.ListingID != request.ListingID || decoded.Quantity != request.Quantity {
		t.Fatalf("market request=%+v err=%v", decoded, err)
	}
	response := Response{Version: Version, RequestID: request.RequestID, OK: true, CommandResult: &CommandResult{
		Name: "market", Kind: "economy.marketplace.v1", MarketPurchase: &MarketPurchaseResult{
			GuildID: request.GuildID, BuyerID: request.UserID, SellerID: "323456789012345678", ListingID: request.ListingID,
			ItemID: "silver-bell", Name: "Silver Bell", Quantity: 2, UnitPrice: 15, Total: 30,
			BuyerBalance: 70, SellerBalance: 130, PurchasedAt: time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)}}}
	frame.Reset()
	if err := WriteResponse(&frame, response); err != nil {
		t.Fatal(err)
	}
	decodedResponse, err := ReadResponse(&frame)
	if err != nil || decodedResponse.CommandResult == nil || decodedResponse.CommandResult.MarketPurchase == nil ||
		decodedResponse.CommandResult.MarketPurchase.Total != 30 {
		t.Fatalf("market response=%+v err=%v", decodedResponse.CommandResult, err)
	}
	request.Quantity = -1
	if err := ValidateRequest(request); !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("negative market quantity error=%v", err)
	}
	request.Quantity, request.MarketplaceAction = 1, strings.Repeat("a", 17)
	if err := ValidateRequest(request); !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("oversized marketplace action error=%v", err)
	}
}

func TestWeightedRewardOutcomeResponseRoundTrip(t *testing.T) {
	response := Response{Version: Version, RequestID: "fishing-result", OK: true, CommandResult: &CommandResult{
		Name: "fishing", DefinitionVersion: 3, Kind: "economy.fishing.v1", Duplicate: true,
		Reward: &RewardResult{Kind: "fishing", GuildID: "123456789012345678", UserID: "223456789012345678",
			Amount: 20, OutcomeID: "moon-carp", OutcomeName: "Moon Carp", Balance: 25,
			ClaimedAt: time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC), DefinitionVersion: 2}}}
	var frame bytes.Buffer
	if err := WriteResponse(&frame, response); err != nil {
		t.Fatal(err)
	}
	decoded, err := ReadResponse(&frame)
	if err != nil || decoded.CommandResult == nil || decoded.CommandResult.Reward == nil ||
		decoded.CommandResult.Reward.OutcomeID != "moon-carp" || decoded.CommandResult.Reward.OutcomeName != "Moon Carp" ||
		decoded.CommandResult.Reward.Amount != 20 || !decoded.CommandResult.Duplicate {
		t.Fatalf("decoded weighted reward=%+v err=%v", decoded.CommandResult, err)
	}
}

func TestRobberyResultResponseRoundTrip(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	want := RobResult{GuildID: "guild", ActorID: "actor", TargetID: "target", Succeeded: true,
		Amount: 25, ActorBalance: 25, TargetBalance: 75, AttemptedAt: now, DefinitionVersion: 3}
	var frame bytes.Buffer
	if err := WriteResponse(&frame, Response{Version: Version, RequestID: "rob-request", OK: true,
		CommandResult: &CommandResult{Name: "rob", Kind: "economy.rob.v1", Rob: &want}}); err != nil {
		t.Fatal(err)
	}
	decoded, err := ReadResponse(&frame)
	if err != nil || decoded.CommandResult == nil || decoded.CommandResult.Rob == nil || *decoded.CommandResult.Rob != want {
		t.Fatalf("robbery result round trip=%+v err=%v", decoded.CommandResult, err)
	}
}

func TestModmailOutboxFieldsRoundTripAndAreBounded(t *testing.T) {
	request := Request{Version: Version, RequestID: "outbox-1", Operation: "command-execute", Command: "modmail-outbox",
		Namespace: "nekotori", GuildID: "123456789012345678", UserID: "223456789012345678", ModmailAction: "enqueue",
		ModmailDelivery: &ModmailDeliveryMessage{GuildID: "123456789012345678", MessageID: "323456789012345678",
			MemberID: "223456789012345678", Username: "Neko", Content: "A synthetic private request",
			Timestamp:   time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC),
			Attachments: []ModmailDeliveryAttachment{{Name: "note.txt", URL: "https://cdn.discordapp.com/attachments/1/2/note.txt"}}}}
	var frame bytes.Buffer
	if err := WriteRequest(&frame, request); err != nil {
		t.Fatal(err)
	}
	decoded, err := ReadRequest(&frame)
	if err != nil || decoded.ModmailDelivery == nil || decoded.ModmailDelivery.Content != request.ModmailDelivery.Content ||
		len(decoded.ModmailDelivery.Attachments) != 1 || decoded.ModmailDelivery.Attachments[0] != request.ModmailDelivery.Attachments[0] {
		t.Fatalf("decoded Modmail outbox request=%+v err=%v", decoded.ModmailDelivery, err)
	}
	request.ModmailDelivery.Content = string(bytes.Repeat([]byte("x"), 8<<10+1))
	if err := ValidateRequest(request); !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("oversized Modmail outbox content error=%v", err)
	}
	request.ModmailDelivery.Content = "small"
	request.Limit = 65
	if err := ValidateRequest(request); !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("oversized Modmail outbox maintenance limit error=%v", err)
	}
	response := Response{Version: Version, RequestID: "outbox-result", OK: true, CommandResult: &CommandResult{
		Name: "modmail-outbox", Kind: "modmail.delivery.v1", ModmailDelivery: &ModmailDeliveryItem{
			Message: *request.ModmailDelivery, State: "claimed", ContentDigest: string(bytes.Repeat([]byte("a"), 64)),
			EnqueuedAt: time.Now().UTC(), ExpiresAt: time.Now().UTC().Add(24 * time.Hour), ClaimID: "claim-1",
			ClaimUntil: time.Now().UTC().Add(time.Minute)}}}
	var responseFrame bytes.Buffer
	if err := WriteResponse(&responseFrame, response); err != nil {
		t.Fatal(err)
	}
	decodedResponse, err := ReadResponse(&responseFrame)
	if err != nil || decodedResponse.CommandResult == nil || decodedResponse.CommandResult.ModmailDelivery == nil ||
		decodedResponse.CommandResult.ModmailDelivery.Message.Content != "small" {
		t.Fatalf("decoded Modmail outbox response=%+v err=%v", decodedResponse.CommandResult, err)
	}
}

func TestSuggestionOutboxFieldsRoundTripAndAreBounded(t *testing.T) {
	created := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	req := Request{Version: Version, RequestID: "protocol-call", Operation: "command-execute", Command: "suggestion-outbox", Namespace: "nekotori", GuildID: "100", UserID: "200",
		SuggestionAction: "enqueue", SuggestionDelivery: &SuggestionDeliveryMessage{GuildID: "100", RequestID: "300", UserID: "200", ChannelID: "400", Content: "A useful feature idea", CreatedAt: created}}
	var frame bytes.Buffer
	if err := WriteRequest(&frame, req); err != nil {
		t.Fatal(err)
	}
	decoded, err := ReadRequest(&frame)
	if err != nil || decoded.SuggestionDelivery == nil || decoded.SuggestionDelivery.Content != req.SuggestionDelivery.Content || decoded.SuggestionAction != "enqueue" {
		t.Fatalf("decoded=%+v err=%v", decoded, err)
	}
	req.SuggestionDelivery.Content = string(bytes.Repeat([]byte("x"), 6<<10+1))
	if err := ValidateRequest(req); err == nil {
		t.Fatal("oversized suggestion was accepted")
	}
	if err := ValidateRequest(Request{Version: Version, RequestID: "bad", Operation: "health", SuggestionAction: "get"}); err == nil {
		t.Fatal("suggestion action was accepted outside command execution")
	}
}

func TestReminderCommandFieldsAndResultsRoundTripWithBounds(t *testing.T) {
	due := time.Date(2026, 12, 2, 12, 5, 0, 0, time.UTC)
	request := Request{Version: Version, RequestID: "reminder-1", Operation: "command-execute", Command: "reminder",
		Namespace: "nekotori", GuildID: "123456789012345678", UserID: "223456789012345678",
		ReminderAction: "create", ReminderID: "reminder-1", ReminderText: "drink water", ReminderDueAt: &due}
	var frame bytes.Buffer
	if err := WriteRequest(&frame, request); err != nil {
		t.Fatal(err)
	}
	decoded, err := ReadRequest(&frame)
	if err != nil || decoded.ReminderAction != "create" || decoded.ReminderText != request.ReminderText ||
		decoded.ReminderDueAt == nil || !decoded.ReminderDueAt.Equal(due) {
		t.Fatalf("decoded reminder request=%+v err=%v", decoded, err)
	}
	request.ReminderText = string(bytes.Repeat([]byte("x"), 501))
	if err := ValidateRequest(request); !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("oversized reminder text error=%v", err)
	}
	request.ReminderText = "drink water"
	request.Operation = "get"
	if err := ValidateRequest(request); !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("reminder command fields on generic operation error=%v", err)
	}
	item := ReminderItem{GuildID: request.GuildID, UserID: request.UserID, ID: "reminder-1", Text: "drink water",
		PayloadDigest: strings.Repeat("a", 64), DueAt: due, CreatedAt: due.Add(-time.Hour), ExpiresAt: due.Add(30 * 24 * time.Hour), State: "pending"}
	response := Response{Version: Version, RequestID: "reminder-response", OK: true, CommandResult: &CommandResult{
		Name: "reminder", Kind: "utility.reminder.v1", Reminders: []ReminderItem{item}}}
	var responseFrame bytes.Buffer
	if err := WriteResponse(&responseFrame, response); err != nil {
		t.Fatal(err)
	}
	decodedResponse, err := ReadResponse(&responseFrame)
	if err != nil || decodedResponse.CommandResult == nil || len(decodedResponse.CommandResult.Reminders) != 1 ||
		decodedResponse.CommandResult.Reminders[0].PayloadDigest != item.PayloadDigest {
		t.Fatalf("decoded reminder response=%+v err=%v", decodedResponse, err)
	}
}

func TestModerationHistoryRequestAndResponseRoundTripAndBounds(t *testing.T) {
	request := Request{Version: Version, RequestID: "history-1", Operation: "moderation-history",
		Namespace: "nekotori", GuildID: "guild-123", Limit: 20}
	var requestFrame bytes.Buffer
	if err := WriteRequest(&requestFrame, request); err != nil {
		t.Fatal(err)
	}
	decodedRequest, err := ReadRequest(&requestFrame)
	if err != nil || decodedRequest.Limit != request.Limit || decodedRequest.GuildID != request.GuildID {
		t.Fatalf("decoded request=%+v err=%v", decodedRequest, err)
	}
	request.Limit = 21
	if err := WriteRequest(&bytes.Buffer{}, request); !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("oversized history limit error=%v", err)
	}
	response := Response{Version: Version, RequestID: "history-1", OK: true, ModerationCases: []ModerationCase{{
		GuildID: "guild-123", Number: 9, ActorID: "mod-1", TargetID: "member-1", Action: "warn",
		Reason: "synthetic test", CreatedAt: time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC),
		Status: ModerationCaseStatusSucceeded, CompletedAt: time.Date(2026, 11, 29, 12, 0, 1, 0, time.UTC),
	}}}
	var responseFrame bytes.Buffer
	if err := WriteResponse(&responseFrame, response); err != nil {
		t.Fatal(err)
	}
	decodedResponse, err := ReadResponse(&responseFrame)
	if err != nil || len(decodedResponse.ModerationCases) != 1 || decodedResponse.ModerationCases[0].Number != 9 {
		t.Fatalf("decoded response=%+v err=%v", decodedResponse, err)
	}
	response.ModerationCases[0] = ModerationCase{GuildID: "guild-123", Number: 10, ActorID: "mod-1", TargetID: "channel-1",
		Action: "purge", PurgeLimit: 37, CreatedAt: time.Date(2026, 11, 29, 12, 1, 0, 0, time.UTC),
		Status: ModerationCaseStatusPending}
	responseFrame.Reset()
	if err := WriteResponse(&responseFrame, response); err != nil {
		t.Fatal(err)
	}
	decodedResponse, err = ReadResponse(&responseFrame)
	if err != nil || len(decodedResponse.ModerationCases) != 1 || decodedResponse.ModerationCases[0].PurgeLimit != 37 {
		t.Fatalf("decoded purge response=%+v err=%v", decodedResponse, err)
	}
}

func TestModerationResolutionRequestPreservesCaseNumber(t *testing.T) {
	request := Request{Version: Version, RequestID: "resolution-1", Operation: "command-execute",
		Command: "moderation-case", Namespace: "nekotori", GuildID: "123456789012345678", UserID: "223456789012345678",
		ModerationPhase: "reconcile", ModerationOutcome: "succeeded", ModerationCaseNumber: 9,
		Reason: "Verified audit record", IdempotencyKey: "resolution-key"}
	var frame bytes.Buffer
	if err := WriteRequest(&frame, request); err != nil {
		t.Fatal(err)
	}
	decoded, err := ReadRequest(&frame)
	if err != nil || decoded.ModerationCaseNumber != request.ModerationCaseNumber || decoded.ModerationPhase != "reconcile" {
		t.Fatalf("decoded request=%+v err=%v", decoded, err)
	}
}

func TestEconomyHistoryRequestAndResponseRoundTripAndBounds(t *testing.T) {
	request := Request{Version: Version, RequestID: "wallet-history-1", Operation: "economy-history",
		Namespace: "nekotori", GuildID: "guild-123", UserID: "member-456", Key: "opaque-cursor", Limit: 19}
	var requestFrame bytes.Buffer
	if err := WriteRequest(&requestFrame, request); err != nil {
		t.Fatal(err)
	}
	decodedRequest, err := ReadRequest(&requestFrame)
	if err != nil || decodedRequest.Key != request.Key || decodedRequest.Limit != request.Limit {
		t.Fatalf("decoded request=%+v err=%v", decodedRequest, err)
	}
	response := Response{Version: Version, RequestID: request.RequestID, OK: true,
		EconomyHistory: &EconomyHistoryPage{Entries: []EconomyLedgerEntry{{Sequence: 3,
			ID: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", GuildID: request.GuildID,
			UserID: request.UserID, Kind: "stock-buy", WalletDelta: -25, WalletBalance: 75, AssetID: "moon", Shares: 2,
			Reference:  "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
			OccurredAt: time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)}}, NextCursor: "page-cursor", More: true}}
	var responseFrame bytes.Buffer
	if err := WriteResponse(&responseFrame, response); err != nil {
		t.Fatal(err)
	}
	decodedResponse, err := ReadResponse(&responseFrame)
	if err != nil || decodedResponse.EconomyHistory == nil || len(decodedResponse.EconomyHistory.Entries) != 1 ||
		decodedResponse.EconomyHistory.Entries[0].WalletDelta != -25 || decodedResponse.EconomyHistory.Entries[0].AssetID != "moon" ||
		decodedResponse.EconomyHistory.Entries[0].Shares != 2 || decodedResponse.EconomyHistory.NextCursor != "page-cursor" {
		t.Fatalf("decoded response=%+v err=%v", decodedResponse, err)
	}

	request.Limit = 20
	if err := WriteRequest(&bytes.Buffer{}, request); !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("oversized economy history page error=%v", err)
	}
}

func TestAutoModProtocolBoundsAndRoundTrip(t *testing.T) {
	req := Request{Version: Version, RequestID: "automod-config-1", Operation: "moderation-automod",
		Namespace: "nekotori", GuildID: "123456789012345678", AutoModAction: "set-config", ExpectedVersion: 0,
		IdempotencyKey: "config-update-1", AutoModConfig: &AutoModConfig{GuildID: "123456789012345678", Enabled: true,
			Rules: []AutoModRule{{ID: "mention-burst", Enabled: true, Threshold: 5}}}}
	if err := ValidateRequest(req); err != nil {
		t.Fatalf("valid AutoMod config request rejected: %v", err)
	}
	var encoded bytes.Buffer
	if err := WriteRequest(&encoded, req); err != nil {
		t.Fatal(err)
	}
	decoded, err := ReadRequest(&encoded)
	if err != nil || decoded.AutoModConfig == nil || decoded.AutoModConfig.Rules[0].Threshold != 5 {
		t.Fatalf("AutoMod request roundtrip=%+v err=%v", decoded, err)
	}
	req.AutoModConfig.Rules = make([]AutoModRule, 4)
	if ValidateRequest(req) == nil {
		t.Fatal("oversized AutoMod rule list accepted")
	}
}

func TestSortedSetProtocolPreservesScoresAndBoundsRange(t *testing.T) {
	maxScore := int64(9_223_372_036_854_775_000)
	request := Request{Version: Version, RequestID: "sorted-range-1", Operation: "sorted-set-read",
		DataTypeAction: "range", Namespace: "nekotori", GuildID: "guild-123", Key: "leaderboard",
		MinScore: &maxScore, Limit: 256}
	var frame bytes.Buffer
	if err := WriteRequest(&frame, request); err != nil {
		t.Fatal(err)
	}
	decoded, err := ReadRequest(&frame)
	if err != nil || decoded.MinScore == nil || *decoded.MinScore != maxScore || decoded.Limit != 256 {
		t.Fatalf("decoded request=%+v err=%v", decoded, err)
	}
	request.Limit = 257
	if err := WriteRequest(&bytes.Buffer{}, request); !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("oversized sorted-set range error=%v", err)
	}
	request.Limit = 21
	request.Operation = "moderation-history"
	request.DataTypeAction = ""
	request.MinScore = nil
	if err := WriteRequest(&bytes.Buffer{}, request); !errors.Is(err, ErrInvalidFrame) {
		t.Fatalf("oversized moderation limit error=%v", err)
	}
	entries := []SortedSetEntry{{Member: "member-1", Score: maxScore}}
	response := Response{Version: Version, RequestID: "sorted-range-1", OK: true, SortedSet: &entries}
	frame.Reset()
	if err := WriteResponse(&frame, response); err != nil {
		t.Fatal(err)
	}
	decodedResponse, err := ReadResponse(&frame)
	if err != nil || decodedResponse.SortedSet == nil || len(*decodedResponse.SortedSet) != 1 || (*decodedResponse.SortedSet)[0].Score != maxScore {
		t.Fatalf("decoded response=%+v err=%v", decodedResponse, err)
	}
}

func TestCounterProtocolPreservesSigned64BitValues(t *testing.T) {
	delta := int64(-9_223_372_036_854_775_000)
	request := Request{Version: Version, RequestID: "counter-write-1", Operation: "counter-write",
		Namespace: "nekotori", GuildID: "guild-123", Key: "visits", Amount: delta, IdempotencyKey: "interaction-123"}
	var frame bytes.Buffer
	if err := WriteRequest(&frame, request); err != nil {
		t.Fatal(err)
	}
	decoded, err := ReadRequest(&frame)
	if err != nil || decoded.Amount != delta || decoded.IdempotencyKey != request.IdempotencyKey {
		t.Fatalf("decoded counter request=%+v err=%v", decoded, err)
	}
	exists := true
	response := Response{Version: Version, RequestID: request.RequestID, OK: true, Counter: &delta, CounterExists: &exists}
	frame.Reset()
	if err := WriteResponse(&frame, response); err != nil {
		t.Fatal(err)
	}
	decodedResponse, err := ReadResponse(&frame)
	if err != nil || decodedResponse.Counter == nil || *decodedResponse.Counter != delta || decodedResponse.CounterExists == nil || !*decodedResponse.CounterExists {
		t.Fatalf("decoded counter response=%+v err=%v", decodedResponse, err)
	}
}

func TestCounterCompareAndSwapFramePreservesAbsentAndLargeValues(t *testing.T) {
	expected, exists, next := int64(9_223_372_036_854_775_000), true, int64(-9_223_372_036_854_774_000)
	request := Request{Version: Version, RequestID: "counter-cas-1", Operation: "counter-write", Namespace: "nekotori",
		GuildID: "guild-123", Key: "visits", ExpectedCounter: &expected, ExpectedCounterExists: &exists,
		CounterValue: &next, IdempotencyKey: "message-123"}
	var frame bytes.Buffer
	if err := WriteRequest(&frame, request); err != nil {
		t.Fatal(err)
	}
	decoded, err := ReadRequest(&frame)
	if err != nil || decoded.ExpectedCounter == nil || *decoded.ExpectedCounter != expected ||
		decoded.ExpectedCounterExists == nil || !*decoded.ExpectedCounterExists || decoded.CounterValue == nil || *decoded.CounterValue != next {
		t.Fatalf("decoded CAS request=%+v err=%v", decoded, err)
	}
	expected, exists, next = 0, false, 1
	request.ExpectedCounter, request.ExpectedCounterExists, request.CounterValue = &expected, &exists, &next
	frame.Reset()
	if err := WriteRequest(&frame, request); err != nil {
		t.Fatal(err)
	}
	decoded, err = ReadRequest(&frame)
	if err != nil || decoded.ExpectedCounter == nil || *decoded.ExpectedCounter != 0 || decoded.ExpectedCounterExists == nil ||
		*decoded.ExpectedCounterExists || decoded.CounterValue == nil || *decoded.CounterValue != 1 {
		t.Fatalf("decoded absent-state CAS request=%+v err=%v", decoded, err)
	}
}

func TestCollectionProtocolFrameRoundTrip(t *testing.T) {
	request := Request{Version: Version, RequestID: "list-index-zero", Operation: "list-read", DataTypeAction: "get",
		Namespace: "nekotori", GuildID: "guild-123", Key: "recent-events", Amount: 0}
	var frame bytes.Buffer
	if err := WriteRequest(&frame, request); err != nil {
		t.Fatal(err)
	}
	decoded, err := ReadRequest(&frame)
	if err != nil || decoded.Operation != request.Operation || decoded.DataTypeAction != request.DataTypeAction || decoded.Amount != 0 {
		t.Fatalf("decoded request=%+v err=%v", decoded, err)
	}
	members := []string{"first", "second"}
	changed, listLength := true, 2
	response := Response{Version: Version, RequestID: request.RequestID, OK: true, Members: &members, Changed: &changed, ListLength: &listLength}
	frame.Reset()
	if err := WriteResponse(&frame, response); err != nil {
		t.Fatal(err)
	}
	decodedResponse, err := ReadResponse(&frame)
	if err != nil || decodedResponse.Members == nil || len(*decodedResponse.Members) != 2 || (*decodedResponse.Members)[1] != "second" ||
		decodedResponse.Changed == nil || !*decodedResponse.Changed || decodedResponse.ListLength == nil || *decodedResponse.ListLength != 2 {
		t.Fatalf("decoded response=%+v err=%v", decodedResponse, err)
	}
}

func TestRequestReaderRejectsOversizedTruncatedAndUnknownFields(t *testing.T) {
	t.Run("oversized", func(t *testing.T) {
		var frame [4]byte
		binary.BigEndian.PutUint32(frame[:], MaxFrameBytes+1)
		if _, err := ReadRequest(bytes.NewReader(frame[:])); !errors.Is(err, ErrInvalidFrame) {
			t.Fatalf("oversized frame error=%v", err)
		}
	})
	t.Run("truncated", func(t *testing.T) {
		data := []byte{0, 0, 0, 4, '{', '"'}
		if _, err := ReadRequest(bytes.NewReader(data)); !errors.Is(err, ErrInvalidFrame) {
			t.Fatalf("truncated frame error=%v", err)
		}
	})
	t.Run("unknown field", func(t *testing.T) {
		payload := []byte(`{"version":1,"request_id":"r","operation":"health","unexpected":true}`)
		var frame bytes.Buffer
		var prefix [4]byte
		binary.BigEndian.PutUint32(prefix[:], uint32(len(payload)))
		frame.Write(prefix[:])
		frame.Write(payload)
		if _, err := ReadRequest(&frame); !errors.Is(err, ErrInvalidFrame) {
			t.Fatalf("unknown-field error=%v", err)
		}
	})
}

func FuzzReadRequest(f *testing.F) {
	var valid bytes.Buffer
	if err := WriteRequest(&valid, Request{Version: Version, RequestID: "seed-request", Operation: "health"}); err != nil {
		f.Fatal(err)
	}
	f.Add(valid.Bytes())
	f.Add([]byte{})
	f.Add([]byte{0, 0, 0, 0})
	f.Add([]byte{0xff, 0xff, 0xff, 0xff})
	f.Add([]byte{0, 0, 0, 2, '{', '}'})

	f.Fuzz(func(t *testing.T, frame []byte) {
		if len(frame) > MaxFrameBytes+4 {
			t.Skip()
		}
		request, err := ReadRequest(bytes.NewReader(frame))
		if err == nil {
			if err := ValidateRequest(request); err != nil {
				t.Fatalf("ReadRequest accepted an invalid request: %v", err)
			}
			var encoded bytes.Buffer
			if err := WriteRequest(&encoded, request); err != nil {
				t.Fatalf("accepted request could not be re-encoded: %v", err)
			}
		}
	})
}

func FuzzReadResponse(f *testing.F) {
	var valid bytes.Buffer
	if err := WriteResponse(&valid, Response{Version: Version, RequestID: "seed-response", OK: true}); err != nil {
		f.Fatal(err)
	}
	f.Add(valid.Bytes())
	f.Add([]byte{})
	f.Add([]byte{0, 0, 0, 0})
	f.Add([]byte{0xff, 0xff, 0xff, 0xff})
	f.Add([]byte{0, 0, 0, 2, '{', '}'})

	f.Fuzz(func(t *testing.T, frame []byte) {
		if len(frame) > MaxFrameBytes+4 {
			t.Skip()
		}
		response, err := ReadResponse(bytes.NewReader(frame))
		if err == nil {
			if response.Version != Version || response.RequestID == "" || len(response.RequestID) > maxIDBytes {
				t.Fatalf("ReadResponse accepted an invalid response envelope: %+v", response)
			}
			var encoded bytes.Buffer
			if err := WriteResponse(&encoded, response); err != nil {
				t.Fatalf("accepted response could not be re-encoded: %v", err)
			}
		}
	})
}
