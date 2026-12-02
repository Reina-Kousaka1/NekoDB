package economy

import (
	"encoding/json"
	"errors"
	"math"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

const miningCycle = 24 * time.Hour

var (
	ErrRigOwned             = errors.New("guild member already owns a mining rig")
	ErrRigMissing           = errors.New("guild member has no mining rig")
	ErrRigPowerActive       = errors.New("mining rig electricity is already paid for this cycle")
	ErrRigPowerNeeded       = errors.New("mining rig needs a paid electricity cycle")
	ErrRigNotReady          = errors.New("mining cycle is not ready")
	ErrRigDefinitionChanged = errors.New("mining rig asset definition does not match the stored rig")
)

// MiningRigConfig defines a virtual, non-convertible mining simulation.
type MiningRigConfig struct {
	PurchaseCost      int64
	ElectricityCost   int64
	AssetID           string
	UnitsPerCycle     int64
	DefinitionVersion uint64
}

// MiningRigResult reports a rig action and a separate virtual-asset balance.
type MiningRigResult struct {
	Action            string    `json:"action"`
	GuildID           string    `json:"guild_id"`
	OwnerID           string    `json:"owner_id"`
	AssetID           string    `json:"asset_id"`
	AssetBalance      int64     `json:"asset_balance"`
	WalletBalance     int64     `json:"wallet_balance"`
	Cost              int64     `json:"cost,omitempty"`
	Units             int64     `json:"units,omitempty"`
	PowerPaid         bool      `json:"power_paid"`
	ProductionReadyAt time.Time `json:"production_ready_at,omitempty"`
	PurchasedAt       time.Time `json:"purchased_at"`
	LastMinedAt       time.Time `json:"last_mined_at,omitempty"`
	DefinitionVersion uint64    `json:"definition_version,omitempty"`
	Duplicate         bool      `json:"-"`
}

type miningRigRecord struct {
	PurchasedAt       time.Time `json:"purchased_at"`
	AssetID           string    `json:"asset_id"`
	UnitsPerCycle     int64     `json:"units_per_cycle"`
	PurchaseCost      int64     `json:"purchase_cost"`
	ElectricityCost   int64     `json:"electricity_cost"`
	DefinitionVersion uint64    `json:"definition_version"`
	PowerPaid         bool      `json:"power_paid"`
	ProductionReadyAt time.Time `json:"production_ready_at,omitempty"`
	LastMinedAt       time.Time `json:"last_mined_at,omitempty"`
}

type virtualAssetBalance struct {
	Balance int64 `json:"balance"`
}
type persistedMiningRig struct {
	Fingerprint string          `json:"fingerprint"`
	Result      MiningRigResult `json:"result"`
}

// MiningRig serializes rig purchase, per-cycle electricity payment, and
// virtual-token production. Virtual tokens never enter the NekoCoin wallet.
func (e *Engine) MiningRig(action, guildID, ownerID, requestID string, config MiningRigConfig) (MiningRigResult, error) {
	if e == nil || e.store == nil || !safeID.MatchString(guildID) || !safeID.MatchString(ownerID) ||
		!validMiningRigConfig(config) || (action != "status" && action != "build" && action != "power" && action != "collect") ||
		(action == "status" && requestID != "") || (action != "status" && !safeID.MatchString(requestID)) {
		return MiningRigResult{}, ErrInvalidRequest
	}
	now := e.now().UTC().Truncate(time.Millisecond)
	if now.UnixMilli() <= 0 {
		return MiningRigResult{}, ErrInvalidRequest
	}
	rigKey := e.key("mining-rig:" + guildID + ":" + ownerID)
	walletKey := e.key("account:" + guildID + ":" + ownerID)
	assetKey := e.key("virtual-asset:" + guildID + ":" + ownerID + ":" + config.AssetID)
	if action == "status" {
		var result MiningRigResult
		err := e.store.View(func(tx storage.ReadTx) error {
			record, exists, err := readMiningRig(tx, rigKey)
			if err != nil {
				return err
			}
			if !exists {
				return ErrRigMissing
			}
			var wallet account
			if raw, ok := tx.Get(walletKey); ok && json.Unmarshal(raw, &wallet) != nil {
				return storage.ErrCorrupt
			}
			if invalidAccount(wallet) {
				return storage.ErrCorrupt
			}
			asset, err := readVirtualAsset(tx, assetKey)
			if err != nil {
				return err
			}
			if record.AssetID != config.AssetID {
				return ErrRigDefinitionChanged
			}
			result = miningRigStatus(action, guildID, ownerID, record, wallet.Balance, asset.Balance)
			return nil
		})
		return result, err
	}
	txID := "mining-rig:" + hashID(e.scope+"\x00"+guildID+"\x00"+ownerID+"\x00"+requestID)
	fingerprint := requestFingerprintScoped(e.scope, guildID, ownerID, "mining-rig:v1:"+action+":"+jsonFingerprint(config))
	receiptKey, historyKey := e.key("mining-rig-receipt:"+hashID(txID)), e.key("mining-rig-history:"+hashID(txID))
	var result MiningRigResult
	receipt, err := e.store.Transact(txID, fingerprint, func(tx storage.ReadTx) ([]storage.Mutation, error) {
		record, exists, err := readMiningRig(tx, rigKey)
		if err != nil {
			return nil, err
		}
		var wallet account
		if raw, ok := tx.Get(walletKey); ok && json.Unmarshal(raw, &wallet) != nil {
			return nil, storage.ErrCorrupt
		}
		if invalidAccount(wallet) {
			return nil, storage.ErrCorrupt
		}
		asset, err := readVirtualAsset(tx, assetKey)
		if err != nil {
			return nil, err
		}
		walletDelta, units, cost := int64(0), int64(0), int64(0)
		switch action {
		case "build":
			if exists {
				return nil, ErrRigOwned
			}
			if wallet.Balance < config.PurchaseCost {
				return nil, ErrInsufficient
			}
			wallet.Balance -= config.PurchaseCost
			walletDelta, cost = -config.PurchaseCost, config.PurchaseCost
			record = miningRigRecord{PurchasedAt: now, AssetID: config.AssetID, UnitsPerCycle: config.UnitsPerCycle,
				PurchaseCost: config.PurchaseCost, ElectricityCost: config.ElectricityCost, DefinitionVersion: config.DefinitionVersion}
		case "power":
			if !exists {
				return nil, ErrRigMissing
			}
			if record.AssetID != config.AssetID {
				return nil, ErrRigDefinitionChanged
			}
			if record.PowerPaid {
				return nil, ErrRigPowerActive
			}
			if wallet.Balance < record.ElectricityCost {
				return nil, ErrInsufficient
			}
			wallet.Balance -= record.ElectricityCost
			walletDelta, cost = -record.ElectricityCost, record.ElectricityCost
			record.PowerPaid, record.ProductionReadyAt = true, now.Add(miningCycle)
		case "collect":
			if !exists {
				return nil, ErrRigMissing
			}
			if record.AssetID != config.AssetID {
				return nil, ErrRigDefinitionChanged
			}
			if !record.PowerPaid {
				return nil, ErrRigPowerNeeded
			}
			if now.Before(record.ProductionReadyAt) {
				return nil, ErrRigNotReady
			}
			if asset.Balance > math.MaxInt64-record.UnitsPerCycle {
				return nil, ErrOverflow
			}
			asset.Balance += record.UnitsPerCycle
			units = record.UnitsPerCycle
			record.PowerPaid, record.ProductionReadyAt, record.LastMinedAt = false, time.Time{}, now
		}
		result = miningRigStatus(action, guildID, ownerID, record, wallet.Balance, asset.Balance)
		result.Cost, result.Units = cost, units
		if action == "collect" {
			result.Units = units
		}
		rigBytes, err := json.Marshal(record)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		assetBytes, err := json.Marshal(asset)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		receiptBytes, err := json.Marshal(persistedMiningRig{Fingerprint: fingerprint, Result: result})
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		historyBytes, err := json.Marshal(result)
		if err != nil {
			return nil, storage.ErrCorrupt
		}
		mutations := []storage.Mutation{{Key: rigKey, Value: rigBytes}, {Key: assetKey, Value: assetBytes},
			{Key: receiptKey, Value: receiptBytes}, {Key: historyKey, Value: historyBytes}}
		if walletDelta != 0 {
			walletBytes, err := json.Marshal(wallet)
			if err != nil {
				return nil, storage.ErrCorrupt
			}
			mutations = append(mutations, storage.Mutation{Key: walletKey, Value: walletBytes})
			kind := "mining-rig-buy"
			if action == "power" {
				kind = "mining-electricity"
			}
			ledger, err := e.ledgerMutations(tx, LedgerEntry{ID: hashID(txID), GuildID: guildID, UserID: ownerID,
				Kind: kind, WalletDelta: walletDelta, WalletBalance: wallet.Balance, BankBalance: wallet.BankBalance,
				Reference: hashID(txID), OccurredAt: now})
			if err != nil {
				return nil, err
			}
			mutations = append(mutations, ledger...)
		}
		// Asset production is recorded in its own virtual-asset history namespace,
		// separate from the NekoCoin wallet ledger.
		if units > 0 {
			assetHistory, err := json.Marshal(map[string]any{"guild_id": guildID, "owner_id": ownerID, "asset_id": config.AssetID,
				"units": units, "balance": asset.Balance, "occurred_at": now, "reference": hashID(txID)})
			if err != nil {
				return nil, storage.ErrCorrupt
			}
			mutations = append(mutations, storage.Mutation{Key: e.key("virtual-asset-history:" + hashID(txID)), Value: assetHistory})
		}
		return mutations, nil
	})
	if errors.Is(err, storage.ErrIdempotencyConflict) {
		return MiningRigResult{}, ErrIdempotency
	}
	if err != nil {
		return MiningRigResult{}, err
	}
	if receipt.Duplicate {
		encoded, found, readErr := e.store.Get(receiptKey)
		if readErr != nil {
			return MiningRigResult{}, readErr
		}
		if !found {
			return MiningRigResult{}, storage.ErrCorrupt
		}
		var prior persistedMiningRig
		if json.Unmarshal(encoded, &prior) != nil || prior.Fingerprint != fingerprint {
			return MiningRigResult{}, storage.ErrCorrupt
		}
		prior.Result.Duplicate = true
		return prior.Result, nil
	}
	return result, nil
}

func validMiningRigConfig(c MiningRigConfig) bool {
	return c.PurchaseCost > 0 && c.PurchaseCost <= maxCompanyAmount && c.ElectricityCost > 0 && c.ElectricityCost <= maxCompanyAmount &&
		safeID.MatchString(c.AssetID) &&
		c.UnitsPerCycle > 0 && c.UnitsPerCycle <= maxCompanyAmount && c.DefinitionVersion > 0
}

func readMiningRig(tx storage.ReadTx, key string) (miningRigRecord, bool, error) {
	raw, found := tx.Get(key)
	if !found {
		return miningRigRecord{}, false, nil
	}
	var record miningRigRecord
	if json.Unmarshal(raw, &record) != nil || record.PurchasedAt.IsZero() || !safeID.MatchString(record.AssetID) ||
		record.UnitsPerCycle <= 0 || record.PurchaseCost <= 0 || record.ElectricityCost <= 0 || record.DefinitionVersion == 0 ||
		(record.PowerPaid && (record.ProductionReadyAt.IsZero() || record.ProductionReadyAt.Before(record.PurchasedAt))) ||
		(!record.PowerPaid && !record.ProductionReadyAt.IsZero()) || (!record.LastMinedAt.IsZero() && record.LastMinedAt.Before(record.PurchasedAt)) {
		return miningRigRecord{}, false, storage.ErrCorrupt
	}
	return record, true, nil
}

func readVirtualAsset(tx storage.ReadTx, key string) (virtualAssetBalance, error) {
	raw, found := tx.Get(key)
	if !found {
		return virtualAssetBalance{}, nil
	}
	var asset virtualAssetBalance
	if json.Unmarshal(raw, &asset) != nil || asset.Balance < 0 {
		return virtualAssetBalance{}, storage.ErrCorrupt
	}
	return asset, nil
}

func miningRigStatus(action, guildID, ownerID string, record miningRigRecord, walletBalance, assetBalance int64) MiningRigResult {
	return MiningRigResult{Action: action, GuildID: guildID, OwnerID: ownerID, AssetID: record.AssetID,
		AssetBalance: assetBalance, WalletBalance: walletBalance, PowerPaid: record.PowerPaid,
		ProductionReadyAt: record.ProductionReadyAt, PurchasedAt: record.PurchasedAt, LastMinedAt: record.LastMinedAt,
		DefinitionVersion: record.DefinitionVersion}
}
