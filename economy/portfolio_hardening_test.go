package economy

import (
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestConcurrentPortfolioPurchasesHaveOneWinner(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "portfolio-buy-race.wal"), &now)
	defer store.Close()
	companyConfig := CompanyPortfolioConfig{DefinitionVersion: 1, Assets: []CompanyAssetDefinition{{
		ID: "tea-shop", Name: "Tea Shop", FoundingCost: 10, DailyRevenue: 2,
	}}}
	propertyConfig := PropertyPortfolioConfig{DefinitionVersion: 1, Assets: []PropertyAssetDefinition{{
		ID: "cottage", Name: "Moon Cottage", PurchaseCost: 10, DailyIncome: 2,
	}}}
	for _, kind := range []string{"company", "property"} {
		t.Run(kind, func(t *testing.T) {
			const contenders = 6
			guild, owner := "guild-"+kind, "owner-"+kind
			if _, err := engine.AdjustWallet(guild, owner, "operator", 10, "synthetic purchase race funding", "race-fund-"+kind); err != nil {
				t.Fatal(err)
			}
			start := make(chan struct{})
			var wg sync.WaitGroup
			var mu sync.Mutex
			winners, alreadyOwned, otherErrors := 0, 0, 0
			for i := 0; i < contenders; i++ {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					<-start
					var err error
					if kind == "company" {
						_, err = engine.CompanyPortfolio("found", "guild-company", "owner-company", "tea-shop", fmt.Sprintf("Tea %d", i), fmt.Sprintf("race-company-%d", i), companyConfig)
					} else {
						_, err = engine.PropertyPortfolio("buy", "guild-property", "owner-property", "cottage", fmt.Sprintf("race-property-%d", i), propertyConfig)
					}
					mu.Lock()
					defer mu.Unlock()
					switch {
					case err == nil:
						winners++
					case errors.Is(err, ErrCompanyExists) || errors.Is(err, ErrPropertyOwned):
						alreadyOwned++
					default:
						otherErrors++
					}
				}(i)
			}
			close(start)
			wg.Wait()
			if winners != 1 || alreadyOwned != contenders-1 || otherErrors != 0 {
				t.Fatalf("winners=%d already-owned=%d other-errors=%d", winners, alreadyOwned, otherErrors)
			}
			audit, err := engine.ReconcileWallet(guild, owner)
			if err != nil || !audit.Consistent || audit.WalletBalance != 0 {
				t.Fatalf("wallet after competing purchases=%+v err=%v", audit, err)
			}
		})
	}
}

func TestConcurrentCompanyFoundingKeepsGuildAndUserStateIsolated(t *testing.T) {
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "company-isolation-race.wal"), &now)
	defer store.Close()
	config := CompanyPortfolioConfig{DefinitionVersion: 1, Assets: []CompanyAssetDefinition{{
		ID: "tea-shop", Name: "Tea Shop", FoundingCost: 25, DailyRevenue: 4,
	}}}
	const guilds, membersPerGuild = 8, 4
	for guild := 0; guild < guilds; guild++ {
		for member := 0; member < membersPerGuild; member++ {
			if _, err := engine.AdjustWallet(fmt.Sprintf("guild-%d", guild), fmt.Sprintf("member-%d", member), "operator", 100,
				"synthetic cross-guild isolation funding", fmt.Sprintf("isolation-fund-%d-%d", guild, member)); err != nil {
				t.Fatal(err)
			}
		}
	}
	start := make(chan struct{})
	var wg sync.WaitGroup
	errCh := make(chan error, guilds*membersPerGuild)
	for guild := 0; guild < guilds; guild++ {
		for member := 0; member < membersPerGuild; member++ {
			guildID, ownerID := fmt.Sprintf("guild-%d", guild), fmt.Sprintf("member-%d", member)
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				_, err := engine.CompanyPortfolio("found", guildID, ownerID, "tea-shop", "Night Owls", "isolation-found-"+guildID+"-"+ownerID, config)
				errCh <- err
			}()
		}
	}
	close(start)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("parallel founding: %v", err)
		}
	}
	for guild := 0; guild < guilds; guild++ {
		for member := 0; member < membersPerGuild; member++ {
			guildID, ownerID := fmt.Sprintf("guild-%d", guild), fmt.Sprintf("member-%d", member)
			status, err := engine.CompanyPortfolio("status", guildID, ownerID, "tea-shop", "", "", config)
			if err != nil || status.Balance != 75 || len(status.Assets) != 1 || !status.Assets[0].Owned {
				t.Fatalf("isolated guild=%s member=%s status=%+v err=%v", guildID, ownerID, status, err)
			}
			audit, err := engine.ReconcileWallet(guildID, ownerID)
			if err != nil || !audit.Consistent || audit.WalletBalance != 75 {
				t.Fatalf("isolated ledger guild=%s member=%s audit=%+v err=%v", guildID, ownerID, audit, err)
			}
		}
	}
}
