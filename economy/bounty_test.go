package economy

import (
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

func TestBountyEscrowsPaysOnceAndReplaysAfterRestart(t *testing.T) {
	now := time.Date(2026, 12, 2, 13, 0, 0, 0, time.UTC)
	path := filepath.Join(t.TempDir(), "bounty.wal")
	store, engine := openTestEngine(t, path, &now)
	defer func() { _ = store.Close() }()
	config := BountyConfig{MaxReward: 500, DefinitionVersion: 4}
	if _, err := engine.AdjustWallet("guild-a", "creator", "operator", 1_000, "synthetic bounty funding", "fund-bounty"); err != nil {
		t.Fatal(err)
	}
	created, err := engine.Bounty("create", "guild-a", "creator", "", "Find the missing moonstone.", 300, config, "create-1")
	if err != nil || created.State != "open" || created.WalletBalance != 700 || len(created.BountyID) != 16 {
		t.Fatalf("created=%+v err=%v", created, err)
	}
	replayCreate, err := engine.Bounty("create", "guild-a", "creator", "", "Find the missing moonstone.", 300, config, "create-1")
	if err != nil || !replayCreate.Duplicate || replayCreate.BountyID != created.BountyID {
		t.Fatalf("create replay=%+v err=%v", replayCreate, err)
	}
	if _, err := engine.Bounty("create", "guild-a", "creator", "", "Find the missing silver moonstone.", 300, config, "create-1"); !errors.Is(err, ErrIdempotency) {
		t.Fatalf("changed create payload error=%v", err)
	}
	if balance, err := engine.Balance("guild-a", "creator"); err != nil || balance != 700 {
		t.Fatalf("creator wallet=%d err=%v", balance, err)
	}
	if status, err := engine.BountyStatus("guild-b", created.BountyID); err != nil || status.GuildID != "guild-b" || status.CreatorID != "" {
		if !errors.Is(err, ErrBountyNotFound) {
			t.Fatalf("cross-guild lookup status=%+v err=%v", status, err)
		}
	}
	if _, err := engine.Bounty("claim", "guild-a", "creator", created.BountyID, "", 0, config, "claim-self"); !errors.Is(err, ErrBountySelfClaim) {
		t.Fatalf("creator self-claim error=%v", err)
	}
	claimed, err := engine.Bounty("claim", "guild-a", "helper", created.BountyID, "", 0, config, "claim-1")
	if err != nil || claimed.State != "claimed" || claimed.ClaimantID != "helper" {
		t.Fatalf("claim=%+v err=%v", claimed, err)
	}
	approved, err := engine.Bounty("approve", "guild-a", "creator", created.BountyID, "", 0, config, "approve-1")
	if err != nil || approved.State != "approved" || approved.WalletBalance != 300 {
		t.Fatalf("approve=%+v err=%v", approved, err)
	}
	if _, err := engine.Bounty("approve", "guild-a", "creator", created.BountyID, "", 0, config, "approve-again"); !errors.Is(err, ErrBountyNotOpen) {
		t.Fatalf("second approval error=%v", err)
	}
	if balance, err := engine.Balance("guild-a", "helper"); err != nil || balance != 300 {
		t.Fatalf("claimant wallet=%d err=%v", balance, err)
	}
	if _, err := engine.ReconcileWallet("guild-a", "creator"); err != nil {
		t.Fatalf("creator ledger reconciliation: %v", err)
	}
	if report, err := engine.ReconcileWallet("guild-a", "helper"); err != nil || !report.Consistent || report.WalletBalance != 300 {
		t.Fatalf("claimant ledger report=%+v err=%v", report, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, engine = openTestEngine(t, path, &now)
	defer store.Close()
	status, err := engine.BountyStatus("guild-a", created.BountyID)
	if err != nil || status.State != "approved" || status.WalletBalance != 0 {
		t.Fatalf("reopened status=%+v err=%v", status, err)
	}
	replayApprove, err := engine.Bounty("approve", "guild-a", "creator", created.BountyID, "", 0, config, "approve-1")
	if err != nil || !replayApprove.Duplicate || replayApprove.State != "approved" || replayApprove.WalletBalance != 300 {
		t.Fatalf("approval replay after restart=%+v err=%v", replayApprove, err)
	}
	if balance, err := engine.Balance("guild-a", "helper"); err != nil || balance != 300 {
		t.Fatalf("reopened claimant wallet=%d err=%v", balance, err)
	}
}

func TestBountyCancelReturnsEscrowAndGuildsAreIsolated(t *testing.T) {
	now := time.Date(2026, 12, 2, 13, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "bounty-cancel.wal"), &now)
	defer store.Close()
	config := BountyConfig{MaxReward: 1_000, DefinitionVersion: 1}
	if _, err := engine.AdjustWallet("guild", "creator", "operator", 500, "synthetic test funding", "fund-cancel"); err != nil {
		t.Fatal(err)
	}
	created, err := engine.Bounty("create", "guild", "creator", "", "Complete the garden map.", 200, config, "create-cancel")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Bounty("claim", "guild", "helper", created.BountyID, "", 0, config, "claim-cancel"); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Bounty("decline", "guild", "creator", created.BountyID, "", 0, config, "decline-cancel"); err != nil {
		t.Fatal(err)
	}
	open, err := engine.BountyStatus("guild", created.BountyID)
	if err != nil || open.State != "open" || open.ClaimantID != "" {
		t.Fatalf("declined bounty=%+v err=%v", open, err)
	}
	cancelled, err := engine.Bounty("cancel", "guild", "creator", created.BountyID, "", 0, config, "cancel-1")
	if err != nil || cancelled.State != "cancelled" || cancelled.WalletBalance != 500 {
		t.Fatalf("cancelled=%+v err=%v", cancelled, err)
	}
	if balance, err := engine.Balance("guild", "creator"); err != nil || balance != 500 {
		t.Fatalf("refund wallet=%d err=%v", balance, err)
	}
	if items, err := engine.ListBounties("guild", "", maxBountyListPageSize); err != nil || len(items) != 0 {
		t.Fatalf("active bounties=%+v err=%v", items, err)
	}
	if _, err := engine.Bounty("create", "guild", "creator", "", "Over the moon reward.", 1_001, config, "over-limit"); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("over-limit reward error=%v", err)
	}
}

func TestConcurrentBountyClaimsCannotPayTwoMembers(t *testing.T) {
	now := time.Date(2026, 12, 2, 13, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "bounty-race.wal"), &now)
	defer store.Close()
	config := BountyConfig{MaxReward: 1_000, DefinitionVersion: 1}
	if _, err := engine.AdjustWallet("guild", "creator", "operator", 1_000, "synthetic test funding", "fund-race"); err != nil {
		t.Fatal(err)
	}
	created, err := engine.Bounty("create", "guild", "creator", "", "Find the silver bell.", 400, config, "create-race")
	if err != nil {
		t.Fatal(err)
	}
	const workers = 12
	var wg sync.WaitGroup
	var mu sync.Mutex
	claimed, rejected := 0, 0
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			user := fmt.Sprintf("helper-%d", index)
			_, claimErr := engine.Bounty("claim", "guild", user, created.BountyID, "", 0, config, "claim-"+user)
			mu.Lock()
			defer mu.Unlock()
			if claimErr == nil {
				claimed++
			} else if errors.Is(claimErr, ErrBountyNotOpen) || errors.Is(claimErr, storage.ErrTransactionConflict) {
				rejected++
			} else {
				t.Errorf("unexpected claim error: %v", claimErr)
			}
		}(i)
	}
	wg.Wait()
	if claimed != 1 || rejected != workers-1 {
		t.Fatalf("claimed=%d rejected=%d", claimed, rejected)
	}
	status, err := engine.BountyStatus("guild", created.BountyID)
	if err != nil || status.State != "claimed" || status.ClaimantID == "" {
		t.Fatalf("final bounty status=%+v err=%v", status, err)
	}
	approved, err := engine.Bounty("approve", "guild", "creator", created.BountyID, "", 0, config, "approve-race")
	if err != nil || approved.State != "approved" {
		t.Fatalf("approve=%+v err=%v", approved, err)
	}
	for i := 0; i < workers; i++ {
		balance, err := engine.Balance("guild", fmt.Sprintf("helper-%d", i))
		if err != nil {
			t.Fatal(err)
		}
		want := int64(0)
		if fmt.Sprintf("helper-%d", i) == status.ClaimantID {
			want = 400
		}
		if balance != want {
			t.Fatalf("helper %d wallet=%d want=%d", i, balance, want)
		}
	}
}

func TestBountyCanStillBeCancelledAtTransitionLimit(t *testing.T) {
	now := time.Date(2026, 12, 2, 13, 0, 0, 0, time.UTC)
	store, engine := openTestEngine(t, filepath.Join(t.TempDir(), "bounty-limit.wal"), &now)
	defer func() { _ = store.Close() }()
	config := BountyConfig{MaxReward: 100, DefinitionVersion: 1}
	if _, err := engine.AdjustWallet("guild", "creator", "operator", 100, "synthetic bounty funding", "seed-bounty-limit"); err != nil {
		t.Fatal(err)
	}
	created, err := engine.Bounty("create", "guild", "creator", "", "Find the silver bell.", 100, config, "create-limit")
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 15; i++ {
		claimKey := fmt.Sprintf("claim-limit-%d", i)
		declineKey := fmt.Sprintf("decline-limit-%d", i)
		if _, err := engine.Bounty("claim", "guild", "helper", created.BountyID, "", 0, config, claimKey); err != nil {
			t.Fatalf("claim %d: %v", i, err)
		}
		if _, err := engine.Bounty("decline", "guild", "creator", created.BountyID, "", 0, config, declineKey); err != nil {
			t.Fatalf("decline %d: %v", i, err)
		}
	}
	if _, err := engine.Bounty("claim", "guild", "helper", created.BountyID, "", 0, config, "claim-at-limit"); err != nil {
		t.Fatal(err)
	}
	cancelled, err := engine.Bounty("cancel", "guild", "creator", created.BountyID, "", 0, config, "cancel-at-limit")
	if err != nil || cancelled.State != "cancelled" || cancelled.WalletBalance != 100 {
		t.Fatalf("cancel at transition cap=%+v err=%v", cancelled, err)
	}
}
