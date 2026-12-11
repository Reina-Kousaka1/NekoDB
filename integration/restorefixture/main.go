package main

import (
	"crypto/rand"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/economy"
	"github.com/Reina-Kousaka1/NekoDB/internal/keyconfig"
	"github.com/Reina-Kousaka1/NekoDB/storage"
)

const oldID = "archive-1"
const activeID = "active-2"

func must(err error) {
	if err != nil {
		panic(err)
	}
}
func ok(v bool, label string) {
	if !v {
		panic(label)
	}
}

// This helper creates and checks synthetic drill fixtures only.
func main() {
	if len(os.Args) != 3 || (os.Args[1] != "seed" && os.Args[1] != "verify" && os.Args[1] != "verify-rekey") {
		panic("usage: restorefixture seed|verify|verify-rekey <fixture-directory>")
	}
	mode, root := os.Args[1], os.Args[2]
	keys := filepath.Join(root, "keys")
	id, path := activeID, filepath.Join(root, "restored.wal")
	expectedID := oldID
	if mode == "seed" {
		must(os.Mkdir(keys, 0700))
		for _, k := range []string{oldID, activeID} {
			b := make([]byte, 32)
			_, e := rand.Read(b)
			must(e)
			must(os.WriteFile(filepath.Join(keys, k+".key"), b, 0600))
			clear(b)
		}
		id, path = oldID, filepath.Join(root, "original.wal")
	} else {
		if mode == "verify-rekey" {
			keys = filepath.Join(root, "new-only")
			path = filepath.Join(root, "rekeyed.wal")
			expectedID = activeID
		}
		_, e := os.Stat(path)
		must(e)
	}
	ring, e := keyconfig.Load(keys, id, "")
	must(e)
	s, e := storage.OpenWithKeyring(path, ring)
	must(e)
	ok(s.KeyID() == expectedID, "embedded key ID")
	fixed := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)
	en, e := economy.NewScopedWithClock(s, economy.DailyConfig{Reward: 100, Cooldown: 24 * time.Hour}, "fixture-app\x00fixture", func() time.Time { return fixed })
	must(e)
	type account struct {
		Balance int64
		Entries []economy.LedgerEntry
	}
	snapshot := func() map[string]account {
		state := map[string]account{}
		for _, p := range [][2]string{{"guild-a", "user-1"}, {"guild-a", "user-2"}, {"guild-b", "user-1"}} {
			b, e := en.Balance(p[0], p[1])
			must(e)
			h, c, m, e := en.LedgerPage(p[0], p[1], "", 19)
			must(e)
			ok(c == "" && !m, "ledger appears truncated")
			audit, e := en.ReconcileWallet(p[0], p[1])
			must(e)
			ok(audit.Consistent, "ledger does not reconcile")
			state[p[0]+"/"+p[1]] = account{b, h}
		}
		return state
	}
	var before map[string]account
	dup := mode != "seed"
	if dup {
		before = snapshot()
	}
	d, e := en.ClaimDaily("guild-a", "user-1", "fixture-daily")
	must(e)
	ok(d.Balance == 100 && d.Duplicate == dup, "daily receipt")
	t, e := en.Transfer("guild-a", "user-1", "user-2", 25, "fixture-transfer")
	must(e)
	ok(t.SenderBalance == 75 && t.RecipientBalance == 25 && t.Duplicate == dup, "transfer receipt")
	p, e := en.Purchase("guild-a", "user-1", "fixture-purchase", economy.PurchaseConfig{ItemID: "silver-bell", Name: "Silver Bell", Price: 10, DefinitionVersion: 1})
	must(e)
	ok(p.Balance == 65 && p.Duplicate == dup, "purchase receipt")
	d2, e := en.ClaimDaily("guild-b", "user-1", "fixture-daily")
	must(e)
	ok(d2.Balance == 100 && d2.Duplicate == dup, "second guild daily receipt")
	after := snapshot()
	ok(after["guild-a/user-1"].Balance == 65 && after["guild-a/user-2"].Balance == 25 && after["guild-b/user-1"].Balance == 100, "unexpected balances")
	if dup {
		ok(reflect.DeepEqual(before, after), "state changed after retry")
		fmt.Fprintln(os.Stderr, "4/4 original receipts recognized; balances and ledger stayed unchanged")
	}
	must(s.Close())
	must(json.NewEncoder(os.Stdout).Encode(after))
}
