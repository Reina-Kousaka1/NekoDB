package datatype

import (
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

func TestSetMembershipResultsAreIdempotentAndPersistent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "set.wal")
	key := []byte("0123456789abcdef0123456789abcdef")
	store, err := storage.Open(path, key)
	if err != nil {
		t.Fatal(err)
	}
	sets, _ := NewSets(store)
	changed, receipt, err := sets.Add("add-blue", "app/nekotori/guild/123/colors", "blue")
	if err != nil || !changed || receipt.Duplicate {
		t.Fatalf("first add changed=%v receipt=%+v err=%v", changed, receipt, err)
	}
	changed, receipt, err = sets.Add("add-blue-again", "app/nekotori/guild/123/colors", "blue")
	if err != nil || changed || receipt.Duplicate {
		t.Fatalf("duplicate member add changed=%v receipt=%+v err=%v", changed, receipt, err)
	}
	changed, receipt, err = sets.Remove("remove-blue", "app/nekotori/guild/123/colors", "blue")
	if err != nil || !changed || receipt.Duplicate {
		t.Fatalf("remove changed=%v receipt=%+v err=%v", changed, receipt, err)
	}
	if changed, _, err = sets.Add("add-blue-later", "app/nekotori/guild/123/colors", "blue"); err != nil || !changed {
		t.Fatalf("later add changed=%v err=%v", changed, err)
	}
	changed, receipt, err = sets.Remove("remove-blue", "app/nekotori/guild/123/colors", "blue")
	if err != nil || !changed || !receipt.Duplicate {
		t.Fatalf("remove replay changed=%v receipt=%+v err=%v", changed, receipt, err)
	}
	if _, _, err := sets.Add("remove-blue", "app/nekotori/guild/123/colors", "blue"); !errors.Is(err, storage.ErrIdempotencyConflict) {
		t.Fatalf("changed operation replay err=%v", err)
	}
	if _, _, err := sets.Add("guild-isolation", "app/nekotori/guild/456/colors", "green"); err != nil {
		t.Fatal(err)
	}
	members, err := sets.Members("app/nekotori/guild/123/colors")
	if err != nil || len(members) != 1 || members[0] != "blue" {
		t.Fatalf("guild 123 members=%v err=%v", members, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = storage.Open(path, key)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	sets, _ = NewSets(store)
	members, err = sets.Members("app/nekotori/guild/123/colors")
	if err != nil || len(members) != 1 || members[0] != "blue" {
		t.Fatalf("reopened members=%v err=%v", members, err)
	}
	changed, receipt, err = sets.Remove("remove-blue", "app/nekotori/guild/123/colors", "blue")
	if err != nil || !changed || !receipt.Duplicate {
		t.Fatalf("reopened replay changed=%v receipt=%+v err=%v", changed, receipt, err)
	}
}

func TestSetConcurrentAddsDoNotLoseMembers(t *testing.T) {
	store, err := storage.Open(filepath.Join(t.TempDir(), "set.wal"), []byte("0123456789abcdef0123456789abcdef"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	sets, _ := NewSets(store)
	const workers = 12
	var wait sync.WaitGroup
	errorsFound := make(chan error, workers)
	for i := range workers {
		wait.Add(1)
		go func(i int) {
			defer wait.Done()
			_, _, addErr := sets.Add(fmt.Sprintf("parallel-%02d", i), "guild/123/parallel", fmt.Sprintf("member-%02d", i))
			errorsFound <- addErr
		}(i)
	}
	wait.Wait()
	close(errorsFound)
	for err := range errorsFound {
		if err != nil {
			t.Fatalf("concurrent add error=%v", err)
		}
	}
	members, err := sets.Members("guild/123/parallel")
	if err != nil || len(members) != workers {
		t.Fatalf("concurrent members=%v err=%v", members, err)
	}
}

func TestSetBoundsAndCorruptRecordsFailClosed(t *testing.T) {
	store, err := storage.Open(filepath.Join(t.TempDir(), "set.wal"), []byte("0123456789abcdef0123456789abcdef"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	sets, _ := NewSets(store)
	if _, _, err := sets.Add("invalid", "guild/123/set", "bad\nmember"); !errors.Is(err, ErrInvalidSetMember) {
		t.Fatalf("invalid member error=%v", err)
	}
	full := make([]string, maxSetMembers)
	for i := range full {
		full[i] = fmt.Sprintf("member-%03d", i)
	}
	encoded, err := json.Marshal(full)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Commit("seed-full-set", []storage.Mutation{{Key: setKey("guild/123/full"), Value: encoded}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := sets.Add("full-set-add", "guild/123/full", "member-extra"); !errors.Is(err, ErrSetLimit) {
		t.Fatalf("full set error=%v", err)
	}
	for name, data := range map[string][]byte{
		"unsorted":  []byte(`[` + `"z","a"` + `]`),
		"duplicate": []byte(`[` + `"a","a"` + `]`),
		"malformed": []byte(`not-json`),
	} {
		if _, err := store.Commit("seed-"+name, []storage.Mutation{{Key: setKey("guild/123/" + name), Value: data}}); err != nil {
			t.Fatal(err)
		}
		if _, err := sets.Members("guild/123/" + name); !errors.Is(err, ErrSetCorrupt) {
			t.Errorf("%s set error=%v", name, err)
		}
	}
}
