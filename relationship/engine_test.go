package relationship

import (
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

func openTestStore(t *testing.T) *storage.Store {
	t.Helper()
	store, err := storage.Open(filepath.Join(t.TempDir(), "store.wal"), []byte("0123456789abcdef0123456789abcdef"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func TestRelationshipLifecycleIsGuildScopedAndIdempotent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store.wal")
	key := []byte("0123456789abcdef0123456789abcdef")
	store, err := storage.Open(path, key)
	if err != nil {
		t.Fatal(err)
	}
	engine, err := New(store, "nekotori", "main")
	if err != nil {
		t.Fatal(err)
	}
	proposal, err := engine.Change("guild-a", "user-a", "user-b", "propose", "proposal-1")
	if err != nil || proposal.Relationship == nil || proposal.Relationship.Status != "pending" {
		t.Fatalf("proposal=%+v err=%v", proposal, err)
	}
	replay, err := engine.Change("guild-a", "user-a", "user-b", "propose", "proposal-1")
	if err != nil || !replay.Duplicate || replay.Relationship.ID != proposal.Relationship.ID {
		t.Fatalf("proposal replay=%+v err=%v", replay, err)
	}
	if _, err := engine.Change("guild-a", "user-b", "user-a", "accept", "accept-wrong-request"); err != nil {
		t.Fatal("recipient accepts proposal:", err)
	}
	status, err := engine.Get("guild-a", "user-a")
	if err != nil || !status.Found || status.Relationship.Status != "married" {
		t.Fatalf("accepted status=%+v err=%v", status, err)
	}
	if _, err := engine.Change("guild-a", "user-c", "user-a", "propose", "second-proposal"); !errors.Is(err, ErrConflict) {
		t.Fatalf("already partnered member accepted proposal: %v", err)
	}
	if _, err := engine.Change("guild-b", "user-a", "user-c", "propose", "other-guild-proposal"); err != nil {
		t.Fatalf("guild isolation rejected separate relationship: %v", err)
	}
	if _, err := engine.Change("guild-a", "user-a", "user-b", "divorce", "divorce-1"); err != nil {
		t.Fatal("divorce:", err)
	}
	if state, err := engine.Get("guild-a", "user-a"); err != nil || state.Found {
		t.Fatalf("divorced relationship remained active: %+v err=%v", state, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal("close store:", err)
	}
	store, err = storage.Open(path, key)
	if err != nil {
		t.Fatal("reopen store:", err)
	}
	defer store.Close()
	engine, err = New(store, "nekotori", "main")
	if err != nil {
		t.Fatal(err)
	}
	replay, err = engine.Change("guild-a", "user-a", "user-b", "propose", "proposal-1")
	if err != nil || !replay.Duplicate || replay.Relationship.ID != proposal.Relationship.ID || replay.Relationship.Status != "pending" {
		t.Fatalf("persisted proposal receipt=%+v err=%v", replay, err)
	}
}

func TestRelationshipActionsRequireCorrectParticipantAndRejectKeyReuse(t *testing.T) {
	engine, err := New(openTestStore(t), "nekotori", "main")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Change("guild", "a", "b", "propose", "proposal"); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Change("guild", "a", "b", "accept", "wrong-actor"); !errors.Is(err, ErrNoProposal) {
		t.Fatalf("proposer accepted own request: %v", err)
	}
	if _, err := engine.Change("guild", "guild-outsider", "b", "decline", "outsider-decline"); !errors.Is(err, ErrNoProposal) {
		t.Fatalf("outsider declined proposal: %v", err)
	}
	if _, err := engine.Change("guild", "b", "c", "accept", "wrong-target"); !errors.Is(err, ErrNoProposal) {
		t.Fatalf("wrong target accepted proposal: %v", err)
	}
	if _, err := engine.Change("guild", "a", "c", "propose", "proposal"); !errors.Is(err, ErrIdempotency) {
		t.Fatalf("changed payload reused idempotency key: %v", err)
	}
	if _, err := engine.Change("guild", "b", "a", "decline", "decline"); err != nil {
		t.Fatal("recipient decline:", err)
	}
	if state, err := engine.Get("guild", "b"); err != nil || state.Found {
		t.Fatalf("declined relationship remained active: %+v err=%v", state, err)
	}
}

func TestConcurrentProposalsCannotGiveOneMemberTwoPartners(t *testing.T) {
	engine, err := New(openTestStore(t), "nekotori", "main")
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	results := make(chan error, 2)
	for i, target := range []string{"target-a", "target-b"} {
		wg.Add(1)
		go func(i int, target string) {
			defer wg.Done()
			_, err := engine.Change("guild", "proposer", target, "propose", string(rune('a'+i)))
			results <- err
		}(i, target)
	}
	wg.Wait()
	close(results)
	succeeded, conflicted := 0, 0
	for err := range results {
		switch {
		case err == nil:
			succeeded++
		case errors.Is(err, ErrConflict):
			conflicted++
		default:
			t.Fatalf("unexpected concurrent proposal result: %v", err)
		}
	}
	if succeeded != 1 || conflicted != 1 {
		t.Fatalf("concurrent proposals succeeded=%d conflicted=%d", succeeded, conflicted)
	}
}

func TestGetRemainsConsistentDuringRelationshipTransitions(t *testing.T) {
	engine, err := New(openTestStore(t), "nekotori", "main")
	if err != nil {
		t.Fatal(err)
	}
	const transitions = 100
	start := make(chan struct{})
	readerErr := make(chan error, 1)
	var readers sync.WaitGroup
	for i := 0; i < 4; i++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			<-start
			for j := 0; j < transitions*4; j++ {
				state, err := engine.Get("guild", "proposer")
				if err != nil {
					select {
					case readerErr <- err:
					default:
					}
					return
				}
				if state.Found && (state.Relationship == nil || state.Relationship.Status != "pending" && state.Relationship.Status != "married") {
					select {
					case readerErr <- ErrStateCorrupt:
					default:
					}
					return
				}
			}
		}()
	}
	close(start)
	for i := 0; i < transitions; i++ {
		proposalID := fmt.Sprintf("proposal-%d", i)
		acceptID := fmt.Sprintf("accept-%d", i)
		divorceID := fmt.Sprintf("divorce-%d", i)
		if _, err := engine.Change("guild", "proposer", "recipient", "propose", proposalID); err != nil {
			t.Fatalf("proposal %d: %v", i, err)
		}
		if _, err := engine.Change("guild", "recipient", "proposer", "accept", acceptID); err != nil {
			t.Fatalf("accept %d: %v", i, err)
		}
		if _, err := engine.Change("guild", "proposer", "", "divorce", divorceID); err != nil {
			t.Fatalf("divorce %d: %v", i, err)
		}
	}
	readers.Wait()
	select {
	case err := <-readerErr:
		t.Fatalf("consistent read failed during transition: %v", err)
	default:
	}
}
