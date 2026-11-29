package modmail

import (
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/storage"
)

func openSessionStore(t *testing.T, path string) *storage.Store {
	t.Helper()
	store, err := storage.Open(path, make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func TestSessionLifecycleIsGuildScopedDurableAndIdempotent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "modmail.wal")
	store := openSessionStore(t, path)
	now := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	engine, err := NewScopedWithClock(store, "nekotori", func() time.Time { return now })
	if err != nil {
		t.Fatal(err)
	}

	session, duplicate, err := engine.Transition("100", "300", "300", ActionReceive, "500")
	if err != nil || duplicate || session.State != StateOpen || session.Generation != 1 || len(session.RecentEvents) != 1 {
		t.Fatalf("receive session=%+v duplicate=%v err=%v", session, duplicate, err)
	}

	now = now.Add(time.Minute)
	session, duplicate, err = engine.Transition("100", "900", "300", ActionAssign, "501")
	if err != nil || duplicate || session.AssignedTo != "900" {
		t.Fatalf("assign session=%+v duplicate=%v err=%v", session, duplicate, err)
	}
	if _, _, err := engine.Transition("100", "901", "300", ActionAssign, "502"); !errors.Is(err, ErrAssigned) {
		t.Fatalf("second moderator took assigned session: %v", err)
	}

	now = now.Add(time.Minute)
	session, _, err = engine.Transition("100", "900", "300", ActionClose, "503")
	if err != nil || session.State != StateClosed || session.ClosedAt.IsZero() || session.AssignedTo != "" {
		t.Fatalf("close session=%+v err=%v", session, err)
	}
	if _, _, err := engine.Transition("100", "900", "300", ActionAssign, "504"); !errors.Is(err, ErrClosed) {
		t.Fatalf("closed session accepted assignment: %v", err)
	}

	now = now.Add(time.Minute)
	session, _, err = engine.Transition("100", "300", "300", ActionReceive, "505")
	if err != nil || session.State != StateOpen || session.Generation != 2 || session.AssignedTo != "" {
		t.Fatalf("member did not reopen as a new generation: %+v err=%v", session, err)
	}
	replay, duplicate, err := engine.Transition("100", "300", "300", ActionReceive, "505")
	if err != nil || !duplicate || replay.Generation != 2 {
		t.Fatalf("receive replay=%+v duplicate=%v err=%v", replay, duplicate, err)
	}
	if _, _, err := engine.Transition("100", "901", "300", ActionAssign, "501"); !errors.Is(err, ErrIdempotency) {
		t.Fatalf("changed replay payload was accepted: %v", err)
	}

	otherGuild, _, err := engine.Transition("101", "300", "300", ActionReceive, "500")
	if err != nil || otherGuild.Generation != 1 {
		t.Fatalf("other guild session=%+v err=%v", otherGuild, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store = openSessionStore(t, path)
	engine, err = NewScoped(store, "nekotori")
	if err != nil {
		t.Fatal(err)
	}
	reloaded, found, err := engine.Get("100", "300")
	if err != nil || !found || reloaded.Generation != 2 || reloaded.State != StateOpen || len(reloaded.RecentEvents) != 4 {
		t.Fatalf("reloaded session=%+v found=%v err=%v", reloaded, found, err)
	}
}

func TestConcurrentAssignmentsHaveOneOwner(t *testing.T) {
	store := openSessionStore(t, filepath.Join(t.TempDir(), "modmail-race.wal"))
	engine, err := NewScoped(store, "nekotori")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := engine.Transition("100", "300", "300", ActionReceive, "500"); err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{})
	var wait sync.WaitGroup
	errs := make(chan error, 2)
	for _, item := range []struct{ actor, request string }{{"900", "501"}, {"901", "502"}} {
		wait.Add(1)
		go func(actor, request string) {
			defer wait.Done()
			<-start
			_, _, err := engine.Transition("100", actor, "300", ActionAssign, request)
			errs <- err
		}(item.actor, item.request)
	}
	close(start)
	wait.Wait()
	close(errs)
	succeeded, assigned := 0, 0
	for err := range errs {
		if err == nil {
			succeeded++
		} else if errors.Is(err, ErrAssigned) {
			assigned++
		} else {
			t.Fatalf("unexpected concurrent assignment result: %v", err)
		}
	}
	if succeeded != 1 || assigned != 1 {
		t.Fatalf("assignment outcomes success=%d assigned-conflict=%d", succeeded, assigned)
	}
}

func TestSessionAuditTailIsBoundedAndContainsNoMessageText(t *testing.T) {
	store := openSessionStore(t, filepath.Join(t.TempDir(), "modmail-bounded.wal"))
	engine, err := NewScoped(store, "nekotori")
	if err != nil {
		t.Fatal(err)
	}
	for index := 0; index < maxSessionEvents+8; index++ {
		id := fmt.Sprintf("%d", 500+index)
		if _, _, err := engine.Transition("100", "300", "300", ActionReceive, id); err != nil {
			t.Fatal(err)
		}
	}
	session, found, err := engine.Get("100", "300")
	if err != nil || !found || len(session.RecentEvents) != maxSessionEvents {
		t.Fatalf("session events=%d found=%v err=%v", len(session.RecentEvents), found, err)
	}
	encoded, _, err := store.Get(engine.sessionKey("100", "300"))
	if err != nil || strings.Contains(string(encoded), "private message") {
		t.Fatalf("session persisted message content: err=%v", err)
	}
}
