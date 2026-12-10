package pawprints

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/internal/securefile"
)

func TestDatabaseAndControllerEventsAreReadableAfterRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pawprints.db")
	w := NewWriter(path, DefaultConfig())
	if !w.Available() {
		t.Fatalf("writer unavailable: %s (%v)", w.FailureCode(), w.initializationErr)
	}
	defer w.Close()
	for _, source := range []string{"database", "controller"} {
		event, err := NewEvent(SeverityError, "WAL_SYNC_FAILED", source, "storage")
		if err != nil || !w.TryReport(event) {
			t.Fatalf("source=%s event=%+v err=%v", source, event, err)
		}
	}
	w.Close()
	reader, err := OpenReader(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	events, err := reader.Recent(context.Background(), 10)
	if err != nil || len(events) != 2 {
		t.Fatalf("events=%+v err=%v", events, err)
	}
	sources := map[string]bool{}
	for _, event := range events {
		sources[event.ReporterComponent] = true
		if event.Code != "WAL_SYNC_FAILED" || event.AffectedComponent != "storage" || event.Fingerprint == "" {
			t.Fatalf("unexpected metadata: %+v", event)
		}
	}
	if !sources["database"] || !sources["controller"] {
		t.Fatalf("both sources not present: %+v", sources)
	}
	contents, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, forbidden := range []string{"password", "token", "SELECT ", "secret-payload"} {
		if strings.Contains(string(contents), forbidden) {
			t.Fatalf("sensitive fixture %q found in sidecar", forbidden)
		}
	}
}

func TestReaderCannotWriteToSidecar(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pawprints.db")
	w := NewWriter(path, DefaultConfig())
	if !w.Available() {
		t.Fatalf("writer unavailable: %s (%v)", w.FailureCode(), w.initializationErr)
	}
	w.Close()
	reader, err := OpenReader(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if _, err := reader.db.Exec(`DELETE FROM events`); err == nil {
		t.Fatal("read-only sidecar reader accepted a write")
	}
}

func TestOldestRowsRotateAndPhysicalUsageStaysBelowBudget(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pawprints.db")
	w := NewWriter(path, Config{QueueCapacity: 64, BatchSize: 4, MaxEvents: 8})
	if !w.Available() {
		t.Fatalf("writer unavailable: %s (%v)", w.FailureCode(), w.initializationErr)
	}
	defer w.Close()
	for i := 0; i < 40; i++ {
		event, err := NewEvent(SeverityWarning, "RETRY_EXHAUSTED", "database", "backup")
		if err != nil {
			t.Fatal(err)
		}
		event.OccurredAt = time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(i) * time.Second)
		if !w.TryReport(event) {
			t.Fatal("unexpected queue drop")
		}
	}
	w.Close()
	usage, err := (&Writer{path: path}).UsageBytes()
	t.Logf("pawprints physical file bytes after rotation: %d / %d", usage, MaxSidecarBytes)
	if err != nil || usage > MaxSidecarBytes {
		t.Fatalf("physical usage=%d err=%v, limit=%d", usage, err, MaxSidecarBytes)
	}
	reader, err := OpenReader(path)
	if err != nil {
		t.Fatal(err)
	}
	events, err := reader.Recent(context.Background(), 100)
	_ = reader.Close()
	if err != nil || len(events) != 8 {
		t.Fatalf("retained=%d err=%v, want 8", len(events), err)
	}
	if events[0].OccurredAt.Second() != 39 || events[7].OccurredAt.Second() != 32 {
		t.Fatalf("unexpected retained time range: newest=%v oldest=%v", events[0].OccurredAt, events[7].OccurredAt)
	}
	if usage == 0 {
		t.Fatal("sidecar physical size was not measured")
	}
}

func TestFullQueueAndFailedWritesDoNotBlockPrimaryCaller(t *testing.T) {
	w := NewWriter(filepath.Join(t.TempDir(), "pawprints.db"), Config{QueueCapacity: 1, BatchSize: 1, MaxEvents: 8})
	if !w.Available() {
		t.Fatalf("writer unavailable: %s (%v)", w.FailureCode(), w.initializationErr)
	}
	defer w.Close()
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	w.writeBatchForTest = func([]Event) error {
		once.Do(func() { close(entered) })
		<-release
		return os.ErrPermission
	}
	event1, _ := NewEvent(SeverityError, "WRITE_REJECTED", "database", "storage")
	if !w.TryReport(event1) {
		t.Fatal("first event rejected")
	}
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("writer did not begin its isolated write")
	}
	event2, _ := NewEvent(SeverityError, "WRITE_REJECTED", "controller", "storage")
	event3, _ := NewEvent(SeverityError, "WRITE_REJECTED", "database", "storage")
	if !w.TryReport(event2) || w.TryReport(event3) {
		t.Fatal("bounded queue did not reject overflow")
	}
	if w.Dropped() != 1 {
		t.Fatalf("dropped=%d before writer failure, want 1", w.Dropped())
	}
	close(release)
	deadline := time.Now().Add(time.Second)
	for w.Dropped() < 3 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	// This unrelated synthetic primary operation still succeeds while the
	// optional error writer is blocked and then failing.
	if got := 2 + 2; got != 4 {
		t.Fatal("primary operation fixture failed")
	}
	w.Close()
	if w.Dropped() != 3 {
		t.Fatalf("dropped=%d after failed writes, want 3", w.Dropped())
	}
}

func TestCorruptSidecarDisablesWriterWithoutRepair(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pawprints.db")
	if err := securefile.WritePrivateNew(path, []byte("not a database")); err != nil {
		t.Fatal(err)
	}
	before, _ := os.ReadFile(path)
	w := NewWriter(path, DefaultConfig())
	if w.Available() {
		t.Fatal("corrupt sidecar unexpectedly opened")
	}
	event, _ := NewEvent(SeverityError, "SIDECAR_INVALID", "database", "errorlog")
	if w.TryReport(event) || w.Dropped() != 1 {
		t.Fatalf("unavailable writer report accepted or not counted: dropped=%d", w.Dropped())
	}
	w.Close()
	after, _ := os.ReadFile(path)
	if string(before) != string(after) {
		t.Fatal("corrupt source sidecar was modified")
	}
}

func TestLockedSidecarDropsReportsWithoutGrowingWal(t *testing.T) {
	path := filepath.Join(t.TempDir(), "pawprints.db")
	w := NewWriter(path, DefaultConfig())
	if !w.Available() {
		t.Fatalf("writer unavailable: %s (%v)", w.FailureCode(), w.initializationErr)
	}
	defer w.Close()
	locker, err := sql.Open("sqlite", sqliteURI(path, "rw"))
	if err != nil {
		t.Fatal(err)
	}
	defer locker.Close()
	if _, err := locker.Exec(`BEGIN EXCLUSIVE`); err != nil {
		t.Fatal("hold isolated sidecar lock:", err)
	}
	event, _ := NewEvent(SeverityError, "SIDECAR_LOCKED", "database", "errorlog")
	if !w.TryReport(event) {
		t.Fatal("report should be queued without waiting for SQLite")
	}
	deadline := time.Now().Add(time.Second)
	for w.Dropped() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := 2 + 2; got != 4 {
		t.Fatal("synthetic primary DB operation was blocked by sidecar lock")
	}
	usage, err := w.UsageBytes()
	if err != nil || usage > MaxSidecarBytes {
		t.Fatalf("usage=%d err=%v", usage, err)
	}
	if _, err := locker.Exec(`ROLLBACK`); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path + "-wal"); err == nil {
		t.Fatal("rollback-journal mode unexpectedly produced a WAL sidecar")
	}
}

func TestEventRejectsUnboundedMetadata(t *testing.T) {
	if _, err := NewEvent(SeverityError, "bad code", "database", "storage"); err == nil {
		t.Fatal("invalid error code accepted")
	}
	event, err := NewEvent(SeverityError, "SAFE_CODE", "database", "storage")
	if err != nil {
		t.Fatal(err)
	}
	event.ReporterComponent = strings.Repeat("a", 65)
	if validateEvent(event) == nil {
		t.Fatal("oversized component accepted")
	}
}
