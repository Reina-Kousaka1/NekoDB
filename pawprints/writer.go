// Package pawprints stores bounded, non-sensitive NekoDB error metadata in a
// separate local SQLite sidecar.
package pawprints

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Reina-Kousaka1/NekoDB/internal/securefile"
	_ "modernc.org/sqlite"
)

const (
	// MaxSidecarBytes bounds the database and SQLite sidecar files together.
	MaxSidecarBytes  = 16 << 20
	maxDatabaseBytes = 6 << 20
	maxDatabasePages = maxDatabaseBytes / 4096
	maxEventBytes    = 512
	maxEvents        = 4096
	defaultQueue     = 128
	defaultBatch     = 16
	SchemaVersion    = 1
)

var (
	componentPattern = regexp.MustCompile(`^[a-z][a-z0-9_.-]{0,63}$`)
	codePattern      = regexp.MustCompile(`^[A-Z][A-Z0-9_]{0,63}$`)
	ErrInvalidEvent  = errors.New("invalid Pawprints event")
)

// Severity is a low-cardinality, non-sensitive event classification.
type Severity string

const (
	SeverityInfo     Severity = "info"
	SeverityWarning  Severity = "warning"
	SeverityError    Severity = "error"
	SeverityCritical Severity = "critical"
)

// Event contains metadata only. It deliberately has no message, payload,
// query, credential, key, or arbitrary detail field.
type Event struct {
	ID                string
	OccurredAt        time.Time
	Severity          Severity
	Code              string
	ReporterComponent string
	AffectedComponent string
	Fingerprint       string
}

// NewEvent creates a validated event and a stable fingerprint. Fingerprints
// group by stable error code and affected component, never by raw error text.
func NewEvent(severity Severity, code, reporter, affected string) (Event, error) {
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return Event{}, errors.New("could not create Pawprints event identity")
	}
	event := Event{ID: hex.EncodeToString(id[:]), OccurredAt: time.Now().UTC(), Severity: severity,
		Code: code, ReporterComponent: reporter, AffectedComponent: affected}
	digest := sha256.Sum256([]byte(code + "\x00" + affected))
	event.Fingerprint = hex.EncodeToString(digest[:])
	if err := validateEvent(event); err != nil {
		return Event{}, err
	}
	return event, nil
}

// Config contains hard-bounded queue and retention settings.
type Config struct {
	QueueCapacity int
	BatchSize     int
	MaxEvents     int
}

// DefaultConfig returns conservative in-process queue and retention bounds.
func DefaultConfig() Config {
	return Config{QueueCapacity: defaultQueue, BatchSize: defaultBatch, MaxEvents: maxEvents}
}

// Writer accepts events without blocking callers and persists them on one
// background writer. Storage failures only increment Dropped; they do not
// propagate into NekoDB operations. Close drains queued events best-effort.
type Writer struct {
	path              string
	db                *sql.DB
	queue             chan Event
	done              chan struct{}
	closed            atomic.Bool
	started           atomic.Bool
	dropped           atomic.Uint64
	available         atomic.Bool
	closeOnce         sync.Once
	closeDone         chan struct{}
	submitMu          sync.RWMutex
	maxEvents         int
	batchSize         int
	writeBatchForTest func([]Event) error
	unavailableCode   string
	initializationErr error
}

// NewWriter opens or creates the exact sidecar path. It returns a disabled
// writer on any initialization error, so callers can keep the primary service
// running and still observe rejected reports through Dropped.
func NewWriter(path string, config Config) *Writer {
	w := &Writer{path: path, queue: make(chan Event, config.QueueCapacity), done: make(chan struct{}),
		closeDone: make(chan struct{}), maxEvents: config.MaxEvents, batchSize: config.BatchSize}
	if path == "" || config.QueueCapacity < 1 || config.QueueCapacity > 4096 ||
		config.BatchSize < 1 || config.BatchSize > 64 || config.MaxEvents < 1 || config.MaxEvents > maxEvents {
		w.unavailableCode = "INVALID_CONFIGURATION"
		return w
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		w.unavailableCode = "INVALID_PATH"
		return w
	}
	info, err := os.Lstat(abs)
	if errors.Is(err, os.ErrNotExist) {
		err = securefile.WritePrivateNew(abs, []byte{0})
		if errors.Is(err, securefile.ErrDestinationExists) {
			err = nil
		}
		if err != nil {
			w.unavailableCode = "CREATE_FAILED"
			w.initializationErr = err
			return w
		}
		file, openErr := os.OpenFile(abs, os.O_WRONLY, 0)
		if openErr != nil {
			w.unavailableCode = "CREATE_FAILED"
			return w
		}
		truncateErr := file.Truncate(0)
		closeErr := file.Close()
		if truncateErr != nil || closeErr != nil {
			w.unavailableCode = "CREATE_FAILED"
			return w
		}
	} else if err != nil || !info.Mode().IsRegular() {
		w.unavailableCode = "INVALID_FILE"
		return w
	}
	if _, err := securefile.ReadPrivate(abs, MaxSidecarBytes); err != nil {
		w.unavailableCode = "FILE_NOT_PRIVATE_OR_INVALID"
		return w
	}
	uri := sqliteURI(abs, "rw")
	db, err := sql.Open("sqlite", uri)
	if err != nil {
		w.unavailableCode = "SQLITE_OPEN_FAILED"
		w.initializationErr = err
		return w
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := initialize(ctx, db); err != nil {
		_ = db.Close()
		w.unavailableCode = "SQLITE_SCHEMA_OR_INTEGRITY_FAILED"
		w.initializationErr = err
		return w
	}
	w.path, w.db = abs, db
	w.available.Store(true)
	w.started.Store(true)
	go w.run()
	return w
}

// TryReport enqueues a validated event without waiting for disk I/O. It
// returns false and increments Dropped when the writer is unavailable, closed,
// or full. Invalid event metadata returns false without storing any content.
func (w *Writer) TryReport(event Event) bool {
	if w == nil || validateEvent(event) != nil {
		if w != nil {
			w.dropped.Add(1)
		}
		return false
	}
	w.submitMu.RLock()
	defer w.submitMu.RUnlock()
	if !w.available.Load() || w.closed.Load() {
		w.dropped.Add(1)
		return false
	}
	select {
	case w.queue <- event:
		return true
	default:
		w.dropped.Add(1)
		return false
	}
}

// Dropped returns the number of reports rejected or lost since this writer
// started, including queue overflow and SQLite failures.
func (w *Writer) Dropped() uint64 {
	if w == nil {
		return 0
	}
	return w.dropped.Load()
}

// Available reports whether schema initialization succeeded and the writer
// worker is active.
func (w *Writer) Available() bool { return w != nil && w.available.Load() }

// FailureCode returns a stable, sanitized initialization category. It never
// includes paths, SQL text, file contents, or underlying error details.
func (w *Writer) FailureCode() string {
	if w == nil {
		return "WRITER_UNAVAILABLE"
	}
	if w.available.Load() {
		return ""
	}
	return w.unavailableCode
}

// Close stops acceptance and drains the bounded queue best-effort.
func (w *Writer) Close() {
	if w == nil {
		return
	}
	w.closeOnce.Do(func() {
		w.submitMu.Lock()
		w.closed.Store(true)
		w.submitMu.Unlock()
		if w.started.Load() {
			close(w.done)
		} else {
			close(w.closeDone)
		}
	})
	<-w.closeDone
}

// UsageBytes reports the actual bytes occupied by the database and its SQLite
// journal/WAL/shared-memory sidecars. SQLite temp_store is memory-only.
func (w *Writer) UsageBytes() (int64, error) {
	if w == nil || w.path == "" {
		return 0, errors.New("Pawprints path is unavailable")
	}
	entries, err := os.ReadDir(filepath.Dir(w.path))
	if err != nil {
		return 0, err
	}
	base := filepath.Base(w.path)
	var total int64
	for _, entry := range entries {
		name := entry.Name()
		if name != base && !strings.HasPrefix(name, base+"-") && !strings.HasPrefix(name, base+".tmp-") {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			return total, err
		}
		if !info.Mode().IsRegular() {
			return total, errors.New("Pawprints sidecar contains a non-regular file")
		}
		total += info.Size()
	}
	return total, nil
}

func (w *Writer) run() {
	defer close(w.closeDone)
	defer w.available.Store(false)
	defer w.db.Close()
	for {
		select {
		case event := <-w.queue:
			batch := []Event{event}
			for len(batch) < w.batchSize {
				select {
				case next := <-w.queue:
					batch = append(batch, next)
				default:
					goto write
				}
			}
		write:
			if err := w.writeBatch(batch); err != nil {
				w.dropped.Add(uint64(len(batch)))
			}
		case <-w.done:
			for {
				batch := make([]Event, 0, w.batchSize)
				for len(batch) < w.batchSize {
					select {
					case event := <-w.queue:
						batch = append(batch, event)
					default:
						goto drained
					}
				}
			drained:
				if len(batch) == 0 {
					return
				}
				if err := w.writeBatch(batch); err != nil {
					w.dropped.Add(uint64(len(batch)))
				}
			}
		}
	}
}

func (w *Writer) writeBatch(events []Event) error {
	if w.writeBatchForTest != nil {
		return w.writeBatchForTest(events)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()
	tx, err := w.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `DELETE FROM events WHERE event_id IN (
		SELECT event_id FROM events ORDER BY occurred_at_ms ASC, event_id ASC
		LIMIT MAX(0, (SELECT COUNT(*) FROM events) + ? - ?))`, len(events), w.maxEvents); err != nil {
		return err
	}
	stmt, err := tx.PrepareContext(ctx, `INSERT OR IGNORE INTO events
		(event_id, occurred_at_ms, severity, error_code, reporter_component, affected_component, fingerprint)
		VALUES (?, ?, ?, ?, ?, ?, ?)`)
	if err != nil {
		return err
	}
	defer stmt.Close()
	for _, event := range events {
		if _, err := stmt.ExecContext(ctx, event.ID, event.OccurredAt.UnixMilli(), string(event.Severity), event.Code,
			event.ReporterComponent, event.AffectedComponent, event.Fingerprint); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	return nil
}

// Reader is a read-only local path and does not depend on the NekoDB WAL or
// on a running Writer process.
type Reader struct{ db *sql.DB }

// OpenReader opens a sidecar read-only and verifies its schema version.
func OpenReader(path string) (*Reader, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, errors.New("invalid Pawprints path")
	}
	if _, err := securefile.ReadPrivate(abs, MaxSidecarBytes); err != nil {
		return nil, errors.New("Pawprints sidecar is unavailable or invalid")
	}
	uri := sqliteURI(abs, "ro")
	db, err := sql.Open("sqlite", uri)
	if err != nil {
		return nil, errors.New("could not open Pawprints reader")
	}
	db.SetMaxOpenConns(1)
	var version int
	if err := db.QueryRow(`PRAGMA user_version`).Scan(&version); err != nil || version != SchemaVersion {
		_ = db.Close()
		return nil, errors.New("Pawprints schema is invalid or unsupported")
	}
	return &Reader{db: db}, nil
}

// Recent returns at most limit sanitized records in reverse chronological
// order. It reads no main-database state and exposes no secret details.
func (r *Reader) Recent(ctx context.Context, limit int) ([]Event, error) {
	if r == nil || r.db == nil || ctx == nil || limit < 1 || limit > 100 {
		return nil, errors.New("invalid Pawprints read request")
	}
	rows, err := r.db.QueryContext(ctx, `SELECT event_id, occurred_at_ms, severity, error_code,
		reporter_component, affected_component, fingerprint FROM events
		ORDER BY occurred_at_ms DESC, event_id DESC LIMIT ?`, limit)
	if err != nil {
		return nil, errors.New("Pawprints read failed")
	}
	defer rows.Close()
	events := make([]Event, 0, limit)
	for rows.Next() {
		var event Event
		var millis int64
		if err := rows.Scan(&event.ID, &millis, &event.Severity, &event.Code, &event.ReporterComponent,
			&event.AffectedComponent, &event.Fingerprint); err != nil {
			return nil, errors.New("Pawprints record is invalid")
		}
		event.OccurredAt = time.UnixMilli(millis).UTC()
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		return nil, errors.New("Pawprints read failed")
	}
	return events, nil
}

// Close releases the independent read handle.
func (r *Reader) Close() error {
	if r == nil || r.db == nil {
		return nil
	}
	return r.db.Close()
}

func initialize(ctx context.Context, db *sql.DB) error {
	for _, pragma := range []string{"PRAGMA busy_timeout=100", "PRAGMA page_size=4096", "PRAGMA journal_mode=DELETE", "PRAGMA synchronous=FULL",
		"PRAGMA foreign_keys=ON", "PRAGMA temp_store=MEMORY", "PRAGMA cache_size=-256", fmt.Sprintf("PRAGMA max_page_count=%d", maxDatabasePages)} {
		if _, err := db.ExecContext(ctx, pragma); err != nil {
			return err
		}
	}
	var version int
	if err := db.QueryRowContext(ctx, `PRAGMA user_version`).Scan(&version); err != nil {
		return err
	}
	switch version {
	case 0:
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, schemaV1); err != nil {
			_ = tx.Rollback()
			return err
		}
		if _, err := tx.ExecContext(ctx, `PRAGMA user_version=1`); err != nil {
			_ = tx.Rollback()
			return err
		}
		return tx.Commit()
	case SchemaVersion:
		var count int
		if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM events`).Scan(&count); err != nil {
			return err
		}
		var check string
		if err := db.QueryRowContext(ctx, `PRAGMA quick_check`).Scan(&check); err != nil || check != "ok" {
			return errors.New("Pawprints integrity check failed")
		}
		return nil
	default:
		return errors.New("unsupported Pawprints schema version")
	}
}

func sqliteURI(path, mode string) string {
	slash := filepath.ToSlash(path)
	if filepath.VolumeName(path) != "" {
		slash = "/" + slash
	}
	return (&url.URL{Scheme: "file", Path: slash, RawQuery: "mode=" + mode}).String()
}

const schemaV1 = `CREATE TABLE events (
 event_id TEXT PRIMARY KEY NOT NULL CHECK(length(event_id)=32),
 occurred_at_ms INTEGER NOT NULL,
 severity TEXT NOT NULL CHECK(severity IN ('info','warning','error','critical')),
 error_code TEXT NOT NULL CHECK(length(error_code) BETWEEN 1 AND 64),
 reporter_component TEXT NOT NULL CHECK(length(reporter_component) BETWEEN 1 AND 64),
 affected_component TEXT NOT NULL CHECK(length(affected_component) BETWEEN 1 AND 64),
 fingerprint TEXT NOT NULL CHECK(length(fingerprint)=64)
);
CREATE INDEX events_by_time ON events(occurred_at_ms, event_id);
CREATE INDEX events_by_fingerprint ON events(fingerprint, occurred_at_ms, event_id);
`

func validateEvent(event Event) error {
	if len(event.ID) != 32 {
		return ErrInvalidEvent
	}
	if _, err := hex.DecodeString(event.ID); err != nil {
		return ErrInvalidEvent
	}
	if event.OccurredAt.IsZero() || event.OccurredAt.Location() != time.UTC || event.OccurredAt.Year() < 2000 ||
		event.OccurredAt.Year() > 2200 || !validSeverity(event.Severity) || !codePattern.MatchString(event.Code) ||
		!componentPattern.MatchString(event.ReporterComponent) || !componentPattern.MatchString(event.AffectedComponent) || len(event.Fingerprint) != 64 {
		return ErrInvalidEvent
	}
	if _, err := hex.DecodeString(event.Fingerprint); err != nil {
		return ErrInvalidEvent
	}
	digest := sha256.Sum256([]byte(event.Code + "\x00" + event.AffectedComponent))
	if event.Fingerprint != hex.EncodeToString(digest[:]) {
		return ErrInvalidEvent
	}
	encoded := len(event.ID) + 8 + len(event.Severity) + len(event.Code) + len(event.ReporterComponent) + len(event.AffectedComponent) + len(event.Fingerprint)
	if encoded > maxEventBytes {
		return ErrInvalidEvent
	}
	return nil
}

func validSeverity(severity Severity) bool {
	return severity == SeverityInfo || severity == SeverityWarning || severity == SeverityError || severity == SeverityCritical
}
