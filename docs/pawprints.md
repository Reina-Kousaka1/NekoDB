# Pawprints sidecar

NekoDB can keep non-sensitive failure metadata in a separate `pawprints.db`
SQLite file beside the configured primary store. Schema version 1 records an
event ID, UTC timestamp, severity, stable error code, reporter component,
affected component, and grouping fingerprint. It has no free-text detail
field, so raw queries, request values, credentials, keys, and exception text
cannot be submitted through this API. MySQL DDL for a future adapter is in
[`pawprints-mysql.sql`](pawprints-mysql.sql); MySQL is not used at runtime.

The protocol server reports failed requests using only the validated response
code. Other local components can use the public `pawprints.NewEvent` and
`Writer.TryReport` interface. `TryReport` is non-blocking and uses a bounded
128-entry queue (maximum configurable 4,096), batches up to 16 events, and
counts rejected reports in memory. The queue is process-local; no controller
process is connected yet. Controller integration will require a local IPC
client/server contract and must not open another database handle for writes.

SQLite uses `journal_mode=DELETE`, `synchronous=FULL`, memory-only temporary
storage, and a 1,536-page maximum at 4 KiB/page (6 MiB main database). The
rollback journal can contain at most the database's bounded pages plus SQLite
framing, leaving margin under the 16 MiB total budget. There is no SQLite WAL
or shared-memory file. `UsageBytes` sums database and sidecar file lengths (not
allocated filesystem clusters); tests check this total after rotation and during a locked-writer
failure. A long-lived reader can prevent writes and cause bounded drops rather
than unbounded journal growth. Retention is the newest configured event count
(default 4,096); deletion reuses pages but does not promise to shrink the file.
No `VACUUM` is run.

The separate `OpenReader` path works after the primary database and writer
have closed. If the file is corrupt, locked, over limit, or unwritable, Pawprints
is disabled and the primary NekoDB process continues. Failed reports are
counted in process memory and are not recursively written to Pawprints.
There is no encryption for this sidecar because only non-sensitive metadata is
admitted; do not extend the schema with sensitive details without a reviewed
reuse of NekoDB's authenticated encryption.
