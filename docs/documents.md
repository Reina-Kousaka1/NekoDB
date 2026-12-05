# JSON collections

The `document` package provides small JSON document collections on top of the
encrypted `storage.Store` WAL. It persists collection schema and maintains
secondary indexes inside the same `Store.Transact` commit as each document
insert, update, or delete.

This is currently an in-process Go library API. Protocol v1 and the official
network client do not expose document collection CRUD, schema registration, or
schema migration operations; their `get`/`put`/`delete` operations address the
separate namespace-scoped key/value API. Do not treat the document schema
checks below as network authorization or as a remotely available contract.
A future network interface must define its namespace and guild scope,
operation grants, bounded payloads, and transaction/idempotency behavior before
these document operations are exposed.

```go
users, err := document.Open(store, "users", []document.Index{
	{Field: "discord_id", Unique: true},
	{Field: "guild_id"},
	{Field: "score", Range: true},
})
if err != nil {
	return err
}
_, err = users.Put("request-id", "user-42", json.RawMessage(
	`{"discord_id":"42","guild_id":"7","ribbons":100}`,
))
matches, err := users.Find("guild_id", "7")
scores, err := users.FindRange("score",
	&document.RangeBound{Value: json.Number("10"), Inclusive: true}, nil)
```

## Current contract

- Collection, field, and document identifiers contain 1–64 ASCII bytes. The
  first byte is an ASCII letter or digit; later bytes may also be `.`, `_`, or
  `-`. Transaction identifiers are separately bounded by the storage API.
- Documents are JSON objects up to 1 MiB. Duplicate object keys are rejected,
  including nested objects.
- Indexes apply to top-level strings, numbers, or booleans. `null`, arrays, and
  objects are not index values. Encoded index values are bounded to fit the
  storage key limit.
- A unique index rejects a competing document atomically.
- `PutWithTTL` stores expiration metadata in the same durable commit as the
  document and indexes. `Get`, `Find`, and `FindRange` treat a document as
  absent at or after its UTC expiration time; the stored record is physically
  removed only by the bounded `DeleteExpired` operation. Cleanup retains the
  monotone version tombstone, so recreating an expired ID cannot reuse an old
  version token. Expired unique values can be reclaimed atomically, and cleanup
  will not remove a newer document's unique ownership.
- Updates remove old index entries and add new ones in one durable WAL commit.
- Each document has a durable monotone version. `Get` and indexed `Find`
  return that version, and `CompareAndSwap` commits only when the caller's
  expected version matches. Version zero means an ID has never existed;
  delete tombstones retain an incremented version so deleting and recreating a
  document cannot make an old version token valid again. Legacy documents
  without version metadata are read as version 1.
- `Find` reads index entries and documents from one consistent read view and
  returns at most 1,000 results.
- `Collection.Scan(afterID, limit)` returns one ID-ordered page from a single
  consistent store view, with a maximum raw page size of 1,000. The cursor is
  the last examined document ID. Expired records are omitted, but still advance
  the cursor, so a page can contain fewer than `limit` visible documents or be
  empty while `HasMore` is true. Pages are separate snapshots: concurrent
  writes between calls can affect later pages.
- A `Range: true` index also maintains an ordered secondary key in the same
  atomic document transaction. `FindRange` returns at most 1,000 matches in
  indexed-value order and then document-ID order, or fails with the storage
  limit error instead of returning partial results. A nil endpoint is
  unbounded; endpoint inclusivity is explicit. Supported values are booleans,
  signed `int64` JSON integers, and strings ordered by UTF-8 bytes. Cross-type
  ordering is boolean, integer, string. Fractional and out-of-range numbers
  are rejected for range-indexed fields, and bounds should use `json.Number`
  for numeric values.
- `Collection.VerifyIndexes` compares the persisted schema and all secondary,
  unique, and range entries with collection documents in one consistent read
  view. It reports counters without returning identifiers or values. The check
  is read-only and takes time proportional to the collection and its indexes;
  it diagnoses inconsistencies but does not repair them.
- `nekodb-admin verify-store --store <stopped-store>` performs authenticated
  full WAL recovery, checks that reserved document and index keys belong to a
  declared collection, and runs `VerifyAllIndexes` using read-only file
  handles. It requires the existing lock sidecar and does not create files,
  change permissions, or write the store. It returns aggregate counts, not
  document values or IDs. It does not reconcile Economy ledgers; use the
  bounded `reconcile` command for each wallet that needs an economy audit.
- `nekodb-admin rebuild-indexes --source <stopped-store> --output <new-generation>`
  repairs declared indexes without modifying the source. The command creates
  an isolated encrypted checkpoint, rebuilds indexes there, verifies the
  candidate, and publishes a second checkpoint only after verification. The
  destination must be new and its parent must already exist. Keep the service
  stopped throughout the operation. Retain the original source until the new
  generation has been independently opened and checked.
- Rebuilding is atomic per collection and uses the storage transaction bound
  of 256 mutations. If any one collection needs more index changes, the entire
  candidate is rejected and no output generation is published; the source is
  unchanged. The tool validates persisted schemas and document/index values,
  rejects duplicate values under unique indexes, and verifies all declared
  indexes before publication. Process termination can leave a uniquely named
  temporary candidate; inspect and remove only that exact candidate after
  confirming no process is using it.
- Collection schema is persisted on first open and must match on subsequent
  opens. This rebuild command repairs entries for the declared schema; it is
  not a schema migration tool.
- `Open` uses the legacy index-only schema contract. It rejects a collection
  whose persisted schema contains field constraints, so an older caller cannot
  silently replace or bypass a newer schema. `OpenWithConstraints` adds up to
  64 top-level required/type constraints (`string`, `number`, `boolean`,
  `object`, `array`, or `null`) in the same encrypted Store; it adds no database
  file format or WAL version. Concurrent initial opens with the same constrained
  schema converge on that schema; conflicting declarations fail closed. A
  concurrent legacy `Open` and constrained open may have only one contract win,
  and the caller that loses must reopen using the persisted schema contract.
  Optional inclusive `minimum` and `maximum`
  constraints apply to `number` fields and introduce schema version 3. Bounded
  numbers must be signed 64-bit JSON integers: fractional and out-of-range
  values fail closed without float rounding. A `number` constraint without
  bounds continues to accept any syntactically valid JSON number, including
  values outside the precision or exponent range of `float64`. The canonical
  persisted schema is limited to 16 KiB on both registration and open, in
  addition to the 32-index and 64-constraint count bounds.
  Existing documents and their index-value compatibility
  are validated before first schema publication; conflicting unique values
  fail closed. All writes through a collection handle recheck the persisted
  schema inside the same transaction that writes documents and indexes.
- `Collection.MigrateSchema(transactionID, constraints)` is the explicit
  schema revision path. It validates every current document and publishes the
  new schema record in one serializable Store transaction. If an existing
  document violates a required field, type, or numeric bound, the migration
  aborts without changing the schema. Numeric-bound declarations require
  schema version 3; migration advances directly to a compatible schema version.
  Old handles fail closed on subsequent writes. Migration
  may receive an empty constraint list to remove all field rules while keeping
  a versioned schema record; the resulting collection can be reopened through
  `Open` or `OpenWithConstraints(..., nil)`. Migration
  scans are subject to the Store's bounded transaction read/scan limits: up to
  250,000 matching keys (250 pages of 1,000 records, within the 256-page
  tracking bound) can be visited in one transaction attempt. The actual
  document count must be lower because schema, index, receipt, and other keys
  share the Store's 250,000-live-key limit. A transaction whose aggregate scans
  exceed 256 pages fails closed; supporting broader multi-stage migrations
  requires a separately designed online migration. The supplied
  transaction ID is durable and idempotent; reuse with a different schema is
  rejected with `storage.ErrIdempotencyConflict`.
- Schema validation is enforced only at this document package boundary.
  Direct writes through `storage.Store` to reserved document keys bypass
  document-level constraints and remain unsupported. The read-only offline
  `verify-store` command validates schemas and constraints through the current
  document implementation. Keep the prior verified backup before
  rolling software back: a legacy `Open` intentionally refuses constrained
  schema records rather than downgrading them.
- `Apply` atomically mutates several documents in one collection, up to the
  WAL's 256-mutation transaction limit. It validates unique values against the
  final batch state, so unique-value swaps are possible within one commit.
- `ApplyAcrossCollections` commits bounded document mutations across
  collections that share the same open `storage.Store`. Documents, secondary
  and unique indexes, version tokens, and TTL metadata are validated against
  one transaction view and published in one WAL commit. A constraint, version,
  or storage-limit failure aborts every collection write. Canonical request
  digests make retries idempotent and changed reuse of a transaction ID fails
  with an idempotency conflict. The combined mutations must fit the WAL's
  256-mutation limit. Cross-Store transactions and a general query planner are
  not supported.

The underlying Store serializes local transactions and holds an exclusive
cross-process file lock for its lifetime. Do not bypass the collection layer by
writing directly to its reserved `_doc/`, `_idx/`, `_uniq/`, `_rng/`, `_ver/`,
`_ttl/`, or `_schema/` key prefixes.
