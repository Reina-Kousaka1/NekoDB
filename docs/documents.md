# JSON collections

The `document` package provides small JSON document collections on top of the
encrypted `storage.Store` WAL. It persists collection schema and maintains
secondary indexes inside the same `Store.Transact` commit as each document
insert, update, or delete.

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

- Collection, field, document, and transaction identifiers are bounded.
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
- Collection schema is persisted on first open and must match on subsequent
  opens. There is not yet a schema migration or index rebuild facility.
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
