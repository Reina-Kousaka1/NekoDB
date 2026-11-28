# JSON collections

The `document` package provides small JSON document collections on top of the
encrypted `storage.Store` WAL. It persists collection schema and maintains
secondary indexes inside the same `Store.Transact` commit as each document
insert, update, or delete.

```go
users, err := document.Open(store, "users", []document.Index{
	{Field: "discord_id", Unique: true},
	{Field: "guild_id"},
})
if err != nil {
	return err
}
_, err = users.Put("request-id", "user-42", json.RawMessage(
	`{"discord_id":"42","guild_id":"7","ribbons":100}`,
))
matches, err := users.Find("guild_id", "7")
```

## Current contract

- Collection, field, document, and transaction identifiers are bounded.
- Documents are JSON objects up to 1 MiB. Duplicate object keys are rejected,
  including nested objects.
- Indexes apply to top-level strings, numbers, or booleans. `null`, arrays, and
  objects are not index values. Encoded index values are bounded to fit the
  storage key limit.
- A unique index rejects a competing document atomically.
- Updates remove old index entries and add new ones in one durable WAL commit.
- Each document has a durable monotone version. `Get` and indexed `Find`
  return that version, and `CompareAndSwap` commits only when the caller's
  expected version matches. Version zero means an ID has never existed;
  delete tombstones retain an incremented version so deleting and recreating a
  document cannot make an old version token valid again. Legacy documents
  without version metadata are read as version 1.
- `Find` reads index entries and documents from one consistent read view and
  returns at most 1,000 results.
- Collection schema is persisted on first open and must match on subsequent
  opens. There is not yet a schema migration or index rebuild facility.
- `Apply` atomically mutates several documents in one collection, up to the
  WAL's 256-mutation transaction limit. It validates unique values against the
  final batch state, so unique-value swaps are possible within one commit.
- There is not yet a cross-collection transaction, range query, or general
  query planner.

The underlying Store serializes local transactions and holds an exclusive
cross-process file lock for its lifetime. Do not bypass the collection layer by
writing directly to its reserved `_doc/`, `_idx/`, `_uniq/`, or `_schema/` key
prefixes.
