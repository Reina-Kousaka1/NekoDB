# Persistent data types

`datatype` builds bounded, typed operations on the encrypted transactional
`storage.Store`. Application and guild isolation are part of each caller's
logical name; the package hashes names before using reserved internal keys.

## Counters

`datatype.NewCounters(store)` creates a counter view over an already-open store.
`Counters.Add(transactionID, name, delta)` atomically updates a signed 64-bit
value and stores the operation result in the same transaction. Reusing the same
transaction ID, name, and delta returns the original result even if later
increments have changed the live value. Reusing an ID with different inputs
returns `storage.ErrIdempotencyConflict`. Overflow and malformed persisted
values fail closed. A failed overflow does not consume the transaction ID.

Names must be valid UTF-8, contain no control characters, and be at most 192
bytes. Callers should use names such as `app/<application>/guild/<guild>/<key>`
to keep independent scopes separate. The counter value and retained operation
result consume bounded Store keys and durable idempotency receipts; current
Store-wide limits apply. There is no counter-specific deletion or receipt
retention API yet. Applications must not write directly to the reserved
`_datatype/counter/` or `_datatype/counter-result/` key prefixes.

Example:

```go
counters, err := datatype.NewCounters(store)
if err != nil {
	return err
}
value, receipt, err := counters.Add(
	"discord-interaction-123",
	"app/nekotori/guild/456/visits",
	1,
)
```

The returned `value` is the operation's committed result, including on an
idempotent replay. `receipt.Duplicate` distinguishes that replay from the
first execution. The storage contract acknowledges a commit only after the WAL
frame sync succeeds; if append or sync outcome is uncertain, the Store requires
reopening before another write.

## Remaining data types

Persistent hashes, lists, sets, and sorted sets are not implemented yet. They
must use transactional bounded operations and restart-recovery tests before
being described as supported. NekoDB currently does not provide a general
query planner or MVCC snapshots.
