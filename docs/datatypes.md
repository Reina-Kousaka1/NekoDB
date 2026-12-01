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
`Counters.CompareAndSwap(transactionID, name, expected, expectedExists, next)`
atomically sets `next` only when both the current value and existence bit match
the expected state. A mismatch returns `datatype.ErrCounterConflict` and does
not consume the transaction ID, so a caller can reread and retry. A successful
CAS stores the new value and replay result in the same transaction; duplicate
requests return the original committed value.
`Counters.CompareAndSwap(transactionID, name, expected, expectedExists, next)`
atomically sets `next` only when both the current value and existence bit match
the expected state. A mismatch returns `datatype.ErrCounterConflict` and does
not consume the transaction ID, so a caller can reread and retry. A successful
CAS stores the new value and replay result in the same transaction; duplicate
requests return the original committed value.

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

## Hashes

`datatype.NewHashes(store)` creates a bounded hash view. `Hashes.Set` stores a
field value, `Hashes.Get` reads a copy, `Hashes.Entries` returns a deep copy of
all fields, and `Hashes.Delete` removes a field. Field maps are limited to 128
fields, 64 KiB per value, and 1 MiB of encoded JSON per hash. Field names use
the same UTF-8, control-character, and byte-length checks as counter names.
Each `Set` and `Delete` uses a durable idempotency receipt. Delete also stores
its boolean result atomically, so replay reports whether the field existed at
the original commit even if later updates changed the hash. Malformed,
duplicate-field, or oversized records fail closed.

Names should include application and guild scopes, for example
`app/nekotori/guild/456/profile`. Applications must not write directly to the
reserved `_datatype/hash/` or `_datatype/hash-result/` key prefixes.

## Sets

`datatype.NewSets(store)` creates a bounded persistent set view.
`Sets.Add` and `Sets.Remove` return whether membership changed, and
`Sets.Members` returns a sorted copy. Each mutation stores its boolean result
with its idempotency receipt, so a replay reports the result at the original
commit even if membership later changes. A set holds at most 256 UTF-8 members;
member strings are limited to 192 bytes and must not contain control
characters. Empty sets are represented by an absent key. Duplicate and
unsorted persisted members are treated as corruption. Callers should include
application and guild identifiers in set names. Do not write directly to the
reserved `_datatype/set/` or `_datatype/set-result/` key prefixes.

## Lists

`datatype.NewLists(store)` creates a bounded byte-list view. `Lists.PushFront`
and `Lists.PushBack` copy and add an item; `Lists.PopFront` and `Lists.PopBack`
remove an item and return its value and a presence flag; `Lists.Items` returns a
deep copy in front-to-back order. Lists are limited to 256 items, 64 KiB per
item, and 1 MiB of encoded data. Each pop persists its exact item and presence
result with the list mutation and receipt, so replay remains stable after
subsequent pushes or pops. Empty lists are represented by an absent key. Do
not write directly to the reserved `_datatype/list/` or
`_datatype/list-result/` key prefixes.

## Sorted sets

`datatype.NewSortedSets(store)` creates a bounded persistent sorted-set view.
`SortedSets.Add` inserts or updates a member's signed 64-bit score, `Remove`
deletes a member, `Score` reads one score, `Members` returns all members, and
`Range` selects entries using inclusive optional score bounds. Results are
ordered by score and then UTF-8 member bytes. Range requests must choose a
limit from 1 through 256; if more entries match, the method returns an error
instead of silently truncating the result. Membership and score changes are
idempotent by transaction ID, with replay results retained by the Store.
Each set is limited to 256 members, with names/member values bounded to 192
bytes. Malformed, duplicate, unsorted, and oversized records fail closed.
Names should include application and guild scopes. Do not write directly to
the reserved `_datatype/sorted-set/` or `_datatype/sorted-set-result/` key
prefixes.

NekoDB currently does not provide a general query planner or MVCC snapshots.
Counters, hashes, sets, and lists are Go storage primitives. They are exposed
through separately permissioned protocol-v1 operations; see
`network-protocol-v1.md` for grants, bounds, and scope. Hash enumeration is
available only to local Go callers; the network API returns one field at a time.
