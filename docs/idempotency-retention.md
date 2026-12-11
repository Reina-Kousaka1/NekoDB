# Idempotency receipt retention

## Permanent by default

`Store.Commit` and `Store.Transact` keep their idempotency receipts permanently.
Economy claims, purchases, transfers, refunds, moderation actions, and other
business mutations must continue to use these APIs. A retry with the same key
and request digest returns the original receipt; a different request digest
is rejected.

## Explicitly expiring receipts

`Store.TransactWithReceiptTTL` is a separate opt-in for operations whose effect
is safe to repeat after a known retry window, such as deduplicating a bounded
audit observation. It accepts a retention period from one second through 365
days. The expiry timestamp is stored inside the authenticated encrypted WAL
transaction and checkpoint receipt. It uses the database host's UTC wall clock;
operators must keep that clock reasonably synchronized. A clock jump forward
can shorten the window, and a jump backward can extend it.

After expiry, a repeated idempotency key may execute again. This API must not be
used for economy or other operations where a late duplicate could repeat a
business effect. Expiry removes only the replay receipt: committed values and
transaction sequence remain intact.

The API is available only after the store is upgraded to a checkpoint-v3
generation. Stop writers and run the verified active compaction operation,
which retains existing values and permanent receipts while publishing the new
format. Checkpoint-v2 and WAL-v1 stores remain readable; those formats do not
accept expiring receipts.

## Capacity and cleanup

Recovery ignores expired receipts, and writes reclaim expired receipt slots
when the active receipt bound is reached. The active receipt limit remains
100,000. Expired entries can still occupy bytes in the raw WAL until a verified
checkpoint or active compaction is created; those operations omit expired
receipts and preserve all unexpired and permanent receipts. The store does not
perform automatic compaction or delete raw WAL history based solely on receipt
expiry.

This is not a retention policy for stored audit values themselves. Applications
must separately bound or expire their audit data. No automatic expiry is
provided for arbitrary key/value records.

## Compatibility

Checkpoint v3 has a distinct authenticated header version and key-derivation
domain. Existing checkpoint-v2 stores continue to open and can be upgraded by
compaction. WAL-v1 and checkpoint-v2 frames keep their prior receipt semantics.
Older NekoDB binaries cannot open checkpoint-v3 files; stop older writers
before using the new format and do not roll back to an older binary after
compaction.

The storage suite exercises permanent and expiring receipts together: after
the TTL passes, reopening and compacting preserve the original permanent
receipt and committed audit value, but omit the expired audit receipt.
