# Compact checkpoint formats v2 and v3

`(*Store).CreateCheckpoint` writes a complete compact generation to a new path.
`nekodb-admin checkpoint` and its `compact` alias expose the operation for an
offline store. The source must be healthy and exclusively opened by the
command; an occupied destination is never replaced. Before deriving the
checkpoint, the engine synchronizes and replays a private copy of the source,
then compares its database ID, sequence, current values, and every currently
retained receipt against the opened in-memory state. Divergence or corruption
stops creation.

`(*Store).Compact` and `(*Store).CompactWithBackup` can activate a verified
checkpoint at the existing path. `CompactWithBackup` first publishes and
authenticates a standalone backup of the exact checkpoint candidate; it leaves
the active store untouched if that backup cannot be verified. The manual
`nekodb-admin compact-active` command requires
`--rollback-backup <absolute-new-backup-path>` and uses this safer method. The
lower-level `Compact` method does not create a backup, so callers must establish
their own verified recovery point before using it. The implementation holds a
stable sidecar OS lock and the Store mutex, checks that the source sequence
still matches the checkpoint, verifies both source and candidate, closes the
active WAL handle, and atomically replaces the path. It then reopens and
verifies the new generation before returning success. Unix publication syncs
the parent directory; Windows uses `MoveFileEx` with replace and write-through
flags.
These guarantees depend on the filesystem honoring those operations and do
not establish survival of arbitrary power loss or media failure. Operators
must stop older NekoDB binaries before compacting: older versions use only the
WAL-file lock and do not honor the sidecar lock. The previous raw WAL is not
retained by this operation, so make and verify an independent backup first.
A failure known to occur before replacement leaves the original store writable
after it is reopened. If replacement is visible but directory durability is
uncertain, the engine reopens the matching state in read-only/poisoned mode;
close and recover it before accepting further writes. Tests inject failures on
both sides of publication, but do not simulate power loss or media failure.

The v2 store consists of the normal authenticated NekoDB header followed by a
single checkpoint frame:

1. `NEKOSNP1` magic (8 bytes), base sequence (big-endian `u64`), encrypted
   payload length (big-endian `u32`), and a random 12-byte AES-GCM nonce.
2. AES-256-GCM ciphertext of a bounded JSON payload containing a random
   checkpoint ID, database ID, base sequence, sorted live key/value entries,
   and every committed idempotency receipt with request and transaction
   digests.

The authenticated data includes the store header and frame prefix. A
version-specific HKDF-SHA-256 domain derives the checkpoint key from the
caller-provided 32-byte master key and database ID. No key is stored in the
checkpoint. Payload and total store sizes remain bounded by the existing store
limits; unknown fields, invalid ordering, missing receipt sequences, and
invalid digests fail closed during open/recovery.

Creation holds the source store read lock, synchronizes the source file, and
refuses poisoned stores or any state whose committed sequence is not fully
represented by receipts. It writes a restrictive temporary file in the target
directory, synchronizes it, reopens it through normal recovery, compares all
values and receipts, then publishes without replacement. If publication
durability is uncertain, the operation reports an unknown outcome; inspect the
destination before retrying. The active source is never truncated or replaced.

After opening a checkpoint, normal commits append subsequent WAL frames using
the checkpoint sequence as their base. The existing backup v1 format can wrap
the complete v2 store file, so that artifact can be restored independently
using the existing backup restore flow.

This is a manually created compact generation, not active-file replacement,
automatic checkpointing, generation rotation, or active-WAL pruning. Checkpoint
v2 preserves every receipt. Checkpoint v3 keeps the current key/value state and
every permanent or unexpired receipt; only explicitly TTL-scoped receipts past
expiry are omitted. The v3 payload permits gaps in receipt sequence numbers
because an expired retry receipt does not erase its committed value changes or
advance the store sequence differently. Its header authentication and
checkpoint encryption keys use the v3-specific HKDF domain.

Neither format preserves superseded raw transaction frames. Do not delete the
source, older snapshots, or journals based solely on successful checkpoint
creation. No retention or recovery-coverage proof is implemented. Filesystem
sync and no-replace publication are platform-specific; they do not establish
survival of all power-loss, controller, or media failures.

## Key-ID formats v4 and v5

New stores created through `storage.OpenWithKeyring` use regular-WAL format v4.
The authenticated header adds a fixed-width key-ID field with a bounded length
and zero padding. Checkpoint format v5 uses the same authenticated key-ID
header and the existing complete compact payload semantics of v3. WAL frame
authentication includes the full header, so changing the key ID also invalidates
frame authentication. `OpenWithKeyring` selects exactly the configured key
named by the header; it never guesses by trying every key. Existing v1-v3 files
remain readable only with an explicitly configured legacy key ID through that
API. The direct 32-byte-key API remains compatible with existing callers.

`CreateCheckpoint` and `Compact` preserve the active key ID for v4 stores.
`CreateCheckpointWithKeyIDs` supports writing a separate generation using a
new key and key ID while retaining the source. The daemon loads a bounded
multi-key directory at startup and selects the key named by the authenticated
store header; scheduled backups and active compaction use that same key. The
offline admin CLI provides keyring-aware check, backup-set, standalone restore,
and compact rekey commands. The legacy offline `rekey` operation still uses
one explicitly selected key file. Key activation and coordinated cutover remain
operator-controlled; see [`keyring.md`](keyring.md). These formats provide
authenticated identification and library-level key selection, not an
automated or zero-downtime rotation workflow.
