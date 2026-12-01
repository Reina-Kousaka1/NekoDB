# Scheduled compact backups

The NekoDB daemon can periodically publish compact, independently restorable
backup generations while the active store remains open. The feature is opt-in;
without `NEKODB_BACKUP_DIRECTORY`, no scheduler is started.

## Configuration

Set these environment variables for the daemon:

```text
NEKODB_BACKUP_DIRECTORY=/mnt/independent-backups/nekodb
NEKODB_BACKUP_INTERVAL=24h
NEKODB_BACKUP_RETAIN=2
# NEKODB_WAL_COMPACT_THRESHOLD_BYTES=134217728
```

The directory must already exist, be an absolute non-symlink directory, and be
writable only by trusted operators. Use a different storage failure domain
from the active database if the backup is intended to protect against device
loss. NekoDB cannot determine whether two paths reside on independent physical
devices.

The interval defaults to 24 hours and must be from one hour through 365 days.
Retention defaults to two verified generations and must be from 2 through 32.
An interval or retention override without a backup directory is rejected.
In single-key mode, the daemon reads the existing master-key file again for
each backup and clears that temporary input buffer after use. In keyring mode,
it selects the authenticated store key and uses the configured keyring to
verify every retained generation with that generation's own key ID. This lets
the scheduled set span a key rotation while the required old keys remain in
the keyring. Temporary key buffers are cleared after use; key material is
never logged or copied into the artifact unencrypted.

The first backup starts immediately after the store opens. Later successful
runs are spaced by the configured interval. If a run fails, the daemon makes
at most two retries, after one minute and five minutes; after that it waits for
the next regular interval. Retries are sequential and never overlap. There is
no random retry loop or catch-up backlog. Failures are logged by error type,
without file paths or stored data. A backup already in progress is allowed to
finish before the store is closed during shutdown.

After a verified backup generation is published, the daemon checks the active
WAL size. If it reaches `NEKODB_WAL_COMPACT_THRESHOLD_BYTES`, the daemon
compacts the active WAL using the existing verified atomic checkpoint path.
The threshold defaults to half of the store's current WAL capacity; an
explicit value must be between 1 MiB and 256 MiB. Active compaction preserves
all current values and idempotency receipts. It does not prune receipts or
retain the superseded raw WAL. If compaction fails, the already-published
backup remains valid and the daemon retries compaction during a later scheduled
backup cycle when the store remains healthy. A concurrent write can cause a
safe compaction conflict; writes are not retried by the maintenance worker. If
publication durability is uncertain, the store follows its existing poisoned
read-only behavior and requires a controlled reopen/recovery before more writes
or scheduled backups are accepted.

## Consistency and retention

Each run uses `Store.CreateBackupGeneration` in single-key mode or
`Store.CreateBackupGenerationWithKeyring` in keyring mode. Both take a
consistent view of the committed store state, build a compact checkpoint,
create a standalone authenticated backup, restore and verify it before
publication, and check all managed generations before retention cleanup. All
idempotency receipts are included. A write whose commit outcome is unknown is
not acknowledged by this process as a confirmed backup state; corrupted or
poisoned stores fail closed.

Only after a new verified generation has been published can retention remove
older generations. At least two generations are retained. The backup-set
directory has its own cross-process writer lock. An interrupted staging file
causes later runs to stop for operator review rather than deleting it
automatically.

The scheduler compacts the active WAL only after verifying a new independent
backup generation. It does not prune transaction receipts. Compact backups
preserve current values and all receipts, but omit superseded raw WAL frames.
Store and backup files on the same device do not
provide independent hardware-failure protection. Local authentication does not
prevent an attacker who can replace both store and backup directory from
rolling both back. Filesystem sync behavior is not a guarantee against every
power-loss or media failure.

For manual verification and restore procedures, see
[`backup-generations.md`](backup-generations.md) and
[`backup-format.md`](backup-format.md).
