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
```

The directory must already exist, be an absolute non-symlink directory, and be
writable only by trusted operators. Use a different storage failure domain
from the active database if the backup is intended to protect against device
loss. NekoDB cannot determine whether two paths reside on independent physical
devices.

The interval defaults to 24 hours and must be from one hour through 365 days.
Retention defaults to two verified generations and must be from 2 through 32.
An interval or retention override without a backup directory is rejected.
The daemon reads the existing master-key file again for each backup and clears
that temporary input buffer after use; the key is never logged or copied into
the artifact unencrypted.

The first backup runs one full interval after the process starts. Subsequent
runs are sequential; a slow or failed backup cannot spawn overlapping runs.
There is no immediate startup backup, random retry loop, or catch-up backlog.
On failure the daemon logs the error category without file paths or stored
data, then tries again at the next interval. A backup already in progress is
allowed to finish before the store is closed during shutdown.

## Consistency and retention

Each run uses `Store.CreateBackupGeneration`, which takes a consistent view of
the committed store state, builds a compact checkpoint, creates a standalone
authenticated backup, restores and verifies it before publication, and checks
all managed generations before retention cleanup. All idempotency receipts are
included. A write whose commit outcome is unknown is not acknowledged by this
process as a confirmed backup state; corrupted or poisoned stores fail closed.

Only after a new verified generation has been published can retention remove
older generations. At least two generations are retained. The backup-set
directory has its own cross-process writer lock. An interrupted staging file
causes later runs to stop for operator review rather than deleting it
automatically.

The scheduler does not alter the active WAL and does not prune transaction
receipts. Compact backups preserve current values and all receipts, but omit
superseded raw WAL frames. Store and backup files on the same device do not
provide independent hardware-failure protection. Local authentication does not
prevent an attacker who can replace both store and backup directory from
rolling both back. Filesystem sync behavior is not a guarantee against every
power-loss or media failure.

For manual verification and restore procedures, see
[`backup-generations.md`](backup-generations.md) and
[`backup-format.md`](backup-format.md).
