# Verified backup generations

`Store.CreateBackupGeneration` and the offline `nekodb-admin backup-set`
command maintain a bounded set of standalone compact backup artifacts. Each
generation retains the database ID, committed sequence, current values, all
permanent or unexpired transaction idempotency receipts, and omits only
explicitly TTL-scoped receipts past expiry. It also omits superseded raw WAL
frames.
Each artifact uses the existing versioned backup format and authenticated
manifest. Use `nekodb-admin backup` without `--compact` when a complete raw WAL
copy is specifically required.

## Creation and retention

The destination directory must already exist and must be writable only by a
trusted operator. Each update takes a persistent OS-level lock file in that
directory, preventing cooperating backup-set writers from racing across
processes. A lock file is intentionally retained after use; the OS releases its
lock when a process exits.

Before creating a generation, NekoDB opens and fully replays every managed
artifact. It rejects malformed names, damaged or unauthenticated artifacts,
artifacts for another database, and unfinished staging files. A source whose
sequence is older than the newest verified generation is rejected. A compact
checkpoint is built from a replay-verified copy of the synchronized source;
the artifact is first created under a private staging name, authenticated,
restored and reopened for verification, and then published without replacing
an existing generation. Only after that succeeds may old generations be
removed.

Retention is explicitly configured from 2 through 32 generations. The newest
sequence is retained, with deterministic filename ordering for equal-sequence
copies. Each generation selected for removal is verified again immediately
before deletion. If verification or deletion fails, the operation stops; it
does not remove any other candidate. A failure after publication can therefore
leave an extra generation, and callers must treat the returned error as
“published but cleanup incomplete” when the error text says so. Re-run the
operator check after resolving the filesystem issue.

Example, with the database service stopped:

```sh
NEKODB_MASTER_KEY_FILE=/secure/nekodb.key nekodb-admin backup-set \
  --source /var/lib/nekodb/store.wal \
  --directory /mnt/independent-backups/nekodb \
  --retain 2
```

The command prints the backup ID, sequence, retained count, removed count, and
total retained bytes. It never prints the master key, stored keys, or values.
Do not store the backup directory on the same failure domain if it is intended
to protect against loss of the active database device.

To inspect an existing set without creating or pruning generations, run:

```sh
NEKODB_MASTER_KEY_FILE=/secure/nekodb.key nekodb-admin backup-status \
  --directory /mnt/independent-backups/nekodb
```

This verifies and fully replays every managed artifact before reporting the
generation count, oldest and newest committed sequences, and total artifact
bytes. An empty directory is reported as an empty verified set. The command
does not create a lock file or modify the directory. Because a strictly
read-only inspection cannot coordinate through the writer lock without
changing the filesystem, concurrent publication or retention may make the
inspection fail; retry after backup activity ends. The command accepts the
single-key mode through `NEKODB_MASTER_KEY_FILE`. Keyring deployments can use
`nekodb-admin keyring-backup-status --directory <backup-directory>`; it selects
each artifact's candidate key ID from its header and authenticates the complete
artifact with the configured keyring. Legacy artifacts use
`NEKODB_LEGACY_KEY_ID`. The header ID is only a selection hint, never a trust
decision by itself.

## Boundaries

- The lock coordinates NekoDB backup-set writers only. It cannot stop an
  administrator or another process with write access from changing files.
  Protect the directory and its parent paths with operating-system ACLs.
- A same-device backup does not protect against device loss. The local lock and
  manifest do not provide an independent trust anchor against rollback of both
  the store and backup directory.
- Retention does not prune the active WAL or reset its lifetime transaction
  receipt limit. It is not automatic and has no scheduler.
- The filesystem's publication and synchronization semantics are covered only
  to the extent documented for the existing backup artifact. Process-kill tests
  do not establish power-loss or hardware-failure guarantees.
- If the directory contains an unfinished staging artifact after a process
  interruption, the manager stops and leaves it untouched for operator review.

The storage tests create synthetic stores, retain and independently restore the
latest generations, reject a corrupt prior generation without deleting it,
reject stale source state, and verify cross-process lock behavior through the
platform lock primitive. No production data is used.
