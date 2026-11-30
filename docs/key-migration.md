# Offline rekey checkpoint

Generate a fresh master key with the operating system random source:

```sh
nekodb-admin keygen --output /secure/nekodb-new.key
```

`keygen` requires an absolute destination whose parent directory already
exists. It writes exactly 32 random bytes to a temporary file, syncs it, and
publishes it without replacing an existing path. Unix publication also syncs
the parent directory; Windows uses a write-through move. On Windows, protect
the parent directory with an ACL restricted to the service/operator account,
because inherited ACLs are outside the CLI's control. The command never prints
the key. If it reports an uncertain publication result, inspect the destination
before retrying; do not overwrite it.

`nekodb-admin rekey` creates a new compact store generation encrypted with a
separately provisioned 32-byte key. It never changes or replaces the source
store. The source must be stopped and healthy, and the output path must not
already exist.

Pass `--new-key-id <id>` to write the replacement as checkpoint format v5 with
an authenticated key ID. The ID is bounded to 64 ASCII letters, digits, dots,
underscores, and hyphens. Without this option, rekey retains the legacy v3
checkpoint format for compatibility with existing automation.

The command reads the current key from `NEKODB_MASTER_KEY_FILE` and the
replacement from `--new-key-file`. Both are bounded regular-file reads; key
contents are not accepted on the command line or printed. The keys must differ.
The operation opens and fully recovers the source using the current key, writes
an encrypted checkpoint with the replacement key, verifies it before
publication, then opens the published generation again with the replacement
key and checks sequence, live-key count, and receipt count. The old source
remains available if any step fails. The destination is never overwritten.

Example:

```sh
NEKODB_MASTER_KEY_FILE=/secure/nekodb-old.key nekodb-admin rekey \
  --source /var/lib/nekodb/store.wal \
  --output /var/lib/nekodb/store-rekeyed.wal \
  --new-key-file /secure/nekodb-new.key \
  --new-key-id rotation-2026-11
```

This is an offline re-encrypted **compact generation copy**, not an in-place
key rotation or automatic activation. It preserves the logical key/value state
and all permanent or unexpired idempotency receipts; expired TTL-scoped receipts
are omitted under the documented retention contract. It does not preserve the original raw
WAL frames; applications that require transaction history must store that
history in the logical database state and verify it after migration. The
source, old key, and any independent backups must remain available until the
new file has been reopened by the intended application and the operator has
confirmed the migration. The command does not securely erase the old store or
old key, change service configuration, or swap active paths. File deletion is
not proof of secure erasure on SSDs, copy-on-write filesystems, or backups.

The new key must be backed up independently before switching the application.
If it is lost, the new generation cannot be opened. Filesystem permissions,
key custody, and the eventual service cutover remain operator responsibilities.
The operation has synthetic test coverage; it has not been qualified against
power loss or storage-device failures.

For a source store managed with `NEKODB_KEYRING_DIRECTORY`, use
`nekodb-admin keyring-rekey` instead. It selects the source key by the
authenticated store key ID and requires the replacement key file to be
pre-provisioned in the keyring under `--new-key-id`. The command verifies the
new compact generation by reopening it through that keyring and checking its
declared document indexes. It still creates a separate output generation;
service cutover, active-key selection, rollback, and old-key retirement remain
explicit offline operator steps.

When an in-place cutover is intended, `nekodb-admin keyring-rotate` provides a
separate operator-controlled path. It requires the service to be stopped, a
pre-provisioned replacement key ID, and a new rollback-backup destination. It
publishes a verified compact replacement at the active store path only after
creating a restorable backup of the same committed state with the old key. See
[`keyring.md`](keyring.md) for the exact command, failure handling, and key
retention requirements. This command does not edit the daemon configuration or
retire either key.
