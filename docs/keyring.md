# Storage key IDs and keyring API

NekoDB storage format v4 records a bounded key ID in the authenticated store
header. Compact checkpoint format v5 carries the same field. The key ID is
visible metadata, not a secret; the full fixed-width field and its length are
covered by the header HMAC and by checkpoint frame authentication. Key IDs are
limited to 64 ASCII letters, digits, dots, underscores, and hyphens.

`storage.NewKeyring(activeID, keys, legacyID)` copies at most 64 configured
32-byte keys. `OpenWithKeyring` and `OpenReadOnlyWithKeyring` select the key
named by a v4/v5 header. Legacy v1-v3 stores contain no key ID and are opened
only when an explicit `legacyID` selects their key. The keyring does not probe
all configured keys against an old header. A missing ID fails closed.

New stores opened with `OpenWithKeyring` use the active key ID. Their regular
WAL encryption, authenticated header, idempotency receipts, and recovery use
the selected key. `CreateCheckpoint` and active `Compact` preserve an existing
key ID. `CreateCheckpointWithKeyIDs` can publish a verified compact generation
under a separately supplied key and ID; it does not replace the source. Keep
both key generations available until the destination has been opened and
verified by the intended runtime.

The daemon can load a bounded keyring from an existing protected directory:

```text
NEKODB_MASTER_KEY_FILE=
NEKODB_KEYRING_DIRECTORY=/run/secrets/nekodb-keyring
NEKODB_ACTIVE_KEY_ID=nekodb-2026-01
NEKODB_LEGACY_KEY_ID=nekodb-2025-12
```

The directory contains files named `<key-id>.key`, each exactly 32 bytes.
The active ID must have a matching key file. `NEKODB_LEGACY_KEY_ID` is
optional and is used only for pre-v4 stores without an authenticated key ID.
Keyring files and all configured master-key, CA private-key, and TLS private-key
files are read only when their permissions are private to the service account.
On Unix, group and other permission bits must be clear. On Windows, the file
must have a protected DACL with a single access grant for the current service
account; provision the key using `securefile.WritePrivateNew` or an equivalent
ACL-preserving secret manager. Public certificates and non-secret settings do
not use this private-file check.
The daemon chooses the key named by the opened store header, fails closed if
that key is absent, and uses the same selected key for scheduled backup and
active-store compaction. It does not log IDs from key filenames or key bytes.
The directory is read once at startup; changing its contents requires a
controlled daemon restart. Keep the directory writable only by the secret
provisioning mechanism and mount it read-only in containers.

This is not automated key rotation. A rotation remains an offline procedure:
provision both key files, create and verify a new checkpoint/backup with the
replacement key ID, reopen and verify the resulting generation, then perform a
separately controlled store cutover and restart. The old key must be retained
until backups and recovery procedures no longer need it. The legacy `rekey`
command still takes one explicitly selected source key file.
`nekodb-admin keyring-check --store <stopped-store>` is read-only and verifies
a store plus declared document indexes using the configured keyring; it
reports the authenticated key ID but no key material.
`nekodb-admin keyring-backup-set --store <stopped-store> --directory <existing-directory>`
creates verified, bounded backup generations using the exact key selected by
the store header. It does not modify the source and requires the store to be
stopped so it can take the normal exclusive store lock. Every existing
generation is authenticated with its own configured key ID, so a backup set
can span a key rotation. Retained generations still require their keys to stay
in the keyring; removal follows the configured retention limit only after each
candidate has been reverified.
`nekodb-admin keyring-restore --backup <artifact> --target <new-store-path>`
uses the embedded key ID only to select one configured key, then authenticates
the complete artifact and publishes through the normal no-replace restore
path. Legacy artifacts require `NEKODB_LEGACY_KEY_ID`. Key-ID bytes in an
artifact are untrusted until the backup authentication succeeds.

A fresh restore does not publish the store's `.lock` file. Calling
`keyring-check` immediately reports the missing lock without modifying the
store or creating anything. This means the offline check did not run, not
that the backup or restored file was corrupt. For an additional offline
check, open and close the isolated restored copy normally first; the
normal writable open initializes its lock file. Then stop all users of
that copy and run `keyring-check`. Do not create, remove, or replace a
store's lock file manually while it may be in use.
`nekodb-admin keyring-rekey --source <stopped-store> --output <new-store-path>
--new-key-file <absolute-key-file> --new-key-id <id>` selects the source key
from the authenticated store header and requires the replacement ID to already
map to the supplied replacement key in the configured keyring. It writes and
reopens a new compact generation, verifies declared document indexes and
preserved receipts, and never replaces the source or an existing output. The
operator must separately switch the active store and key ID; the old key must
remain available for backups and rollback.

For a stopped store that is ready for an in-place cutover, the controlled
`nekodb-admin keyring-rotate --store <stopped-store> --new-key-id <id>
--rollback-backup <absolute-new-backup-path>` operation can replace the active
store under the new key. The replacement key must already be present in the
configured keyring, and the rollback-backup destination must be new with an
existing parent directory. Before replacing the active path, rotation creates
and verifies an independently restorable compact backup of the same committed
state using the old key. It then verifies the new generation, publishes it with
the existing same-directory atomic replacement, reopens it through the
keyring, and checks declared document indexes, sequence, live keys, and
idempotency receipts. The old key is never removed or changed by this command.

Stop the NekoDB service before invoking the command. Keep the old key and the
rollback backup until the new generation has been reopened by the intended
service and the operator has confirmed the cutover. Provision the rollback
backup on a separate device when protection against loss of the active device
is required; the command cannot verify that two paths reside on independent
hardware. After rotation, set `NEKODB_ACTIVE_KEY_ID` to the new ID before
starting the service so future store creation uses the intended key. The
service configuration is not edited automatically. If publication or final
verification reports an unknown outcome, do not retry blindly: preserve both
keys and the backup, inspect the active file, and reopen it using the key ID
authenticated in its header.

This is an operator-invoked offline rotation, not automatic key scheduling or
zero-downtime rotation. Existing processes must be stopped; the command does
not switch a running daemon's in-memory keyring or restart the service. Its
crash behavior is covered by synthetic publication tests, not by power-loss or
storage-device failure qualification.

Key IDs do not prevent a complete local rollback of a store and its keyring.
An independently protected trust anchor is still required for that threat.
The in-memory keyring copies key bytes; callers remain responsible for clearing
any key buffers they receive from `KeyForID` and for protecting the process
memory and key files.

## Offline key retirement

1. Stop writers and inventory every store generation, backup, snapshot and
   replica that may require the old key ID. Record retention requirements,
   the rollback deadline, and the owners of the media and keys.
2. Keep the original and a verified off-host rollback backup. Create the
   replacement generation with a separately provisioned key. Do not remove
   old material to force a cutover.
3. Before switching, open an isolated copy using a keyring containing only
   the replacement key. Verify its authenticated key ID, sequence, indexes
   and application state, including retries of permanent receipts. Capture
   a new backup and perform a restore test with the replacement key.
4. After a successful cutover, keep the old key in restricted offline
   custody only as long as a retained artifact or rollback plan needs it.
   After the recorded deadline, confirm that no retained artifact still
   depends on it. Get operator sign-off, then retire the old key and copies
   under the documented retention and media-disposal procedure.
5. Record what was retired, what remains, who approved it, and which
   replacement backup was verified. Do not put key bytes in the record.
   Deleting a file is not proof of secure erasure on SSDs, snapshots,
   copy-on-write storage or backups. Do not automate key removal.
