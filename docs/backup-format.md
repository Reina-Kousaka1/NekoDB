# Standalone backup format v1

NekoDB backup artifacts are produced by `(*Store).CreateBackup` or
`(*Store).CreateCompactBackup` and restored with `storage.RestoreBackup`. Both
are standalone and have no dependency on the source directory after creation.
`CreateBackup` embeds the full encrypted WAL. `CreateCompactBackup` embeds a
verified compact checkpoint store instead.

The `nekodb-admin` executable exposes offline `backup`, `verify`, `restore`,
and `command` subcommands. It reads the raw 32-byte key from
`NEKODB_MASTER_KEY_FILE`; key
material is never accepted as an argument or printed. `backup` must be run
while no daemon owns the source WAL, because the exclusive storage lock is
intentional. It refuses a missing/non-regular source and never replaces an
existing backup. `restore` publishes only to a new destination. A fresh
restore does not publish a `.lock` file. `verify-store` requires that file
and does not create it; to run that check after restoring, first open and
close the isolated copy through the normal writable store API.

`verify` and `restore` open the artifact through a no-follow regular-file
reader. Unix builds use `O_NOFOLLOW`; Windows builds open the reparse point
itself and reject reparse points and directories. The opened handle is used for
the entire authentication and restore pass, so replacing the pathname after
open does not redirect the reader. Parent-directory trust and hard-link
ownership remain filesystem responsibilities.

The `command` subcommand writes one versioned built-in command definition to an
existing store while holding its normal exclusive file lock. The database
process must be stopped; a running process causes registration to fail with
the same lock protection used by other opens. Repeating the same application,
namespace, command name, version, and content is idempotent. A content change
requires a higher version. Only the compiled `economy.daily.v1`,
`economy.weekly.v1`, `economy.work.v1`, `economy.profile.v1`,
`economy.balance.v1`, `economy.transfer.v1`, `economy.purchase.v1`,
`economy.inventory.v1`, `economy.refund.v1`, `economy.experience.v1`,
`economy.bank.v1`, `boutique.wardrobe.v1`, `persona.transformation.v1`,
`persona.response.v1`, and `economy.prestige.v1` kinds are accepted. Purchase catalogs and wardrobe
item/slot allowlists are supplied as strict JSON through `--products-file`;
transformation variants use `--transformations-file`, and persona response
variants use `--responses-file`. These inputs are limited to 8 KiB and reject
unknown JSON fields. For example:

```sh
nekodb-admin command --store ./data/nekodb.wal --application nekotori-local \
  --namespace nekotori --name daily --version 1 --kind economy.daily.v1 \
  --daily-reward 100 --cooldown-ms 86400000

nekodb-admin command --store ./data/nekodb.wal --application nekotori-local \
  --namespace nekotori --name weekly --version 1 --kind economy.weekly.v1 \
  --reward-amount 500 --cooldown-ms 604800000

nekodb-admin command --store ./data/nekodb.wal --application nekotori-local \
  --namespace nekotori --name buy --version 1 --kind economy.purchase.v1 \
  --products-file ./config/products.json

nekodb-admin command --store ./data/nekodb.wal --application nekotori-local \
  --namespace nekotori --name experience --version 1 --kind economy.experience.v1 \
  --reward-amount 10 --cooldown-ms 60000

nekodb-admin command --store ./data/nekodb.wal --application nekotori-local \
  --namespace nekotori --name bank --version 1 --kind economy.bank.v1

nekodb-admin command --store ./data/nekodb.wal --application nekotori-local \
  --namespace nekotori --name prestige --version 1 --kind economy.prestige.v1 \
  --prestige-required-level 10 --enabled=false
```

For coordinated setup, prepare the same definitions as one strict JSON array and
register them together while the store is stopped:

```sh
nekodb-admin command-bundle --store ./data/nekodb.wal \
  --application nekotori-local --namespace nekotori \
  --definitions-file ./config/command-definitions.json
```

Bundles accept at most 64 definitions and 512 KiB of encoded input. The entire
set is validated before one storage transaction commits it. A version conflict
or invalid member rejects the whole bundle; retrying the exact bundle is
idempotent. The file rejects unknown fields and trailing JSON values. Keep the
store stopped and retain a verified backup before changing its command registry.

Cosmetic transformation definitions use a strict allowlist, for example:

```json
[
  {"id":"mooncat","name":"Moonlit Neko","ears":"silver","tail":"ribbon","outfit":"starlight"},
  {"id":"sakura","name":"Sakura Neko","ears":"blossom","tail":"petal","outfit":"spring"},
  {"id":"midnight","name":"Midnight Neko","ears":"velvet","tail":"star","outfit":"midnight"},
  {"id":"snowbell","name":"Snowbell Neko","ears":"snow","tail":"bell","outfit":"winter"}
]
```

Register it with `--name transform --kind persona.transformation.v1
--transformations-file <path>`. As with other offline registrations, stop the
database first and increase the definition version when changing its contents.

Persona responses are plain, data-only strings grouped by context. Each context
can have up to 16 weighted variants; response text is limited to 320 UTF-8
bytes and rejects controls and Discord mention syntax. For example, save this
as `./config/mention-responses.json`:

```json
[
  {"id":"tea","context":"mention","text":"Oh, hello there! What can I help with? ♡","weight":3},
  {"id":"curious","context":"mention","text":"You called? I'm all ears!","weight":1}
]
```

Register it while the database is stopped, with the authorized offline admin
identity and a new definition version whenever the pool changes:

```sh
nekodb-admin command --store ./data/nekodb.wal --application nekotori-local --namespace nekotori --name persona-mention --version 1 --kind persona.response.v1 --responses-file ./config/mention-responses.json
```

The purchase catalog is a JSON array such as
`[{"id":"tea-cup","name":"Royal Tea Cup","price":35,"stock_limit":250}]`.
Optional bounded sales-based pricing is configured as
`"pricing":{"step":2,"floor":20,"ceiling":100}`. The rule is atomic
with the guild's limited-stock counter; the catalog returns its current price,
and the purchase receipt stores the exact charged price.
Omit `stock_limit` or set it to zero for unlimited stock; positive limits are
guild-scoped and capped at 1,000,000,000. Stock counters and purchase receipts
are stored in the encrypted WAL and included in standalone backups. Names are
restricted plain text and prices are positive integer NekoCoins. Register
an `economy.inventory.v1` definition separately to enable inventory reads.
Experience definitions award fixed integer XP and require a cooldown of at
least 60,000 milliseconds. The Neko-Tori local throttle is one minute; choose
a matching or longer NekoDB cooldown for predictable message-award behavior.

Purchase definitions may also rotate a weighted subset of their products. The
rotation is configured on the complete purchase definition, for example:

```json
[
  {
    "name": "buy",
    "version": 2,
    "kind": "economy.purchase.v1",
    "enabled": false,
    "rotation": {"interval_ms": 604800000, "count": 2},
    "products": [
      {"id": "tea-cup", "name": "Royal Tea Cup", "price": 35, "rotation_weight": 3},
      {"id": "moon-bow", "name": "Moon Bow", "price": 25},
      {"id": "storybook", "name": "Moonlit Storybook", "price": 55, "rotation_weight": 2}
    ]
  }
]
```

This example deliberately leaves the definition disabled. Before registering a
reviewed copy, preserve all intended fields and products from the current
`buy` definition, choose a version higher than the stored version, and
deliberately review `enabled`. `interval_ms` must be from 3,600,000 through
604,800,000; `count` must be from 1 through 30 and no greater than the number
of products. Each `rotation_weight` is from 1 through 1,000; an omitted or zero
weight means 1. Register the full definition through `command-bundle` while
the store is stopped. Selection is deterministic for the application,
namespace, guild, definition version, and fixed UTC period, so restarts do not
reset it. Increasing the definition version intentionally selects a new
generation. Limited-stock counters follow that generation; see
`network-protocol-v1.md` for the complete runtime and refund behavior.

Weekly and work are fixed-amount rewards with independently configured rolling
cooldowns. The example values above are operator choices; neither reward kind
has an implicit amount or calendar-based reset.

Run this from a trusted maintenance environment with the appropriate
`NEKODB_MASTER_KEY_FILE`. The offline utility uses the storage key as local
administrative authority and does not apply network principal policies.

## Contents and authentication

The version 1 outer binary artifact is the same for both modes:

1. A fixed header: magic `NEKOBK01`, format version (big-endian `u16`), random
   16-byte backup ID, 16-byte database ID, committed sequence (`u64`), and WAL
   payload length (`u64`).
2. An authenticated encrypted NekoDB store payload. Full mode contains the
   complete WAL, including transaction frames. Compact mode contains a v3
   checkpoint with current values and all permanent or unexpired idempotency
   receipts, but omits superseded WAL frames. Only receipts explicitly written
   with the bounded TTL API may be omitted after expiry.
3. A 32-byte HMAC-SHA-256 tag over the header and entire WAL payload.

The HMAC key is derived from the caller-provided 32-byte master key and backup
ID using the store's HKDF-SHA-256 helper and a versioned domain string. The WAL
itself remains encrypted and authenticated with AES-256-GCM. No key material is
stored in the artifact. Treat the master key as required recovery material.

Verification has two levels. `VerifyBackup` bounds the file size and validates
the format and outer HMAC. `RestoreBackup` also opens the copied WAL with the
master key and performs the normal full WAL replay, which verifies each
transaction frame and receipt before publishing the restored file.

## Consistency and publication

Backup creation holds the store read lock, rejects closed or poisoned stores,
syncs the active WAL, and captures its database ID and committed sequence before
copying. Compact creation first creates a checkpoint from a replay-verified
copy of the synchronized source and then wraps that checkpoint in the same
standalone artifact format. The store's lifetime OS file lock prevents a
second process from opening the same WAL for writes. An unknown commit outcome
poisons the store, so it cannot be backed up as if that commit were resolved.

The temporary artifact is created in the destination directory with restrictive
permissions and synced. Before publication, NekoDB authenticates it and runs a
full restore/replay into a separate private temporary directory. This catches a
WAL that was changed outside NekoDB's cooperative file-lock path while the
source handle remained open. Only a fully replayable artifact is published,
without replacing an existing destination. Restore similarly writes a private
temporary WAL, authenticates the artifact while copying, syncs and fully
reopens/replays it, then publishes without replacement. The destination's
parent directory must already exist; an occupied destination is left untouched.
A failed restore does not publish a store file.

On Unix-like systems publication uses a same-directory hard link and syncs the
directory. On Windows it uses `MoveFileEx` with `MOVEFILE_WRITE_THROUGH` and no
replace flag. These are process-level publication measures; they are not a
claim of tested immunity to power loss, controller-cache loss, filesystem
corruption, or network-filesystem semantics. Backup and source should be kept
on independent failure domains for disaster recovery. The caller is responsible
for external retention and off-device copies.

## Current limits and exclusions

- Maximum embedded store payload is the storage engine's current 256 MiB limit.
- The caller must provide the same 32-byte master key used by the source store.
- The backup format is versioned but has no migration tooling yet.
- `VerifyBackup` authenticates the artifact, while only restore validates that
  its complete payload can be opened and replayed as a store.
- The separate managed backup-set feature supports verified generations and
  bounded retention; it does not implement WAL pruning, rollback detection with
  an external trust anchor, or key rotation. The daemon's optional scheduled
  worker is documented separately in `scheduled-backups.md`.
- Process termination and corrupt-input behavior have automated coverage;
  actual power interruption and storage-device failure have not been tested.

The cross-package regression test `TestEconomyStateAndIdempotencyRestoreWithoutSourceStore`
creates synthetic guild-scoped daily, transfer, and purchase transactions,
creates a compact standalone backup, and moves the original WAL away before
restore. It compares balances and complete per-wallet ledgers, reconciles each
wallet, replays the same interaction IDs without a second mutation, then
reopens the restored store and repeats the state and idempotency checks. This
verifies the economy data that is present in the store and its storage-level
transaction receipts; it does not test migration from another database
format, power loss, or a live Discord workflow.

Example (key loading is intentionally left to the embedding application):

```go
info, err := store.CreateBackup("/separate/backup/nekodb.nekobak", masterKey)
if err != nil {
	return err
}
_, err = storage.RestoreBackup("/separate/backup/nekodb.nekobak", "/new/store/nekodb.wal", masterKey)
```

Do not put real master keys or production database data in tests, logs, or the
repository.
