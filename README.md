<p align="center">
  <img src="assets/nekodb.webp" width="550"
       alt="Tori — Kitty-Dame of NekoDB">
</p>

# NekoDB

[![Go CI](https://github.com/Reina-Kousaka1/NekoDB/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Reina-Kousaka1/NekoDB/actions/workflows/ci.yml?query=branch%3Amain)
![Go](https://img.shields.io/badge/Go-1.27-00ADD8?logo=go&logoColor=white)
![License: GPL-3.0](https://img.shields.io/badge/License-GPL--3.0-blue)
![Platforms](https://img.shields.io/badge/Builds-Windows%20%7C%20Linux%20AMD64%20%7C%20ARM64-blue)

**The heart of Neko-Tori.**

An early Go database project for encrypted, persistent NoSQL storage and
transactional bot business logic. This repository preserves its existing
GPL-3.0 license and original branding asset.

## Current implementation

Implemented: an encrypted, bounded append-only WAL storage slice with atomic
batch commits, serialized read/modify/write transactions, authenticated
recovery, bounded prefix scans, operational counters, and durable idempotency
receipts. A small guild-scoped virtual-economy slice supports daily, weekly,
work, weighted fishing, and weighted mining rewards with independent configured
cooldowns, daily streaks, history, overflow protection, and idempotent retries.
Versioned experience awards add
guild-scoped XP and levels with a server-enforced cooldown. Catalog purchases
atomically debit wallets, enforce optional per-guild limited stock, and support
bounded sales-based prices alongside fixed prices. Purchases update inventories
and preserve history and idempotency receipts; each can be refunded exactly once
with an atomic wallet credit, inventory decrement, and durable refund receipt.
Catalog, inventory, and refund data are bounded. The
repository also contains a development protocol v1 library, a TLS 1.3/mTLS
server library, an official Go client, and a daemon entry point with explicit
namespace/operation grants and no automatic mutation retries. Storage supports
versioned authenticated standalone backup artifacts and restore into a new
path, including transaction receipts and the encrypted WAL history. Cryptography
uses AES-256-GCM and HKDF-SHA-256 from Go's standard packages. The protocol
also exposes a native, versioned data-only command engine for daily, weekly,
work, weighted fishing and mining rewards, experience awards, profile and
balance reads, wallet transfers,
guild-bank deposits and withdrawals, catalog reads and purchases, inventory
reads, guild-scoped wardrobe reads and equipped-slot changes, saved outfit
presets, nail-catalog metadata, read-only Fashion Calendar selection, collection-gated
catalog availability, and one-time purchase refunds.
The `economy.marketplace.v1` command adds guild-scoped player listings with
item escrow, atomic NekoCoin settlement, durable idempotency, and seller
cancellation; see [`docs/marketplace.md`](docs/marketplace.md).
The `economy.stockmarket.v1` command adds a separate virtual NekoCoin share
market with bounded UTC-day price changes, guild-specific quotes, atomic buys
and sells, share positions, wallet ledger entries, and durable idempotency.
It is a fictional simulation, not real securities. The separate
`economy.crypto.v1` command supports operator-priced virtual token holdings and
atomic NekoCoin trades; it has no external crypto connection. See
[`docs/network-protocol-v1.md`](docs/network-protocol-v1.md) and
[`docs/virtual-crypto.md`](docs/virtual-crypto.md).
The `economy.company.v1` command supports bounded, guild-scoped portfolios of
virtual businesses with atomic founding, rename, daily revenue collection,
upgrades, and idempotent wallet-ledger updates. Existing single-company records
remain compatible and are not auto-migrated. See
[`docs/company-portfolios.md`](docs/company-portfolios.md).
The internal `vectordb` module stores bounded application-, namespace-, and
guild-scoped vectors in the existing encrypted WAL store and provides exact
cosine, dot-product, and L2 top-k search. It adds no external database or
approximate index; access requires explicit protocol operation grants. See
[`docs/vector-search.md`](docs/vector-search.md).
The `economy.prestige.v1` command can reset guild-scoped profile XP after a
configured level threshold. It increments a durable prestige count atomically
with the reset and idempotency receipt; career progress and NekoCoins are not
changed.
It can also serve bounded, weighted persona response pools from versioned
definitions, allowing copy updates without recompiling clients.
Operators can register a strict JSON response pool with
`nekodb-admin command --kind persona.response.v1 --responses-file <path>` while
the database is stopped; see `docs/backup-format.md` for the format and example.
Multiple command definitions can also be validated and committed atomically with
`nekodb-admin command-bundle`; a conflict leaves the whole bundle unapplied.
An explicit admin identity registers allowlisted definitions; application identities can
execute them only with `command-execute`. A transfer commits both wallets, history, the
idempotency result, and the rule version in one WAL transaction.
The opt-in `economy.giveaway.v1` command escrows guild-scoped NekoCoin prizes,
records bounded member entries, and atomically pays one cryptographically
selected winner; see [`docs/virtual-giveaways.md`](docs/virtual-giveaways.md).
The explicitly granted `economy-history` operation provides bounded,
newest-first wallet-specific NekoCoin history; new financial changes and
their ledger entries commit atomically. Historical activity from before the
ledger was introduced is not backfilled.
The separately granted `economy-reconcile` operation verifies a complete,
bounded wallet ledger and returns aggregate evidence without modifying data
or exposing transaction references.
Operator wallet corrections use the separate `economy-adjust` operation,
which requires an explicitly authorized admin principal. The signed adjustment,
operator ID, bounded reason, ledger entry, and idempotency receipt commit
atomically; application identities such as Neko-Tori are denied this operation.
The moderation case command stores durable intents and final Discord action
outcomes. A private moderator workflow can append one evidence-based review to
a pending or unknown case without changing the original execution status or
repeating the Discord action. NekoDB records that review but does not verify
Discord audit evidence or authorize the moderator.
The separately granted `moderation-automod` operation stores versioned,
guild-scoped detection policies and content-free audit events; it never
performs moderation actions. Detection receipts expire after 30 days and
require a verified checkpoint-v3 store.

The offline `nekodb-admin` utility provides bounded store statistics and
read-only store/index integrity verification,
authenticated backup creation, artifact verification, restore to a new store
path, full-store economy export/import, per-wallet economy reconciliation, and
versioned built-in command-definition registration while the database is
stopped.
`nekodb-admin stats --store <wal>` reports sequence, live keys,
receipts, WAL bytes, their fixed storage limits, and readiness without printing
keys, values, or filesystem paths. The command requires the store to be stopped.
`nekodb-admin verify-store --store <wal>` performs authenticated WAL recovery
and verifies declared collection schemas and their document, secondary, unique,
and range indexes without modifying the store file. It requires the existing
lock sidecar and fails if the store is active or that sidecar is absent; it does
not create files or change file permissions. If replay reaches a short final WAL
record, the command exits nonzero and reports the last authenticated sequence.
A short record does not prove a crash caused the missing bytes. Keep the store
stopped and preserve the original; verification never truncates or repairs it.
Economy ledgers still require the separate wallet reconciliation command.
`nekodb-admin rebuild-indexes --source <stopped-store> --output <new-generation>` repairs declared document indexes on an isolated checkpoint, verifies the complete result, and publishes only a new generation; it never rewrites the source. Rebuilds that exceed the per-collection 256-mutation atomic limit fail without publishing. See [`docs/documents.md`](docs/documents.md).
The authenticated protocol also provides an explicitly granted `metrics`
operation for aggregate process, request, command, connection, memory, storage,
WAL, transaction commit, and compaction counters, and `capabilities` discovery for a
principal's role-filtered grants without revealing namespace names; see
[`docs/network-protocol-v1.md`](docs/network-protocol-v1.md).
Purchase definitions load a strict JSON catalog with `--products-file`
(maximum 8 KiB).
It reads the
raw 32-byte key from `NEKODB_MASTER_KEY_FILE` and never accepts it as a
command-line value.

The offline `checkpoint` (or `compact`) command can create a compact,
encrypted store generation at a new path while preserving committed state and
idempotency receipts. It verifies the source and new generation before
publishing; the active store is never replaced. Use the new path only after
stopping the service and following an operator-reviewed activation procedure.
`nekodb-admin compact-active --store <path> --rollback-backup <absolute-new-backup-path>`
compacts the active file under an exclusive store lock. It first publishes and
verifies an independently restorable backup of the exact compacted state, then
verifies a temporary checkpoint, atomically replaces the active path, and
reopens it before reporting success. The backup must be new and have an
existing parent directory; use a separate device when protection against
active-device loss is required. Stop all older NekoDB binaries before
upgrading; older versions do not coordinate using the stable sidecar lock.
Active compaction preserves permanent and unexpired idempotency receipts,
omits only expired receipts created through the explicit TTL API, and does not
archive the superseded raw WAL. See
[`docs/checkpoint-format.md`](docs/checkpoint-format.md).

`nekodb-admin keygen` creates a new OS-random 32-byte key file without
overwriting an existing destination or printing key material. The offline
`rekey` command can create a verified compact generation under a different key
while retaining the source store. It does not switch the running service or
securely erase the old generation, and it does not preserve raw WAL frames.
Review [`docs/key-migration.md`](docs/key-migration.md) before using it. The
daemon can load authenticated storage keys from a bounded, read-only keyring
directory; the offline admin CLI still accepts one selected key file per
operation. Its read-only `keyring-check` command verifies a stopped store and
its declared indexes against the configured keyring without modifying data;
`keyring-backup-set` creates verified backup generations using the source
store's authenticated key ID, `keyring-restore` selects a key from the
embedded store header before authenticating and restoring a standalone
artifact into a new path, and `keyring-rekey` verifies an offline compact
generation under a separately provisioned replacement key. `keyring-rotate`
performs an operator-invoked offline in-place rotation only after publishing a
verified rollback backup under the old key, then reopens and verifies the new
generation. It does not update service configuration, retire old keys, or
provide zero-downtime rotation. Automated rotation remains unimplemented.
See [`docs/keyring.md`](docs/keyring.md).

`nekodb-admin backup --compact` creates an independently restorable compact
backup. `nekodb-admin backup` without that flag retains the full encrypted WAL.
`nekodb-admin backup-set` creates compact backup generations, verifies the new
artifact and all managed generations before retention cleanup, retains at
least two generations, and fails closed on damaged or unfinished files. The
source service must be stopped when using the offline CLI. The daemon can also
create compact backup generations periodically when an existing
`NEKODB_BACKUP_DIRECTORY` is configured; this is disabled by default, creates
an initial generation after opening the store, and retries failures at bounded
delays. See
[`docs/scheduled-backups.md`](docs/scheduled-backups.md) and
[`docs/backup-generations.md`](docs/backup-generations.md). Backups do not
protect against loss of their own device. After a verified scheduled backup,
the daemon can compact the active WAL when it reaches the configured
`NEKODB_WAL_COMPACT_THRESHOLD_BYTES` (default: half the active WAL capacity).
The compaction preserves current values and idempotency receipts; it does not
prune receipts or retain superseded raw WAL frames.

`nekodb-admin reconcile` checks one guild wallet's stored balances against its
complete durable ledger without modifying data. It fails closed if the ledger
is incomplete, inconsistent, or exceeds the bounded audit size. See
[`docs/economy-reconciliation.md`](docs/economy-reconciliation.md).

`nekodb-admin economy-export` and `economy-import` provide offline, encrypted
economy portability through a compact full-store artifact. They preserve
transaction receipts by exporting and restoring the complete store; they do
not create selective guild exports or merge data. The source service must be
stopped, and import requires a new target path. See
[`docs/economy-portability.md`](docs/economy-portability.md).

The typed command engine also supports voluntary, guild-scoped temporary Neko
looks. Configured variants are allowlisted, stored with idempotent receipts,
expire after one hour, and can be restored early. This is cosmetic database
state only; it never edits Discord profiles, roles, or nicknames.

It also supports a small consent-gated social action set. Both members must
opt in independently per guild before an interaction is accepted; preferences,
cooldowns, and request idempotency are stored in the encrypted database. It
does not keep a readable action timeline or create relationships. See
[`docs/social-interactions.md`](docs/social-interactions.md).

The document layer also offers optional ordered range indexes and bounded,
consistent range queries for booleans, signed 64-bit integers, and UTF-8 strings.
`document.ApplyAcrossCollections` commits document, index, version, and TTL
changes across collections sharing one store in a single WAL transaction.
`Collection.Scan` adds bounded ID-ordered pagination from a consistent view per
page and skips expired documents while advancing its cursor.

The `datatype` package provides persistent signed 64-bit counters, bounded
hashes, string sets, byte lists, and score-ordered sorted sets. Mutations commit
through the Store's validated transaction path, with stable idempotent results
for counter, hash-delete, set membership, list-pop, and sorted-set membership
operations. Counters, hashes, sets, and lists are also available through
separately granted authenticated protocol-v1 operations. Collection writes
require explicit per-operation grants and durable idempotency keys; protocol
reads remain bounded and scoped by application identity, namespace, and guild.
Counters also expose a protocol-v1 conditional compare-and-swap write for
multi-client state transitions; stale expectations do not consume idempotency
keys.

Not implemented yet: automated key rotation,
Discord moderation actions, Discord-side moderation permission checks,
automated case reconciliation, business command kinds beyond the current
economy and case-recording allowlist, and production deployment. NekoDB records
an already-authorized moderation outcome; it does not perform Discord actions.
Offline compact checkpoint creation is explicit. The daemon can also compact
the active WAL only after publishing and verifying a scheduled independent
backup; both paths preserve current state and permanent/unexpired idempotency
receipts but do not retain superseded raw WAL frames. Explicitly expiring
receipts are available only for operations safe to repeat after their configured
window. Full-WAL backups remain available for
operators who need the original frame history. The current format fails closed when recovery encounters
corruption.

### What has been verified

- **Startup on Linux:** The server started on ext4. On tmpfs it refused to
  start before creating the WAL unless the operator explicitly allowed unknown
  storage. The preflight check applied the same rule to OverlayFS. Recognition
  of NFS and SMB/CIFS was covered by tests, not by mounting live shares.
- **Restore with test data:** The [two-runner CI drill](https://github.com/tsukinahoshino/NekoDB/actions/runs/48885252606)
  restored a backup without access to the original store. It preserved all four
  permanent idempotency receipts, balances, and ledger history. A wrong or
  missing key was rejected without publishing a restored database.
- **Offline key retirement:** In a separate cloud test using disposable keys,
  the replacement backup restored after the old key was removed. The old
  backup was rejected, and the replacement preserved all four test receipts,
  balances, and ledger history. This does not establish secure media erasure.

**Not production-ready. Do not use real user data.** Restore on the intended
backup medium and recovery host and independent review of the WAL, recovery,
and key management are still required. Real NFS/SMB mount tests are also
outstanding; network shares are not supported for live storage. See the
[production readiness gates](docs/production-readiness.md) and
[offline key retirement runbook](docs/keyring.md#offline-key-retirement).

## Container build

`Dockerfile` builds the daemon and a least-privilege mTLS readiness probe for
Linux AMD64 and ARM64. The runtime uses a non-root distroless image. CI built
the container and passed a smoke test covering start, readiness, restart, and
reopening a persistent test store. The smoke test does not verify the intended
deployment environment. Compose orchestration for the paired local
Neko-Tori/NekoDB stack lives in Neko-Tori's `compose.yaml`.

## Local checks

Requires Go 1.27 or newer.

```sh
go test ./...
go test -race ./...
go vet ./...
go build ./...
```

Storage microbenchmarks and their limits are documented in
[`docs/performance.md`](docs/performance.md).

## Security

The storage package accepts a 32-byte master key from its caller and does not
persist that key; the daemon reads raw key bytes from a separately supplied
file. The WAL is protected by an OS-level exclusive lock while open. Network
filesystem locking has not been validated. Economy state is guild/user-scoped.
Network access requires TLS 1.3, mTLS, application identity from a URI SAN,
and explicit operation and namespace grants. The server library and official
client support validated TLS identity reloads. On non-Windows systems, the
standalone daemon applies staged principal-policy, certificate, CA, and
revocation-list updates after `SIGHUP`; Windows requires a controlled restart.
Automated key rotation and pruning of archived WAL generations remain open;
verified active-WAL compaction is implemented. See
[`docs/backup-format.md`](docs/backup-format.md) for backup
scope and restore guarantees, and [`docs/documents.md`](docs/documents.md) for
the current collection and index contract.
Offline ECDSA P-256 CA, server, and per-application client certificate
provisioning is available through `nekodb-admin pki-ca`, `pki-server`, and
`pki-client`. It does not automate CA custody, renewal, revocation distribution,
or service cutover. See [`docs/certificate-provisioning.md`](docs/certificate-provisioning.md).
Do not use production data or secrets with this development slice. See
[`SECURITY.md`](SECURITY.md), [`docs/architecture.md`](docs/architecture.md),
and [`docs/network-protocol-v1.md`](docs/network-protocol-v1.md).

## License

GPL-3.0. See [`LICENSE`](LICENSE).
