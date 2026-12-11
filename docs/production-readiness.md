# Production readiness gates

NekoDB is not cleared for real user data. Passing a drill, running CI, and
receiving an independent review are different gates. Record evidence against
the exact release commit and the intended deployment configuration.

## Storage preflight

The server checks the data directory and existing data/lock/SQLite sidecar
paths before opening the stores. Recognized Linux NFS/SMB/CIFS and Windows
remote drives are rejected, even with an override. The current allowlist is
ext-family, XFS, Btrfs, ZFS and F2FS on Linux, and fixed NTFS/ReFS drives on
Windows. Overlay, FUSE, tmpfs, other unidentified types and unsupported
platforms are not assumed to be safe.

On an unclassified mount the daemon refuses to start by default.
`NEKODB_ALLOW_UNKNOWN_STORAGE=true` is a server-side operator acknowledgement,
not a storage guarantee. Only set it after verifying the actual backing store
is local and meets locking, sync and rename requirements. A failed
inspection is not overridable. Prefer a local persistent volume over a
container's writable layer; do not enable the override for production data on
tmpfs, network storage, or mounts backed by them.

This is a startup guard, not a way to prove device durability, validate a
live remount, or validate the parent volume behind every storage driver.
Offline tools and library callers must independently enforce the same local
storage rule. Do not mount the live database on NFS/SMB; transfer completed
backup artifacts to the separate host instead.

## Restore gate

Use the real `keyring-backup-set` and `keyring-restore` entry points. The
synthetic two-runner workflow passes only a standalone backup, the expected
ledger and disposable test keys to the second runner. It checks all four
permanent receipts, unchanged balances and ledger history on retry, and
failure without a published target for missing/wrong keys. One test machine
with separated directories or mount namespaces is useful, but a successful
run there is not second-host evidence.

Before rollout, repeat on the proposed backup medium and an independent
recovery host. Verify off-host retrieval, separately managed key recovery,
document indexes and application invariants. Record recovery time and which
committed snapshot was recovered. Never use real keys or database data in
the synthetic CI drill.

## Independent review gate

An independent reviewer must sign off on the versioned format and operational
invariants before any real user data is accepted:

- Authenticated headers and domain separation, key selection and lifecycle,
  and nonce generation across restarts, compaction, and failed publishes.
- WAL sync, acknowledgement, replay order, sequence and receipt preservation,
  and the refusal to publish a partially verified restore.
- Atomic publication/rollback and recovery guarantees on the supported
  deployment storage and OS. Record power-loss evidence separately from
  process-crash tests and identify unsupported configurations.
- Sensitive metadata, key custody and retirement evidence. Record scope,
  reviewed commit, unresolved findings, and remediation verification.

Self-review or a passing backup restore does not satisfy this gate.

## Workload and operations

- Compare representative reads and durable writes alone and alongside vector
  searches. The local sample in `vectordb/mixed_workload_test.go` is useful for
  finding contention, but is not end-to-end mTLS or a deployment SLO. Repeat
  on the intended hardware and protocol, with representative traffic; record
  p95/p99 latency, outcomes, and per-client fairness before setting limits.
  In three cloud runs with four search workers and 512 256-dimensional vectors,
  commit p95 was 21.3–25.6 ms before moving decoding/scoring outside the storage
  read lock and 2.8–3.1 ms afterwards. These are sample ranges, not guarantees.
- Economy operations must preserve permanent receipts through normal restart,
  compact and restore. TTL receipts are a separate contract for safe-to-repeat
  events only; see [receipt retention](idempotency-retention.md).
- `economy-adjust` requires an admin principal and a reason and writes a ledger
  entry. The actor field is supplied by the authenticated admin application;
  it is not separate proof of the human approver's identity. This is not a
  two-person approval flow or external tamper-evident
  storage. Until independent review and deployment controls are in place,
  keep the grant off except for explicitly approved operators and reconcile
  adjustments against an independently recorded approval.
- A build or container smoke pass is not deployment approval. Demonstrate
  restart on persistent storage, non-root runtime, appropriate mount access,
  and no unnecessary writable paths in the intended environment.
- Manual offline retirement comes before automated rotation. Follow the
  [key retirement runbook](keyring.md#offline-key-retirement).
