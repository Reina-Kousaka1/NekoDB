# Replication and scaling assessment

Status: architecture assessment. NekoDB currently implements a secure
single-store service, not replication, consensus, or automatic failover.

## Current evidence

- Protocol v1 uses TLS 1.3/mTLS, verifies client identity, scopes requests by
  application, namespace, and guild, and checks operation grants. It is a
  network service boundary for one configured local store, not a cluster
  protocol.
- The storage layer coordinates a single active writer with OS-level file and
  stable-sidecar locks. The server can process independent clients
  concurrently, but storage commit ordering remains local to that store.
- Mutating operations persist idempotency receipts with the state change.
  Unknown commit outcomes are resolved by reopening the same store and retrying
  with the same idempotency identity; this does not coordinate two independent
  database copies.
- Authenticated standalone backup artifacts and restore-to-new-store flows
  support recovery. A restored copy is a recovery candidate, not an automatically
  fenced replacement for the source.
- Network-filesystem lock semantics are documented as unvalidated and
  unsupported for the active WAL. Do not mount one writable database file into
  multiple hosts or containers as a replication technique.

## Feasibility

Vertical scaling on a single host is the supported path within configured file,
record, memory, connection, and operation limits. Multiple application
instances can use the same NekoDB service endpoint if they share its protocol
identity and grants; running multiple independent NekoDB servers over one
store is prevented by the store lock. Independent stores can serve disjoint
workloads, but the application must own routing and data partitioning.

Asynchronous replication could be designed around a committed WAL sequence and
authenticated log records, but it needs gap detection, snapshot bootstrap,
durable receiver acknowledgements, duplicate replay handling, divergence
detection, and bounded lag. Promotion requires a fencing epoch or lease from an
independent authority so the former primary cannot resume writes. The local
file lock cannot fence a remote process.

Synchronous replication would also change the success contract: a commit could
be acknowledged only after the configured replica durability condition is met.
Timeouts between local sync and replica acknowledgement create an outcome that
must be resolved by a durable cross-node transaction identity. Current local
idempotency receipts are necessary but do not alone define that protocol or
resolve split brain.

## Design gates before implementation

1. Define a versioned replication protocol, peer identity and per-replica
   permissions separately from the client request protocol.
2. Specify authoritative leader ownership, epoch fencing, term persistence and
   the behavior when the fencing authority is unavailable.
3. Specify log sequence numbers, snapshot bootstrap, acknowledgement and replay
   semantics, retention, lag bounds, and divergence recovery.
4. Test network partitions, duplicate and reordered records, process crashes,
   stale leaders, key rotation, and restore/promotion on Linux AMD64, Linux
   ARM64, and Windows.
5. Keep automatic failover disabled until fencing and recovery are proven.

Until these gates pass, NekoDB is a single-store database service with mTLS,
durable request idempotency, and standalone backup/restore. It is not a
replicated or horizontally consistent database cluster.
