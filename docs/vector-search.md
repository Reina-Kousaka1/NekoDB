# Exact vector search

NekoDB's `vectordb` package stores bounded dense vectors inside the existing
encrypted, transactional storage file. It is an internal module; it adds no
external vector service, index, or storage engine. Protocol access uses the
existing TLS 1.3/mTLS listener, URI-SAN application identity, namespace policy,
and explicit per-operation grants.

## Scope and limits

Every collection is scoped by authenticated application, authorized namespace,
Discord guild ID, and collection name. Guild IDs remain strings. Collection
dimensions are fixed at creation; create a differently named collection to use
another dimension. A collection can contain at most 1,000 records, each vector
has 1–2,048 finite float32 values, and queries return at most 100 results.
Identifiers and collection names are restricted and bounded by the package.
Zero vectors and values with magnitude above `1e12` are rejected. The existing
storage file and WAL limits remain authoritative, so writes can also fail with
the existing storage-limit response.

Guild IDs are storage partitions, not credential-bound authorization rules.
Any principal granted a vector operation in a namespace can submit a guild ID
in that namespace. The calling bot must derive it from trusted Discord context;
NekoDB does not independently verify guild membership.

Search is exact: it scans the collection's complete bounded record set from one
consistent storage view. No approximate index is built. Cosine similarity and
dot product sort descending; L2 is Euclidean distance and sorts ascending.
Equal scores sort by vector ID in ascending byte order. Scores are computed in
float64 from persisted float32 values. For cosine, the score is dot divided by
the product of the vector norms.

Collection metadata and records contain format versions and SHA-256 integrity
checksums. The existing store encrypts/authenticates committed WAL frames and
applies each vector mutation, collection count change, and durable operation
receipt in one transaction. Repeating the same mutation key and payload returns
the original stored result; changing the payload with that key is rejected.
After a transport error, the caller must retry with the same idempotency key.
The protocol does not automatically retry mutations because the commit outcome
may be unknown.

## Protocol operations and permissions

All operations require an explicit principal grant and a namespace assigned to
the authenticated mTLS identity:

| Operation | Required request data | Access |
| --- | --- | --- |
| `vector-collection-create` | guild, collection, dimensions, idempotency key | Application/admin write |
| `vector-upsert` | guild, collection, vector ID, values, idempotency key | Application/admin write |
| `vector-get` | guild, collection, vector ID | Application/admin, controller, or read-only |
| `vector-delete` | guild, collection, vector ID, idempotency key | Application/admin write |
| `vector-search` | guild, collection, query, metric (`cosine`, `dot`, `l2`), top-k | Application/admin, controller, or read-only |

Read-only and controller roles cannot write vectors, even if a write operation
is listed in their configured operations. There is no bearer-token or cleartext
fallback. The official Go client exposes `CreateVectorCollection`,
`UpsertVector`, `GetVector`, `DeleteVector`, and `SearchVectors`.

## Durability and compatibility

Vectors are stored under reserved internal keys and do not alter economy,
ledger, company, property, or portfolio records. Reads use the store's
consistent view; mutations use its existing WAL transaction and receipt
mechanism. The vector module does not introduce independent compaction,
retention, or crash-recovery logic. Existing operation grants are unchanged;
operators must explicitly add vector grants to a principal before a client can
use the feature. Protocol v1 adds fields and operation names; older servers
reject those operations, so clients and servers must be upgraded together.

The first implementation intentionally supports exact scan only. At the
configured 1,000-record collection limit, search performs work proportional to
records times dimensions and holds a consistent read view for the scan. Use
benchmarks on the target hardware before increasing limits or adding an
approximate index.

## Initial local benchmark

`go test ./vectordb -run '^$' -bench '^BenchmarkExactVectorSearch1000$'
-benchtime=1x -benchmem` measured one cosine top-10 query over 1,000 stored
128-dimensional vectors at **33.44 ms**, **4,848,504 B**, and **27,056
allocations** on Windows/AMD64 with an Intel Core i5-12450H. Store setup and
population are outside the timed region. This is a one-iteration development
baseline, not a stable performance guarantee; repeat with multiple counts on
the intended host before making capacity decisions.
