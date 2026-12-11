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

Records may include up to 32 generic string metadata fields (4 KiB total; keys
up to 64 bytes and values up to 512 bytes). Metadata is checksummed separately
and stored in the same encrypted WAL transaction as its vector. Records written
before metadata support remain readable. Callers must keep secrets and
unnecessary personal data out of metadata. Exact-match metadata filters and
exclusive `UpdatedAt` bounds can be combined with search thresholds. Cosine and
dot-product searches use a minimum score; L2 searches use a maximum distance.
This generic metadata facility can represent error-memory attributes such as
`error_id`, `fingerprint`, `code`, `system`, `module`, `software_version`,
`severity`, `occurrence_count`, `incident_ref`, `confirmed_cause`, `fix_commit`,
and `fix_verified`; these remain caller-defined strings rather than a
bot-specific schema. The record's `UpdatedAt` provides its indexed timestamp.
No embedding generation or automatic remediation is performed.

Guild IDs are storage partitions, not credential-bound authorization rules.
Any principal granted a vector operation in a namespace can submit a guild ID
in that namespace. The calling bot must derive it from trusted Discord context;
NekoDB does not independently verify guild membership.

Search is exact: it scans the collection's complete bounded record set from one
consistent storage view. A bounded top-K heap avoids sorting all candidates;
the result set is then sorted deterministically. Search concurrency is capped
at eight operations process-wide and each scan observes cancellation. No
approximate index is built. Cosine similarity and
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
| `vector-upsert` | guild, collection, vector ID, values, optional bounded metadata, idempotency key | Application/admin write |
| `vector-get` | guild, collection, vector ID | Application/admin, controller, or read-only |
| `vector-delete` | guild, collection, vector ID, idempotency key | Application/admin write |
| `vector-search` | guild, collection, query, metric (`cosine`, `dot`, `l2`), top-k, optional threshold/time/metadata filters | Application/admin, controller, or read-only |

Read-only and controller roles cannot write vectors, even if a write operation
is listed in their configured operations. There is no bearer-token or cleartext
fallback. The official Go client exposes `CreateVectorCollection`,
`UpsertVector`/`UpsertVectorWithMetadata`, `GetVector`, `DeleteVector`, and
`SearchVectors`/`SearchVectorsWithOptions`. The enhanced operations use
distinct protocol operation names so a v1 server that predates these options
rejects them instead of silently dropping metadata or filters. They reuse the
existing `vector-upsert` and `vector-search` permission grants.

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
records times dimensions. Under a consistent read view it captures the
collection metadata and references to its immutable record buffers. It then
copies one record at a time into reusable scratch space and validates, scores,
and ranks outside the storage lock. A search sees one version of the collection
even while writers update it; old buffers can remain live until in-flight
searches finish. Use
benchmarks on the target hardware before increasing limits or adding an
approximate index.

## Search limits and metrics

Search accepts optional minimum scores for cosine/dot product, maximum L2
distance, exclusive update-time bounds, and exact-match metadata filters.
Cancellation is checked during scanning, and a process-wide semaphore caps
active exact searches at eight. The existing dimensions (2,048), collection
size (1,000), and top-k (100) limits are unchanged. Metadata is limited to 32
fields and 4 KiB total. No batch API, collection-size telemetry, SIMD path, or
approximate index is enabled in this change.

The authenticated aggregate runtime metrics response now includes total,
failed, and active vector searches, total query duration, and approximate
P50/P95/P99 latency from fixed buckets. It does not expose guilds, collection
names, vector IDs, metadata, or query payloads. Storage statistics continue to
report WAL and store bytes; per-collection resident-memory estimates are not
currently exposed.

## Local benchmark results

`go test ./vectordb -run '^$' -bench '^BenchmarkExactVectorSearch1000$'
-benchtime=1x -benchmem` measured one cosine top-10 query over 1,000 stored
128-dimensional vectors at **33.44 ms**, **4,848,504 B**, and **27,056
allocations** on Windows/AMD64 with an Intel Core i5-12450H. Store setup and
population are outside the timed region. This is a one-iteration development
baseline, not a stable performance guarantee; repeat with multiple counts on
the intended host before making capacity decisions.

After the bounded scan, single-decode validation, query-norm reuse, top-K
selection, and metadata support changes, one local one-iteration run measured
**16.72 ms**, **1,783,656 B**, and **22,033 allocations**. The immediately
preceding local one-iteration run measured **28.59 ms**, **4,848,168 B**, and
**27,054 allocations**. A later three-sample benchmark run measured **16.38,
27.49, and 26.60 ms**, with about **1.78 MB** and **21,965–21,978 allocations**
per operation. This variation makes the latency comparison inconclusive; the
latest median is about 7% below the earlier single sample, while bytes and
allocation counts are about 63% and 19% lower. These are local development
measurements, not a controlled before/after study or performance guarantee.

`BenchmarkExactVectorSearchMatrix` now covers dimensions 32, 128, 384, 768,
1,536, and 2,048; collection sizes 32, 128, and 1,000; all three metrics; and
top-k values 1, 10, 50, and 100. It ran with one iteration per cell on the
same Windows/AMD64 host. A representative 1,000-record cosine/top-10 result
was 13.44 ms at 128 dimensions and 360.13 ms at 2,048 dimensions. These
single-iteration matrix values show scaling, not stable capacity targets.
No ARM64 or Raspberry Pi performance measurement has been made.

## Persisted-record decoder validation (2026-12-05)

The search decoder now compares the persisted key suffix directly with the
canonical digest derived from the record ID. A separate hex decode was
redundant: the canonical digest comparison already rejects malformed,
non-canonical, and mismatched suffixes. Regression tests cover valid and
invalid suffixes. `FuzzDecodeSearchRecord` exercises JSON records up to 64 KiB
and key suffixes up to 128 bytes; a 10-second Windows run completed 531,525
executions. This is a bounded parser fuzz run, not exhaustive malformed-storage
or WAL-recovery qualification.

The same five-sample exact-search benchmark command was run immediately before
and after this change on the Windows/AMD64 host above. For 1,000 128-dimensional
vectors and cosine top-10, median allocations decreased from 21,973 to 20,960
per query (about 4.6%), and bytes decreased from 1,774,423 to 1,742,086 (about
1.8%). Median latency was 22.72 ms before and 22.67 ms after, with overlapping
sample ranges of 18.38–24.20 ms and 15.35–27.62 ms; no stable latency gain is
established. See [the full benchmark record](performance.md#exact-vector-search-baseline-2026-12-05).

The single-part digest comparison now uses fixed stack buffers while preserving
the exact length-prefixed `digestParts(id)` encoding. A differential test
compares it with the canonical helper. In the next five-sample run, median
allocations fell from 20,960 to 17,964 per query (about 14.3%) and bytes from
1,742,086 to 1,582,169 (about 9.2%). The timing ranges remain variable, so no
stable latency gain is claimed. Details and sample ranges are in
[the performance log](performance.md#stack-based-canonical-digest-comparison-2026-12-05).

### Reused vector decode buffer (2026-12-05)

The exact-search scan reuses the vector slice capacity while decoding records
sequentially. It deliberately does not reuse metadata maps, since nil and empty
metadata have distinct persisted-checksum semantics. The regression test
`TestSearchRecordDecoderReusesBuffersWithoutRetainingPriorFields` covers
alternating metadata, malformed input, and subsequent valid decoding. In a
three-sample local Windows/AMD64 comparison, median bytes per query fell from
1,582,370 to 439,515 and allocations from 17,966 to 9,979. The timing ranges
were noisy and did not demonstrate a latency improvement. See the
[full benchmark record](performance.md#reused-vector-decode-buffer-2026-12-05).
