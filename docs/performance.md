# Storage benchmarks

Run the storage microbenchmarks from the repository root:

```sh
go test ./storage -run '^$' -bench '^BenchmarkStore' -benchmem -count=5
```

The benchmarks cover three bounded workloads:

- `BenchmarkStoreCommit` commits one 128-byte value and includes the durable
  WAL write and synchronization. It starts a fresh synthetic store after each
  1,000 commits so the benchmark remains below the store's receipt and file
  limits; reset work is excluded from the timed interval.
- `BenchmarkStoreGetParallel` performs concurrent reads from a synthetic
  512-key store.
- `BenchmarkStoreOpenReplay` opens and closes a synthetic store containing
  1,024 seeded values through a writable handle. It measures authenticated WAL
  recovery/replay plus the writable handle's close-time sync.
- `BenchmarkStoreOpenReadOnlyReplay` opens the same seeded store through a
  fixed read-only handle. Its close does not perform that final writable sync,
  so it provides a better replay-focused measurement. Both benchmarks include
  file opening, locking, authentication, and WAL replay; neither is a parser-
  only microbenchmark.

The command package also includes `BenchmarkDailyCommandExecute`, which runs
the actual typed `/daily` command through `command.Engine`, including command
definition lookup, the economy transaction, idempotency receipt, and durable
store write. It uses unique synthetic members and request keys, then recreates
the test store every 128 operations with reset work excluded from the timed
interval. Run it with:

```sh
go test ./command -run '^$' -bench '^BenchmarkDailyCommandExecute$' -benchmem -count=5
```

Record the Go version, operating system, architecture, processor, filesystem,
and storage medium when keeping results for comparison. Compare repeated runs
on the same machine and filesystem. These are local microbenchmarks, not a
representative bot workload or a Raspberry Pi qualification. Race-enabled
results should not be compared with regular builds, and cross-compilation does
not measure ARM64 runtime performance.

For a shorter smoke measurement, use `-benchtime=100x`. Do not treat a short
run as a stable baseline or use it to claim production capacity.

## Economy portfolio baseline

The focused economy benchmarks use synthetic stores and 64 pre-seeded members.
Run the same bounded workload and race checks with:

```sh
go test ./economy -run '^$' -bench '^BenchmarkFinancialPortfolios$' -benchtime=64x -benchmem -count=3
go test ./economy -run '^$' -bench '^BenchmarkConcurrentTransactionsAcrossGuilds$' -benchtime=64x -benchmem -count=3
go test ./economy -run '^TestPortfolioResidentMemorySample$' -count=1 -v
```

The financial benchmark covers wallet reads and updates with their ledger,
company founding/status/income/upgrades, property purchase/status/income, and
reports Go allocations plus measured p50/p95/p99 latency. Read operations are
sampled in batches of 1,024 to reduce Windows clock-resolution noise; their
reported percentile is the mean per read within each batch. Mutations are timed
one at a time. The concurrent workload distributes independent account updates
across 16 guild IDs and reports throughput and per-operation latency percentiles.
The memory sample reports retained Go heap for 64 synthetic company owners; it
is not total process RSS or a capacity limit.

Three local samples after adding the owner index were recorded on 2026-12-02
with Go 1.27.1, Windows/AMD64, a 12th Gen Intel Core i5-12450H, and
`CGO_ENABLED=1`. The filesystem type and storage medium could not be queried
from this session, so these are workstation observations, not a reproducible
storage-device comparison. Each row below shows the median of those three
64-operation samples. Tail latency is noisy at this sample size; the documented
three-count command should be used for future comparisons.

| Operation | Mean latency | p50 | p95 | p99 | B/op | allocs/op |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Balance read | 866 ns | 976 ns | 1.371 µs | 1.625 µs | 197,034* | 4,097* |
| Wallet update + ledger | 860 µs | 1.018 ms | 1.136 ms | 2.062 ms | 19,515 | 86 |
| Company found | 819 µs | 808 µs | 1.244 ms | 1.567 ms | 50,906 | 124 |
| Company status | 5.125 µs | 4.937 µs | 5.838 µs | 13.967 µs | 2,794,925* | 25,616* |
| Company income | 901 µs | 996 µs | 1.187 ms | 6.642 ms | 28,870 | 134 |
| Company upgrade | 1.029 ms | 1.000 ms | 1.240 ms | 14.369 ms | 28,652 | 134 |
| Property purchase | 956 µs | 1.001 ms | 1.491 ms | 9.529 ms | 25,288 | 109 |
| Property status | 2.491 µs | 2.407 µs | 3.424 µs | 3.959 µs | 1,280,587* | 12,294* |
| Property income | 1.049 ms | 794 µs | 1.167 ms | 15.584 ms | 23,778 | 115 |

`*` Read `B/op` and `allocs/op` are per benchmark sample of 1,024 read calls;
latency columns are normalized per individual read. The separate concurrent
three-count sample had median throughput of 1,206 updates/s with median p50
11.21 ms, p95 14.23 ms, and p99 15.57 ms across the 64-operation burst. The
resident-heap probe retained 411,864 bytes across 2,262 Go heap objects for 64
synthetic company owners. Durable update latency includes WAL
append and filesystem synchronization. No durability relaxation was made; the
measured sync cost is therefore not optimized away. The company owner index
removes repeated broad scans in steady-state portfolio operations, while
initial index reconstruction retains the safe scan fallback for existing
records. A prior single sample measured company status at 9.66 µs/read; the
post-index three-sample median is 5.13 µs/read (about 47% lower in this
directional comparison). The store exposes no lock-wait-only counter, so the
concurrent latency above measures end-to-end contention plus WAL synchronization,
not mutex hold time in isolation. No per-guild commit lock was added because all
durable commits to the single WAL need one sequence and publication order.

## Local development baseline

One five-run sample was recorded on 2026-12-01 with Go 1.27.1, Windows/AMD64,
an Intel Core i5-12450H, `CGO_ENABLED=1`, and GCC 16.2.0. It is a workstation
reference only, not a Raspberry Pi or production-capacity result:

| Benchmark | Observed ns/op range | Bytes/op | Allocations/op |
| --- | ---: | ---: | ---: |
| `BenchmarkStoreCommit` | 1,305,790–1,957,056 | 2,891–2,959 | 16 |
| `BenchmarkStoreGetParallel` | 70.56–77.60 | 32 | 1 |
| `BenchmarkStoreOpenReplay` | 2,206,652–3,654,932 | 1,270,978–1,280,199 | 3,381–3,383 |
| `BenchmarkDailyCommandExecute` | 1,284,230–2,097,943 | 20,533–20,688 | 98 |

All four benchmark commands completed successfully. Each row summarizes five
independent samples; the observed range is shown because durable sync latency
varied between runs. Re-run the commands above on the target filesystem before
using these figures for capacity or latency planning.

### Follow-up storage sample

The storage command was repeated on 2026-12-05 against the current local
worktree with Go 1.27.1, Windows/AMD64, and the same Intel Core i5-12450H
workstation. Each benchmark ran five independent samples using the command
above. Filesystem type and storage medium remain unknown. The results are
workstation observations; because the current tree contains a set of
uncommitted changes, they must not be attributed to any single code change.

| Benchmark | Median ns/op (observed range) | Bytes/op | Allocs/op |
| --- | ---: | ---: | ---: |
| `BenchmarkStoreCommit` | 916,000 (820,758–936,495) | 2,957–3,063 | 16 |
| `BenchmarkStoreGetParallel` | 45.87 (45.66–46.94) | 32 | 1 |
| `BenchmarkStoreOpenReplay` | 2,154,942 (2,149,608–2,191,831) | 1,281,099–1,283,103 | 3,380–3,381 |
| `BenchmarkStoreOpenReadOnlyReplay` | 1,516,075 (1,492,091–1,552,460) | 1,276,002–1,278,808 | 3,373–3,374 |

The historical 2026-12-01 samples above were 1.306–1.957 ms for commits,
70.56–77.60 ns for parallel reads, and 2.207–3.655 ms for open/replay.
The ranges overlap only for open/replay, and these old and new ranges are not a
controlled before/after experiment: they were recorded on different dates, and
the intervening worktree includes multiple changes. Treat the comparison as a
signal to repeat on a pinned commit and identified filesystem, not as evidence
that a specific change improved performance.

A separate 3-second CPU profile of `BenchmarkStoreOpenReplay` on this host
attributed 37.6% of sampled CPU time to `runtime.cgocall`; the writable close
path synchronizes the file after each open/replay iteration. The read-only
benchmark avoids that close-time sync and measured a 1.492–1.552 ms range in
five runs. This isolates an important confounder in the older replay metric;
it does not indicate that the replay algorithm itself became faster.

A 3-second CPU profile of `BenchmarkStoreOpenReadOnlyReplay` recorded
`runtime.cgocall` at 17.0% flat, runtime lock/unlock paths at 20.2% combined
flat, and JSON decoder/record handling among the leading cumulative costs
(individual cumulative nodes overlap and must not be summed). The profile
includes file open/close and OS locking, so these numbers are diagnostic
samples from one Windows run, not portable percentages. It points to record
decoding and per-open operating-system/runtime work for future investigation;
no storage-format or cryptographic optimization is justified by this profile
alone. The temporary profile and generated test binary were removed after
analysis.

### Read-only WAL replay buffer reuse

The recovery loop now reuses bounded frame, plaintext, and associated-data
buffers between sequential WAL frames. Record decoding, authentication,
validation, and the persistent format are unchanged. Five runs of the exact
`BenchmarkStoreOpenReadOnlyReplay` command before and after this change were
made on the same Windows/AMD64 host, Go version, and synthetic 1,024-key store;
the filesystem and storage medium remain unknown.

| Metric | Before median (range) | After median (range) |
| --- | ---: | ---: |
| Latency | 1.516 ms (1.492–1.552) | 1.465 ms (1.407–1.498) |
| Bytes/op | 1,277,403 (1,276,002–1,278,808) | 1,194,184 (1,192,238–1,195,265) |
| Allocs/op | 3,374 (3,373–3,374) | 3,366 (3,365–3,366) |

The median latency was about 3.4% lower and bytes/op about 6.5% lower in this
workstation sample; latency ranges overlap slightly, so the timing change is
directional rather than conclusive. The allocation-count reduction was eight
per open in every measured sample. Repeat on pinned commits and target
filesystems before using this result for capacity planning.

## Constrained collection validation

`BenchmarkOpenWithConstraints` seeds a synthetic collection through
`Collection.Apply`, then measures repeated `OpenWithConstraints` calls over
100, 1,000, and 10,000 documents. This exercises persisted schema verification,
document decoding, constraints, and unique-index consistency checking. Run it
with:

```sh
go test ./document -run '^$' -bench '^BenchmarkOpenWithConstraints$' -benchmem -benchtime=100ms -count=3
```

Three samples before the allocation-light read-only scan path were compared
with three samples after it on the same Windows/AMD64 workstation (12th Gen
Intel Core i5-12450H, Go 1.27.1). The filesystem and storage medium were not
identified. Values below show median latency, observed latency ranges, and
allocation measurements. The 10,000-document timing varied substantially
between runs, so these are directional local measurements, not a capacity
claim.

| Documents | Before median | After median | Observed latency range before → after | Bytes/op before → after | Allocs/op before → after |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | 293.7 µs | 265.6 µs | 273–342 µs → 259–267 µs | ~248.4 KB → 237.4 KB | 3,864 → 3,756–3,757 |
| 1,000 | 3.516 ms | 3.290 ms | 3.500–4.271 ms → 3.064–3.881 ms | ~2.51 MB → 2.409 MB | 38,104 → 37,079–37,084 |
| 10,000 | 89.40 ms | 53.07 ms | 49.68–94.59 ms → 27.15–64.85 ms | ~27.73 MB → 23.65 MB | 380,360 → 370,149–370,196 |

The after path removes per-page key sorting and value copies when validation
runs inside a read-only `Store.View`. Transaction-backed schema registration
and migration use sequence-tracked full scans with bounded value pages; a
concurrent store commit still invalidates the transaction. The measurements do
not include ARM64 hardware and should be reproduced on the intended filesystem
before operational use.

## Transactional schema-migration scans

`BenchmarkMigrateSchema` repeatedly validates and publishes a new schema
revision for one synthetic collection. Seeding is outside the timed interval;
each measured migration scans the collection in a durable transaction. Run it
with:

```sh
go test ./document -run '^$' -bench '^BenchmarkMigrateSchema$' -benchmem -benchtime=100ms -count=3
```

Three samples before and after the scan change were recorded on 2026-12-05
with Go 1.27.1, Windows/AMD64, and the 12th Gen Intel Core i5-12450H
workstation above. Both used the exact command shown. The filesystem and
storage medium were not identified. The 10,000-document timings varied
substantially; these are workstation observations, not a capacity claim.

| Documents | Median latency before → after (observed ranges) | Bytes/op before → after | Allocs/op before → after |
| ---: | ---: | ---: | ---: |
| 100 | 1.039 ms (1.037–1.044) → 1.044 ms (0.997–1.292) | 250,500 → 250,697 | 3,861 → 3,862 |
| 1,000 | 4.090 ms (4.085–4.396) → 4.104 ms (4.103–4.259) | 2,515,938 → 2,516,171 | 38,096 → 38,097 |
| 10,000 | 60.638 ms (28.123–75.988) → 52.885 ms (28.298–56.886) | 24,979,152 → 24,972,898 | 380,239 → 380,226 |

Transaction-backed `ScanAllEach` now gathers matching keys in one map pass,
then copies values in bounded pages while checking the transaction's starting
sequence. Any concurrent commit invalidates and retries the attempt. This
removes repeated full-map selection and sorting for each page. The benchmark
includes encryption, WAL append, and filesystem synchronization for each
schema commit; it is not a scan-only measurement. The samples show no
meaningful change at 100 or 1,000 records. The 10,000-record median is about
13% lower, but the timing spread remains too wide to claim a robust speedup.
No ARM64 or production-storage performance was measured.

## Read-only index verification

`BenchmarkVerifyIndexes` measures a read-only integrity check for a collection
with one required string field and one unique index, seeded with synthetic
records. The benchmark checks the document-to-index references while decoding
each document once, validates persisted index-key shapes, and compares
per-field expected and actual entry counts. Run it with:

```sh
go test ./document -run '^$' -bench '^BenchmarkVerifyIndexes$' -benchmem -benchtime=100ms -count=3
```

Three samples before and after the single-decode verification path were run on
the same Windows/AMD64 workstation (Go 1.27.1, 12th Gen Intel Core i5-12450H).
The filesystem and storage medium were not identified. Table values are medians;
latency varied, especially at 10,000 records, so these are local directional
measurements, not a capacity claim.

| Documents | Before median | After median | Bytes/op before → after | Allocs/op before → after |
| ---: | ---: | ---: | ---: | ---: |
| 100 | 804 µs | 354 µs | 638,511 → 251,483 | 11,808 → 4,406 |
| 1,000 | 8.886 ms | 4.413 ms | 6,393,755 → 2,515,461 | 118,032 → 44,015 |
| 10,000 | 183.70 ms | 76.32 ms | 63,661,936 → 25,059,828 | 1,180,197 → 440,070 |

The algorithm still verifies every document's expected secondary, unique, and
range keys directly. It then validates all persisted key structures and
compares actual entry counts with the expected per-field counts. Since every
expected key has already been found with its correct owner/value, a missing
entry fails the direct check; any additional structurally valid entry raises
the actual count and fails the comparison. Corruption tests cover missing and
stale entries, incorrect unique owners, malformed/orphan records, and a
multi-page collection. This check is read-only and does not repair storage.

### Prior local revalidation (before the single-walk optimization)

The combined three-sample command was run on 2026-12-05 on Windows/AMD64 with
Go 1.27.1 and the same i5-12450H workstation, before the single-walk scan
optimization below. This run did not reproduce the earlier `VerifyIndexes`
medians, especially at 100 documents. It is retained here as the immediate
pre-change observation; timing is not controlled for workstation load.

| Benchmark / documents | Median (observed range) | Bytes/op | Allocs/op |
| --- | ---: | ---: | ---: |
| `OpenWithConstraints` / 100 | 263.3 µs (258.1–281.6 µs) | 237,361 | 3,756 |
| `OpenWithConstraints` / 1,000 | 3.218 ms (2.967–3.245 ms) | 2,408,940 | 37,083 |
| `OpenWithConstraints` / 10,000 | 55.014 ms (27.099–56.060 ms) | 23,652,516 | 370,202 |
| `VerifyIndexes` / 100 | 897.4 µs (873.7–935.2 µs) | 251,476 | 4,406 |
| `VerifyIndexes` / 1,000 | 9.641 ms (8.969–10.679 ms) | 2,512,480 | 44,014 |
| `VerifyIndexes` / 10,000 | 82.284 ms (67.438–87.878 ms) | 25,057,500 | 440,064 |

### Single-walk scan optimization

`VerifyIndexes` previously called four prefix scans. Each prefix scan counted
matching map keys and then visited them, causing eight full `Store.View` map
traversals. It now classifies all live keys in one bounded scan, checks only
the target collection's document and index prefixes, and ignores unrelated
collections. `ScanAllEach` also uses the exact map length to reject an oversized
unprefixed scan before callbacks, then visits the map once. The integrity
verification remains read-only. This is still O(total live Store keys), but
removes repeated full-map traversals without building a sorted-key cache.

The same benchmark command was rerun immediately after this change on the same
Windows/AMD64 workstation. These are three local samples, not a controlled
load test; the filesystem and storage medium remain unidentified.

| Benchmark / documents | Median (observed range) | Bytes/op | Allocs/op |
| --- | ---: | ---: | ---: |
| `VerifyIndexes` / 100 | 328.3 µs (325.3–334.9 µs) | 251,387 | 4,402 |
| `VerifyIndexes` / 1,000 | 3.529 ms (3.527–4.335 ms) | 2,517,362 | 44,006 |
| `VerifyIndexes` / 10,000 | 69.300 ms (35.783–76.172 ms) | 25,060,004 | 440,067 |

Against the immediate pre-change medians, the observed latency fell by about
2.7× at 100 and 1,000 documents and 1.2× at 10,000. The 10,000-document
samples varied substantially, so treat these ratios as directional only.
Allocation counts and bytes/op remain approximately flat, as expected for a
change that reduces map traversals rather than changing document decoding.
No ARM64 or production-storage performance was measured.

### No-copy index-value verification

`ReadTx.ValueEquals` compares an expected index owner directly with the stored
bytes, avoiding `Get`'s defensive value copy when a verifier only needs an
equality check. In a transaction it records the same read observation as
`Get`, so a conflicting write still invalidates and retries the transaction.
`VerifyIndexes` and `VerifyAllIndexes` use this path for secondary, unique,
and range-index owner checks. Regression tests cover equal, unequal, and
missing values, plus conflict retry under the race detector.

The before and after commands were both
`go test ./document -run '^$' -bench '^BenchmarkVerifyIndexes$' -benchmem -benchtime=100ms -count=3`
on Windows/AMD64, Go 1.27.1, and the 12th Gen Intel Core i5-12450H workstation
above. Timing is highly variable for 10,000 documents; no latency improvement
is claimed. Bytes and allocations are medians across the three benchmark
samples.

| Documents | Latency before → after (median; observed range) | Bytes/op before → after | Allocs/op before → after |
| ---: | ---: | ---: | ---: |
| 100 | 328.3 µs (325.3–334.9) → 328.9 µs (322.1–335.0) | 251,387 → 248,150 | 4,402 → 4,202 |
| 1,000 | 3.529 ms (3.527–4.335) → 3.741 ms (3.620–4.055) | 2,517,362 → 2,484,957 | 44,006 → 42,010 |
| 10,000 | 69.300 ms (35.783–76.172) → 73.973 ms (35.152–79.581) | 25,060,004 → 24,745,328 | 440,067 → 420,073 |

The repeated samples show about 4.5% fewer allocations at each collection size
and a small reduction in allocated bytes. They do not establish lower latency;
the 1,000- and 10,000-document medians moved slightly upward, within noisy
sample ranges. No ARM64 result is implied.

### Catalog-wide index verification

`VerifyAllIndexes` now captures schemas and checks collection documents and
index entries within one consistent `Store.View`. Schema discovery is one
bounded pass over the live key map; verification is one additional bounded
pass, regardless of the number of collections. This avoids separate views
that could observe different catalog versions, and avoids rescanning every
live key once per collection.

The following synthetic benchmark uses 64 documents per collection and one
unique string index per collection. It was run on the Windows/AMD64 workstation
above with three 100 ms samples. Values are current-state observations; no
before/after speedup is claimed for this benchmark.

| Collections | Median (observed range) | Bytes/op | Allocs/op |
| ---: | ---: | ---: | ---: |
| 1 | 243.0 µs (241.2–248.6 µs) | 162,225 | 2,854 |
| 8 | 2.389 ms (2.187–2.531 ms) | 1,300,190 | 22,799 |
| 32 | 8.618 ms (8.250–9.386 ms) | 5,193,021 | 91,130 |

The data, WAL and schemas are generated in temporary benchmark directories.
This is not a production workload or ARM64 measurement.

## Schema and integrity benchmark sample (2026-12-05)

One local sample was collected after the schema-constraint and integrity
changes with:

```sh
go test -run '^$' -bench . -benchmem -count=1 ./document
```

Environment: Go 1.27.1, Windows/AMD64, 12th Gen Intel Core i5-12450H. The
filesystem and storage medium were not identified. This is a single sample for
current-state tracking only; it is not a controlled before/after comparison,
and the 10,000-document cases have substantial timing variance.

| Benchmark / workload | ns/op | Bytes/op | Allocs/op |
| --- | ---: | ---: | ---: |
| `OpenWithConstraints` / 100 documents | 265,657 | 237,387 | 3,755 |
| `OpenWithConstraints` / 1,000 documents | 3,651,947 | 2,409,118 | 37,083 |
| `OpenWithConstraints` / 10,000 documents | 65,177,468 | 23,659,406 | 370,203 |
| `MigrateSchema` / 100 documents | 1,345,512 | 250,764 | 3,862 |
| `MigrateSchema` / 1,000 documents | 5,757,909 | 2,516,968 | 38,097 |
| `MigrateSchema` / 10,000 documents | 60,223,821 | 24,986,440 | 380,236 |
| `VerifyIndexes` / 100 documents | 883,139 | 248,068 | 4,202 |
| `VerifyIndexes` / 1,000 documents | 9,008,277 | 2,480,097 | 42,000 |
| `VerifyIndexes` / 10,000 documents | 82,060,215 | 24,749,797 | 420,070 |
| `VerifyAllIndexesAcrossCollections` / 1 collection | 662,361 | 160,150 | 2,726 |
| `VerifyAllIndexesAcrossCollections` / 8 collections | 5,370,181 | 1,281,690 | 21,768 |
| `VerifyAllIndexesAcrossCollections` / 32 collections | 21,067,204 | 5,123,642 | 87,034 |

These validation paths intentionally scan and decode synthetic records to
recheck persisted schema, uniqueness, and index integrity. Their allocation
counts scale approximately with records examined. The single-pass decoder
comparison below preserves these validation semantics while reducing that
cost.

## Single-pass JSON decoding in schema validation (2026-12-05)

`decodeObject` previously walked each JSON value once to reject duplicate keys,
then decoded it again into maps and slices. It now builds the validated value
tree during the duplicate-key-aware walk and still performs canonical encoding
and the existing 1 MiB canonical-size check. The depth limit, JSON-number
representation, duplicate-key rejection, and trailing-input rejection remain
in place.

Before and after samples used the same Windows/AMD64 workstation (Go 1.27.1,
12th Gen Intel Core i5-12450H), `-benchtime=100ms -count=3 -cpu=1`, and the
synthetic `BenchmarkOpenWithConstraints` workload. The filesystem and storage
medium were not identified. Values are per operation; medians are from three
samples, and timing ranges show their observed spread.

| Documents | Median ns/op before → after (range) | Bytes/op before → after | Allocs/op before → after |
| ---: | ---: | ---: | ---: |
| 100 | 1,468,115 → 511,861 (1,009,407–1,906,997 → 238,082–637,894) | 236,553 → 167,762 (−29.1%) | 3,754 → 2,555 (−31.9%) |
| 1,000 | 16,621,614 → 5,482,462 (15,490,922–20,153,257 → 3,218,708–5,652,848) | 2,396,647 → 1,708,697 (−28.7%) | 37,059 → 25,068 (−32.4%) |
| 10,000 | 151,893,900 → 87,124,150 (140,171,500–189,328,500 → 82,107,100–102,036,800) | 23,633,208 → 16,757,920 (−29.1%) | 370,172 → 250,139 (−32.4%) |

Latency improved in these local samples, but the sample count is small and
system scheduling was not controlled. Treat the results as a reproducible
local comparison, not a production capacity claim or ARM64 measurement.

## Identifier-validation microbenchmark (2026-12-05)

The document package now uses a byte-level ASCII validator instead of a regular
expression for collection, field, and document identifiers. A property test
checks the prior regular-expression rule against all ASCII one- and two-byte
values plus length and Unicode boundaries; a fuzz target continues that
equivalence check for arbitrary strings.

Command:

```sh
go test ./document -run '^$' -bench '^BenchmarkIdentifierValidation$' -benchmem -count=5 -cpu=1
```

On the Windows/AMD64 host above, the previous expression measured 253.1–574.0
ns/op (median 388.8 ns/op), while the byte-level validator measured
22.12–22.56 ns/op (median 22.13 ns/op). Both measured zero allocations. This
isolated validator comparison does not imply the same end-to-end speedup for
schema or integrity operations. A separate 10,000-document `VerifyIndexes`
sample using `-benchtime=3s -count=3` ranged from 38.4 to 64.3 ms/op with
about 24.6 MB and 410,000 allocations per operation; timing varied enough that
it is not a controlled before/after result.

## Index-key parsing comparison (2026-12-05)

`VerifyIndexes` and `VerifyAllIndexes` now parse persisted index keys without
allocating a slice for every `strings.Split` call. Equivalence tests compare
the new parser with the previous split semantics, including malformed keys.

Command (run before and after the change on the same host):

```sh
go test ./document -run '^$' -bench '^BenchmarkVerifyIndexes/(documents-1000|documents-10000)$' -benchmem -benchtime=100ms -count=5 -cpu=1
```

Environment: Windows/AMD64, 12th Gen Intel Core i5-12450H. Medians from the
five samples show the following allocation change:

| Workload | Allocs/op before → after | Bytes/op before → after | Median ns/op before → after |
| --- | ---: | ---: | ---: |
| 1,000 documents | 40,993 → 38,993 (−4.9%) | 2,456,272 → 2,376,214 (−3.3%) | 3,266,544 → 3,263,600 |
| 10,000 documents | 410,045 → 390,044 (−4.9%) | 24,560,916 → 23,760,900 (−3.3%) | variable; no reliable latency improvement established |

The saved allocations and bytes are consistent with removing per-key split
slices. Runtime samples varied, especially at 10,000 documents, so these
measurements do not establish a stable latency improvement. This is a local
Windows benchmark, not an ARM64 or production measurement.

## Exact vector-search baseline (2026-12-05)

`BenchmarkExactVectorSearch1000` measures exact cosine Top-10 search over
1,000 persisted 128-dimensional vectors. Collection creation and vector writes
are outside the timed interval. Each search still validates and decodes every
matching persisted record; the top-K selection itself uses a bounded
worst-first heap and returns deterministically sorted results.

Command:

```sh
go test ./vectordb -run '^$' -bench '^BenchmarkExactVectorSearch1000$' -benchmem -benchtime=100ms -count=5 -cpu=1
```

Windows/AMD64, Go 1.27.1, 12th Gen Intel Core i5-12450H. The five samples
before and after removing a redundant hex-decoding allocation from persisted
record validation were:

| Measure | Before (range; median) | After (range; median) |
| --- | ---: | ---: |
| Latency | 18.38–24.20 ms/op; 22.72 ms/op | 15.35–27.62 ms/op; 22.67 ms/op |
| Bytes/op | 1,773,623–1,775,295; 1,774,423 | 1,741,124–1,743,273; 1,742,086 |
| Allocs/op | 21,953–21,987; 21,973 | 20,943–20,985; 20,960 |

The after run reduced median allocations by about 4.6% and median allocated
bytes by about 1.8%. Timing ranges overlap substantially, so no latency gain is
claimed. This change only removes a temporary decoded byte slice: the existing
canonical digest equality check still rejects malformed and non-matching keys.
No ARM64 or production benchmark was run.

### Stack-based canonical digest comparison (2026-12-05)

The search decoder now checks the single-part ID digest using fixed stack
buffers for the length-prefixed SHA-256 input and lowercase hexadecimal output.
It preserves the exact `digestParts(id)` encoding; a differential test compares
the helper with the canonical implementation across representative IDs. No
persistent format or public API changed.

The same five-sample exact-search benchmark was rerun on the same host. Compared
with the immediately preceding implementation (which had already removed the
redundant hex decode), median allocations fell from 20,960 to 17,964 per query
(−14.3%), and bytes fell from 1,742,086 to 1,582,169 (−9.2%). Latency medians
were 22.67 ms before and 21.67 ms after, but sample ranges overlap and vary
substantially; no stable latency improvement is claimed. The latest run ranged
from 15.97 to 22.91 ms/op, 1,581,450 to 1,583,261 bytes/op, and 17,950 to
17,984 allocations/op. No ARM64 or production benchmark was run.

### Follow-up workstation sample (2026-12-05)

The exact-search and constrained-open benchmarks were rerun with three samples
and `-cpu=1` on the same Windows/AMD64 workstation (Go 1.27.1, 12th Gen Intel
Core i5-12450H). These are a later short sample, not a controlled comparison
against the older five-sample run above. Median and observed ranges:

| Benchmark | Median ns/op (range) | Median B/op | Median allocs/op |
| --- | ---: | ---: | ---: |
| Exact cosine Top-10, 1,000 × 128D | 14,710,400 (14,461,171–15,260,986) | 1,582,142 | 17,964 |
| Schema open, 100 documents | 169,198 (166,989–169,508) | 167,758 | 2,555 |
| Schema open, 1,000 documents | 2,195,544 (2,191,762–2,245,111) | 1,708,585 | 25,068 |
| Schema open, 10,000 documents | 25,212,050 (25,126,550–25,339,380) | 16,754,024 | 250,132 |

Commands used:

```sh
go test ./vectordb -run '^$' -bench '^BenchmarkExactVectorSearch1000$' -benchmem -benchtime=100ms -count=3 -cpu=1
go test ./document -run '^$' -bench '^BenchmarkOpenWithConstraints$' -benchmem -benchtime=100ms -count=3 -cpu=1
```

The schema-open measurements are notably faster than the earlier three-sample
values in this file. The cause was not isolated, so the two samples must not be
treated as a proven speedup. Storage medium and filesystem were not identified;
no ARM64 or production measurement was made.

A further run of the same exact-search command on 2026-12-05 measured 16.85,
17.03, and 18.46 ms/op, with 1,581,704–1,583,501 B/op and 17,959–17,986
allocations/op. This is slower than the preceding 14.46–15.26 ms/op sample,
while allocated bytes and counts remain effectively unchanged. The cause of
the latency difference was not isolated, so these runs do not establish a
repeatable latency regression or improvement. Preserve the allocation figures
as measurements of this worktree only, and repeat under controlled host load
before drawing a timing conclusion.

### Reused vector decode buffer (2026-12-05)

Exact search now reuses one bounded `[]float32` buffer while synchronously
visiting records inside the consistent Store view. The search decoder does not
retain returned records past the next visit. Metadata maps are not reused:
their nil/empty distinction is part of the persisted metadata-checksum behavior.
A regression test checks alternating metadata presence, vector values, and
recovery after a malformed record; the complete vector package passed its race
test.

The same three-sample command as the preceding follow-up was run immediately
before and after this change on the same Windows/AMD64 host:

```sh
go test ./vectordb -run '^$' -bench '^BenchmarkExactVectorSearch1000$' -benchmem -benchtime=100ms -count=3 -cpu=1
```

| Measure | Before (range; median) | After (range; median) |
| --- | ---: | ---: |
| Latency | 16.85–18.46 ms/op; 17.03 ms/op | 14.58–24.24 ms/op; 23.86 ms/op |
| Bytes/op | 1,581,704–1,583,501; 1,582,370 | 439,277–439,849; 439,515 |
| Allocs/op | 17,959–17,986; 17,966 | 9,974–9,984; 9,979 |

All three after samples reduced allocated bytes by about 72% and allocations by
about 44%. The latency range widened and its median increased; no latency gain
is claimed. The allocation result is a local Windows workstation measurement,
not an ARM64 or Raspberry Pi result.
