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
  1,024 seeded values, measuring authenticated WAL recovery and replay.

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
