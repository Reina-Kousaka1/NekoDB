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

Record the Go version, operating system, architecture, processor, filesystem,
and storage medium when keeping results for comparison. Compare repeated runs
on the same machine and filesystem. These are local microbenchmarks, not a
representative bot workload or a Raspberry Pi qualification. Race-enabled
results should not be compared with regular builds, and cross-compilation does
not measure ARM64 runtime performance.

For a shorter smoke measurement, use `-benchtime=100x`. Do not treat a short
run as a stable baseline or use it to claim production capacity.
