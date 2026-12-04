# Asynchronous import benchmark

This opt-in integration journey measures the source HTTP protocol and hosted processing with isolated PostgreSQL and S3 fixtures. It uses synthetic data and does not contact a production instance. Native tests and benchmarks share the local execution slot; run only one suite at a time.

## Run a candidate

Run each candidate in a fresh process so process peak RSS is comparable. The journey sets the private test policy before creating the job; the persisted policy stays fixed during upload and processing. There is no production batch-size configuration switch.

```sh
PORCUPINE_IMPORT_BENCH=1 \
PORCUPINE_IMPORT_BENCH_MIB=100 \
PORCUPINE_IMPORT_BENCH_BATCH_MIB=16 \
PORCUPINE_IMPORT_BENCH_REPORT=/tmp/porcupine-import-100m-16m.json \
CGO_ENABLED=0 go run ./internal/cmd/shared-postgres-integration -- \
  go run ./internal/cmd/ducklake-s3-integration -suite shared \
  -run '^TestDuckLakeS3SharedPostgresImportBatchBenchmark$' \
  -race=false -timeout=30m
```

Repeat with batch values `8` and `32`. After the 100 MiB cases establish runtime and memory cost, use source size `1024` for 1 GiB. Keep DuckDB at the harness's 512 MiB limit. The benchmark reports the current process's peak RSS and any visible Linux cgroup memory limit/peak; it does not create or enforce a cgroup. macOS evidence must not be described as a 2 GiB container test.

## Workload and assertions

The generator emits deterministic 6,144-byte PostHog rows with nested properties, arrays, original timestamps, customer IDs, pseudorandom hexadecimal content, and repeated padding. It includes valid events, duplicate producer IDs, neutralized `$set` rows, and invalid rows. The `$set` controls count as accepted and unresolved but remain hidden from ordinary event SQL; the visibility assertion accounts for that distinction. The reported raw-to-gzip ratio makes compression assumptions explicit. Person snapshots and identity-heavy sequences have separate native differential tests and microbenchmarks.

Preflight and upload regenerate the same independently compressed 8 MiB frames without writing a local payload copy. Every block goes through the normal HTTP storage and verification path. The journey checks that upload has accepted zero rows, submits the complete manifest, executes normal hosted processing quanta, reconciles every classification counter, then verifies analytical row and distinct-UUID counts. A concurrent same-project native live flush competes for the ordinary project coordinator every 250 ms.

The JSON report includes encoded wire bytes, decoded bytes, native import commit count, processing throughput, quantum latency, live flush latency, S3 request counts, proof JSON and PostgreSQL column bytes, Parquet object count, Go allocations, and process peak RSS. Quantum latency includes source reads, parsing, native commit, and publication; it is not the native transaction duration alone. The fixture request proxy counts SDK retries as requests without classifying them separately. Imported events use native hosted acceptance, so there is no SQLite event queue occupancy to report in this journey.

A benchmark failure is a failure, not a smaller adaptive batch: the harness does not retry failed acceptance or alter the frozen policy. Expected project-coordinator contention is retried before admission within the benchmark deadline and counted separately for import and live work. Compare the three candidates under the same workload and load before selecting a default. Synthetic results are not a production ETA; the isolated real-source pilot and complete remote verification remain separate release gates.

## Local evidence — 2026-12-04

One fresh process per candidate on an Apple M1 Pro with 16 GiB RAM, macOS arm64, Go 1.26.11, PostgreSQL 17.11, and the repository's isolated S3 fixture. DuckDB was configured for 512 MiB. No 2 GiB cgroup was enforced. This is a bounded local comparison, not a production throughput guarantee or a statistical benchmark over repeated runs.

Each 100 MiB case used 104,859,648 decoded bytes, 20,639,034 encoded wire bytes (5.08:1), 13 gzip blocks, and 17,067 source rows. Both successful runs reconciled 16,884 accepted, 150 duplicates, 33 invalid, and 168 unresolved `$set` controls, with 16,716 unique visible SQL events. No failed acceptance was retried.

| Frozen byte limit | Native import commits | Processing | Rows/s | Process peak RSS | Live flush p95 | Result |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| 8 MiB | 13 | 9.458 s | 1,804 | 315 MiB | 0.560 s | Passed |
| 16 MiB | 7 | 8.855 s | 1,927 | 518 MiB | 1.329 s | Passed |
| 32 MiB | — | — | — | — | — | Rejected by the native retained-memory guard; no OOM |

The 8 MiB run observed 53 import coordinator contentions and 26 completed competing live flushes; the 16 MiB run observed 34 contentions and 14 live flushes. Both resumed admission through the normal coordinator without changing their frozen batch boundaries. The native proof JSON totals were 4,352,704 and 4,305,657 bytes respectively; PostgreSQL stored column totals were 1,385,376 and 1,370,062 bytes. Reported Parquet totals (97 and 55) include competing live writes.

Keep the 16 MiB / 8,192-row default: it passed the resource and correctness checks and halved the measured import commit count relative to 8 MiB on this source. The 32 MiB candidate remains unselected; the benchmark does not enlarge the retained budget to force it through. Independent native tests also passed 8 MiB/4,096 and 16 MiB/8,192 cases at the existing 256 MiB native fixture limit after replacing repeated JSON staging with typed column staging.

The retained 16 MiB policy also passed a 1 GiB run: 1,073,743,872 decoded bytes, 211,352,054 encoded bytes, 129 source blocks, and 174,763 rows. Processing took 86.986 seconds (2,009 rows/s), upload took 17.669 seconds, and the complete test took 115.65 seconds. There were 65 native import commits, a 542 MiB process peak RSS, 141 competing live flushes with 1.280-second p95 latency, 326 import coordinator contentions, and no failed-acceptance retries. Counts reconciled to 172,888 accepted, 1,528 duplicates, 347 invalid, and 1,727 unresolved controls; SQL contained exactly 171,161 unique visible imported events. The largest proof JSON was 697,850 bytes. This sustained run did not show unbounded process memory growth relative to the 100 MiB case.
