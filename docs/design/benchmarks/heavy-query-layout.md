# Offline heavy-query layout experiment

This opt-in benchmark rewrites **only** `heavy-1`'s `current_events` table on
the designated private benchmark infrastructure. It uses Porcupine's existing
fenced native maintenance transaction and DuckLake's adjacent-file merge. It
does not replace the scheduled direct writer/compactor or change any resource
limit. It also does not change the analytical rows or create replacement files
outside the catalog transaction.

## Procedure

Build the test executable on the Linux generator using the same CGO/DuckDB
build environment as the server:

```sh
go test -c -o heavy-layout.test ./cmd/porcupine
```

Copy it to the benchmark worker. Stop the worker service and restore the
identical seed for each variant. Use the worker's configured engine memory and
thread limits, with the same 2 CPU / 2 GiB cgroup as the service. Run:

```sh
systemd-run --scope -p CPUQuota=200% -p MemoryMax=2G \
  env GOMAXPROCS=2 \
  HEAVY_QUERY_CONFIG=/var/lib/porcupine-bench/private/porcupine.json \
  HEAVY_QUERY_LAYOUT_CONFIRM=offline-heavy-1 \
  HEAVY_QUERY_PROJECT_ID=<heavy-1-project-id> \
  HEAVY_QUERY_LAYOUT_MIB=32 \
  HEAVY_QUERY_LAYOUT_SORT=time \
  HEAVY_QUERY_LAYOUT_ROW_GROUP_ROWS=0 \
  /path/to/heavy-layout.test -test.run '^TestHeavyQueryLayout$' -test.v -test.timeout 60m
```

The project ID must match the control database's `heavy-1`. Before connecting,
the harness checks the configuration path, hosted profile, PostgreSQL host,
database and user, and the designated benchmark S3 bucket, endpoint, region and
prefix. Do not print the private configuration or pass credentials on the
command line.

Variants:

* Target: 32, 128 or 512 MiB. The setting is a target, not proof of actual
  physical output size.
* Sort: `time` (`event_time`) or `event-time` (`event,event_time`).
* Row groups: 0 for DuckLake's default (122,880 rows as documented for 1.1), or
  an explicit larger group, e.g. 491,520. This is the **native** compaction
  path; the Arrow direct writer's default row group is not the same.
* Partitioning: the existing year/month partition layout is retained. This
  experiment does not migrate partitions or claim day-level physical grouping.

Each call merges one candidate group. A no-work call narrows the input-size
filter to ¾, ½ and ¼ of the target to skip near-target singletons. Passes stop
after the regular hosted maintenance time budget or when all filters are idle. A no-work result
does not prove there are no potentially mergeable groups in later partitions;
inspect the remaining file distribution. The normal engine memory limit still applies. The stopped-worker experiment
allows up to five minutes for a maintenance pass, since no live writer can
wait on the fence. Scheduled product maintenance keeps its original 30 s
bound. Large sorted targets may still spill or fail within the worker envelope.

The harness emits `HEAVY_LAYOUT` JSON records with before/after active event
file counts, record counts, total/min/max bytes, total row group counts,
processed and created files, and elapsed time. It checks that logical record
counts and the change in active file count match the merge counters. A separate
integration test checks full row and row-ID equivalence, physical time sort, and
isolation from another project. Measure actual file bounds and Parquet pruning
before attributing query effects to the target setting.

The sort, target size and explicit row-group option are experiment-local table
metadata. The target is set only on `current_events` through the fenced
maintenance transaction, preserving the catalog default and the engine's
configuration lock. Subsequent maintenance passes reuse the table settings.
Restore the original seed before each variant and before resuming normal
ingestion.

References: [DuckLake merge adjacent files](https://ducklake.select/docs/stable/duckdb/maintenance/merge_adjacent_files),
[DuckLake configuration](https://ducklake.select/docs/stable/duckdb/usage/configuration),
[sorted tables](https://ducklake.select/docs/stable/duckdb/advanced_features/sorted_tables).
