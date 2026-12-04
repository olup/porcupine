# Hosted query-owned metadata prototype

[DESIGN.md](DESIGN.md) describes the reader, public SQL contract, failure handling and remaining catalog cases. The experiment is hosted-only and defaults to off. Enable it with `PORCUPINE_DUCKLAKE_QUERY_OWNED_METADATA=true` or `ducklake.query_owned_metadata` in the server configuration.

## Local verification

The parity fixture uses the round 7 trends, three- and four-step funnels, retention, and ad hoc SQL. It reduces the frozen bench's event vocabulary, age distribution and identity patterns to 600 events across two projects. Typed results matched the existing hosted DuckLake reader over hour, day and week ranges. The tests covered project isolation, identity resolution, positional deletes, rewrite and merge compaction, whole-file retirement, and mixed physical schemas after a column add, append and drop. A separate encrypted fixture matched rows after a position delete.

Direct train and direct compaction tests verified immediate query visibility without a metadata poll. The compaction test also verified the sealed project's rejection and the unaffected sibling. A separate warm HTTP authority test completed while the worker's only control connection was occupied. Focused configuration and timing tests, native compilation, package vet, and `git diff --check` passed.

## PostgreSQL and engine setup trace

The disposable fixture used PostgreSQL 17.11.1 with `pg_stat_statements` and a loopback S3 server. Counts are top-level PostgreSQL statements around each native reader call. Cold means the DuckDB engine is recycled while the worker's metadata stays hydrated. Warm repeats the same workload on the resident engine. The trace excludes process startup, the metadata poll, and HTTP admission. Cold HTTP credentials and fresh shared admission permits can still require PostgreSQL.

| Native query measurement | Current DuckLake reader | Query-owned reader |
| --- | ---: | ---: |
| PostgreSQL statements per cold engine query | 33 | 0 |
| PostgreSQL statements per warm engine query | 1 | 0 |
| Cold engine setup, across seven templates | 65.6–80.3 ms | 9.4–21.9 ms |

Six of the seven query-owned cold engines opened in 9.4–10.2 ms. Warm view binding took 2.6–4.7 ms. The first cold bind, including file staging, took 16.1 ms. The unchanged two-project poll issued two statements outside the query trace. Raw timing and reproduction are in `../artifacts/query-owned-metadata-2026-12-05/native-trace.txt` and `run-native-trace` in the same artifact directory.

## OVH q2

The comparison uses the persistent three-host bench with PostgreSQL on its own VM and the native worker under a two-CPU, 2 GiB cgroup. Each arm resets and verifies the same frozen fixture. Each q2 arm has a one-minute warm-up followed by five minutes at 1,000 scheduled capture events/s and two scheduled queries/s. The run includes visibility probes and three eight-panel dashboard bursts. Query latency uses successful scheduled requests. The PostgreSQL rate uses top-level statements for the entire measured workload, including capture, reads, and maintenance.

The comparison is queued behind the shared bench lock.
