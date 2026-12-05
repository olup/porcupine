# Hosted query-owned metadata prototype

The experiment is hosted-only and defaults to off. Enable it with `PORCUPINE_DUCKLAKE_QUERY_OWNED_METADATA=true` or `ducklake.query_owned_metadata` in the server configuration. The design covers the public SQL contract, failure handling, and remaining catalog cases. [Design](DESIGN.md)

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

The full HTTP trace repeated three request cases three times on the real hosted endpoint. The fixture used the wire proxy and kept unrelated background jobs out of the samples.

| HTTP request to the query-owned worker | PostgreSQL statements / exchanges | Wall time |
| --- | ---: | ---: |
| First credential, project policy, permit and engine | 12 / 21 | 28.7–31.7 ms |
| Repeat on the same engine | 0 / 0 | 8.4–9.1 ms |
| Recycled engine with cached authority and admission | 0 / 0 | 18.3–18.6 ms |

The first HTTP request used two authority reads, four tenant-permit statements, four activity statements, and two transaction boundaries. The warm and recycled requests reused the same credential, project policy, and permits. The wire trace and reproduction are in `../artifacts/query-owned-metadata-2026-12-05/http-trace.txt` and `run-http-trace` in the same artifact directory.

## OVH q2

The comparison uses the persistent three-host bench with PostgreSQL on its own VM and the native worker under a two-CPU, 2 GiB cgroup. Each arm resets and verifies the frozen fixture of 3.6 million events across 100 projects, with 1,962 active event files. Each q2 arm has a one-minute warm-up followed by five minutes at 1,000 scheduled capture events/s and two scheduled queries/s. The run includes visibility probes and three eight-panel dashboard bursts. Query latency uses successful scheduled requests. The PostgreSQL rate uses top-level statements for the entire measured workload, including capture, reads, and maintenance.

| Metric | Main `b79ac7d` | Query-owned `f20eea7` |
| --- | ---: | ---: |
| Scheduled query success | 486/624 (77.9%) | 595/624 (95.4%) |
| Successful query p50 / p95 | 1,580 / 4,087 ms | 538 / 2,351 ms |
| Dashboards complete | 1/3 | 2/3 |
| Dashboards under 2 s | 1/3 | 2/3 |
| PostgreSQL statements/s | 49.10 | 27.50 |
| Worker CPU-s/s | 1.467 | 1.117 |
| Capture acknowledged by cutoff | 291,544/300,000 (97.181%) | 298,966/300,000 (99.655%) |

Main completed one dashboard in 1.36 s. The candidate completed two in 1.89 s and 1.62 s. Its first dashboard returned eight HTTP 503s, part of 14 scheduled query 503s overall. Worker-limit responses fell from 112 to 13, and execution deadlines from 26 to 2. Capture gained 7,422 acknowledgments by cutoff and came in 734 short of 99.9%. Query p50 stayed above the 300 ms target.

Across the measured PostgreSQL windows, top-level statements fell from 14,731 to 8,249. Catalog read statements fell from 4,849 to 1,699. Candidate phase metrics recorded view binding at 19.4% of attributed server time and no DuckLake engine attachment. Parquet GETs rose from 3,786 to 4,087. The q2 comparison is one paired run on one worker.

Both measured windows passed the bench's scheduling, collection and cutoff checks. The main arm is `20261205T000800.920869Z-q2-owned-main` and the candidate arm is `20261205T001627.942794Z-q2-owned-enabled`, under `../artifacts/ovh-bench/runs/`. The directories contain `score.json`, the deployment receipt, and raw driver and host evidence. The candidate directory also contains `ab-comparison.md`.

The runner held the shared lock for both arms. After the candidate, it removed the temporary setting, verified the original worker binary from `2139fe9a771b`, restored the frozen fixture, and released the lock. The reproducer is `../artifacts/query-owned-metadata-2026-12-05/bench-ab.py`.
