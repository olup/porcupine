# Hosted query-owned metadata: historical prototype evidence

This section records the initial prototype, which was hosted-only and defaulted to off. The prototype was enabled with `PORCUPINE_DUCKLAKE_QUERY_OWNED_METADATA=true` or `ducklake.query_owned_metadata` in the server configuration. The shipped reader now defaults to on for hosted when the local Parquet cache is enabled; see the design for the public SQL contract, failure handling, and remaining catalog cases. [Shipped reader design](docs/design/query-owned-metadata.md)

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

## Hosted startup and recovery evidence for v0.33.0

On 2026-12-05 (UTC), the dedicated OVH GRA11 bench tested the exact committed source `8f8e578eab4ba4a2f080aca8df0c280d1177d60f`, built on the bench generator from the matching source archive with no local diff. Linux/amd64 binary SHA-256 was `c58eb3c1e0d276b589a213d856b3b1aca550641b656fef51a9e4cdd9b48796d3`. The candidate still carries the previous version label in its source; the release preparation changes the label and documentation, not the measured implementation. The bench ran a native hosted durable worker with two vCPUs, 2 GiB memory and no swap, a separate PostgreSQL VM, and S3. No production resources or Mac load were used. The initial deployment took 30.5 s including build and transfer; reset took 17.9 s and verified 103 projects, 106,945,000 physical event rows, the fixed SQL result and an 11,422-object seed listing.

[Deployment receipt](../artifacts/release-v0.33.0/20261205T134511Z-fda9884ca8f9/candidate-deploy.json) · [Reset verification](../artifacts/release-v0.33.0/20261205T134511Z-fda9884ca8f9/candidate-reset-verification.jsonl) · [S3 reset](../artifacts/release-v0.33.0/20261205T134511Z-fda9884ca8f9/candidate-reset-s3.jsonl)

### Crash and recovery at 1,000 events/s

The generator offered 90,000 track events over 90 seconds (4,500 batches of 20 deterministic UUIDs across 100 projects), beginning at 13:46:31 UTC. Half the requests went to five projects, the other half to the remaining 95. There were no concurrent SQL queries or application retries during the initial load. Scheduling p95 lag was 1.12 ms, maximum 9.49 ms.

At 13:47:16 UTC, 45 s into the run, the probe sent `systemctl kill --kill-whom=main -s KILL porcupine-bench.service` over bench SSH. Systemd recorded status 9/KILL and one automatic restart; the main PID changed from 273796 to 274123. The process reached HTTP 200 on `/readyz` after **4.224 s**. A request sent after readiness returned a durable acknowledgment 4.250 s after the kill command. The SQLite journal retained its inode. Immediately after SIGKILL it held 1,332 pending requests, all unsealed; 1,331 of these had already received a durable acknowledgment before the kill request. All of their UUIDs were present in the first post-drain SQL read, before any client retry. The journal drained to zero outstanding requests 25.437 s after the scheduled capture cutoff.

[Schedule](../artifacts/release-v0.33.0/20261205T134511Z-fda9884ca8f9/crash-schedule.json) · [Systemd lifecycle log](../artifacts/release-v0.33.0/20261205T134511Z-fda9884ca8f9/crash-systemd.log) · [Worker probe](../artifacts/release-v0.33.0/20261205T134511Z-fda9884ca8f9/crash-worker-monitor.jsonl) · [Summary and replayed batch IDs](../artifacts/release-v0.33.0/20261205T134511Z-fda9884ca8f9/crash-summary.json)

| After drain | Distinct durably acknowledged events | Native rows | SQL UUIDs | Deficit / surplus batch IDs |
| --- | ---: | ---: | ---: | ---: |
| Initial attempts | 85,920 | 85,920 | 85,920 | 0 / 0 |
| After stable-ID retries | 90,000 | 90,000 | 90,000 | 0 / 0 |

For every captured project the change in both native `current_events` and `heads` counts equaled its acknowledged events, and project-scoped SQL returned exactly the expected batch IDs and all UUIDs once. The three non-capture projects showed no count change. Every initial unacknowledged batch (204: 182 connection refusals, 21 disconnects and one reset) was absent before retries. The generator then retried those 204 batches plus 200 acknowledged batches sampled across projects before and after the crash. All 404 received durable HTTP 200 on the first retry. The second drain matched all offered events, with zero malformed, deficit or surplus batches. An independent replay of the raw receipts regenerated expected UUIDs, compared the per-project counts and checked the SQLite inode, replayed batch IDs and final reset.

[Initial attempts](../artifacts/release-v0.33.0/20261205T134511Z-fda9884ca8f9/crash-capture.jsonl) · [Before-retry reconciliation](../artifacts/release-v0.33.0/20261205T134511Z-fda9884ca8f9/crash-before-retries-reconciliation.json) · [Retry receipts](../artifacts/release-v0.33.0/20261205T134511Z-fda9884ca8f9/crash-retries.jsonl) · [Final reconciliation](../artifacts/release-v0.33.0/20261205T134511Z-fda9884ca8f9/crash-after-retries-reconciliation.json) · [Independent verification](../artifacts/release-v0.33.0/20261205T134511Z-fda9884ca8f9/independent-verification.txt)

### Recovered owned reader and selective fallback

The 100 post-crash, pre-retry project queries incremented the `query_owned_bind` phase count by 100 and recorded no capacity fallbacks. To force selective routing rather than turn the reader off globally, the runner temporarily set `PORCUPINE_DUCKLAKE_QUERY_PARQUET_CACHE_MB=2` and restarted the candidate. It independently queried two projects already populated by the crash arm. The selected manifest-table active file bytes were 195,516 for the small project, 46,448,117 for the large project; the limit was 2 MiB.

| Project | HTTP SQL result | Delta: owned binds | Delta: `parquet_cache_capacity` fallback counter |
| --- | --- | ---: | ---: |
| Small | 23 batches, 460 exact event UUIDs | +1 | 0 |
| Large | 450 batches, 9,000 exact event UUIDs | 0 | +1 |

Both SQL results exactly matched their unforced post-retry results; the larger project used DuckLake while the smaller still used owned metadata. The runner removed the temporary systemd drop-in, restored the original settings and verified readiness.

[Post-crash routing delta](../artifacts/release-v0.33.0/20261205T134511Z-fda9884ca8f9/crash-before-retries-query-routing-delta.json) · [Forced cache settings and project IDs](../artifacts/release-v0.33.0/20261205T134511Z-fda9884ca8f9/fallback-config.json) · [Small project delta](../artifacts/release-v0.33.0/20261205T134511Z-fda9884ca8f9/small-owned-routing-delta.json) · [Large project delta](../artifacts/release-v0.33.0/20261205T134511Z-fda9884ca8f9/large-fallback-routing-delta.json)

### Upgrade from v0.32.0

A separate frozen reset used the exact `b79ac7db7d9929073a293f59c2c385ee177f0d64` revision (v0.32.0), built from its clean committed source, binary SHA-256 `2fa24d2652e1bd5909c4215f77962f92f0599b14bd3180f9a2454c190e28088d`. It captured 60,000 events over one minute at 1,000 events/s in 100 projects, with all 3,000 batches receiving durable HTTP 200. After drain, project SQL returned the same 60,000 exact UUIDs as the native count changes. The runner deployed `8f8e578` over that live state, without reset; deployment through readiness took 11.5 s including cache check and binary transfer. The schema versions and SQLite journal inode were unchanged.

| Schema owner | v0.32.0 before | Candidate after |
| --- | ---: | ---: |
| PostgreSQL shared control | 40 | 40 |
| PostgreSQL native registry | 14 | 14 |
| SQLite journal | 1 | 1 |

The candidate returned identical SQL data records for the 100 project queries, with 100 owned binds and zero capacity fallbacks observed. Capture resumed: an additional 10,000 events in 10 s at 1,000 events/s received durable HTTP 200. After drain the 70,000 distinct acknowledged events, native `current_events` and `heads` changes, and SQL UUIDs all matched per project, with zero malformed, deficit or surplus batch IDs.

[Baseline deployment](../artifacts/release-v0.33.0/20261205T134511Z-fda9884ca8f9/v0320-deploy.json) · [Baseline reconciliation](../artifacts/release-v0.33.0/20261205T134511Z-fda9884ca8f9/v0320-reconciliation.json) · [Upgrade deployment](../artifacts/release-v0.33.0/20261205T134511Z-fda9884ca8f9/upgrade-deploy.json) · [Schema before](../artifacts/release-v0.33.0/20261205T134511Z-fda9884ca8f9/v0320-schema.json) · [Schema after](../artifacts/release-v0.33.0/20261205T134511Z-fda9884ca8f9/upgrade-schema.json) · [Post-upgrade read reconciliation](../artifacts/release-v0.33.0/20261205T134511Z-fda9884ca8f9/candidate-reads-v0320-reconciliation.json) · [Owned routing delta](../artifacts/release-v0.33.0/20261205T134511Z-fda9884ca8f9/candidate-reads-v0320-routing-delta.json) · [Resumed capture reconciliation](../artifacts/release-v0.33.0/20261205T134511Z-fda9884ca8f9/candidate-post-upgrade-reconciliation.json)

### Restoration and scope

With the bench operation lock held, the runner restored the incoming deployment receipt (`31ff396083b9e729fd375f8baa4f1baf302de150`, same binary checksum as the candidate) and verified the original binary, systemd and profile settings, and generator checksums. The final verified reset took 27.4 s; the original 103-project native counts, 11,422-object S3 listing and fixed SQL result matched the frozen seed. The temporary tools and cache override were removed, the worker remained running and ready, and the lock was released before the next bench task.

The tests are one single-worker process-crash run with a surviving durable journal, followed by one upgrade with the old process drained. They do not model volume loss, PostgreSQL/S3 failure, a buffered-admission crash, two live mixed-version workers, sealed-train crash, or a service-level recovery-time guarantee. No new migration appears in the source diff between revisions. The observed upgrade supports an in-place binary replacement on a drained worker with its durable journal and shared state retained; it does not measure a rolling upgrade while workers have in-flight writes. The measured candidate carries the previous version label, not the eventual release tag.

[Original state](../artifacts/release-v0.33.0/20261205T134511Z-fda9884ca8f9/bench-before.json) · [Restored state](../artifacts/release-v0.33.0/20261205T134511Z-fda9884ca8f9/bench-restored.json) · [Final reset](../artifacts/release-v0.33.0/20261205T134511Z-fda9884ca8f9/restored-verification.jsonl) · [Final S3 listing](../artifacts/release-v0.33.0/20261205T134511Z-fda9884ca8f9/restored-s3.jsonl)

Reproduce using `python3 -u run-recovery.py` in this artifact directory (requires the OVH bench and coordination markers; takes its exclusive operation lock). Source scripts: [runner](../artifacts/release-v0.33.0/run-recovery.py), [generator](../artifacts/release-v0.33.0/capture.py), [worker probe](../artifacts/release-v0.33.0/worker_probe.py), [independent verifier](../artifacts/release-v0.33.0/verify_receipts.py).
