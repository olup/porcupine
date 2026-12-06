# Changelog

## Unreleased

## 0.44.0

- Hosted capture keeps admitting events when a train's PostgreSQL reservation times out before publication: the train is deferred and retried instead of blocking admission for every project. Cold PostgreSQL caches after a restart previously made capture fall to about 94% on the bench for the first minutes. [PR #295](https://github.com/olup/porcupine/pull/295)
- The hosted live deduplication window stores exact, reversible binary keys (native registry migration 25). On the 103-project bench its indexes shrank from 378 MB to 217 MB, a cold lookup of 30,000 absent IDs went from 2.02 s to 0.76 s, capture after a cold restart went from 94.17% to 99.94% and under queries from 99.85% to 99.96%, with 23% fewer PostgreSQL statements. Single runs. [PR #296](https://github.com/olup/porcupine/pull/296)
- Unreachable internal helpers were removed and PostgreSQL test fixtures consolidated, the first step of a code consolidation round. [PR #298](https://github.com/olup/porcupine/pull/298), [PR #297](https://github.com/olup/porcupine/pull/297)
- The public SQL contract is unchanged.

## 0.43.0

- Long-window queries are split into closed-month units; files entirely inside the window are read without the time predicate, and exact partial results are merged. [PR #284](https://github.com/olup/porcupine/pull/284) (included in #291)
- The worker-owned Parquet cache is sized from the worker's scratch disk (60% of available space at startup, capped at 64 GiB) instead of 2,048 MiB, so a project's year can stay local. Each worker computes the same rendezvous ranking of projects over the live query-serving workers as an affinity ingress, and the preferred worker prefetches newly compacted files at low priority after a catalog notification.
- Exact partial results of closed months are stored as small immutable S3 objects keyed by project, the month's file set and the normalized query with its authorization scope, filled only by real queries and reused by any worker; any change to the month's files changes the key. [PR #291](https://github.com/olup/porcupine/pull/291)
- On the OVH bench with three two-vCPU workers and a 100-million-event year, a one-year daily trend went from 413.9 s to 0.81 s on the preferred worker and 7.19 s on another worker, and a one-year grouped SQL query from 350.1 s to 4.87 s on another worker reusing twelve shared month results, with identical results. The first cold read of a year is still slow. One 30-day trend measured 15% slower in a separate single run. These are single runs.
- No migrations. The public SQL contract is unchanged.

## 0.42.0

- Funnel, retention and distinct-person queries over long windows run in exact person buckets that each fit the engine's memory budget, and their partial results are merged exactly. Funnels are scored in one ordered pass per person, retention uses an exact per-person activity bitset, and identity is resolved with smaller joins before any blocking operator. Results are identical to earlier releases. On a 100-million-event year on the OVH bench (two vCPU, 2 GiB), 16 of 18 measured person queries completed instead of 6; one-year funnel and retention now complete (233 s and 110 s warm) where they previously failed on memory. Faster year-long person queries need the layout work described in the [long-window queries design](docs/design/long-window-queries.md). [PR #258](https://github.com/olup/porcupine/pull/258)
- No migrations. The public SQL contract is unchanged.

## 0.41.0

- Background jobs publish compaction debt (files and bytes below their target level, per project and total), arrival and completion rates, mean unit duration, measured runner throughput and a recommended runner count per job kind, computed from the physical debt with hysteresis and capped by `jobs.max_recommended_runners` and a PostgreSQL statement budget (`jobs.postgres_statements_per_second`). On the OVH bench at 2,000 events/s the recommendation rose to 2 while one runner let debt grow and to 3 while two runners still did. [PR #281](https://github.com/olup/porcupine/pull/281) · [Metrics](docs/reference/observability.md)
- Hosted cleanup reports why it waits (recovery floor not configured, floor older than the inventory, grace not elapsed) in instance status and in rate-limited logs instead of a warning on every pass. Deployments without PostgreSQL point-in-time recovery can set `ducklake.restore_floor: "none"` so deletions wait only for the cleanup grace and active readers. [PR #289](https://github.com/olup/porcupine/pull/289) · [Hosted cleanup](docs/reference/ducklake-cleanup.md)
- Control migration 48 and native registry migration 24. The public SQL contract is unchanged. Stop the hosted fleet to upgrade. [Upgrade from v0.40.0](docs/hosting.md#upgrade-from-v0400)

## 0.40.0

- Asynchronous exports and scheduled SQL-to-S3 pipelines run as background job units on the jobs role, with time-based progress checkpoints, the same authorization, project boundaries, idempotency, manifests, receipts and usage as before. They no longer use interactive query slots. Compaction and exports have separate capacities (`jobs.concurrency`, `jobs.export_concurrency`, default 1 each), reported in backlog metrics. Exported content is identical to the previous release. [PR #279](https://github.com/olup/porcupine/pull/279)
- On the OVH bench with a dedicated jobs worker beside two serving workers, capture stayed at 99.91–100% and interactive query success was unchanged during long exports, compaction kept progressing (82 vs 91 units over a 30-day export, 16 vs 16 over a one-year export), and one-year export throughput rose 39%. On a single two-vCPU worker running everything, a long export still competes with capture and compaction for CPU: use a dedicated runner for heavy exports. These are single runs.
- Control migration 47 (job capacity per worker). The public SQL contract is unchanged. Stop the hosted fleet to upgrade. [Upgrade from v0.39.0](docs/hosting.md#upgrade-from-v0390)

## 0.39.0

- Hosted feature flag evaluation (browser `pc_ci_` keys and server keys) resolves project, authority and flag definitions from the worker's capture authority cache, with no PostgreSQL statement on a warm evaluation. Control migration 46 adds a trigger so flag changes invalidate worker caches through the existing notifications; revocation and project deletion keep the same staleness bound as capture. On the OVH bench with flag evaluations alongside capture, PostgreSQL fell from 496.5 to 4.58 statements/s and flag latency p50/p95 from 5.45/236 ms to 2.61/108 ms. [PR #283](https://github.com/olup/porcupine/pull/283)
- A server that finds a control, native registry or standalone schema newer than it supports stops at startup with one message naming the schema, the stored and supported versions, the binary version, and the action: restore the pre-upgrade recovery point or run the newer version. It writes nothing in that case. [PR #280](https://github.com/olup/porcupine/pull/280)
- Analytical S3 reads time out on missing progress instead of total duration: `ducklake.s3.request_timeout_seconds` now bounds response headers and idle body reads, so large whole-file or range reads keep going while bytes arrive and stalled transfers still fail fast. Query and job deadlines still cancel transfers. [PR #282](https://github.com/olup/porcupine/pull/282) · [S3 settings](docs/reference/ducklake-s3.md)
- Control migration 46 (flag cache invalidation trigger). The public SQL contract is unchanged. Stop the hosted fleet to upgrade; older binaries refuse the newer control schema. [Upgrade from v0.38.0](docs/hosting.md#upgrade-from-v0380)

## 0.38.0

- Hosted servers run compaction as leased, project- and period-scoped background jobs. Default roles stay `capture,query,jobs`; the server supervises a lower-priority child process with a memory budget and pauses new child claims under capture pressure. Operators can opt into separate capture/query workers and jobs-only runners (`porcupine serve --roles jobs`), or run `porcupine job run --kinds compact --until-idle`. Only compaction uses the new queue; imports, exports and cleanup retain their previous execution paths. Standalone maintenance is unchanged. [PR #255](https://github.com/olup/porcupine/pull/255) · [Role settings](docs/reference/configuration.md#hosted-background-job-roles)
- An independent twenty-second scheduler plans eligible groups without adding enqueue work to live publication trains. The claim authorizes an attempt-specific upload prefix in PostgreSQL. The common direct path uses one claim and one commit statement; the latter validates the processed inputs, installs all period outputs, consumes the current attempt's upload reservation and finishes the job atomically. Concurrent appends alone do not invalidate the input witness. Lease renewal, empty polls, retries and exceptional native fallback incur additional statements. Abandoned prefixes retain their cleanup and restore-floor protection; the history and unresolved-prefix retention policy is not yet bounded.
- The new operator operation `get-job-backlog` (HTTP `GET /api/v1/jobs/backlog`, CLI and MCP) requires `instance:admin` and reports pending and running units, oldest pending age, active file counts and unexpired worker roles. Private metrics provide sampled queue and file counts with timestamps. [Status](docs/reference/instance-status.md#hosted-job-backlog) · [Metrics](docs/reference/observability.md#hosted-background-jobs)
- Hosted startup applies PostgreSQL control migrations 41–45 and native registry migrations 17–23. Standalone schemas, durable worker journals, capture acknowledgment and the public SQL contract are unchanged. Stop the entire hosted fleet and take a complete recovery point before upgrading. Older binaries refuse these schemas; rollback requires restore. [Upgrade from v0.37.0](docs/hosting.md#upgrade-from-v0370)

### OVH benchmark measurements

Bench C measured the integrated candidate `4dec6012` once in each placement, on three workers capped at 2 vCPUs and 2 GiB each, with separate PostgreSQL and S3, project-affine ingress and four job slots per runner. Each twenty-minute capture-only arm offered 2,000 events/s to 100 projects from the same reset seed of 106,945,000 events in 103 projects. Colocated used all roles on three workers; dedicated used two capture/query workers and one jobs-only runner. Both acknowledged every offered event after drain.

| Metric | Colocated | Dedicated |
| --- | ---: | ---: |
| Capture acknowledged by cutoff | 2,399,889/2,400,000 (99.995375%) | 2,399,889/2,400,000 (99.995375%) |
| Loaded-project active event files at minutes 0 / 10 / 20 | 684 / 1,951 / 1,486 | 616 / 882 / 1,562 |
| Loaded-project active file slope / delta, final 10 minutes | −85.25/min / −465 | +61.62/min / +680 |
| All-catalog active file slope / delta, final 10 minutes | −109.22/min / −718 | +32.83/min / +382 |
| Direct / native completions | 1,303 / 4 | 1,329 / 3 |
| Direct unit p95 | 4.596 s | 3.661 s |
| PostgreSQL statements/s | 38.179 | 25.648 |
| Observed trains, all two exchanges | 248 | 171 |

Both arms passed the 99.9% capture threshold and the direct-path PostgreSQL budget. Colocated passed the final-ten-minute loaded-file trend gate. Dedicated lowered PostgreSQL traffic but **failed the file-growth gate** despite matching capture. Both inventories grew over the full twenty minutes, so neither result establishes indefinite stability. Keep colocated jobs as the default; size and validate dedicated runners separately before relying on them. No completed current-attempt direct prefix remained in sampled ledger checks; superseded attempts await restore-safe cleanup.

One five-minute colocated q2 run from the same reset seed offered 2,000 events/s with query and dashboard traffic: 599,920/600,000 captures by cutoff (99.986667%), all after drain, zero capture 503s, 610/624 successful queries (14 tenant-limited 429s; no query deadlines), successful p50/p95 of 149/556 ms and one of three dashboards complete under two seconds. PostgreSQL averaged 72.647 statements/s; 318 direct units completed without renewals and all 65 trains used two exchanges. The five-minute loaded-file slope was +85.26/min and is not a ten-minute gate. These single runs compare placement on the integrated code, not v0.37.0 against v0.38.0, and do not establish a sustained throughput or latency guarantee. [Benchmark details](docs/design/background-jobs.md#integrated-phase-1-and-2-bench-c)

## 0.37.0

- The hosted import runner for supported unencrypted direct-writer layouts prepares sorted, ZSTD-compressed monthly Parquet files before taking the project write fence. An upload ledger tracks the prepared objects, and the final commit validates the pinned logical state and installs the files with the durable import cursor and proof. Global exact deduplication and historical identity effects still follow source order. Physical month files commit together; they are not independently committable import units. A conflicting logical write retries from the durable cursor. Other layouts retain the existing writer. [PR #266](https://github.com/olup/porcupine/pull/266) · [Import guide](docs/imports.md#resume-after-interruption)
- New hosted jobs freeze a larger bounded range policy, with a maximum of 100,000 rows, 64 MiB decoded input, and 64 UTC event months. Identity state, retained state, and proof size can reduce the range further. For these jobs, the direct writer stages Parquet files on disposable local scratch storage. A compact versioned proof retains exact original row outcomes within the existing 8 MiB evidence limit. Existing jobs keep their original policy and accepted progress; standalone imports retain the durable journal policy. The public upload protocol and SQL contract are unchanged.
- Hosted startup applies PostgreSQL native registry migration 16 for prepared upload attempts. The control schemas, standalone schemas, and worker journal format are unchanged. Stop the fleet and take a complete recovery point before upgrading; older binaries refuse the newer registry. [Upgrade from v0.36.0](docs/hosting.md#upgrade-from-v0360)

The shared PostgreSQL/S3 integration suite passed an 8,199-row mixed-period import parity and recovery test, along with native, PostHog, and Segment coverage, live capture overlap, and two-project isolation with deletion during preparation. This is separate evidence from the incomplete benchmark below.

- Hosted compaction writes UTC period-bounded files sorted by event and time, compressed with ZSTD, with exact `VARCHAR` columns for each project's frequent property keys and a per-row UTC day. The worker-owned query path reads `properties->>'key'` from those columns when a file has them and falls back to the JSON otherwise; results are unchanged and the public SQL contract is identical. Settings: `ducklake.typed_property_min_share` (default 1%) and `ducklake.typed_property_max_columns` (default 50; 0 disables new typed columns). On a 100-million-event year on the OVH bench, compaction rewrote every row in 153 minutes, storage fell from 22.19 to 11.38 GB, and the reference daily trend went from 10.2 s cold / 0.47 s warm to 2.94 / 0.34 s over 7 days and from a failed cold run / 27.0 s warm to 188.7 / 14.0 s over a year. Typed coverage of that query's property was still partial in this release. [PR #261](https://github.com/olup/porcupine/pull/261) · [Configuration](docs/reference/configuration.md)

### OVH benchmark measurements

One run per configuration on the same two-vCPU, 2 GiB worker with separate PostgreSQL and S3. Each run restored the same 106.9-million-event seed across 103 projects and uploaded the same 30-million-row historical source through the product CLI. All three imports were cancelled at the one-hour post-seal checkpoint, before completing the source. A five-minute measurement of live capture offered 1,000 events/s to 100 other projects during each import.

The first two builds, `3f6ca22` and `c83570f`, used a v0.33.1 base; the larger-range build `1909325` used a v0.35.0 base. No new matched control was measured. The final rebase of the import patch was not benchmarked again, so these measurements are not a direct v0.36.0 to v0.37.0 comparison.

| Metric | Earlier main | Pass 1, prepared files | Pass 2, larger ranges |
| --- | ---: | ---: | ---: |
| Rows accepted in one sealed hour | 2,008,192 | 1,881,920 | 11,200,000 |
| Observed accepted events/s after seal | 558 | 523 | 3,110 |
| Observed accepted events/s including upload | 417 | 356 | 2,112 |
| PostgreSQL statements per million accepted, sealed interval (approx.) | 62,934 | 91,371 | 14,194 |
| Import project advisory lock occupied, 1 Hz samples | 99.89% | 32.38% | 36.82% |
| Capture acknowledged by cutoff | 99.923% | 99.801% | 99.911% |
| Worker cgroup peak | 882 MiB | 795 MiB | 1,838 MiB |

Pass 1 reduced measured lock occupancy but slowed acceptance. Pass 2 accepted events at 5.58 times the earlier main rate after seal and reduced PostgreSQL statements per million accepted rows, including concurrent capture and background activity. Its final ten-minute rate fell to 1,330 accepted events/s. It missed both the 10× review threshold and the 50,000 events/s target. Capture exceeded 99.9% in pass 2 but was slightly below earlier main. Lock samples estimate occupancy, not individual lock durations. No arm completed the source, and none establishes completion time, same-project capture isolation, or full-source identity parity. [Benchmark details](docs/design/background-jobs.md#imports-as-jobs)

## 0.36.0

- Hosted workers with query-owned metadata listen for PostgreSQL notifications of committed DuckLake catalog changes, settings, and project lifecycle changes. They refresh affected tracked manifests and reconcile tracked catalog heads after reconnecting and periodically to recover missed notifications. Projects without tracked manifests hydrate on query demand rather than on write activity. Notifications are hints, not a replacement for verified catalog state. The flush interval is not a visibility guarantee. [PR #273](https://github.com/olup/porcupine/pull/273) · [Hosted query caches](docs/reference/shared-deployment.md#hosted-query-caches)
- The hosted deployment guide recommends project-based rendezvous affinity at the ingress for capture and queries across several workers, with health and capacity-aware fallback. No project owner or built-in balancer is introduced. [PR #272](https://github.com/olup/porcupine/pull/272) · [Routing several workers](docs/reference/shared-deployment.md#route-several-workers)
- Hosted startup applies PostgreSQL native registry migration 15. The control schemas, standalone schemas, worker journals, analytical file layouts, and public SQL contract are unchanged. Stop the fleet and take a complete recovery point before upgrading; older binaries refuse the newer registry. [Upgrade from v0.35.0](docs/hosting.md#upgrade-from-v0350)

### OVH benchmark measurements

One five-minute measured run per configuration after one minute of warmup, on three workers limited to two vCPUs and 2 GiB of memory each, sharing PostgreSQL and S3. Both runs used capture and query rendezvous affinity and the same seed of 106.9 million events in 103 projects. The workload offered 3,000 events/s, two scheduled queries/s, and three eight-panel dashboard openings. The measured comparison is the matched branch base `fe1f03f` against candidate `264412b`. The later correction to trigger installation on replayed bookkeeping cutovers is not included in the measurements.

| Metric | Matched control | With #273 |
| --- | ---: | ---: |
| PostgreSQL top-level statements/s | 124.16 | 83.36 |
| Capture acknowledged by cutoff | 99.962% | 99.980% |
| Successful queries | 617/624 | 613/624 |
| Successful query p50 / p95 | 195.4 / 733.3 ms | 185.5 / 734.7 ms |
| Routed visibility p50 / p95 | 10.58 / 20.33 s | 8.11 / 16.10 s |
| Direct cross-worker visibility p50 / p95 | 8.28 / 30.56 s | 8.58 / 24.86 s |

PostgreSQL statement rate fell by 32.9%, but remained above the 30 statements/s target. Query success fell by four requests. Direct cross-worker p95 is the largest of six remote observations per run, not evidence of a general latency bound. The two values for capture measure acknowledgment by cutoff, not final retained event counts. These single paired runs are not throughput, recovery, or visibility guarantees.

## 0.35.0

- With durable admission, hosted direct flush trains seal newly selected journal batches in one SQLite transaction before transferring them to the writer. This reduces the time capture must wait for the queue lock. Whole requests, stable batch IDs, and acknowledgment after the journal commit are unchanged. [PR #265](https://github.com/olup/porcupine/pull/265)
- Train object uploads get at most two PUT attempts within the existing deadline on transient failures. If a conditional retry finds an object already at the reserved key, the worker verifies its exact bytes before accepting it. Exhausted transient failures defer the sealed batch for retry without imposing new admission backpressure. Existing queue limits still apply. Permanent or fenced failures retain their previous handling. [Hosted writer settings](docs/reference/shared-deployment.md#choose-the-hosted-live-writer)
- Hosted durable admission with the direct writer can opt in to `acceptance.adaptive_flush` or `PORCUPINE_ACCEPTANCE_ADAPTIVE_FLUSH`. After five seconds the worker checks charged queue occupancy, process CPU, and recent train duration. Spare capacity permits an early departure. Otherwise it uses the configured maximum interval, 30 seconds by default. The setting defaults to false. Ordinary warm direct trains still use two PostgreSQL exchanges. [Hosted flush settings](docs/reference/shared-deployment.md#tune-the-hosted-flush-timer)
- No migrations. The public SQL contract and stored formats are unchanged. Drain and restart the hosted fleet. [Upgrade from v0.34.0](docs/hosting.md#upgrade-from-v0340)

### OVH benchmark measurements

One five-minute measured run per configuration after one minute of warmup, on the same two-vCPU worker, separate PostgreSQL VM, and OVH S3. Each run started from the same seed of 106.9 million events in 103 projects. The normal workload offered 1,000 events/s across 100 projects, with two scheduled queries/s and dashboard traffic. The light workload offered 100 events/s across ten projects with the same query load. Candidate configurations used a one-minute maintenance interval and train tracing, unlike the fleet baseline.

| Normal workload metric | Before #265 | Grouped sealing and PUT retry, fixed timer | Adaptive timer |
| --- | ---: | ---: | ---: |
| Capture acknowledged by cutoff | 99.467% | 99.897% | 99.701% |
| Successful queries | 624/624 | 619/624 | 598/624 |
| Successful query p50 / p95 | 272 / 1,829 ms | 322 / 1,943 ms | 283 / 2,651 ms |
| Completed dashboards | 3/3 | 3/3 | 0/3 |
| Public query visibility p95 | 60.56 s | 38.36 s | 38.54 s |
| PostgreSQL top-level statements/s | 19.16 | 17.82 | 17.62 |

With the fixed timer, all 300,000 scheduled events were acknowledged by the end of drain, but 309 were late at the measurement cutoff. The 99.897% result fell nine events short of the 99.9% target. The adaptive normal run used the 30-second timer throughout and had more capture misses and query failures than the fixed-timer candidate.

| Light workload metric | Fixed timer | Adaptive timer |
| --- | ---: | ---: |
| Capture acknowledged by cutoff | 100% | 100% |
| Successful queries | 624/624 | 624/624 |
| Public query visibility p95 | 54.65 s | 26.37 s |
| Successful query p50 / p95 | 138 / 488 ms | 305 / 774 ms |
| PostgreSQL top-level statements/s | 14.26 | 18.33 |
| Growth in active data files | +201 | +515 |

All 150 traced ordinary direct train attempts used exactly two PostgreSQL exchanges. Fallbacks and more frequent metadata refreshes still add PostgreSQL work. Active data file counts grew in every candidate; this test does not establish long-term compaction stability. Adaptive departures are opt-in because earlier visibility under light load comes with more files and higher aggregate PostgreSQL traffic, and the normal-load run regressed. These are single runs, not throughput or visibility guarantees.

## 0.34.0

- Hosted workers share eligible concurrent SQL reads that are identical (same project, credential scope, effective limits, SQL, bindings, time range and published snapshot) and keep small successful results per snapshot in a bounded process-local cache. Every request is authorized and counted separately, keeps its own deadline and cancellation, and never sees a snapshot older than it would have pinned. Defaults: coalescing on, a 16 MiB result cache and 256 KiB per entry; both can be turned off. [PR #260](https://github.com/olup/porcupine/pull/260) · [Settings](docs/reference/configuration.md#hosted-query-result-reuse)
- Prometheus counts result reuse by outcome (`hit`, `miss`, `coalesced`, `evicted` and others) in `porcupine_hosted_query_result_cache_total`. [Metrics](docs/reference/observability.md)
- No migrations. The public SQL contract and standalone schemas are unchanged. Drain and restart the hosted fleet. [Upgrade from v0.33.1](docs/hosting.md#upgrade-from-v0331)

### OVH benchmark measurements

One ten-minute crowded-dashboard run per build on a two-vCPU worker with a 2 GiB cgroup limit, a separate PostgreSQL VM and OVH S3: five viewers opening the same eight-panel dashboards across five projects every 30 seconds, plus background queries (about 14 queries/s).

| Crowded dashboard metric | Before | v0.34.0 candidate |
| --- | ---: | ---: |
| Query success | 11.53% | 72.09% |
| Dashboard openings complete under 2 s | 0/500 | 280/500 |
| Successful query p50 / p95 | 355 / 2,153 ms | 56 / 577 ms |
| Worker CPU | | −7.6% |

The regular two-queries/s workload stayed within single-run noise (620 and 619 of 624 successful). Capture in these runs was limited on both builds by the issue fixed in v0.33.1. These are single runs, not throughput guarantees.

## 0.33.1

- Hosted flush trains keep committing on large catalogs. Live UUID pruning now deletes bounded candidates by tuple ID instead of joining the window table. After PostgreSQL refreshed its statistics, the earlier plan could trigger JIT compilation costing about 54 ms per project, so a 100-project train exceeded its five-second commit deadline and clients received retry responses. The bounded statement measured 0.231 ms. If you cannot upgrade immediately, set `jit = off` for the Porcupine database. [PR #262](https://github.com/olup/porcupine/pull/262)
- Compaction writes ZSTD-compressed Parquet with dictionaries only on low-cardinality columns. Flush trains keep their previous encoding because compressing on the capture path cost worker CPU. On a 100-million-event fixture, compacted event files fell from 221.9 to 109.6 bytes per event. [PR #256](https://github.com/olup/porcupine/pull/256) · [Parquet layout proposal](docs/design/parquet-layout.md)
- Hosted queries read compacted Parquet through cached column ranges in aligned 1 MiB blocks and stage small files whole. [PR #259](https://github.com/olup/porcupine/pull/259)
- No migrations. The public SQL contract and standalone schemas are unchanged. Drain and restart the hosted fleet. [Upgrade from v0.33.0](docs/hosting.md#upgrade-from-v0330)

### OVH benchmark measurements

Each arm ran once on a two-vCPU worker with a 2 GiB cgroup limit, a separate PostgreSQL VM and OVH S3, on a seed of 106.9 million events across 103 projects, including three large projects. Compaction was active.

| Workload | Before #262 | With #262 |
| --- | ---: | ---: |
| Silent capture acknowledged by cutoff | 33.00% | 99.925% |
| Capture under two scheduled queries/s | 67.38% | 99.757% |
| Train commits at the five-second deadline under queries | repeated | 0 |
| Successful query p50 under two queries/s | 223 ms | 223 ms |

On the largest 2-million-event project over 90 days, a cold daily trend that previously failed completed in 13.0 s through range reads, and its warm repeat took 0.82 s with no new S3 bytes. These are single runs, not throughput guarantees.

## 0.33.0

- Hosted interactive SQL, catalog, and profile queries use validated worker-owned file manifests and local Parquet by default when the Parquet cache is enabled. Once a manifest is ready, even a cold native query engine opens without a DuckLake attachment or PostgreSQL read. Concurrent first reads share hydration. Local commits update or refresh their manifest, and other workers reconcile at the live flush interval. Unsupported layouts and capacity limits fall back to DuckLake per project. Set `PORCUPINE_DUCKLAKE_QUERY_OWNED_METADATA=false` to use the DuckLake reader for every project. [Hosted query caches](docs/reference/shared-deployment.md#hosted-query-caches) · [PR #251](https://github.com/olup/porcupine/pull/251)
- Hosted authority refreshes prefill eligible project policies, legacy keys, and native service credentials. Service credentials retain their API or MCP audience. Signed credentials retain normal verification. PostgreSQL still grants new tenant permits and project activity tickets.
- Prometheus reports worker-owned manifest availability and view binding in query phase metrics, and counts DuckLake fallback attempts by reason. [Metrics](docs/reference/observability.md#read-the-dashboard)
- Shared PostgreSQL integration tests use explicit concurrency and connection budgets, and verify replay UUIDs before switching live writers. [PR #252](https://github.com/olup/porcupine/pull/252)
- The public SQL contract, storage schemas, and standalone defaults are unchanged. Drain and restart the hosted fleet. Mixed-version operation has not been verified. [Upgrade from v0.32.0](docs/hosting.md#upgrade-from-v0320)

### Paired OVH benchmark measurements

Each arm ran once on the same two-vCPU worker with a 2 GiB cgroup limit, a separate PostgreSQL VM, and OVH S3. Both arms verified a seed of 3.6 million events across 100 projects. After one minute of warm-up, the q2 workload offered 1,000 capture events/s and two scheduled queries/s for five minutes, with three additional eight-panel dashboard bursts. Query latencies cover successful scheduled requests. PostgreSQL statement rates include all measured worker activity.

| q2 metric | Main `675acf9` | Candidate `78a78ff` |
| --- | ---: | ---: |
| Query success | 535/624 | 614/624 |
| Query p50 | 985 ms | 442 ms |
| Query p95 | 3,748 ms | 2,293 ms |
| Dashboards under 2 s | 2/3 | 3/3 |
| Query HTTP 503s | 0 | 0 |
| PostgreSQL statements/s | 50.34 | 24.36 |
| Capture acknowledged by cutoff | 296,234/300,000 | 297,731/300,000 |

A separate ten-minute crowded dashboard run completed none of 500 dashboard openings on either build. The candidate returned zero scheduled query 503s but refused 3,800 of 4,300 queries with `worker_limited`. These are single paired runs, not throughput guarantees. [Measurement details](https://github.com/olup/porcupine/pull/251)

## 0.32.0

- Hosted workers reuse capture authority in memory and group ready projects into flush trains. The durable default remains 30 seconds, with early departures under queue pressure. In the focused PostgreSQL and S3 fixture, warm capture used zero PostgreSQL exchanges. Warm ordinary trains with one or two projects used two exchanges on one connection to reserve work before S3 uploads and publish the catalog, UUID index, checkpoint, and usage afterward. Cold catalogs, recovery, identity work, and live outputs can require extra exchanges. Durable capture still acknowledges the complete SQLite journal commit. [Hosted writer settings](docs/reference/shared-deployment.md#choose-the-hosted-live-writer) · [PR #244](https://github.com/olup/porcupine/pull/244)
- Hosted queries reuse validated DuckLake metadata at an unchanged catalog head and immutable Parquet files in private worker scratch space. The disk cache defaults to 2,048 MiB per worker. Workers can prepare DuckDB before admission, reuse tenant query permits and separate project activity tickets, and compact older small Parquet files during the daily sweep. The ordered funnel recipe scans events once. [Hosted query caches](docs/reference/shared-deployment.md#hosted-query-caches) · [PR #247](https://github.com/olup/porcupine/pull/247)
- Hosted capture and interactive query authority use PostgreSQL notifications and version checks. Workers stop new admission if they detect a listener disconnect or the last successful check reaches 33 seconds old. Queued queries recheck authority before dispatch and preserve API and MCP scopes. Hosted query usage is published in batches. A worker crash can lose up to 256 unpublished query counts per worker, plus unobserved execution time. [Hosted query admission](docs/reference/shared-deployment.md#hosted-query-admission) · [Usage accounting](docs/reference/usage.md#understand-the-numbers)
- Prometheus reports flush train departures, hosted query phase durations, and warm, cold, evicted, and preopened engine counts. [Metrics](docs/reference/observability.md#read-the-dashboard)
- Hosted startup applies PostgreSQL control migrations 35 through 40 and native registry migration 14. The public SQL contract and standalone schemas are unchanged. Drain and stop the hosted fleet before upgrading. [Upgrade from v0.31.1](docs/hosting.md#upgrade-from-v0311)

### OVH benchmark measurements

Each row is one five-minute scored window after one minute of warm-up. The durable hosted worker ran on an OVH d2-4 VM with two vCPUs and a 2 GiB container limit, with PostgreSQL on a separate VM and Parquet on OVH S3. The generator offered 1,000 events/s across 100 projects. Capture counts durable HTTP acknowledgments by cutoff. PostgreSQL rates cover the whole database over the actual statement snapshot intervals. The mixed workload added two queries per second and three eight-panel dashboard bursts. The measured integration revision `d234932` has the same Git tree as the merged code revision `7bd345f`. [Capture evidence](https://github.com/olup/porcupine/pull/244) · [Mixed workload evidence](https://github.com/olup/porcupine/pull/247)

| Workload and revision | Capture by cutoff | PostgreSQL statements/s | Successful queries | Successful p50 / p95 | Dashboards under 2 s |
| --- | ---: | ---: | ---: | ---: | ---: |
| Silent capture, `5ace119` | 299,899/300,000 (99.966%) | 9.34 | | | |
| Silent capture, `d234932` | 299,758/300,000 (99.919%) | 11.04 | | | |
| Mixed, `aa38f65` | 299,899/300,000 (99.966%) | 54.90 | 624/624 | 313 / 2,026 ms | 3/3 |
| Mixed, `d234932` | 298,920/300,000 (99.640%) | 43.48 | 598/624 | 499 / 2,749 ms | 1/3 |

Both silent windows used a 30-second timer and sent zero queries or visibility probes during measurement. After draining, the project sweep confirmed visibility in 100/100 projects on `5ace119` and in 69/100 on `d234932`. The other 31 probes received HTTP 429 `worker_limited`, leaving visibility undetermined. All three mixed-workload dashboards on `d234932` returned every panel. Its setup left 476 event files versus 251 on `aa38f65`, which limits attribution of the query latency difference.

## 0.31.1

- Historical PostHog import parsing avoids repeatedly decoding and encoding properties that have already passed validation. Duplicate-key rejection, numeric precision, privacy scrubbing, event and person output, and batch boundaries are preserved. In a local parser-and-batch comparison on one fixed 128 MiB source sample, processing time fell from 10.82 s to 7.24 s and allocated bytes fell by 59.9%; this does not measure end-to-end import throughput.
- No migrations, import protocol changes or public SQL contract changes. [Upgrade from v0.31.0](docs/hosting.md#upgrade-from-v0310)

## 0.31.0

- Historical imports now upload immutable compressed source blocks and submit a durable background job. `porcupine import --wait uploaded` returns after the source is stored and queued; processing continues after the client exits and resumes from a durable cursor after a worker restart. The default `--wait delivered` waits for analytical visibility. Upload, processing, acceptance and delivery progress are reported separately. Source upload never counts as event acceptance. [Import history](docs/imports.md)
- The import API replaces the previous upload protocol with checksummed block upload, manifest submission, status, cancellation and bounded execution authorization. Install the matching CLI; `--no-wait` is replaced by the explicit wait stages. Native credentials are rechecked for each processing batch, and external human tokens grant finite authority for the exact submitted job. Sources use durable local storage in standalone mode or shared S3 in hosted mode, with tracked cleanup and restore holds. [HTTP protocol](docs/reference/posthog-import.md)
- A historical import can initialize a fresh hosted project without a preliminary live event. Original event timestamps and producer IDs are preserved, and historical imports do not trigger live pipeline outputs. (#242)
- Historical native batches prefetch event heads and identity state, apply identity changes in source order, and write final profile and link changes in bulk. The final nonempty batch can complete its file in the same commit, while retained native proofs remain replayable.
- Hosted maintenance reserves one private engine budget without also leasing an unused resident engine. Compaction and cleanup failures log bounded error categories without exposing database messages or event values.
- Startup applies SQLite journal migration 14 and local control migration 15 in standalone mode, or PostgreSQL control migration 34 and hosted native registry migration 13. Existing accepted events and completed import records remain; unfinished old uploads require reupload with the new CLI. The public SQL contract is unchanged. Drain and stop older workers before upgrading. [Upgrade from v0.30.1](docs/hosting.md#upgrade-from-v0301)

## 0.30.1

- Historical import chunks batch accepted events into canonical event and identity writes instead of inserting each row separately. This avoids one small Parquet file per row in each table while preserving atomic chunk commits, stable IDs, UUID deduplication and replay recovery.
- Hosted workers automatically reopen a quarantined project's query engine after stalled scopes return and their reservations clear. Affected queries receive `503 analytics_engine_unhealthy` with `Retry-After` during recovery. Workers stay ready for capture and other projects, and watchdog logs report the query phase and engine ID. [Hosted query supervision](docs/reference/shared-deployment.md#native-timeouts-and-worker-supervision)
- Workers verify installed DuckDB extensions at startup. Engine opens reuse the installed files when their device, inode, size, and modification time match. A changed or missing file triggers signed loading. In-place edits that preserve size and modification time pass this check. Production container images store the extensions on a read-only filesystem. [Resident project engines](docs/reference/shared-deployment.md#resident-project-engines)

- No migrations or SQL contract changes. [Upgrade from v0.30.0](docs/hosting.md#upgrade-from-v0300)

## 0.30.0

- Hosted workers budget memory against the smallest finite Linux memory cgroup limit they can read, or 2 GiB when none is visible. Project engines and private maintenance engines share half of that limit. An opening or leased engine counts at its `ducklake.memory_mb` plus 16 MiB, and an idle engine counts at its last reported DuckDB memory use, including cached Parquet blocks. When the total would exceed the share, or cgroup usage excluding inactive file pages reaches 80% of the limit, the worker closes idle engines in least-recently-used order. If active work still holds the budget, queries return HTTP 429 with `worker_limited` and live flushes retry. `ducklake.memory_mb` and `ducklake.max_open_projects` remain upper bounds. This replaces the hosted cache limit of four times `memory_mb`; standalone keeps that limit. (#236) [Worker memory budget](docs/reference/shared-deployment.md#worker-memory-budget)
- Hosted workers set a Go runtime soft memory limit at 30% of the worker limit, or keep a lower `GOMEMLIMIT`. Within it, live admission caps `queue.max_bytes` at one-eighth of the worker limit, and direct flushes and compaction share staged Parquet buffers up to one-sixteenth. A direct flush that cannot get buffer space retries later with the same batch. (#236) [Hosted worker memory](docs/reference/configuration.md#hosted-worker-memory)
- Hosted direct compaction sizes its preparation workers and per-unit input limits from the Go space left outside the admission and staging limits. A 2 GiB worker prepares up to two compactions at once. (#236) [Worker memory budget](docs/reference/shared-deployment.md#worker-memory-budget)
- Hosted direct PUTs start the object-request timeout, `ducklake.s3.request_timeout_seconds` (5 seconds by default), after getting one of 64 worker-wide upload slots, within the group deadline. A slow PUT no longer invalidates a successful peer upload or sends its batch to DuckDB split recovery. The sealed batch retries with its original ID. (#236) [Analytical S3 timeouts](docs/reference/ducklake-s3.md)
- No migrations. [Upgrade from v0.29.0](docs/hosting.md#upgrade-from-v0290)

## 0.29.0

- Hosted workers default to the direct live writer. Set `acceptance.live_writer` or `PORCUPINE_HOSTED_LIVE_WRITER` to `duckdb` to keep the previous writer. A project whose catalog is encrypted or otherwise ineligible falls back to DuckDB for its live flushes; the worker logs the reason and increments `porcupine_direct_live_fallbacks_total{reason}`. The direct writer deduplicates UUIDs within a 48-hour arrival window by default. `config check` reports the effective writer. (#232) [Choose the hosted live writer](docs/reference/shared-deployment.md#choose-the-hosted-live-writer)
- Hosted capture queues short bursts. Each worker processes up to 32 capture requests at a time, and up to 64 more can wait up to 350 ms for a slot before the worker returns HTTP 503 with `Retry-After: 1`. The handler reads a request body only after it gets a slot. Durable workers still acknowledge after SQLite commits the complete request. (#232) [Live ingestion](docs/reference/shared-deployment.md#live-ingestion-and-delivery)
- The direct writer authorizes a group's Parquet uploads in one PostgreSQL statement, runs up to 64 uploads in parallel, and settles them in one statement. The hosted writer guard, commit proofs and cumulative usage move to PostgreSQL and update in the DuckLake snapshot transaction, so an ordinary single-month flush writes only event and head files. Identity files are written only when a profile, link or import ownership changes. (#227)
- Hosted capture checks project policy with one PostgreSQL query per request instead of three and builds PostHog context from the already decoded properties, which reduces allocations. (#230)
- Hosted compaction merges compatible event and head Parquet files in Go. The first tier combines up to 16 flush files, or as few as two once the oldest is 10 minutes old; the second tier combines up to seven first-tier outputs. Replacements share the live writer's upload ledger and are installed in one PostgreSQL transaction with a savepoint per project. DuckDB still handles files with deletes and history cleanup. (#229) [Hosted compaction](docs/reference/ducklake-cleanup.md#hosted-profile)
- The direct writer's UUID index uses a numeric key per source, project and stream and inserts unseen UUIDs in a batch. When the writer skips a project because another session holds its write lock, durable admission stays open and the original sealed batch retries with its stable ID. (#231)
- Hosted maintenance checks PostgreSQL catalog metadata before opening a DuckDB engine. Upload reconciliation, UUID pruning and cleanup bookkeeping run without one, so a project with no snapshot expiry, file deletion or DuckDB compaction due opens no engine. Project creation commits the four initial hosted tables in the catalog identity transaction. (#233)
- Hosted startup advances the PostgreSQL native registry to version 12 (steps 8 to 12). Each existing hosted project copies its writer guard and proof history into PostgreSQL once. v0.28.0 refuses the new registry, so drain all earlier workers before upgrading. Standalone applies no migrations. [Upgrade from v0.28.0](docs/hosting.md#upgrade-from-v0280)

## 0.28.0

- Hosted workers run up to 8 live flushes by default instead of 4. Set `acceptance.flush_concurrency` or `PORCUPINE_HOSTED_FLUSH_CONCURRENCY` from 1 through 16. Each flush seals whole requests up to 4,096 rows, 1,000 identity commands and 5 MiB, and inserts event rows through a typed DuckDB appender. A live flush reserves one query slot, and new readers queue for up to 2 seconds. Durable admission now defaults to a 30-second flush timer. Buffered admission keeps 2 seconds. (#215, #216, #217, #219, #221) [Hosted flush settings](docs/reference/shared-deployment.md#size-hosted-flush-concurrency)
- A hosted flush that times out keeps its batch ID. It splits the batch only after recovery proves that the batch did not commit. This path is covered by local fault-injection tests. (#216)
- Hosted compaction merges files below 4 MiB and runs again on the next tick after a productive pass. It works in units of at most 32 files and yields to a waiting live flush after its first unit. (#218, #220) [Hosted compaction](docs/reference/ducklake-cleanup.md#hosted-profile)
- Hosted workers keep up to 64 project engines resident by default, with 256 MiB and one thread each. With S3 storage and more than four resident engines allowed, the worker closes the idle engine with the largest file cache while the reported caches exceed four times `memory_mb` in total, 1 GiB at the defaults. Explicit settings still apply, and standalone defaults are unchanged. (#219, #226) [Resident project engines](docs/reference/shared-deployment.md#resident-project-engines)
- Hosted operators can opt in to a direct live writer with `acceptance.live_writer` or `PORCUPINE_HOSTED_LIVE_WRITER` set to `direct`. It commits groups of up to 16 projects in one PostgreSQL catalog transaction and writes Parquet directly. It supports only unencrypted DuckLake 1.1 catalogs and is still under validation. DuckDB remains the default writer. (#222, #224, #225) [Choose the hosted live writer](docs/reference/shared-deployment.md#choose-the-hosted-live-writer)
- Updated `github.com/andybalholm/brotli` to v1.2.7 and `google.golang.org/grpc` to v1.83.1 for GO-2026-6888, GO-2026-6348 and GO-2026-6061. (#223)
- Hosted startup applies PostgreSQL native registry migration 7, whichever live writer is selected. Standalone applies no migrations. [Upgrade from v0.27.1](docs/hosting.md#upgrade-from-v0271)

## 0.27.1

- Hosted live commits write identity changes once per batch instead of once per `$identify` or `$set`. A flush with many identity commands creates one Parquet object per identity table rather than one per command. On a 2-vCPU, 4-GB worker with durable admission and a 10-second flush interval, this sustained 1,000 events/s in a 6-minute test with every event delivered. The previous release could stop committing at that rate. At 175 events/s, it used 75% less CPU and 88% fewer S3 requests per event. (#213) [Hosted flush settings](docs/reference/shared-deployment.md)
- Standalone durable acceptance and imports prepare their SQLite statements once, which speeds up accepting batches of events. (#212)
- No migrations. [Upgrade from v0.27.0](docs/hosting.md#upgrade-from-v0270)

## 0.27.0

- Manage project feature flags through HTTP, CLI, and MCP. PostHog JS and Porcupine JS share an evaluation endpoint for classic percentage rollouts, property rules, variants, and JSON payloads. Workers cache rules by revision. [Feature flags](docs/feature-flags.md)
- Startup applies SQLite control migration 14 or PostgreSQL control migration 33. [Upgrade from v0.26.0](docs/hosting.md#upgrade-from-v0260)

## 0.26.0

- Preview and apply SQL-computed event property corrections by project through HTTP, CLI, or MCP. Save rollback data to undo a batch while its revisions are current. DuckDB queries also allow `json_merge_patch`. [SQL property corrections](docs/events.md#correct-event-properties-with-sql)
- Startup applies SQLite journal migration 13 or PostgreSQL control migration 32. [Upgrade from v0.25.0](docs/hosting.md#upgrade-from-v0250)

## 0.25.0

- Hosted workers can acknowledge live ingestion after committing to a dedicated persistent SQLite journal. Each worker replays pending batches after restart and keeps the published DuckLake result idempotent. [Hosted durable admission](https://github.com/olup/porcupine/blob/v0.25.0/docs/reference/shared-deployment.md#durable-admission)

The shared PostgreSQL and standalone SQLite schemas are unchanged. Workers create a local journal when operators enable hosted durable admission. [Upgrade from v0.24.0](https://github.com/olup/porcupine/blob/v0.25.0/docs/hosting.md#upgrade-from-v0240)

## 0.24.0

- Teams can acknowledge, mute, resolve, and reopen project error issues through HTTP, CLI, or MCP. Link up to 32 fingerprints to share triage state across builds. A delivered exception that occurs and arrives after resolution marks the issue as seen again on a subsequent read. (#207) [Triage an issue](https://github.com/olup/porcupine/blob/v0.24.0/docs/error-tracking.md#triage-an-issue)
- Tenant usage reports count accepted exceptions within the monthly event total. Operators can set a separate exception allowance. Standalone enforces it during durable acceptance. Hosted workers can overshoot it while usage is buffered or unpublished. Exception counts start at upgrade, so the first UTC month can be partial. (#207) [Tenant ingestion limits](https://github.com/olup/porcupine/blob/v0.24.0/docs/reference/tenants.md#monthly-ingestion-allowance)
- The browser SDK batches exceptions separately from analytics events. An exception-only quota response pauses the exception queue while analytics can continue. (#207) [Browser SDK delivery](https://github.com/olup/porcupine/blob/v0.24.0/sdk/browser/README.md#capture-an-event)

Startup applies SQLite journal migration 12 and control migrations 12 and 13 in standalone mode, or PostgreSQL control migrations 30 and 31 in hosted mode. Drain and stop the deployment, then take a complete recovery point before upgrading. [Upgrade from v0.23.0](https://github.com/olup/porcupine/blob/v0.24.0/docs/hosting.md#upgrade-from-v0230)

## 0.23.0

- The browser SDK can capture uncaught exceptions and unhandled promise rejections with `capture_exceptions`, and applications can report handled errors with `captureException`. Upload private source maps from CI with `porcupine upload-source-maps` to resolve stack frames for a build. The CLI strips embedded source text before uploading. (#203) [Capture exceptions and upload maps](https://github.com/olup/porcupine/blob/v0.23.0/docs/error-tracking.md)
- List and search project error groups through HTTP, CLI, or MCP. Group details include occurrence IDs and a UTC timeline with hourly buckets for ranges up to 48 hours and daily buckets for longer ranges. (#204) [Explore error groups](https://github.com/olup/porcupine/blob/v0.23.0/docs/error-tracking.md#explore-error-groups)

Startup applies SQLite control migration 11 in standalone mode and PostgreSQL control migration 29 in hosted mode. Drain and stop the deployment, then take a complete recovery point before upgrading. [Upgrade from v0.22.0](https://github.com/olup/porcupine/blob/v0.23.0/docs/hosting.md#upgrade-from-v0220)

## 0.22.0

- Recorded the first versioned public SQL contract for the `events` columns and DuckDB types, function allowlist, and SQL features. Schema discovery no longer lists the unavailable entries `exp2`, `->`, `~~_escape`, and `!~~_escape`. `LIKE ... ESCAPE` and `NOT LIKE ... ESCAPE` are supported. (#200) [SQL stability](https://github.com/olup/porcupine/blob/v0.22.0/docs/reference/analytics.md#sql-stability)
- The public SQL view drops the `events.event_id` alias. Use `events.id` in queries, exports, and deletion predicates. Ingestion receipts still use `event_id`. Schema discovery drops `limits.max_execution_seconds`. Use `limits.max_execution_ms` for the query deadline. (#201)
- Builtin OAuth removes `oauth.allow_legacy_keys` and `PORCUPINE_OAUTH_ALLOW_LEGACY_KEYS`. Use OAuth access tokens or native service keys for API and MCP access. With OAuth enabled, `create-access-key` issues only single-project ingestion keys. (#201) [OAuth configuration](https://github.com/olup/porcupine/blob/v0.22.0/docs/reference/oauth.md#operator-configuration)
- Offline native restore requires the original analytical storage identity and numbered SQLite schemas. Supply `auth_mode` in direct restore requests when the destination configuration leaves it unset. (#201) [Offline recovery](https://github.com/olup/porcupine/blob/v0.22.0/docs/reference/native-backup-recovery.md)
- Removed legacy documentation redirects and anchors. API discovery links to the canonical native event contract. (#201) [Native event contract](https://github.com/olup/porcupine/blob/v0.22.0/docs/reference/native-event-contract.md)

v0.22.0 uses the v0.21.0 storage schemas. [Upgrade from v0.21.0](https://github.com/olup/porcupine/blob/v0.22.0/docs/hosting.md#upgrade-from-v0210)

## 0.21.0

- The first Porcupine browser SDK release includes an npm-installable tarball, a standalone script, and its subresource integrity value. The SDK captures events without cookies or browser storage. Call `initCloud` to send events to `https://api.getporcupine.eu`, or use `init` with your self-hosted URL. (#196, #198) [Install the browser SDK](https://github.com/olup/porcupine/blob/v0.21.0/sdk/browser/README.md#install-from-a-release)
- Cross-origin capture responses expose `Retry-After` to scripts on allowed origins. (#196)
- The ingestion guide has setup instructions for Porcupine JS, PostHog JS, and the Segment Node SDK. (#197) [Choose an event input](https://github.com/olup/porcupine/blob/v0.21.0/docs/collect-events.md)
- `porcupine-image-digest.txt` contains the image index digest for the tested Linux `amd64` and `arm64` images. (#195) [Release downloads](https://github.com/olup/porcupine/releases/tag/v0.21.0)

v0.21.0 uses the v0.20.0 storage schemas. [Upgrade from v0.20.0](https://github.com/olup/porcupine/blob/v0.21.0/docs/hosting.md#upgrade-from-v0200)

## 0.20.0

- Preview and confirm project-scoped event deletion with a SQL predicate over projected events. HTTP, CLI, and MCP support up to 1,000 matches per request and require both `events:read` and `events:delete`. After confirmation, poll the deletion status while tombstones are applied. (#192) [Delete events matching a query](https://github.com/olup/porcupine/blob/v0.20.0/docs/events.md#delete-events-matching-a-query)
- New standalone and hosted analytical stores can opt in to DuckLake Parquet encryption through `ducklake.encrypted`. The catalog holds the keys for the data and delete files in local storage or S3. Existing stores keep their plaintext mode. (#193) [Configure Parquet encryption](https://github.com/olup/porcupine/blob/v0.20.0/docs/reference/configuration.md#ducklake-parquet-encryption)

Startup applies storage migrations in both profiles. Drain and stop the deployment, then take a complete recovery point before upgrading. [Upgrade from v0.19.6](https://github.com/olup/porcupine/blob/v0.20.0/docs/hosting.md#upgrade-from-v0196)

## 0.19.6

- Hosted writers shorten PostgreSQL TCP keepalives on connections that hold project write locks. On Linux they also cap the TCP user timeout. A replacement writer can take over once PostgreSQL detects the lost connection, releases the lock, and the replacement advances the DuckLake write fence. (#186)
- Hosted live flushes check all event UUIDs in a single DuckLake query. Deleted event IDs still count as duplicates. (#188)
- Prometheus metrics break down hosted flushes, time spent holding project write locks, DuckLake commit phases, and time spent waiting for shared PostgreSQL admission. (#187, #189) [Monitor flushes and queries](https://github.com/olup/porcupine/blob/v0.19.6/docs/reference/observability.md#read-the-dashboard)
- Consolidated pipeline credential lookup, hosted webhook preparation and staging, and standalone SQLite receipt handling in their respective internal packages. (#182, #183, #184, #185)
- The refreshed landing page shows an MCP example and PostHog SDK setup. It shares its base styling with the documentation. (#190)

v0.19.6 uses the v0.19.5 storage schemas. [Upgrade from v0.19.5](https://github.com/olup/porcupine/blob/v0.19.6/docs/hosting.md#upgrade-from-v0195)

## 0.19.5

- The CLI and agent guides explain how to find missing or stale event and property descriptions and confirm descriptions that still apply. (#178) [Review catalog documentation](https://github.com/olup/porcupine/blob/v0.19.5/docs/reference/event-discovery.md#review-catalog-documentation)
- Event catalog refresh, summary storage, and description handling now live in the same internal package. (#179, #180)

v0.19.5 uses the v0.19.4 storage schemas. [Upgrade from v0.19.4](https://github.com/olup/porcupine/blob/v0.19.5/docs/hosting.md#upgrade-from-v0194)

## 0.19.4

- Event-name catalogs can reuse a project summary. The first refresh builds it. Later refreshes read only new events when DuckLake can verify the changes. Use `refresh-event-catalog` to check for updates before the next scheduled refresh. Event profiles and property samples still read DuckLake on demand. (#176) [Refresh the event list](https://github.com/olup/porcupine/blob/v0.19.4/docs/reference/event-discovery.md#refresh-the-event-list)
- Catalog and event profile results report whether custom event and property descriptions are missing, current, or stale. Project editors can confirm a stale description that still matches the stored text. (#176) [Review catalog documentation](https://github.com/olup/porcupine/blob/v0.19.4/docs/reference/event-discovery.md#review-catalog-documentation)

Startup applies SQLite control migration 10 in standalone mode and PostgreSQL control migration 27 in hosted mode. Take a complete recovery point before upgrading. [Upgrade from v0.19.3](https://github.com/olup/porcupine/blob/v0.19.4/docs/hosting.md#upgrade-from-v0193)

## 0.19.3

- Standalone instances can enforce per-project limits on pending events and payload bytes when admitting live capture. Each limit is optional and defaults to zero. If one project reaches its limit, other projects can still accept work while instance capacity is available. (#169) [Queue limits](https://github.com/olup/porcupine/blob/v0.19.3/docs/reference/reliability.md#acceptance-and-queue-limits)
- Standalone DuckLake delivery wakes when new work commits to the SQLite journal and checks the journal less often while idle. (#168)
- Standalone DuckLake skips scheduled compaction passes for idle project engines after pending work clears. (#162)
- Hosted deployments can set `acceptance.flush_interval` between `1s` and `30s`. The default is `2s`. A longer interval can reduce S3 requests at the cost of later query visibility and more time in which a worker crash can lose accepted events. (#171) [Hosted flush timer](https://github.com/olup/porcupine/blob/v0.19.3/docs/reference/shared-deployment.md#tune-the-hosted-flush-timer)
- Hosted DuckLake maintenance checks for due cleanup or compaction before opening a claim transaction. (#172)
- Hosted webhook workers back off when no webhook destination is active and wake locally after committed output publication. (#170)
- Hosted scheduled S3 output and cleanup workers poll less often when no active schedule or unfinished cleanup needs attention. (#173)
- Browser capture origin restrictions apply to legacy PostHog capture subpaths. (#163)
- The hosting and recovery guides now cover hosted setup, worker drains, and coordinated PostgreSQL and S3 recovery. (#164) [Hosted runbook](https://github.com/olup/porcupine/blob/v0.19.3/docs/reference/shared-deployment.md)

In a test with two warmed hosted workers, 24 idle projects, and no active pipelines, three 30-second windows averaged 238 PostgreSQL statements per minute across both workers and recorded zero S3 requests. [Measurement](https://github.com/olup/porcupine/actions/runs/44727564181/job/136258738791)

Standalone startup migrates the SQLite journal to version 10. Back up all standalone storage together before upgrading so you can restore it if you need to downgrade. [Upgrade from v0.19.2](https://github.com/olup/porcupine/blob/v0.19.3/docs/hosting.md#upgrade-from-v0192)

## 0.19.2

- Interactive event queries and snapshot exports can skip DuckLake identity joins when the SQL does not need person data. Event profile activity and hosted recent-event lists read event rows directly. (#156)
- Live PostHog, native, and Segment endpoints accept Base64 form bodies. With page-leave capture and request batching enabled, `posthog-js` can deliver `$pageleave` and pending events through `sendBeacon`. (#157) [PostHog compatibility](https://github.com/olup/porcupine/blob/v0.19.2/docs/reference/compatibility.md#test-coverage-and-limitations)
- Live PostHog, native, and Segment capture store occurrence times in UTC and can correct clock skew using client clock hints. Historical imports preserve source occurrence times. (#158) [Event timestamps](https://github.com/olup/porcupine/blob/v0.19.2/docs/reference/compatibility.md#event-timestamps)
- Set `geoip_database` to a local MMDB file to add a country code to eligible live PostHog, native, and Segment events. Requests need a mixed project's public capture key and an HTTP or HTTPS origin. The lookup adds only `context.geoip.country_code` and discards the lookup address. (#159) [Country lookup](https://github.com/olup/porcupine/blob/v0.19.2/docs/data-and-identity.md#optional-country-lookup)

v0.19.2 uses the v0.19.1 storage schemas. [Upgrade from v0.19.1](https://github.com/olup/porcupine/blob/v0.19.2/docs/hosting.md#upgrade-from-v0191)

## 0.19.1

- Event catalogs and profiles now select event IDs before reading occurrence details and sample payloads from DuckLake. Catalog counts still cover the full delivered history. (#154)

v0.19.1 uses the v0.19.0 storage schemas. [Upgrade from v0.19.0](https://github.com/olup/porcupine/blob/v0.19.1/docs/hosting.md#upgrade-from-v0190)

## 0.19.0

- Interactive event queries accept an optional `time_range` through HTTP, CLI, and MCP. The range applies to every `events` reference and includes `from` while excluding `to`. Both bounds are RFC3339 occurrence timestamps. (#152) [Query reference](https://github.com/olup/porcupine/blob/v0.19.0/docs/reference/analytics.md#sql-request-and-result)
- Creating OAuth clients and general access keys now requires an instance administrator. Tenant administrators with `management:write` and `events:write` can still issue single-project ingestion keys for their tenant and use team service accounts for private access. (#149)
- A failed scheduled hosted recovery attempt delays the next attempt for that project by 30 seconds across workers. A new recovery signal clears the delay. (#145)
- Hosted workers verify newly appended DuckLake commit proofs when they can reuse a prior audit. New live batch IDs let DuckLake skip older proof files during lookup, and existing proofs remain readable. (#147, #150)
- Shared output writing and scheduled pipeline operations across storage profiles. Removed the superseded hosted webhook claim path. (#146, #151)
- Documented browser ingestion key limits and how to replace a key. (#148)

Stop the deployment and take a recovery point before upgrading. Hosted startup applies PostgreSQL control migration 26. Review credential provisioning automation before cutover. [Upgrade from v0.18.0](https://github.com/olup/porcupine/blob/v0.19.0/docs/hosting.md#upgrade-from-v0180)

## 0.18.0

- Mixed projects can use a retrievable browser key scoped to event capture. Tenant administrators can provision one for existing mixed projects. Existing ingestion keys continue to work.
- Hosted workers retain accepted events in memory while retrying a quarantined project. Shared quarantine blocks new ingestion for that project across workers until recovery or a flush succeeds. (#141)
- Hosted recovery discovers unpublished live reservations directly, avoiding an extra reconciliation pass after normal flushes. (#142)
- Native, PostHog, and Segment capture now allow cross-origin browser requests when `allowed_origins` is missing or empty. Set an explicit list to restrict origins. Use `server_only` projects to require private API credentials for capture. (#143)
- The CLI connects to Porcupine Cloud by default. Set `PORCUPINE_URL` or pass `--url` for a self-hosted instance. (#139)
- Shortened the onboarding, hosting, and recovery guides. (#140)

Stop the deployment and take a recovery point before upgrading. Follow the [v0.17.0 upgrade steps](https://github.com/olup/porcupine/blob/v0.18.0/docs/hosting.md#upgrade-from-v0170).

## 0.17.0

- Hosted recovery looks for pending work in PostgreSQL before opening DuckLake. Idle projects no longer create recovery snapshots or write Parquet objects. The upgrade seeds recovery for existing effect streams once. (#136)
- Hosted webhook output limits can split a flush at request boundaries. If a single request still exceeds a permanent output limit, Porcupine keeps its events and reports the refused webhook outputs. (#134)
- On loss of the PostgreSQL incarnation lease, hosted workers cancel writes, keep their in-memory events, and resume under a new lease. Readiness stays down while the worker lacks a valid lease. (#137)
- A hosted project that repeatedly fails with the same deterministic error is quarantined on the worker. The worker reports the discarded buffered copies and rejects new requests for that project while other projects can continue. (#135)
- Team service accounts and their API or MCP keys are bound to a single project. Older team credentials with multiple projects require replacements. (#133)

Follow the [v0.16.0 upgrade steps](https://github.com/olup/porcupine/blob/v0.17.0/docs/hosting.md#upgrade-from-v0160) and back up hosted control storage before the recovery queue migration.

## 0.16.0

- Added a private, opt-in Prometheus listener for each server process and a Grafana operator dashboard. They report ingestion, queue pressure, flushes, HTTP and MCP activity, and interactive query timing. Server logs use JSON on stderr. (#118)
- Added `porcupine visibility-probe` to measure the time from capture acknowledgment to the first SQL result containing a synthetic event. Run it once or scrape its metrics in periodic mode. (#118) [Monitoring guide](https://github.com/olup/porcupine/blob/v0.16.0/docs/reference/observability.md)
- Moved hosted live buffering and interactive query execution into dedicated packages. Exports and scheduled queries share the worker capacity gate with interactive queries. Standalone still acknowledges after the SQLite commit. Hosted acknowledges bounded worker memory admission, so a crash or incomplete drain can lose acknowledged events before a flush commits. (#122, #123)
- Added coverage for export jobs waiting on delivery and worker capacity, interactive queries and capture during an export, and reclamation of activity from expired hosted workers. (#119, #120, #124)
- Hosted startup now shares one PostgreSQL pipeline effects handler between ingestion flushes and pipeline jobs. It configures webhook delivery and import checkpoints when workers start. (#129, #130)
- Combined the query and export guide, clarified hosting and storage choices, and updated the architecture package map. (#121, #125)
- Made interactive query reservation cleanup release resources once and preserve the first result across repeated calls. (#127)
- Classified missing bootstrap tokens and incomplete restores by the underlying error in startup logs and metrics. (#131)

v0.16.0 reuses v0.15.1 storage without a schema migration. Stop and back up the deployment before upgrading. The [hosting guide](https://github.com/olup/porcupine/blob/v0.16.0/docs/hosting.md#upgrade-from-v0151) also covers the v0.15.0 migrations and the fresh-storage move from v0.14.0.

## 0.15.1

- Hosted shutdown starts draining accepted live events before waiting on canceled analytical calls. Flush failures apply backpressure to the affected project. Hosted output capacity is scoped to tenants and projects. (#100, #104, #105)
- Hosted maintenance reclaims obsolete DuckLake history under the write fence and recovery policy. Worker incarnation leases let deletion reclaim activity left by crashed workers. Both profiles delete operator-issued credentials owned by the deleted tenant. (#102, #103, #111)
- Hosted usage samples current Parquet bytes and marks queries lost after five minutes without an observation. External authentication accepts more provider JWKS formats and can use cached keys during a failed refresh. (#101, #106)
- A clean hosted live flush commits in one DuckLake snapshot. Fresh webhook payloads skip immediate S3 body read-back. Recovery still verifies stored bodies. (#107, #108)
- Hosted output publication reuses the reservation recorded before upload. The final deletion check releases PostgreSQL tenant and project locks before the native commit, so query admission can proceed while the commit is in flight. The project coordinator defaults to a five-second acquisition deadline. (#112, #114)
- Hosted live ingestion checks the monthly quota at admission. Already admitted batches can finish after the budget changes. (#113)
- Added a repeatable hosted flush benchmark, consolidated the hosted architecture guide, and fixed the hosted status privacy test race. (#109, #110, #115)

[Upgrade from v0.15.0](https://github.com/olup/porcupine/blob/v0.15.1/docs/hosting.md#upgrade-from-v0150) using the existing storage and a stopped, backed-up deployment. Moving from v0.14.0 [requires fresh storage](https://github.com/olup/porcupine/blob/v0.15.1/docs/hosting.md#move-from-v0140). Hosted live ingestion still acknowledges worker memory admission and can lose acknowledged events before a flush commits. Verify the recovery floor before enabling hosted file reclamation.

## 0.15.0

- Retry bounded native transaction conflicts between local projection and inline-data maintenance without serializing the default maintenance path. Cancellation, validation errors and allocation recovery keep their separate handling.
- Shared interactive queries renew execution-scoped reservations until the native call returns. Unresponsive or uncertain calls quarantine the affected project's interactive engine and degrade readiness instead of terminating the worker. Automatic reservation expiry accepts possible physical concurrency overshoot during a control-network partition.
- Tenants with team administrators, project-scoped memberships, monthly ingestion allowances, and configurable interactive query concurrency, timeout, row, and byte limits.
- Separate SQLite control and ingestion databases in standalone mode.
- Email OTP and optional trusted Google/OIDC sign-in for invited humans, with operator identity recovery and revocation of previous interactive grants.
- Read-only MCP tools `porcupine_schema` and `porcupine_query`.
- Project editors can document exact event names and top-level property keys. Catalog readers see the description, last editor ID, and edit time alongside observed data.
- Removed inert `use_cache` input and obsolete result-cache/scan-limit fields. `use_cache` is now rejected. This is a breaking API change.
- Versioned operational database schemas. Startup refuses newer and unknown databases before changing them.
- Faster local checks and parallel test execution, with complete race/integration suites retained for validation.
- DuckLake engine extracted into `internal/lake`. Canonical event types, live input normalization, historical parsing, webhook/row delivery, and S3 client construction have separate modules while durable transaction ownership stays in the service.
- SQLite-journal deployments retain retry receipts indefinitely by default (`receipt_retention: "0"`), keeping fresh installations' acceptance independent of analytical availability. Optional pruning verifies analytical heads first; after a project's first prune, producer-ID batches require DuckLake lookups. Returning to zero stops future pruning without restoring deleted receipts or disabling historical checks.
- DuckLake schema v2 stores the current event once, retains an original snapshot only when corrected, and partitions by month. It preserves source timestamp precision, rejects unsupported formats before writes, and resumes interrupted recognized upgrades. No general storage-savings or throughput guarantee follows from the schema change.
- Authentication policy, upstream provider verification, and login/email admission limits have a separate `internal/auth` package. Persistence, consent issuance, and revocation keep their existing transaction owners. No sign-in mode is removed.
- One typed `porcupine.json` server configuration with validated environment overrides and unknown-key rejection. Server commands `init`, `config check`, and atomic private `config install` support setup without extra runtime libraries. One Compose file replaces the optional overlays; the standalone API client stays separate.
- Documentation reorganized into task guides, detailed reference, and design/validation records. The agent entry point describes the current contract rather than cumulative release history.
- Hugo builds the documentation through a Go helper, using a pinned, checksum-verified binary. CLI packaging, artifact checks, and SDK identity probes also use Go; development and CI no longer require Python.

- Added an opt-in hosted profile with PostgreSQL control and DuckLake metadata, analytical S3, and replaceable workers. Live ingestion acknowledges admission to bounded worker memory. A process failure or incomplete drain can lose acknowledged events before a flush commits. The flush interval does not bound loss during an outage. Standalone still acknowledges after the SQLite commit.
- Hosted workers share resumable import uploads, durable event mutation intents, query admission, webhook and export jobs, and scheduled SQL-to-S3 pipelines. Hosted project and tenant deletion fence access first. Physical reclamation waits for the configured grace period, the operator restore floor, and reconciliation of pending work and object ownership.

Start with fresh storage when moving from v0.14.0. Keep the old image, data and backups together. Transfer the history you need explicitly and recreate access on the new instance. Remove `use_cache` from SQL requests and use matching server and CLI versions. Hosted operators must exercise PostgreSQL and S3 recovery before admitting traffic. See the upgrade and hosted setup links in the hosting guide.

## 0.14.0

- Historical native, PostHog, and Segment imports in one resumable CLI command, preserving occurrence dates and stable IDs.
- Published native producer schemas and event-input discovery through API, CLI, and MCP.
- Adaptive analytical batch reduction after typed native allocation errors.
- Complete backups to an independent S3 destination and isolated offline recovery through the standalone CLI.
- DuckDB/DuckLake as the only analytical runtime, with explicit durable acceptance/import/webhook transaction boundaries and offline CLI generation.

## 0.13.0

- Analytical S3 storage for fresh deployments.
- Event profiles with activity, recent examples, and sampled property statistics.
- Scheduled DuckLake snapshot expiration, deleted-row rewrites, and obsolete-file cleanup.
- Coordinated local backup bundles, inventory validation, retention, and isolated restore.

Earlier releases and their assets are recorded in [GitHub releases](https://github.com/olup/porcupine/releases).
