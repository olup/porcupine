# Background work as jobs: compaction by period, imports and exports

Status: the hosted compaction queue and optional roles were introduced in v0.38.0; hosted asynchronous exports and scheduled SQL-to-S3 windows now also use the queue. Other proposed phases below are not the released job API. Written on 5 December 2026 against `31ff396` (v0.32.0 plus #251). Measurements come from the OVH load-test bench and apply to the revisions tested. See the [configuration reference](../reference/configuration.md#hosted-background-job-roles) and [runner placement guide](../reference/shared-deployment.md#place-and-size-compaction-runners) for the released behavior.

## Phase 1 implementation status

The initial implementation is for the hosted PostgreSQL profile. Standalone mode retains its current SQLite-backed, in-process maintenance path. Phase 1 schedules the period-bounded compactor with typed columns introduced in phase 2. It does not move imports or exports to this queue or introduce adaptive trains or external orchestrator integrations. Main has a separate opt-in adaptive flush setting; the phase 1 throughput measurements leave it disabled.

Phase 1 uses the existing hosted compaction planner and writer, including the phase 2 tiers. The second pass removes the enqueue trigger from the publication train. The train keeps the same SQL as main, including the existing native deadlines. A source-wide scheduler runs every 20 seconds. It plans due projects and idle projects with at least sixteen pending file hints, without changing the train. It queues only eligible compaction groups. The existing phase 2 thresholds and absolute period deadlines determine eligibility. The runner rechecks the selected group at claim and includes eligible files in the same period within the existing resource limits. Direct Go compaction reserves a project- and attempt-specific object prefix in the upload ledger with the claim, then validates the selected inputs and installs all period outputs in the optimistic catalog commit that finishes the unit. New files alone do not invalidate the unit. A recorded native continuation does not prevent an eligible direct group from running; direct commits preserve the continuation until the scheduler drains direct work and checks native inventory. The attempt log reports the actual route, a bounded fallback reason and elapsed claim, preparation, read/decode, merge/encode, upload and commit times. Parallel reader work sums are reported separately. At claim, L1 event groups prefer a compressed-byte bound of one quarter of the detected decoding workspace; if fewer than two files fit, the original bound is tried. Closed-period event groups instead use the larger streaming bounds described below. Heads retain their original bounds.

The DuckDB fallback for incompatible layouts retains its existing bounded write fence and does not yet finish the job in the same transaction as its catalog change. It can retry maintenance after an interrupted queue completion. The second-pass direct path reads the required metadata and authorizes the pre-upload ledger in one claim statement. A single installation statement takes the project fence, validates the input witness, installs the replacement and finishes the job. A lease renewal runs after 15 seconds when preparation is still in progress. Closed-period streaming attempts additionally extend the lifetime of the prefix reservation under the current job lease before preparation. The exceptional native fallback still uses additional statements. Completed unit records remain in PostgreSQL until project deletion. Superseded attempts retain their prefix ledger for late PUT discovery; cleanup checks discovered exact keys against the restore floor. A bounded history and unresolved-prefix retention policy remains open.

The historical pre-phase-2 measurements below do not measure the integrated layout. The first phase 1 OVH measurements used `9f1d37d`, based on main `51f8766` (including compaction-only ZSTD from #256). Each capture-silent arm ran once for 30 minutes at 1,000 offered events/s and the default 30-second train cadence. The five-minute q2 arm used colocated jobs, the placement with higher capture.

| Measurement | Colocated | Dedicated |
| --- | ---: | ---: |
| Capture by cutoff | 14.181% | 11.218% |
| Active event files, 100 loaded projects | 443 → 539 | 349 → 421 |
| Active event files, all 103 catalogs | 2,534 → 2,166 | 2,430 → 2,048 |
| Completed units (actual rewrites) | 618 (408) | 454 (298) |
| Unit duration p50 / p95 | 0.271 / 1.771 s | 0.330 / 1.977 s |
| PostgreSQL statements/s | 32.22 | 26.11 |
| Identifiable job statement calls per completion, lower bound | 12.75 | 15.65 |
| Trains at the 5 s commit deadline | 49/60 | 53/60 |
| Train p95 | 11.076 s | 12.635 s |

Neither placement met the capture target. Active-file trends reflect the low accepted load, not sustained compaction at 1,000 events/s. q2 reached 614/624 successful queries (p50 243 ms, p95 2,192 ms), but capture reached only 67.816%. Every measured direct train still used two PostgreSQL exchanges. Most failing trains spent the full five seconds in the commit phase, including on the dedicated placement. PostgreSQL wait sampling found no blocking locks in the sampled commits. The synchronous per-project threshold enqueue was the strongest suspect. The second pass removes it entirely.

The second-pass revision `2e37c4c` ran one 20-minute colocated capture-silent arm on the same fixture. It reached 17.739% capture (212,872/1,200,000), against main's 99.876% on a five-minute run. All 40 trains used two statements, but 32 commits reached the five-second deadline. The failure again began on the seventh train; removal of the enqueue trigger alone does not fix the regression. Active event files in the 100 loaded projects went from 447 to 439, and all-catalog files from 2,577 to 2,530. The low accepted load precludes a sustained compaction claim.

The direct jobs completed 242 rewrites and zero no-op units. Unit duration p50/p95 was 0.381/1.493 seconds; the successful path used one combined claim and one commit, with zero renewals in this test. The instance used 12.08 PostgreSQL statements/s, down from the first-pass 32.22 colocated. The claim counter includes empty polling (879 total calls). The real wire integration test verifies two statements for a direct rewrite and one for a stale plan. Dedicated and q2 measurements were gated off because capture failed.

PR #262 subsequently isolated the capture regression to the correlated live UUID prune. PostgreSQL statistics refresh inflated its estimated cost enough to trigger JIT, adding about 54 ms per project even when no tuples were pruned. The bounded tuple-ID rewrite on main removes that work. Rebased on v0.33.1 (`07114f54`), phase 1 revision `d9de21f1` reached 99.921% capture in a 20-minute colocated capture-silent run, with 0/48 train commits near the five-second deadline (commit p95 1.960 s). Main with #262 had reached 99.925% on the same seed over 10 minutes.

The remaining gate is sustained file growth. Loaded-project active files rose 447 → 2,400, all-catalog files 2,577 → 4,491, and the final ten-minute loaded-project slope was +165 files/min. There were 342 completed rewrites (321 direct, 21 native fallback), zero no-op or stale units, and no renewals. Direct units used two statements; the exceptional fallback exceeded that budget. The total PostgreSQL rate was 17.847 statements/s, and job p50/p95 was 0.601/4.551 s. Worker capture/query and child CPU were 0.335 and 0.117 CPU-s/s respectively. The dedicated and q2 arms were not run because the active-file gate failed. Phase 1 remains a draft.

Five 20-minute colocated throughput arms ran on bench E (DE1), the same archive seed and 1,000 events/s across 100 projects. Bench A was occupied by phase 2. E's five-minute main reference reached 99.905% capture; A results above are historical, not a controlled cross-region comparison.

| Revision and setting | Capture by cutoff | Loaded-project file slope, final 10 min | Completed direct / native units | Train commit p95 |
| --- | ---: | ---: | ---: | ---: |
| Claim expansion, one slot (`ead854eb`) | 99.9963% | +152.18/min | 242 / 14 | 1.740 s |
| Same revision, four slots | 99.990% | +41.98/min | 420 / 23 | 1.698 s |
| 20 s scheduler, eight-file wake (`32bbad18`) | 99.6158% | +66.36/min | 949 / 37 | 1.583 s |
| Restore 16-file wake, prefer direct (`a165f301`) | 99.5239% | +9.47/min | 581 / 29 | 1.724 s |
| Event memory bound and timing (`de36854d`) | **99.9875%** | **−24.22/min** | 508 / 8 | 1.885 s |

The final arm passes the specified colocated capture and slope thresholds; active loaded files were 539 → 1,515 (minute 10 → 20: 1,056 → 1,515), so the negative regression slope does not prove long-term steady state. The candidate was rebased onto main `6310eebf` (v0.36.0, including #265 and #273) before measurement, with adaptive flush disabled. The new main and fewer pressure departures confound attribution to the compaction changes alone. Four slots retained nice +10 and the existing memory watchdog; no child restarts or OOM. All 42 trains used two exchanges and none reached the deadline. PostgreSQL recorded 14.360 statements/s; each successful direct unit used its combined claim and commit with zero renewals in this arm. Empty polls, retries and native fallback add overhead outside that budget.

The step-four native reason was `parquet_size` in 49 of 51 attempts and `runner_budget` in two. Step five had no `parquet_size` fallback; five native completions reported `parquet_variant` and three `runner_budget`. Direct completed attempt p50/p95 was 0.965/3.825 s; native p50/p95 11.317/14.707 s. Direct phase p95: claim 54 ms, local setup 4 ms, parallel GET/decode 1,401 ms, merge/sort/encode 1,604 ms, upload 1,042 ms, commit 46 ms. Separate phase percentiles are not additive. Dedicated and q2 remain unmeasured in this pass: the E region's three-instance quota is full, and phase 1 remains draft until the dedicated gate is verified.

### Integrated phase 1 and 2, Bench C

The integrated revision `4dec6012` is based on main `9d03811e`. The two
capture-silent arms each offered 2,000 events/s for 20 minutes, after a
one-minute warm-up and verified reset of the same 103-project, 106,945,000-row
seed. Bench C has three workers constrained to 2 vCPU and 2 GiB each, a separate
PostgreSQL server, and project-affine ingress. Colocated uses default roles
on all three workers; dedicated uses two capture/query workers and a third
jobs-only worker. Each runner has four unit slots.

| Measurement | Colocated | Dedicated |
| --- | ---: | ---: |
| Capture by cutoff (2,400,000 offered) | 99.995375% | 99.995375% |
| Loaded active event files, minute 0 → 10 → 20 | 684 → 1,951 → 1,486 | 616 → 882 → 1,562 |
| Last 10 min loaded slope / delta | −85.25/min / −465 | +61.62/min / +680 |
| Last 10 min all-catalog slope / delta | −109.22/min / −718 | +32.83/min / +382 |
| Direct / native completions | 1,303 / 4 | 1,329 / 3 |
| Direct unit p95 | 4.596 s | 3.661 s |
| Successful direct claim+commit | 2 statements, 0 renewals | 2 statements, 0 renewals |
| Total PostgreSQL statements/s | 38.179 | 25.648 |
| Trains (all 2 exchanges) / commit p95 | 248 / 442 ms | 171 / 666 ms |

Both arms acknowledged every offered event after drain. The successful direct
path retains the two-exchange budget; idle polling, retries and the native
fallback add separate PostgreSQL work. One colocated native attempt renewed
its lease. No sampled completed current-attempt direct upload ledger rows
remained after commit. Superseded attempts retain their prefixes for cleanup.

Colocated passed the specified final-ten-minute file-growth and capture gates.
Dedicated matched capture and reduced PostgreSQL load but missed the file
gate. Both runs grew their file inventories over the full 20 minutes, so even
the colocated result is not proof of indefinitely stable file counts. The last
ten minutes are also sensitive to batch eligibility and period closures.
The dedicated file gate failed. Colocated remains the recommended default; dedicated runners are supported but require workload-specific sizing and validation.

A single five-minute q2 run on colocated, after another verified reset and
with 2,000 offered events/s, acknowledged 599,920 of 600,000 by cutoff
(99.9867%) and all after drain. It returned 610/624 scheduled queries
successfully (14 tenant admission limits); successful p50/p95 was 149/556 ms.
One of three dashboards completed, in under two seconds. PostgreSQL averaged
72.647 statements/s, and 318 direct units completed with no renewals.
The shorter run is not a ten-minute file-growth gate.

See the [configuration reference](../reference/configuration.md#hosted-background-job-roles) for the implemented operator settings.

## Decision in one paragraph

The following sections describe the target design beyond the implemented scope above.

The hosted worker keeps three duties: capture, publication trains and interactive queries. Everything else that reads or rewrites large amounts of data runs as **jobs**: compaction, imports, asynchronous exports, layout backfills and object cleanup. A job is the same `porcupine` binary started with a job subcommand. It claims one small, resumable unit from PostgreSQL, prepares its output without holding any project lock, and installs it with an optimistic commit: the existing project write fence is taken only once the data is ready, for a short validation of what changed and the catalog commit. Compaction works per **project and time period**, so data on S3 ends up in time-bounded, sorted, typed files, in the spirit of ClickHouse's MergeTree, Druid segments and Cassandra's time-window compaction, written in Go around DuckDB. Roles are optional: by default one process runs everything, which suits a small node; jobs can also run on separate runners started by any orchestrator.

## Why: what the bench measured

All numbers come from the OVH bench (worker d2-4: 2 vCPU, 2 GiB service cgroup, PostgreSQL on its own VM, Parquet on OVH S3).

| Problem | Evidence |
| --- | --- |
| Compaction on the worker steals capture CPU | Continuous compaction (#253, `97d1b12`, 20 min): active files 3,538 → 2,857 and query p50 1,284 → 830 ms, but capture fell to 99.78 % silent and 98.22 % with 2 queries/s (target ≥ 99.9 %), and compaction exceeded its PostgreSQL budget. |
| Files grow without continuous compaction | About 200 S3 objects per 30 s train for 100 projects; active files grew by 1,777 to 2,984 in every 5-minute window. |
| Whole-project compaction does not fit the write deadline | Rewriting `heavy-1` (2 M events) into 32 MiB sorted files stopped on its third merge pass after 2 of 60 inputs: the 30 s hosted write deadline expired. The offline rewrite took 170 s and 57 CPU-s. |
| Imports are slow | Durable background import (#246): about 1,150 events/s for two projects (90 M events would take about 22 h). Native batches are 8,192 rows with one batch in flight per process. |
| The direct writer is slow for bulk | Bulk loading through the live writer: 2,756 events/s; preparation took 914 s of 1,214 s and timed out 29 times as the catalog grew. A bench-only generator writing final-layout Parquet registered with the compaction commit reached about 36,000 events/s on one VM. |
| Layout decides query speed | Same query (daily `page_viewed` counts by `plan`, 2 M events): 15 event-sorted files spanning 90 days, 7 d warm 729 ms; 40 week-bounded files, 7 d warm **93 ms**, 30 d warm 243 ms; but 90 d cold got worse (14.5 s vs 10.9 s) with more files. |
| JSON properties dominate long windows | Reference engines on 100 M events over a year, 2 vCPU / 2 GiB, local disk: DuckDB 6.1 s warm with JSON, **654 ms** with a typed column; ClickHouse 14.7 s vs 1.9 s; DataFusion 67.5 s vs 0.83 s. Porcupine with JSON over the same year: 19.6 s warm, 4.89 GB fetched cold. |
| Cold reads are bandwidth-bound | The d2-4 link reaches 30.3 MB/s to S3 with 8 parallel GETs and no more with 64. A cold year in 5 s allows about 150 MB, about 1.5 bytes per event; today queries read about 49. |

Visibility: a p95 of about 27 s on a heavily loaded worker is acceptable (bound 30 s, 60 s at most). A lightly loaded worker should publish faster. Trains stay on the worker; see [Publication cadence](#publication-cadence).

## Responsibilities

| Role | Runs | Never does |
| --- | --- | --- |
| Worker | Capture into the SQLite journal, publication trains (L0 files), interactive queries, the job scheduler's cheap triggers | Rewrites of existing files, imports, exports, cleanup scans |
| Job runner | Claimed units of compaction, import, export, backfill, cleanup | Capture, queries |
| Launcher | Starts runners when the queue is non-empty and stops them when it drains (the colocated child process, or an external orchestrator) | Data work |
| PostgreSQL | Job queue, unit leases, period claims, DuckLake catalog, fences | Event payloads |

A runner is stateless apart from a scratch directory. Any runner can take any unit; there are no fixed owners. Runners never accept HTTP traffic.

## Data layout the jobs produce

The target layout uses period-bounded files. Period size grows with age (tiers), so short windows prune to overlapping periods and long windows read fewer files. The table below describes the design target; the implementation details follow.

| Level | Period | Produced by | Trigger | Typical cadence, active project |
| --- | --- | --- | --- | --- |
| L0 | current hour | publication trains | each train | every 5–30 s |
| L1 | hour | compaction | 10–16 L0 files in the hour, or 32–64 MiB, or the oldest L0 file older than 15 min | every 5–8 min |
| L2 | day | compaction | day closed plus 1–2 h for late events | once a day |
| L3 | week | compaction | week closed | once a week |
| L4 | month | compaction | month closed; split above about 256 MiB | once a month |

- **Small projects skip levels.** If a closed period holds less than a size threshold (for example 8 MiB), it is merged straight into the next level. A quiet project ends with one file per month instead of thirty per month.
- **Late events** create a small file inside their (closed) period. The period is re-merged only when its small-file count passes a threshold, so a closed period is normally rewritten once.
- **Write amplification** is bounded by the number of levels: each event is rewritten about four times in its life, never once per compaction pass over the whole history.
- **Files seen by a one-year query**: about 11 months, 4 weeks, 7 days and today's hours, about 30 files.
- **Inside a file**: sorted by `(event, event_time)` (the research also suggests a person bucket before time for funnels: to be measured), row groups of 100,000 to 1,000,000 rows, ZSTD, Parquet V2 encodings, per-row-group min/max statistics, and an identifier filter for deduplication checks.
- **Typed property columns**: compaction at L1 and above writes, next to the unchanged `properties` JSON, one typed column for each of the project's frequent keys (for example present in at least 1–5 % of events, at most 50–100 keys per project). Each column holds exactly what `properties->>'key'` returns. The owned query path (#251) maps that expression to the column for files that have it and falls back to JSON for files that do not; results are identical. This is layout, not pre-aggregation: every row keeps its value and every query stays possible.

The period, level, sort key and typed-column map of each file are recorded with its catalog entry, so the worker's owned metadata can prune files and route property access without reading S3.

### Phase 2 implementation

The hosted direct compactor now plans event files against UTC period boundaries
and their catalog time bounds. A week starts on Monday and stops at a native
calendar-month boundary. Legacy files may span several periods; the writer
splits their rows before writing and sorts each output by `(event, event_time)`.
Heads retain their size-based compaction policy. The live train format and
native fallback are unchanged. L1 considers a group of at least two train
files when the group reaches 16 files, hits its byte or row limit, or the
oldest file is 15 minutes old. L2 becomes eligible two hours after the UTC
day closes. L3 and L4 become eligible at week and month close. Closed day
and week groups below 8 MiB wait for the next tier.

Once a period has a current-tier output, a new late group waits for seven
pending files or 8 MiB. Older backlog and lower-tier outputs can still
advance. Closed periods can also consolidate the small files written by
the first implementation of phase 2. Newly written closed-period files
carry a layout marker so that a sweep does not keep rewriting a period
with no eligible inputs.

The leased job runner and legacy maintenance path share bounded preparation.
A replacement may have several output files. Closed-period preparation has a
five-minute deadline and upload has a separate 90-second deadline. A
progressing S3 read may outlast the individual request timeout, but a
stalled read is canceled within that timeout. The job runner extends its already-reserved object prefix under the active lease
before preparation, so cleanup cannot retire it before the longer attempt
ends. Claimed-job output keys carry the attempt UUID and a unique file UUID. Legacy
maintenance instead registers exact keys in the prepared upload ledger. Both
paths upload before taking the existing project fence. The jobs path retains
the existing job lease and activity protocol. The snapshot transaction validates
the selected input files and claims the exact uploaded objects. It installs
the entire replacement together, preserving the DuckLake row and snapshot
IDs. L1 and heads retain their bounded preparation. Adaptive publication and
window-dependent query freshness remain separate changes.

L1 retains the 100,000-row and 32 MiB compressed input limits. Closed-period
units select up to 256 MiB of compressed input, 4 million rows or 128 files.
The writer validates and sorts local input Parquet directly in a spill-bounded
DuckDB workspace, then releases that engine before property extraction.
Each runner admits one closed preparation at a time. The dedicated 2 GiB
runner uses the full streaming limits above. Colocated children respect the
explicit RSS bound even without a delegated cgroup. For the default 512 MiB
child, the runner admits a 128 MiB sorter with up to 16 MiB compressed input,
131,072 rows and 16 files per claim; it emits smaller row groups and files.
A child whose native share cannot fit that sorter defers closed work without
a native fallback. Small-workspace outputs carry a distinct private
`-closed-small-v1` marker with identical typed-column semantics. They can
advance to higher tiers in a small runner, while same-tier layout upgrades
are eligible only for the full-workspace runner; no-work claims defer until
the next sweep or publication hint. Large monthly-file convergence therefore
requires sufficiently sized runners. Debt sampling counts larger bounded
inputs below their target tier; same-tier upgrades remain outside that
debt measure. Closed preparation reserves spare native memory (up to 384 MiB for the sort,
plus engine overhead) against the worker's existing engine budget. It does not
evict foreground engines to start and releases the reservation before upload.
It streams bounded batches into row groups (up to 1,048,576 rows in the
full-workspace runner; the small runner retains its lower clamp) and splits
outputs around a 192 MiB target, with a 256 MiB file limit. Smaller periods
produce smaller files. It does not hold all decoded rows, typed values or
staged objects in the Go heap. A unit that
exceeds its preparation limits can retry a smaller input prefix without
retiring the remaining files. If the last single input still exceeds a
hard preparation budget, the job records a bounded-input deferral with no
output and leaves the source file active for the next sweep or publication hint. On the year-1 PostgreSQL catalog, the first
phase-2 planner inventory aggregation executed in 81 ms in an EXPLAIN
diagnostic, down from 4.86 s when PostgreSQL repeatedly scanned partition
metadata inside a nested loop.

Each project-scoped rewrite counts property keys in its selected input rows.
It materializes frequent keys as VARCHAR next to the unchanged JSON, with
a default minimum share of 1% and a maximum of 50 keys per file. The writer
validates the SQL paths and fits the key list within the object-name limit
before encoding. Once selected, every key has a value or SQL NULL on every
row in the output file. If legacy malformed JSON cannot be extracted, the
writer discards the staged typed output and preserves the original JSON
branch. The extraction engine returns one indexed list of exact values per
row. Its lifetime is bounded by processed bytes and batch count because
DuckDB can retain temporary-table allocations after truncation. Memory
pressure is handled by smaller extraction batches or a failed preparation,
not by dropping a prefix of the key list.
Columns may differ between files as the key distribution changes. The
private file name records the period tier and ordered key list in catalog
metadata, which declares full row coverage for those columns. The compact
writer also records UTC midnight per row; the owned engine can use it for
UTC day truncation.

The owned reader uses typed columns only for supported, unambiguous expressions
and evaluates the original JSON expression for files without the column.
When a compatible query truncates in UTC and both range endpoints are at
UTC midnight, the owned reader can filter by the materialized day rather
than the original occurrence time. A proven single-event equality can
also exclude files with exact event-name bounds outside that value.
Other SQL shapes and the DuckLake fallback continue to use JSON. The
[public SQL contract](../reference/analytics.md#sql-stability) is unchanged.
See [Parquet layout](parquet-layout.md#phase-2-compaction-work) for the physical
format and remaining work.

#### Measured phase 2 limits

A subsequent full-year closed-layout comparison measured the 131,072-row
and 1,048,576-row group settings on the same 100 M-event seed. The larger
setting left 104 active event files and 180 row groups; typed-key and UTC-day
coverage remained exact across all 100 M rows. Times for the reference
daily page-view counts grouped by plan were:

| Window | 131,072 rows, cold/warm (s) | 1,048,576 rows, cold/warm (s) |
| --- | ---: | ---: |
| 7 d | 3.187 / 0.075 | 3.472 / 0.103 |
| 30 d | 9.299 / 0.188 | 4.340 / 0.176 |
| 365 d | 118.199 / 1.236 | 35.737 / 1.126 |
| All time | 145.005 / 1.265 | 30.599 / 1.210 |

The larger setting is the full-workspace default. Its annual warm result
still exceeds the 1 s target. These measurements are of the compaction layout
candidate (`c9aeeb9d`), not an integrated jobs-role throughput measurement;
the small-workspace row-group clamp and L1 writer remain unchanged.

The first phase-2 implementation (#261) rewrote all 100 M year-1 event rows in the OVH bench
on 6 December 2026. The catalog retained the same logical counts. The
event inventory went from 1,572 raw files to 1,610 compacted files; the
existing bounded units did not consolidate the large monthly groups.
Country was typed in all event files, but `plan` was present in only 117
files covering 2.94% of rows. The decoded-output budget can drop otherwise
frequent keys. It must not be mistaken for the configured key cap.

The year job took 153 minutes and 7,909 CPU-s, including the existing
heads compaction path, which stopped on its size bound. PostgreSQL recorded
43,717 top-level statements and 186.6 seconds of execution. These are
statement counts, not network round trips. The other seed projects took
8.8 minutes; 148 original event files remained across the seed. All
logical catalog counts matched.

Reference daily page-view counts by plan, cold/warm seconds, same bench:

| Window | Main `3f6ca22b` JSON | Product typed layout | Earlier typed-day diagnostic |
| --- | ---: | ---: | ---: |
| 7 d | 10.18 / 0.47 | 2.94 / 0.34 | 0.45 / 0.06 |
| 30 d | 64.02 / 1.93 | 16.93 / 1.20 | 0.98 / 0.16 |
| 365 d | failed / 27.03 | 188.69 / 14.01 | 5.02 / 1.10 |
| All time | 488.97 / 21.49 | 190.97 / 12.39 | 5.04 / 0.93 |

The diagnostic used only matching raw rows in a much smaller file set;
it was not the product layout. The main cold annual query failed after
468 seconds, so its warm attempt followed a partial cache fill. Successful
result digests match. The fully materialized country trend took
7.85/0.20 s on 30 days and 84.03/1.72 s on a year. The 30-day
distinct-person query took 49.51/4.83 s and the funnel 29.62/3.31 s.
Their annual queries failed in both conditions. In the matched live
bench arms, capture-silent acknowledgment by cutoff was 99.51% on main
and 99.81% on the candidate. At q2 it was 98.90% and 99.09%, with 621/624
and 623/624 successful queries respectively. The candidate's successful
query p50/p95 rose from 239/1,933 ms to 276/2,124 ms; all three dashboards
completed under 2 s in both arms. The reference targets are not met. Larger streaming period units and better use of the typed
key budget remain necessary before enabling this design as a performance
improvement at year scale.

## Publication cadence

Trains remain on the worker and produce L0. The departure interval adapts to load: short when the worker has spare CPU and few pending bytes (for example 5 s), stretching to the current 30 s under load, never above 60 s. The pressure departures and the 64 MiB byte cap stay. More frequent trains create more L0 files; L1 compaction absorbs them, and its trigger counts files, not time, so a fast cadence only makes L1 run sooner. Each train keeps its two PostgreSQL exchanges.

## Query freshness by window

A query does not need the same freshness for every window. The latest minutes of data are small but costly to read: they sit in many small L0 files (one GET each, no typed columns), while the rest of a long window is in a few large compacted files. A one-year trend does not change visibly if it ends a few minutes before the last train; a one-hour view does.

Proposed rule: each query gets a **freshness bound proportional to its window**, and the owned query path selects files accordingly.

| Window | Freshness bound (proposal) | Files read for the newest data |
| --- | --- | --- |
| up to 1 day | none: up to the last train | L0 and L1 |
| up to 30 days | about 1–2 minutes | L1 and above, plus L0 files older than the bound |
| longer, all time | up to the last L1 compaction, at most about 15 minutes | L1 and above only |

- The result never silently drops a period. It ends at a stated point: the response carries the `as_of` time of the newest data included, so a client can show "data up to 14:02".
- A caller can ask for full freshness on any window, at the cost of reading the L0 tail.
- Skipping a whole week or more from a one-year query is not acceptable: the newest points are the ones users look at, and totals would change by several percent. The bound only trades minutes, the time compaction needs to absorb L0 files.
- The same rule makes results over closed periods stable between compactions, which helps a transparent per-snapshot result cache filled only by real queries.

## Job model

### Units

| Kind | Unit | Input | Output |
| --- | --- | --- | --- |
| `compact` | project, period, target level | the period's active files at claim time | one or a few files at the target level |
| `backfill` | project, period | the period's files | the same rows rewritten with the current typed-column map or sort key |
| `import` | import job, period | sealed source blocks from #246 | final-layout files for that period |
| `export` | export job | a pinned snapshot | the customer's output objects |
| `cleanup` | project | the upload ledger and catalog | deletion of unreferenced objects after the restore floor |

Units are sized so that one fits in a d2-4 runner's memory and finishes in minutes: at most about 2 GiB of input per unit, merged as a streaming k-way merge of already sorted inputs.

### Queue and leases

One PostgreSQL table holds units: kind, project, period, state, lease owner, lease expiry, attempt, input reference and output manifest.

- **Claim**: one statement (`UPDATE … WHERE id = (SELECT … FOR UPDATE SKIP LOCKED LIMIT 1) RETURNING …`).
- **Renew**: one statement every 15 s while preparing; an expired lease makes the unit claimable again.
- **Finish**: inside the commit transaction below.

Budget per unit: one claim, a few renewals, one commit. No statement per event or per file.

### Who enqueues

- **Compaction:** the implemented source-wide scheduler runs every 20 seconds under an advisory lock, using the existing publication hints, indexed deadlines and phase-2 period inventory. It alone enqueues units, including closures. The train commit does not touch the queue.
- **Exports:** submission enqueues an output unit in the same transaction. The scheduler reconciles existing export admissions, closed SQL-to-S3 windows and output-retention cleanup.
- **Future jobs:** imports would enqueue when the source manifest is sealed, and other cleanup from a scheduler. Those additional kinds have not moved to this queue.

### Optimistic commit: lock only when the data is ready

No job holds a lock while it prepares. Work is done against a snapshot; the lock covers only a short validation of what changed since that snapshot and the catalog commit.

1. **Snapshot.** The job records the DuckLake snapshot it starts from and the active files of its period.
2. **Prepare, holding no lock.** Read inputs (from the runner's local cache or S3), merge, sort, extract typed columns, encode, upload under an attempt-specific prefix recorded in the upload ledger before the first PUT. This is the long phase.
3. **Narrow the gap, still without a lock.** If many files changed in the period since the snapshot (for example another import committed), validate against that delta and move the snapshot forward. Repeat until the delta is small.
4. **Commit, sub-second to a few seconds.** Take the existing project write fence (advisory lock, native fence), validate the remaining delta, and in one DuckLake snapshot register the outputs, retire the inputs, record the proof and mark the unit done. The fence is held about as long as a train's commit, so trains never wait behind a rewrite. This replaces today's design where whole-project compaction runs inside the 30 s write deadline.
5. **Crash before commit** leaves only objects under the attempt prefix; `cleanup` reclaims them through the ledger. **Crash after commit** is the existing proof-and-publication recovery.

What validation means per job:

| Job | Conflicting change since the snapshot | Resolution |
| --- | --- | --- |
| Compaction, backfill | One of its input files was retired (another rewrite won) | Abort and requeue; the work is lost, not the data |
| Compaction, backfill | New files were added to the period (trains, imports) | No conflict: they stay active and are merged next time |
| Import | New files were added to the period | Check the import's identifiers against those files only |
| Import | Files were rewritten by compaction | No conflict: the same rows moved, the earlier deduplication still holds |
| Import | Rows were deleted or mutated in the period | Re-run deduplication for the affected identifiers only |
| Import | Identity heads changed for persons the import touches | Recompute identity effects for those persons only |

To avoid wasted rewrites, compaction and backfill may still take an advisory **period claim** when they start, so two rewriters rarely prepare the same period. It is a hint, not a correctness lock: correctness comes from the commit-time validation. Imports take no period claim.

### Imports as jobs

**Implementation status:** the hosted import runner can now prepare a bounded source-order chunk without taking the project write fence. Both the original writer and the direct writer use the same historical reducer. The direct writer reserves candidate IDs in one sequence query and prepares sorted, ZSTD Parquet files by calendar month, with the existing catalog statistics. It also prepares the import cursor and historical identity changes against the pinned snapshot.

The final commit reconciles pending proofs, rechecks the job revision and execution authority, and requires the prepared logical effect high water mark to remain current. It can rebase across a bounded, verified sequence of direct compaction commits when the layout is unchanged and all whole-file delete targets remain active. Positional deletes and unmarked snapshots still require preparation retry. Preparation registers its immutable output keys in the upload ledger before the first PUT, without holding the project write fence. The final catalog transaction claims the uploaded keys and commits the canonical files, identity changes, and proof together. A conflict leaves the durable source cursor unchanged. Cleanup reclaims the expired attempt through the ledger. Unsupported catalog layouts use the original import writer. Project deletion drains preparation through the hosted activity ticket.

New hosted jobs freeze a version-2 source-range policy with ceilings of 100,000 rows, 64 MiB decoded input, 384 MiB retained state, 4,096 identity rows, 8,192 explicit identity IDs, 64 event months, and a separate 5 MiB packed receipt-row budget. Typical source-bound digest UUIDs limit a range to about 61,000 rows. Existing jobs retain their original processing policy. The reader verifies immutable source blocks before parsing, and the reducer keeps source order. Accepted events are grouped by UTC month and sorted by occurrence time and ID. The encoder stages private scratch files, uses two bounded workers and the compaction ZSTD and row-group options, and splits oversized outputs. Global heads are separately sorted by UUID. A single reservation, identity reduction, deduplication pass and catalog commit cover the source range. The compact v2 proof retains exact row outcomes and is stored within the existing 8 MiB PostgreSQL evidence ceiling. Legacy proof bytes and fingerprints are unchanged.

The acceptance boundary is deliberately not independently committable by period. UUID ownership is project-wide, including deleted events. A later source row can depend on an earlier row in another period, and a duplicate may only acquire a UUID when the first candidate is accepted. Reordering by period could also expose a non-prefix of accepted source after cancellation. Physical period files therefore install together with the same cursor and proof. Receipt checks remain global and exact. For an initially empty stream the runner maintains a bounded temporary SQLite index keyed by stream and logical high water mark. An intervening logical write, index failure or project change discards the index and falls back to DuckLake. Per-file identifier filters and validating a logical write by its exact changed identifiers and identity heads remain unimplemented; the current writer retries the range on any logical advancement. The preparation deadline is separate from the 30 s fenced phase.

The `porcupine_hosted_import_fence_hold_seconds` histogram measures the final held phase per chunk through proof publication. The `porcupine_hosted_import_receipt_cache_chunks_total` counter distinguishes the exact temporary index from native receipt lookup.

**Pass 1 bench F result, 6 December 2026:** main `3f6ca22` and candidate `c83570f` each received the same 30 M-row heavy-2 source through the product CLI. Both runs slowed substantially and were cancelled after one hour of sealed processing. Neither completed the dataset. Each arm included a fixed five-minute window of live capture at 1,000 events/s on the 103-project seed. There was one measurement per configuration; the bench was restored afterward.

| Metric | Main | Candidate |
| --- | ---: | ---: |
| Rows accepted at one hour | 2,008,192 | 1,881,920 |
| Observed accepted events/s after seal | 557.7 | 522.6 |
| CLI source upload and preflight | 1,214 s | 1,686 s |
| PostgreSQL statements during processing, approximate | 126,384 | 171,953 |
| Average worker CPU during processing | 0.270 cores | 0.316 cores |
| Peak sampled worker RSS | 841 MiB | 747 MiB |
| Import project advisory lock occupied, 1 Hz samples | 99.889% | 32.380% |
| Capture acknowledged by cutoff | 299,770 / 300,000 (99.923%) | 299,402 / 300,000 (99.801%) |
| Live projects visible after 45 s drain | 4 / 100 | 69 / 100 |

The candidate recorded 298 final fence holds with mean 0.617 s, p95 at most 1 s, and p99 at most 2.5 s. Main has no comparable exact per-chunk histogram. The common one-second advisory-lock samples estimate occupancy, not individual hold times; reacquisitions on the same backend can appear continuous. The candidate used its exact receipt index for 418 measured chunks.

The shorter fence improves live visibility, but throughput fell 6.3%, PostgreSQL statements rose 36.1%, and the capture cutoff rate fell 0.123 percentage points. The 90 M / 30-minute target and capture-isolation target were not met. Neither censored run supports a reliable 30 M or 90 M completion-time extrapolation. The raw comparison, harness, and timing evidence are in the external artifacts directory `artifacts/import-jobs-2026-12-05/REPORT.md`.

**Pass 2 profile (bench F):** one freshly initialized 8,192-row range on the pass-1 candidate took 2.958 s, including 715 ms to read/parse source, 30 ms to canonicalize, 35 ms to look up receipts, 116 ms to load/reduce/project identity, 5 ms to reserve IDs, 158 ms to encode, 903 ms for object uploads, 372 ms to validate/install the catalog and 190 ms for remaining commit/publication. The traced interval counted 198 PostgreSQL statements (24,170 per million rows when normalized to this single small range). The profile ran without live load and does not characterize a mature catalog. The bench was restored after the profile. Raw trace and methodology are in `artifacts/import-jobs-2026-12-05/pass2/PROFILE.md`.

**Pass 2 bench F result:** the candidate `1909325` (rebased onto v0.35.0 `a1ed8a3`) processed the same 30 M-row input on the same worker and restored seed. It was cancelled at the same one-hour sealed cutoff. The earlier main and pass 1 candidate ran on v0.33.1; no new v0.35.0 main control was measured, so changes in main also contribute to the comparison.

| Metric | Pass 1 main | Pass 1 candidate | Pass 2 candidate |
| --- | ---: | ---: | ---: |
| Rows accepted at sealed one-hour cutoff | 2,008,192 | 1,881,920 | 11,200,000 |
| Observed accepted/s after seal | 557.7 | 522.6 | 3,109.9 |
| Observed accepted/s including source upload | 417.1 | 355.9 | 2,111.7 |
| CLI source upload/preflight (s) | 1,214 | 1,686 | 1,702 |
| PG statements per million accepted, sealed interval (approximate) | 62,934 | 91,371 | 14,194 |
| Worker mean CPU cores | 0.27 | 0.32 | 0.88 |
| Sampled worker peak RSS (MiB) | 841 | 747 | 934 |
| Worker cgroup peak (MiB) | 882 | 795 | 1,838 |
| Import project advisory lock occupancy (1 Hz) | 99.89% | 32.38% | 36.82% |
| Exact final-phase fence mean, p50/p95/p99 bucket bounds (s) | unavailable | 0.62, ≤1/1/2.5 | 1.18, ≤2.5/2.5/2.5 |
| Capture acknowledged by cutoff | 99.923% | 99.801% | 99.911% |
| Capture 503 responses | 130 | 85 | 5 |
| Live projects visible after drain | 4/100 | 69/100 | 73/100 |

The pass 2 rate was 5.58 times the measured main rate and 5.95 times pass 1, but the final ten minutes slowed to 1,330 accepted/s. The 10× review threshold and 50,000/s target both failed. Capture met 99.9%, but was 0.012 percentage points below old main. PG statements include concurrent capture and background activity. The capture window covered 300 seconds at 1,000 offered events/s on other projects; it does not establish throughput with live writes to the same import project. No arm completed all 30 M rows. The censored runs cannot support an exact completion-time forecast or a full-source parity comparison. The new mixed-period parity/recovery and format/overlap integration tests passed on the real shared PG/S3 CI suite. Evidence and raw counts are in `artifacts/import-jobs-2026-12-05/pass2/BENCHMARK.md` and `comparison.json`.

**Target protocol (not all implemented):**

The durable import design (#246) keeps its caller contract, source blocks on S3, sealed manifest and job state. Only processing changes:

1. **Fetch and classify** source blocks into per-period buckets on the runner's scratch disk, deduplicating within the import.
2. **Reserve event IDs in bulk**: one PostgreSQL exchange per period unit, not per 8,192-row batch. Reservation needs no lock.
3. **Deduplicate against existing data** in the period at the snapshot: check identifiers against the files' identifier filters, then exactly on candidate files.
4. **Prepare** final-layout files for the period (sorted, typed columns, statistics, identifier filter) and precompute identity effects. No lock is held.
5. **Commit** per period with the optimistic protocol above: lock, validate the small delta, register files, apply the precomputed identity overlay and usage evidence from the existing import contract, unlock.

#246 rejected client-generated Parquet because clients would make canonicalization and identity decisions. That reasoning holds: here the files are written by trusted server code that applies the same canonicalization, deduplication and identity rules, only in bulk.

Expected bound: preparation CPU and the 30 MB/s upload link. Compacted output is a few tens of bytes per event, so one d2-4 runner could reach tens to hundreds of thousands of events per second, and several runners can import different periods in parallel. Acceptance target: 90 M events in under 30 minutes on the bench worker, with capture at 1,000 events/s unaffected.

### Exports as jobs

Hosted export jobs (`export_jobs` in PostgreSQL) and scheduled SQL-to-S3 windows run through the `export` queue kind. The runner uses the same retained snapshot, SQL policy, scope, cursor, manifest and usage contracts as before. The outer job lease fences claim and publication; the domain keeps its attempt checkpoints and lease. An interrupted export retries its whole query, while a scheduled pipeline can resume a persisted manifest without regenerating it. Interactive query permits are not used. Standalone retains its SQLite execution path. See [export design](export-design.md).

## Roles and placement

One binary, optional hosted roles. By default all roles are enabled, so a small hosted node with little activity can serve capture and queries while its child runs compaction and exports.

```sh
porcupine serve                                # all roles (default)
porcupine serve --roles capture,query          # worker that leaves background work to others
porcupine serve --roles jobs                   # dedicated runner
porcupine job run --kinds compact --until-idle # one-shot runner: claims units, exits when the queue is empty
```

- `--roles` takes any combination of `capture`, `query` and `jobs`. `PORCUPINE_JOB_KINDS` narrows the executable job kinds to `compact` and/or `export`; future kinds remain reserved.
- Compaction uses `PORCUPINE_JOB_CONCURRENCY` slots; exports and scheduled SQL-to-S3 use `PORCUPINE_JOB_EXPORT_CONCURRENCY` slots. Each limit defaults to one per selected kind. A slot is dedicated to its kind and is never lent to another, including imports when those become jobs. Resource pressure can still stop claims.
- Each process registers its roles and configured slots with its incarnation lease, so the operator API reports roles and aggregate advertised capacity by kind. A serving parent without a jobs role registers zero slots; its runner child registers its own capacity.
- The queue and the optimistic commit behave the same wherever a unit runs: placement is a deployment choice, not a code path.

**Colocated jobs.** When `jobs` runs next to `capture`, the process starts the job role as a child process of the same binary with a lower CPU priority (`nice` or a lower cgroup CPU weight) and its own memory limit, so a large merge can neither take capture's memory nor crash it. In-process goroutines cannot be CPU-limited, which is what #253 ran into. The colocated runner stops claiming new units while capture shows pressure (buffer filling, CPU pressure stall, long trains), generalizing today's yield to waiting live flushes (#220). Under sustained load compaction lags; that lag is the signal to add a runner elsewhere.

| Deployment | Roles |
| --- | --- |
| Standalone, small self-hosted node | Existing in-process maintenance and output workers |
| Self-hosted, several nodes | Any mix: all roles everywhere, or workers without `jobs` plus one or more runners |
| Hosted | Workers with `capture,query`; runners with `jobs`, started on demand and stopped when idle |

**Plugging into an external orchestrator is an open question.** The runner is pull-based: it only needs PostgreSQL and S3, claims units, and can exit when the queue is empty (`--until-idle`). The worker exposes the backlog (pending units per kind, oldest pending age, active files per project) through the operator API and metrics. That is enough for several integrations, none chosen yet:

| Orchestrator | Possible integration |
| --- | --- |
| Kubernetes | A runner Deployment scaled on the backlog metric (for example KEDA with a Prometheus or PostgreSQL trigger), or one Kubernetes Job per burst of work running `porcupine job run --until-idle` |
| Nomad, ECS, other schedulers | Batch jobs or services running the same command, scaled on the same metric |
| Plain VMs | A systemd service or timer running `porcupine job run --until-idle` |
| Porcupine's commercial control plane | Starts runner containers or VMs from the operator API's backlog, scaling to zero |

The queue contract (unit kinds, lease semantics, commit rules, backlog metrics) is documented so any of these can replace the built-in colocated runner, following [control-plane contracts](control-plane-contracts.md): no hosted-only hook, and the built-in runner can be disabled per node by leaving `jobs` out of its roles.

## Autoscaling signals

Hosted job autoscaling signals are implemented through the operator backlog API and private metrics. Porcupine publishes queue load and recommends a total runner count; the external orchestrator (Kubernetes with KEDA, a control plane or a script) owns the scaling decision, minimum, cooldown and cost ceiling. Capture and query scaling policies below remain proposals.

| Role | Scale out when | Scale in when | Notes |
| --- | --- | --- | --- |
| Capture | Train duration above half its interval, buffer above 60 % for 5 minutes, or capture 503s | CPU below 30 % and short trains for 30 minutes | A durable worker drains its journal before it stops. Keep at least one worker, two for availability. |
| Queries | Admission wait p95 above target, `worker_limited` refusals, or latency p95 above objective | Slots mostly idle for a long period | A new worker starts with cold caches; with cache-affinity routing, add capacity before it is needed. |
| Compaction | Compaction debt grows: files created faster than retired for 10 minutes, or the oldest pending unit is too old | Empty queue: scale to zero | Deferrable during peaks, but debt above a threshold slows queries and forces scale-out. |
| Import | Pending source bytes and estimated completion time above the job's target | No running import: zero | Period units run in parallel, so one large import can use several runners. |
| Export | Pending exports and the age of the oldest against their promised delivery | Zero | Never takes interactive query slots. |

**Compaction debt** is the main signal for compaction: per project, the files and bytes still below their target level. Compaction runner demand uses observed net file retirement per compaction runner-minute, per-project debt growth and a 60-minute debt-drain target, with a five-minute downscale hold. Porcupine publishes these physical signals, five-minute unit arrival and completion rates, mean unit duration and a recommended runner count per job kind through metrics and the operator API. Exports use a separate queue-based estimate from Little's law with a one-minute pending drain term and their own reserved slot count. The compaction scheduler admits at most one active unit per project, so queue arrivals alone understate compaction work.

**PostgreSQL does not scale out.** The recommendation is capped by a configurable fleet maximum and the operator-assigned residual PostgreSQL statement budget for jobs, modeled at two statements per unit using the direct-compaction path as its reference; exports have not been measured against this assumption. Reserve capacity for trains and queries when setting the budget, and leave headroom for renewals and retries. This recommendation is not a runtime rate limit.

**Priority when everything is busy**: capture, then interactive queries, then imports and exports, then compaction, as long as compaction debt stays below the threshold that degrades queries.

Phase 1 implemented pending units per kind, age of the oldest unit and active files per project. The autoscaling signals extend the existing metadata reads without adding a PostgreSQL exchange on requests or unit transitions. See [the metric contract](../reference/observability.md#hosted-background-jobs) and [runner configuration](../reference/configuration.md#hosted-background-job-roles). The K3s experiment tested queue-based activation; the physical recommendation still needs validation as a KEDA trigger.

## PostgreSQL budget

| Path | Exchanges |
| --- | --- |
| Capture request | 0 (unchanged) |
| Train | 2 (unchanged); no queue access |
| Direct compaction unit | 1 combined claim/period reservation + 1 renewal per 15 s if needed + 1 optimistic commit; native fallback and retries cost more |
| Compaction scheduler | 1 call per worker per 20 s tick; source-wide lock and deadline prevent duplicate planning |
| Query | 0 on the owned path (unchanged) |

## Query side this layout enables

- **Pruning** on period and row-group statistics in the Go catalog before DuckDB opens a file (#251 already selects files).
- **Typed columns** remove JSON decoding: the measured 8–80× on one-year queries.
- **Column-only reads** when cold: fetch only the needed columns and row groups of the selected files, with DuckDB 2.0 asynchronous I/O, instead of staging whole files.
- **Cache affinity**: route a project's queries preferably to the same worker (rendezvous hashing, no fixed owner), and prefetch files written by compaction there. Needed for one-year distinct persons and funnels, which cannot fit the cold byte budget.
- Exact distinct counts and funnels through dense integer person IDs and person buckets need a separate design.

## Phases

1. **Queue, `--roles` and the jobs role (colocated child process with back-off, and dedicated runner); move today's compaction onto it** unchanged in logic, per period. Gate: capture ≥ 99.9 % with compaction running on another VM and with it colocated as a child process, active files stable over an hour, PostgreSQL within budget.
2. **Time-tiered layout and typed columns in compaction; owned path maps property access to typed columns.** Gate: the single reference query on `year-1` meets 7 d / 30 d ≤ 300 ms warm, 1 year ≤ 1 s warm; parity tests on every public SQL relation.
3. **Imports through period jobs.** Gate: 90 M events in under 30 minutes, exact counts, identity parity with the current importer, capture unaffected.
4. **Exports and scheduled pipelines on runners.**
5. **Adaptive train cadence, query freshness by window, column-only cold reads, cache affinity and prefetch.**

## Open questions

1. Typed-key selection: per project, from which statistics, recomputed when; behaviour when a key's type changes (column keeps the majority type, other values stay JSON-only, or the column is text).
2. Sort key inside files: `(event, event_time)` or `(event, person bucket, event_time)`; measure on funnels and retention.
3. Thresholds: L1 trigger, small-project merge size, period sizes for very large projects (split a month by event range?).
4. Colocated runner on a single node: is a lower-priority child process with back-off enough to keep capture at ≥ 99.9 %?
7. External orchestration: which integration to document first (Kubernetes with KEDA, one-shot jobs, systemd), and which backlog metric drives scaling.
8. Autoscaling thresholds: values for the scale-out and scale-in rules above, measured on the multi-worker bench.
5. Deletion and mutation requests: rewrite the affected periods as `backfill` units, or keep DuckDB's delete files until the next period merge.
6. Standalone mode: keep compaction in-process with the same unit code, or keep its current SQLite-era path.
