# Hosted runtime

The hosted profile runs replaceable Porcupine workers behind an ingress. PostgreSQL holds shared control state and DuckLake metadata. S3 holds analytical files and immutable job inputs and outputs. Live ingestion can acknowledge a commit to a worker SQLite journal or admission to bounded worker memory. [Storage by profile](../storage.md#deployment-profiles)

## Configuration

1. Provision a fresh PostgreSQL database, a dedicated analytical S3 prefix, and private writable scratch space on each worker. Enable PostgreSQL point-in-time recovery and bucket versioning. Protect catalog metadata as you protect analytical files because statistics can contain values derived from events.
2. Run `porcupine init --hosted --config porcupine.json`. Merge these settings into the generated private configuration and keep its bootstrap and pipeline secrets.

   ```json
   {
     "profile": "hosted",
     "acceptance": {"mode": "buffered"},
     "shared": {"control_database_url_file": "/run/secrets/porcupine-postgres"},
     "ducklake": {
       "s3": {"bucket": "example-analytics", "prefix": "porcupine", "region": "eu-west-1"},
       "cleanup_grace": "240h",
       "restore_window": "168h",
       "restore_max_reader_time": "1h",
       "restore_safety_margin": "24h",
       "restore_floor_file": "/run/porcupine/restore-floor"
     }
   }
   ```

   Set the PostgreSQL URL through `shared.control_database_url_file` or `shared.control_database_url`. If you also set `ducklake.postgres_url` or its file variant, it must resolve to the same URL. Use the same deployment configuration and pipeline encryption key on all workers. Set `storage.ducklake` if you need a specific disposable scratch directory. The hosted profile rejects local control paths, standalone receipt retention, and native backup settings.

   The generated configuration starts with `acceptance.mode: "buffered"`. To keep acknowledged requests through worker restarts, enable [durable admission](#durable-admission).

3. Configure the listener, public HTTPS ingress, and authentication. Apply gateway rate limits using verified tenant or credential identity. [Server settings](configuration.md) · [Access setup](../access.md)
4. Run `porcupine config check --config porcupine.json`, then start each worker with `porcupine --config porcupine.json`. Exercise [PostgreSQL and S3 recovery](#recovery-and-retention) and [verify readiness and delivery](instance-status.md#verify-delivery-before-routing-traffic) before routing traffic.

## Live ingestion and delivery

The worker admits or rejects each request as a unit. Live requests have a 1 MiB body limit, including after decompression. A full or draining worker returns HTTP 503 with `Retry-After`. Reuse the same producer IDs on retry. [Live acknowledgment contract](native-event-contract.md#acknowledgment-metadata)

| Buffer setting | Default |
| --- | --- |
| Dispatch trigger | 30 seconds in durable mode or 2 seconds in buffered mode, or 5 MiB for one project |
| Per worker | 64 MiB, 100,000 rows, and 1,024 active projects |
| Per project | 8 MiB and 10,000 rows |
| Concurrent flushes per worker | 8 |

The buffer limits cover pending and in-flight work, including overhead. Size process memory for handlers, native engines, and caches too. Flush retries can keep events in memory beyond the timer. A query can return `delivery.pending_unknown: true` because its worker cannot inspect other workers' buffers. Verify the expected events in SQL before treating a deployment as drained.

If a worker loses its PostgreSQL lease, `/readyz` returns 503 and the worker pauses write admission. The worker retains pending batches in memory and retries after acquiring a fresh lease. If recovery quarantines one project, all workers reject new ingestion for that project with `project_ingestion_quarantined` and `Retry-After: 1`. A successful recovery or flush clears the quarantine. [Instance status and quarantine reasons](instance-status.md#interpret-the-response)

### Durable admission

Set `acceptance.mode` to `"durable"` and set `storage.journal` to a SQLite path on a persistent local volume. Mount the whole parent directory, so the database and its WAL survive together. Give each worker exclusive access to its own journal and use a stable mapping from worker to volume across restarts. Standalone already writes to a local SQLite journal by default.

The worker responds after SQLite commits the complete request. It resumes pending work when the journal reopens and preserves the batch ID across retries. It removes delivered rows after DuckLake commits and the control store confirms publication. Retain the journal across restart and upgrade, and drain it before removing a worker volume or switching its admission mode. A permanently lost volume loses its pending rows. A volume on one node remains tied to that node unless the storage system can move it.

Scope the journal directory to the server user and protect the disk as event data. A deletion fence stops further delivery and removes that project's pending rows when the worker resumes the project. An offline volume can retain payloads until recovery or operator disposal. A point-in-time restore of shared state does not restore worker journals.

### Tune the hosted flush timer

In the hosted profile, set `acceptance.flush_interval` or `PORCUPINE_ACCEPTANCE_FLUSH_INTERVAL` to a duration from `1s` through `30s`. For example, use `"acceptance": {"mode": "buffered", "flush_interval": "10s"}`. When the setting is omitted, durable mode uses a 30-second timer and buffered mode uses a 2-second timer. A batch becomes eligible to flush when the oldest pending event reaches that age, the pending batch reaches 5 MiB, or it reaches one-third of the project event capacity (3,333 events by default). The count trigger gives the worker room to accept more events while the first batch commits. Requests stay atomic and traffic bursts can still fill the buffer.

### Choose the hosted live writer

`acceptance.live_writer` selects `duckdb` (the default) or `direct`. The direct writer is opt-in while its validation continues. Set `PORCUPINE_HOSTED_LIVE_WRITER` to override the file. The direct writer groups eligible projects at a worker-wide flush tick. The 5 MiB and event count triggers can still flush a project early. Each group admits up to 16 projects and 32 MiB of buffered work, with a 25-second deadline. Later groups take the remaining due projects. Busy projects retry on a subsequent tick.

The direct writer supports the pinned unencrypted DuckLake 1.1 layout. Encrypted catalogs and incompatible formats or layouts use DuckDB. DuckDB serves queries and runs imports, mutations, and history cleanup. Hosted compaction uses Go for compatible Parquet and DuckDB for exceptional files. [Hosted maintenance](ducklake-cleanup.md#hosted-profile)

With the direct writer, `acceptance.live_dedup_window` sets the UUID deduplication window on arrival time. It defaults to `48h`. Use `PORCUPINE_HOSTED_LIVE_DEDUP_WINDOW` to override the file. An event with the same UUID arriving outside the window can be accepted again. A replay of the same sealed journal batch still uses its original committed outcome. If two retained events share a UUID, a correction by UUID can be ambiguous. Use the same writer and window on every hosted worker.

A longer timer can combine more events into each flush and reduce S3 requests and CPU. It also delays query visibility. In durable mode, acknowledged requests are already in the SQLite journal and replay after a process restart. A longer timer keeps more pending rows in the journal and the worker buffer, and a permanently lost volume loses more of them. In buffered mode, it increases the time during which a worker crash can lose accepted events. For that reason, buffered mode keeps the 2-second default. Busy flush slots, provider latency, and retries can extend that time beyond the timer.

An earlier OVH test used a 2 vCPU worker with a 2 GiB server container, a 15-second timer, and resident engines at 128 MiB and one thread. In durable mode, 20 small projects and 2 large projects at a combined 640 events/s ran without HTTP 503 responses. The oldest pending event reached 17 seconds and the 99th-percentile query visibility was 22 seconds. In the 52-project test, raising the timer from 10 to 20 seconds reduced CPU per 1,000 events by 22% and raised 99th-percentile query visibility from 75 to 93 seconds.

In one hosted test, each case sent 24 HTTP events to one project at one event per second. With a 10-second timer, successful S3 PUTs fell from 55 to 15 without an event webhook and from 94 to 45 with a webhook. The 95th-percentile time from acknowledgment to successful flush rose from 2.147 to 10.148 seconds without a webhook and from 2.172 to 10.172 seconds with one. The test timed flush completion. Query visibility and webhook delivery were outside the measurement. [Measurement run](https://github.com/olup/porcupine/actions/runs/44723693790)

### Size hosted flush concurrency

Set `acceptance.flush_concurrency` or `PORCUPINE_HOSTED_FLUSH_CONCURRENCY` to an integer from 1 through 16. The default is 8 per worker in both hosted modes. The limit applies to live flush dispatch and to the coordinator sessions shared by live flushes and other project writes. A project can hold only one write session across workers. Go compaction reads and encodes files before attempting the write lock. It skips busy projects and holds one coordinator slot during its bounded batch of uploads and catalog commits. DuckDB maintenance yields between units when a writer is waiting on the same project.

The eight slots let more projects make progress while other flushes wait for PostgreSQL and S3. In the OVH test, an average of 3.48 of the four coordinator slots were busy while the engine and PostgreSQL used about one CPU core combined. On a two-core worker, eight flushes can still saturate CPU if batches grow or provider latency drops. Measure CPU with production-sized batches, queries, and maintenance before raising the limit.

At 256 MiB per engine, eight active flush engines have a combined 2 GiB DuckDB buffer-manager budget. Small flushes use much less than that. Sixteen have 4 GiB before accounting for other work and allocations. Fallback compaction and history cleanup can use a separate engine within the shared coordinator limit. Include queries, compaction, idle engines, native allocations, and the Go heap when sizing worker memory.

### Size hosted query concurrency

At startup the worker allows up to two queries per available CPU for a single-threaded engine, to overlap I/O. It divides this CPU budget by `ducklake.threads` and limits the result to the number of engine budgets that fit in half the detected memory. It uses Linux cgroup limits when visible and caps the pool at 64 slots. Set `query.max_concurrent` to lower the ceiling. Workers retain at least one slot.

At two CPUs, 2 GiB, and the default engine settings, the worker has four slots. It reserves one slot during live flushes and lets queries already running finish. Requests can wait for up to two seconds within their query deadline. Waiting projects take turns when a slot and their tenant budget allow. Shared tenant permits still apply across workers.

## Resident project engines

Live flushes that fall back to DuckDB use the project's engine. A hosted worker keeps up to `ducklake.max_open_projects` engines open and closes the least recently used idle engine when it needs another. Reopening an engine is expensive. In the OVH test above, an isolated 25-event flush used 0.52 CPU-seconds with a resident engine and 1.94 CPU-seconds when the engine had to reopen.

Hosted workers default to these engine settings. Explicit values override them.

| Setting | Hosted default |
| --- | --- |
| `ducklake.memory_mb` or `PORCUPINE_DUCKLAKE_MEMORY_MB` | 256 MiB per engine |
| `ducklake.threads` or `PORCUPINE_DUCKLAKE_THREADS` | 1 per engine |
| `ducklake.max_open_projects` or `PORCUPINE_DUCKLAKE_MAX_OPEN_PROJECTS` | 64 engines, the accepted maximum |

In the same test, 52 active projects sent events with a 10-second timer: 2 at 300 events/s and 50 at 2 events/s. With 4 resident engines, 24% of events were acknowledged and each flush used 2.45 combined CPU-seconds. With all 52 engines resident at 64 MiB and one thread, 85% were acknowledged and each flush used 0.47 CPU-seconds. With 35 small projects, a second thread per engine raised CPU per 1,000 events by 79% and reduced acknowledgments.

The memory setting caps each engine's DuckDB buffer manager. It does not reserve memory, so the product of resident engines and the setting overstates use. At the defaults that product is 16 GiB. In the test, each additional resident engine added about 7 MiB of RSS at 64 MiB. With 50 small and 2 large projects at 128 MiB and one thread, engine RSS peaked at 819 MiB. Measure RSS with your active projects and queries.

The 256 MiB default comes from a later OVH test on the same worker size. Three projects held 1.1 GB of aged history in 818 files, and readers replayed catalog, trend, funnel and retention requests for 10 minutes. At 128 MiB, 6% of requests finished within the 5-second deadline because each engine evicted Parquet blocks it was about to read again: the replay issued 8,419 S3 range requests. At 256 MiB, 86% succeeded with 1,051 range requests, and every failure fell in the first 2 minutes after the restart. Peak worker RSS rose from 457 to 567 MiB. 512 MiB and two threads reached 94% at 637 MiB.

An idle engine keeps the remote Parquet blocks that it read in DuckDB's file cache until it closes. When more than four engines can stay resident, each engine reports its cache size when a lease ends. While the reported caches together exceed four times `memory_mb`, the worker closes the idle engine with the largest cache. At the defaults, the cached data stays within 1 GiB. Engines in use are never closed, and a closed engine reopens on its next request. The limit covers the cache only. Active queries, flushes and maintenance can still use up to `memory_mb` each.

In a local Linux test with a 2 GiB container, 12 projects each read about 200 MB of Parquet from S3-compatible storage at 256 MiB and one thread. Each read left about 170 MiB of cache and added about 205 MiB of RSS. Without the cache limit, the process reached 1,951 MiB of RSS after 9 engines and the container killed it. With the limit, 6 engines stayed resident and RSS held near 1,330 MiB through two passes over all 12 projects. Writes also fill the cache: an engine that wrote 21,000 events held 10 MiB.

The 256 MiB setting also applies to interactive queries and exports on that engine. DuckDB can spill to the engine's temporary directory up to 256 MiB. Raise `memory_mb` or `threads`, or lower `max_open_projects`, on workers that run large queries.

Budget a PostgreSQL metadata connection for each resident engine and extra connections for transient engine work. Each coordinator session pins one connection from the control pool. That pool allows 16 connections plus one per configured flush slot above four, for 20 by default and 28 at 16 slots. The analytical registry pool has a separate ceiling of `max_open_projects` plus 16, or 80 by default. Multiply the per-worker budget by the number of workers and leave space for other PostgreSQL clients. Lower `max_open_projects` if resident engines exceed the database budget.

## Drain a worker

Remove the worker from the ingress before planned shutdown. Allow ten seconds for HTTP shutdown, 30 seconds for the buffer drain, and time for cleanup. The worker waits up to five more seconds for canceled analytics and maintenance after draining. In-flight flushes and other jobs can extend shutdown. Inspect the worker's shutdown result. If the drain fails in durable mode, restart with the same journal. In buffered mode, use stable producer IDs to retry interrupted writes and verify which acknowledged events reached DuckLake.

For a fleet-wide upgrade, pause producers, wait for expected events to become queryable, then drain every worker. [Upgrade procedure](../hosting.md#upgrade)

## Hosted budgets {#shared-budgets}

Hosted live admission checks a short-lived snapshot of policy and usage before buffering. Workers can admit events ahead of the published usage ledger and exceed the shared event or exception allowance. Exception counts reflect unique rows from published native commits. [Hosted usage accounting](../design/hosted-architecture.md#usage) · [Interactive query limits](tenants.md#interactive-query-limits)

## Native timeouts and worker supervision

The SQL deadline normally interrupts CPU execution. Native database and network calls are a separate boundary: a blocking PostgreSQL/libpq call or an in-flight object read can outlast context cancellation. Metadata connection, statement, lock, and TCP settings reduce those waits but do not make all native I/O immediately interruptible. A SQL timeout does not guarantee a prompt HTTP error response in every network failure.

If native execution has not returned by the SQL deadline plus both I/O allowances plus 15 seconds, Porcupine quarantines that project's interactive engine on this worker. New SQL, catalog, and profile executions for it return `503` with `analytics_engine_unhealthy`. Other healthy projects can continue while local and tenant capacity remains. The quarantine lasts until worker restart. Porcupine does not terminate the process because of a stuck query.

A failed renewal also cancels the affected project's active requests and quarantines its interactive engine. The keeper continues trying to renew while calls remain alive. Renewal and release are scoped to the original reservation token; neither can revive an expired reservation or change a replacement. A control operation has a two-second deadline.

If reservation loss cancels native work, its result is rejected even when the driver returns no error. The response is `503` with `query_permit_uncertain`, indicating shared-control availability rather than a quota refusal. Ordinary execution deadlines and client cancellation retain their existing error mapping. A failure or delay in delivery-status response processing cannot quarantine an engine whose native call has already returned.

Automatic expiry recovers capacity after a crash or lost heartbeat. It does not prove that native execution stopped. During a PostgreSQL network partition, an uninterruptible call may continue after its reservation expires and another worker receives the place. The tenant's physical concurrency can then exceed its configured limit. This is an accepted failure window, not a strict distributed execution guarantee. Local slots remain occupied until calls return.

On normal shutdown, the worker refuses new hosted analytical work, cancels active calls, and keeps renewing during the HTTP shutdown grace. `Service.Close` refuses to close its control connection while an interactive scope is still alive. When the process actually stops, remaining reservations expire without a final release. Run workers under a supervisor and allow time for the live ingress buffer to drain during planned shutdown. Clients whose responses were interrupted should retry with the same producer IDs. An interrupted request may already have committed.

The default local deployment retains its ordinary native query cancellation and process resource controls. It does not use shared reservation renewal or project quarantine.

## Recovery and retention

Keep control state and DuckLake metadata in one PostgreSQL recovery domain. Retain the private deployment configuration, signing material, and pipeline encryption keys separately. Test the deployed PostgreSQL and S3 services together before admitting traffic.

Set `cleanup_grace` to at least `restore_window + restore_max_reader_time + restore_safety_margin`. Include exports in the maximum reader duration. Keep referenced S3 objects readable for the entire restore window. Check the bucket lifecycle and delete markers. Restoring metadata to an earlier point can require restoring an object version before it is readable at its ordinary key.

Set `ducklake.restore_floor_file` to an absolute path containing one operator-verified RFC3339 timestamp for the earliest supported recovery point. Include secondary backups when choosing the floor. Replace the file atomically on each worker as recovery points expire. Keep the same floor across workers and restore at or after the last floor they used. Missing, invalid, or stale evidence leaves reclamation pending. [Cleanup behavior and status](ducklake-cleanup.md#hosted-profile)

### Restore PostgreSQL and S3 together

1. Fence all old writers. Isolate the recovery deployment from client traffic and block destination egress before starting workers. Keep restored outbound jobs paused during verification.
2. Recover PostgreSQL to the chosen point with both control state and DuckLake metadata. Restore access to the S3 objects referenced at that point, including analytical files and pending job inputs. Use the matching server build and retained private configuration.
3. Verify access, representative committed events, and pending job references. Check published checkpoints against retained native proofs. Validate destination decryption before resuming delivery.
4. Reapply credential revocations and deletion instructions recorded after the target. Rotate recovered access when you cannot reconcile credential history. Rotate the [usage epoch](usage.md) under operator control before publishing restored usage reports.
5. Reconnect clients and resume reviewed jobs. Previously delivered work can replay from an older recovery point. Webhook receivers can use stable delivery IDs to deduplicate it.

See the [recovery protocol](../design/hosted-architecture.md#recovery-and-retention) and the [PostgreSQL and S3 restore drill](../design/archive/hosted-restore-drill.md).

<a id="recovery-and-deletion"></a>

### Reclamation after deletion

Project and tenant deletion fence new work before reclamation. Managed project reclamation waits for both the verified restore floor and the grace since object inventory. Provider requests can outlive a worker. Reclamation relies on those calls settling within the grace. [Hosted deletion protocol](../design/hosted-architecture.md#deletion)
