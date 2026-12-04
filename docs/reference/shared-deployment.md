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

Each worker processes up to 32 capture requests at a time. When all slots are occupied, up to 64 additional requests can wait for up to 350 milliseconds before the capture handler reads their bodies. The worker returns HTTP 503 with `Retry-After: 1` if the waiting queue is full or the wait expires.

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

`acceptance.live_writer` defaults to `direct` in hosted mode. Set it to `duckdb` to use the DuckDB writer for all live flushes. `PORCUPINE_HOSTED_LIVE_WRITER` overrides the file. The direct writer groups eligible projects at a worker-wide flush tick. The 5 MiB and event count triggers can still flush a project early. Each group admits up to 16 projects and 32 MiB of buffered work, with a 25-second deadline. Later groups take the remaining due projects. Busy projects retry on a subsequent tick.

The direct writer supports the pinned unencrypted DuckLake 1.1 layout. A live flush for an encrypted catalog or another incompatible layout uses DuckDB for that project. The worker logs the project and reason and increments `porcupine_direct_live_fallbacks_total{reason}`. DuckDB serves queries and runs imports, mutations, and history cleanup. Hosted compaction uses Go for compatible Parquet and DuckDB for exceptional files. [Hosted maintenance](ducklake-cleanup.md#hosted-profile)

With the direct writer, `acceptance.live_dedup_window` sets the UUID deduplication window on arrival time. It defaults to `48h`. Use `PORCUPINE_HOSTED_LIVE_DEDUP_WINDOW` to override the file. An event with the same UUID arriving outside the window can be accepted again. A replay of the same sealed journal batch still uses its original committed outcome. If two retained events share a UUID, a correction by UUID can be ambiguous. Use the same writer and window on every hosted worker.

A longer timer can combine more events into each flush and reduce S3 requests and CPU. It also delays query visibility. In durable mode, acknowledged requests are already in the SQLite journal and replay after a process restart. A longer timer keeps more pending rows in the journal and the worker buffer, and a permanently lost volume loses more of them. In buffered mode, it increases the time during which a worker crash can lose accepted events. For that reason, buffered mode keeps the 2-second default. Busy flush slots, provider latency, and retries can extend that time beyond the timer.

An earlier OVH test used a 2 vCPU worker with a 2 GiB server container, a 15-second timer, and resident engines at 128 MiB and one thread. In durable mode, 20 small projects and 2 large projects at a combined 640 events/s ran without HTTP 503 responses. The oldest pending event reached 17 seconds and the 99th-percentile query visibility was 22 seconds. In the 52-project test, raising the timer from 10 to 20 seconds reduced CPU per 1,000 events by 22% and raised 99th-percentile query visibility from 75 to 93 seconds.

In one hosted test, each case sent 24 HTTP events to one project at one event per second. With a 10-second timer, successful S3 PUTs fell from 55 to 15 without an event webhook and from 94 to 45 with a webhook. The 95th-percentile time from acknowledgment to successful flush rose from 2.147 to 10.148 seconds without a webhook and from 2.172 to 10.172 seconds with one. The test timed flush completion. Query visibility and webhook delivery were outside the measurement. [Measurement run](https://github.com/olup/porcupine/actions/runs/44723693790)

### Size hosted flush concurrency

Set `acceptance.flush_concurrency` or `PORCUPINE_HOSTED_FLUSH_CONCURRENCY` to an integer from 1 through 16. The default is 8 per worker in both hosted modes. The limit applies to live flush dispatch and to the coordinator sessions shared by live flushes and other project writes. A project can hold only one write session across workers. Go compaction reads and encodes files before attempting the write lock. It skips busy projects and holds one coordinator slot during its bounded batch of uploads and catalog commits. DuckDB maintenance yields between units when a writer is waiting on the same project.

The eight slots let more projects make progress while other flushes wait for PostgreSQL and S3. In the OVH test, an average of 3.48 of the four coordinator slots were busy while the engine and PostgreSQL used about one CPU core combined. On a two-core worker, eight flushes can still saturate CPU if batches grow or provider latency drops. Measure CPU with production-sized batches, queries, and maintenance before raising the limit.

Hosted analytical admission sets aside one slot while live flushes are active. It pauses new queries when capture requests are waiting for the HTTP guard or when the live buffer is nearly full or substantially behind its flush schedule. Queries already running can finish alongside flushes. Fallback compaction and history cleanup use a private engine within the worker memory budget.

## Interactive reads

Hosted workers use short-window CPU pressure from a dedicated Linux cgroup v2. They pause new reads when the share of time with runnable tasks waiting for CPU reaches 45%, and resume when it drops below 35%. The probe includes visible ancestors with CPU quotas. When the worker shares its own cgroup with other processes or the pressure data is unavailable, it allows up to two reads per effective CPU, within the worker's hard ceiling and live-flush reservation.

The worker's hard ceiling is the number of query engine reservations that fit in its read budget plus the effective CPU count. At most 64 queries can execute concurrently per worker. Set `query.max_concurrent` or `PORCUPINE_QUERY_MAX_CONCURRENT` to impose a lower ceiling. Existing tenant policies keep their stored limits. A tenant provisioned with a two-query limit still has two shared permits across workers. An operator can update that limit through the [tenant budgets API](tenants.md#interactive-query-limits).

Queries wait in arrival order within each project. The queue rotates among projects and gives requests up to two seconds while leaving time for execution. It also caps the number of waiting requests to bound memory during a burst. When the worker refuses capacity, it returns HTTP 429 with `worker_limited` and `Retry-After: 1`.

Identical supported scalar aggregates over `events` can share an overlapping execution. Every caller must authorize the same project and match the credential's access scope, the SQL and parameters, the time range, and the DuckLake snapshot. The worker drops shared results when the execution finishes.

## Resident project engines

Live flushes that fall back to DuckDB use the project's engine. A hosted worker keeps up to `ducklake.max_open_projects` engines open and closes the least recently used idle engine when it needs another. Reopening an engine is expensive. In the OVH test above, an isolated 25-event flush used 0.52 CPU-seconds with a resident engine and 1.94 CPU-seconds when the engine had to reopen.

At startup, workers load the required DuckDB extensions in a probe engine with signature verification enabled. Before opening an engine, the worker uses `stat` to compare each extension file's device, inode, size, and modification time with the recorded values. When all values match, the worker loads the installed files by absolute path and turns off unsigned loading before handing off the engine. A changed or missing file sends that engine through DuckDB's signed loader and logs a warning once per process.

An in-place edit that preserves the file's size and modification time passes the identity check. A file can also change between `stat` and `LOAD`. Production container images store the extensions on a read-only filesystem.

Hosted workers use these defaults. The worker memory budget can reduce the effective per-engine limit and the number of resident engines.

| Setting | Hosted default |
| --- | --- |
| `ducklake.memory_mb` or `PORCUPINE_DUCKLAKE_MEMORY_MB` | 256 MiB per engine |
| `ducklake.threads` or `PORCUPINE_DUCKLAKE_THREADS` | 1 per engine |
| `ducklake.max_open_projects` or `PORCUPINE_DUCKLAKE_MAX_OPEN_PROJECTS` | 64 engines, the accepted maximum |

In the same test, 52 active projects sent events with a 10-second timer: 2 at 300 events/s and 50 at 2 events/s. With 4 resident engines, 24% of events were acknowledged and each flush used 2.45 combined CPU-seconds. With all 52 engines resident at 64 MiB and one thread, 85% were acknowledged and each flush used 0.47 CPU-seconds. With 35 small projects, a second thread per engine raised CPU per 1,000 events by 79% and reduced acknowledgments.

The 256 MiB default comes from a later OVH test on the same worker size. Three projects held 1.1 GB of aged history in 818 files, and readers replayed catalog, trend, funnel and retention requests for 10 minutes. At 128 MiB, 6% of requests finished within the 5-second deadline because each engine evicted Parquet blocks it was about to read again: the replay issued 8,419 S3 range requests. At 256 MiB, 86% succeeded with 1,051 range requests, and every failure fell in the first 2 minutes after the restart. Peak worker RSS rose from 457 to 567 MiB. 512 MiB and two threads reached 94% at 637 MiB.

### Worker memory budget

At startup, a hosted worker uses the smallest finite Linux memory cgroup limit it can read, including parent limits. If no finite limit is visible, it budgets for 2 GiB. The budget is per worker process.

| Allocation | Share of worker limit | With a 2 GiB limit |
| --- | ---: | ---: |
| Project and private DuckDB engines | 50% | 1,024 MiB |
| Go runtime soft limit | 30% | 614 MiB |
| Live admission, within the Go share | 12.5% | 256 MiB |
| Staged direct Parquet buffers, within the Go share | 6.25% | 128 MiB |
| Other native allocations and operating system headroom | 20% | 410 MiB |

An opening or leased engine charges its current DuckDB buffer limit and 16 MiB for native overhead. Interactive reads start with a buffer limit of up to 48 MiB. A read that runs out of buffer memory can retry at the configured limit if the worker has enough memory and the request has time left. Writes and private maintenance engines still use the configured limit. The read budget leaves room for one full engine, so a native live flush can obtain a lease even when reads reach their budget.

An idle engine charges its last reported DuckDB memory use, including cached remote Parquet blocks, plus the same overhead. When the total would exceed the engine share, the worker closes idle engines in least-recently-used order. The worker can also close idle engines or refuse new leases as cgroup usage excluding inactive file pages approaches 80% of the limit. Queries return `worker_limited` when active work occupies the available memory, and live flushes retry if they cannot obtain a lease.

The Go runtime includes journal data, HTTP handlers, and direct Parquet work. Direct compaction divides the Go space outside the queue and staging limits between its preparation workers. A 2 GiB worker prepares up to two compactions at once and uses up to 38 MiB per unit for each of the input, decoded-row, and Arrow limits. Lower `queue.max_bytes` and `GOMEMLIMIT` settings still apply. The live admission limit takes effect for new requests. A worker can replay a journal that exceeds a newly lowered limit. Direct flushes and compaction share a staged Parquet buffer budget and can run up to 64 PUTs across the worker. A direct PUT starts its [object-request timeout](ducklake-s3.md) after getting a slot, within the group deadline. A successful PUT keeps its result while peers finish. A timed-out PUT leaves the object's state for the upload ledger to reconcile and the sealed batch retries with its original ID.

DuckDB's memory limit covers its buffer manager. The 16 MiB charge and cgroup headroom account for other memory approximately, so measure total process and cgroup usage with your workload. DuckDB can spill up to 256 MiB to each engine's temporary directory.

Budget a PostgreSQL metadata connection for each resident engine and extra connections for transient engine work. Each coordinator session pins one connection from the control pool. That pool allows 16 connections plus one per configured flush slot above four, for 20 by default and 28 at 16 slots. The analytical registry pool has a separate ceiling of `max_open_projects` plus 16, or 80 by default. Multiply the per-worker budget by the number of workers and leave space for other PostgreSQL clients. Lower `max_open_projects` if resident engines exceed the database budget.

## Drain a worker

Remove the worker from the ingress before planned shutdown. Allow ten seconds for HTTP shutdown, 30 seconds for the buffer drain, and time for cleanup. The worker waits up to five more seconds for canceled analytics and maintenance after draining. In-flight flushes and other jobs can extend shutdown. Inspect the worker's shutdown result. If the drain fails in durable mode, restart with the same journal. In buffered mode, use stable producer IDs to retry interrupted writes and verify which acknowledged events reached DuckLake.

For a fleet-wide upgrade, pause producers, wait for expected events to become queryable, then drain every worker. [Upgrade procedure](../hosting.md#upgrade)

## Hosted budgets {#shared-budgets}

Hosted live admission checks a short-lived snapshot of policy and usage before buffering. Workers can admit events ahead of the published usage ledger and exceed the shared event or exception allowance. Exception counts reflect unique rows from published native commits. [Hosted usage accounting](../design/hosted-architecture.md#usage) · [Interactive query limits](tenants.md#interactive-query-limits)

## Native timeouts and worker supervision

The SQL deadline normally interrupts CPU execution. Native database and network calls are a separate boundary: a blocking PostgreSQL/libpq call or an in-flight object read can outlast context cancellation. Metadata connection, statement, lock, and TCP settings reduce those waits but do not make all native I/O immediately interruptible. A SQL timeout does not guarantee a prompt HTTP error response in every network failure.

If the execution scope is still active at the SQL deadline plus both I/O allowances plus 15 seconds, Porcupine quarantines that project's interactive engine on this worker. New SQL, catalog, and profile executions for the project return `503 analytics_engine_unhealthy` with `Retry-After: 1`. Other projects can continue while capacity remains. After the affected scopes return, the worker finishes permit and project activity cleanup, releases the local slots, and retires the idle engine. The next query can open a fresh engine. If a writer or maintenance task still leases the engine, recovery waits for it to become idle.

A failed renewal also cancels the affected project's active requests and quarantines its interactive engine. The keeper continues trying to renew while calls remain alive. Renewal and release are scoped to the original reservation token. Renewal can extend an unexpired reservation. Release can delete only the worker's original token. After all affected calls return, the quarantine stays in place until PostgreSQL confirms cleanup, including when a release finds the original permit already gone. If PostgreSQL is unreachable, the worker retries cleanup. A control operation has a two-second deadline.

If reservation loss cancels native work, its result is rejected even when the driver returns no error. The response is `503` with `query_permit_uncertain`, indicating shared-control availability rather than a quota refusal. Ordinary execution deadlines and client cancellation retain their existing error mapping. A failure or delay in delivery-status response processing cannot quarantine an engine whose native call has already returned.

Automatic expiry recovers shared capacity after a crash or lost heartbeat. During a PostgreSQL network partition, an uninterruptible call may continue after its reservation expires and another worker receives the place. The tenant's physical concurrency can then exceed its configured limit. Local slots and quarantine stay in place while those calls are alive.

`/readyz` checks whether the worker is draining and whether storage and hosted admission are available. Query quarantine and exhaustion of query slots leave readiness unchanged because the worker can still accept events. Removing it from the ingress would also remove that capture capacity. Instance administrators can inspect affected projects in [instance status](instance-status.md). [Query metrics and logs](observability.md) show watchdog firings and recoveries.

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
