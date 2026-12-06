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

## Place and size compaction runners

The default server configuration enables all three roles (`capture,query,jobs`). The serving process accepts events and handles interactive requests; a supervised lower-priority child runs compaction with a separate memory budget and stops claiming new units under pressure. This placement needs no extra deployment service. Standalone mode keeps its in-process maintenance.

For a separately supervised hosted pool, use the same server binary and private hosted configuration, pointing to the same PostgreSQL control and catalog metadata and analytical S3 storage:

```sh
porcupine --config worker.json serve --roles capture,query
porcupine --config runner.json serve --roles jobs
```

Run these as separate supervised processes. Only serving processes belong in the ingress origin pool. A jobs-only runner has no HTTP or metrics listener; monitor process health at the supervisor and shared backlog and file counts from a metrics-enabled serving worker. It uses disposable scratch space, not a durable capture journal. Preserve the private journal volume of every durable capture worker. Do not copy live journal files into the job pool. You can also run `porcupine --config runner.json job run --kinds compact --until-idle` for a bounded batch of currently claimable work; this is not a promise the queue will stay empty.

Compaction, asynchronous exports and scheduled SQL-to-S3 windows use this queue. Imports, history cleanup and other server tasks retain their existing execution paths. The scheduler runs independently of train publication. Keep at least one jobs runner available, or arrange an external supervisor to launch runners as work becomes eligible. No built-in autoscaler is required or provided.

Set `jobs.concurrency` (`PORCUPINE_JOB_CONCURRENCY`) for compaction slots and `jobs.export_concurrency` (`PORCUPINE_JOB_EXPORT_CONCURRENCY`) for export and scheduled SQL-to-S3 slots. Each defaults to one and accepts 1–16 per runner. Slots are reserved for their own kind, not shared; a long export cannot occupy compaction slots. The limit counts work units, not a guarantee of progress under resource pressure. Set `jobs.memory_mb` for colocated children; dedicated runners use their own process resource limits. [Role settings](configuration.md#hosted-background-job-roles)

**Keep colocated jobs as the default.** A single Bench C placement comparison measured three machines capped at 2 vCPU and 2 GiB each, four unit slots per runner, 100 loaded projects and 2,000 offered events/s for twenty minutes. Three colocated workers passed the final-ten-minute file slope gate (−85.25 loaded active event files/min); two capture/query workers plus one jobs-only runner failed it (+61.62/min). Both reached 99.995375% acknowledgment by cutoff. Dedicated lowered total PostgreSQL traffic (25.648 vs 38.179 statements/s), but file growth continued. The test replaced one colocated worker with a dedicated runner; it did not measure adding a runner or a dedicated sizing curve. Both arms grew active file inventories over the full twenty minutes. These results do not establish steady-state compaction capacity.

Before using a dedicated pool, measure the oldest pending age, loaded-project active file trend, capture acknowledgment, query latency and PostgreSQL load over representative sustained traffic, including period boundaries and quiet backlogs. Scale the pool and its resources against those observations; a single runner sized like a capture worker is not a proven replacement for three colocated runners. Verify that capture still meets your service objective. Use [operator backlog](instance-status.md#hosted-job-backlog) and [private metrics](observability.md#hosted-background-jobs), and see the [benchmark](../design/background-jobs.md#integrated-phase-1-and-2-bench-c) for the observed limits.

## Route several workers

Use project affinity in your ingress when it can resolve the canonical project ID. Porcupine does not include a project-aware router. [Routing design](../design/hosted-architecture.md#routing-several-workers)

The current HTTP routes expose project identity in different places:

| Request | Routing input |
| --- | --- |
| Native capture, `POST /ingest/v1/events` | `X-Porcupine-Key` or a project-scoped bearer credential with `events:write`. |
| PostHog capture, `POST /capture/`, `/batch/`, `/i/v0/e/`, or `/e/` | `api_key`, `token`, or `properties.token` in the root object or individual events. All nonempty keys must match. Backend clients can also supply a bearer credential. |
| Segment capture, `POST /v1/track`, `/v1/page`, `/v1/identify`, or `/v1/batch` | HTTP Basic username with an empty password, or the root `writeKey`. If both are present, they must match. Backend clients can also supply a bearer credential. |
| Interactive SQL, schema, catalog, and event profile requests | The `{id}` in `/api/v1/projects/{id}/...`. |
| MCP, `/mcp` | No project ID in the URL. Affinity requires resolving the project argument or a single-project credential. |

Resolve capture credentials using a private credential-to-project map, keyed by credential digest. Maintain that map across provisioning, rotation, and revocation. For a bearer credential with multiple project grants, resolve the project using a verified ingestion key as the selector and check the grant. Do not use a payload's project ID, a raw bearer token, or a client IP address as the affinity key. Never log credentials or capture bodies at the ingress. The worker's authorization remains authoritative, including when the ingress map is stale.

If you decode capture bodies to find routing credentials, support the original transports and size limits. PostHog supports JSON, gzip, `compression=gzip-js`, and unmarked gzip on `/e/`. All three live adapters accept `compression=base64` with the `data` form field. Preserve the original request and headers when forwarding. There is no universal project routing header in the current API. Adding a custom header requires client changes and CORS support, and `navigator.sendBeacon` cannot set custom headers. [Native and Segment ingestion](native-and-segment-ingestion.md) · [PostHog compatibility](compatibility.md)

To avoid decoding bodies, expose project-specific hostnames at the ingress, or project-specific path prefixes for clients that support them. Map each to a canonical project ID for routing and strip any added path prefix before forwarding to Porcupine. SDKs can keep their existing credential fields, body formats, and capture routes. Treat the hostname or prefix only as a routing hint. The receiving worker must still authorize the project from the credentials.

Exclude jobs-only runners and route capture and query requests only to workers with the respective serving roles. Rank eligible workers by rendezvous hashing over the project ID and a stable worker identity. Use that ranking for both capture and queries. Skip workers that fail `/readyz` or reach your ingress in-flight limit, and choose the next-ranked eligible worker before forwarding the request. The ingress can also use recent, bounded admission pressure signals to skip a worker for new requests. Set separate capture and query concurrency limits at the ingress to protect capture capacity. If you cannot resolve affinity, use ordinary load balancing across eligible workers and let the receiving worker validate the request.

For forwarded capture, permit a bounded failover attempt only for a verified rejection before admission. Current implementation examples are HTTP 503 with `Retry-After: 1` and an exact JSON `error` value of `temporarily_unavailable`, `buffer is full`, `buffer is unavailable or draining`, or `project buffer is retrying a flush`. The first comes from the pre-handler concurrency guard. The others are buffer checks before accepting the request. These message strings are not a stable API contract. Verify the rejection behavior against the deployed server version before depending on it. If no eligible worker remains, return the refusal and its retry delay. Do not loop across a saturated fleet. Disable generic automatic POST retries for timeouts, connection resets, journal errors, and other 503 responses. An interrupted response does not prove that admission failed. Producers should preserve native `message_id`, PostHog `uuid`, or Segment `messageId` on retries. [Live admission and stable IDs](native-and-segment-ingestion.md#receipts-and-logical-sources)

On worker removal, stop forwarding new requests to that worker and [drain it](#drain-a-worker). If a durable worker crashes, restart it with its own journal volume even if the ingress has redirected all its traffic. Affinity can change without moving the journal or waiting for its replay. A permanent volume loss cannot be recovered by routing to another worker.

## Live ingestion and delivery

The worker admits or rejects each request as a unit. Live requests have a 1 MiB body limit, including after decompression. A full or draining worker returns HTTP 503 with `Retry-After`. Reuse the same producer IDs on retry. [Live acknowledgment contract](native-event-contract.md#acknowledgment-metadata)

Each worker processes up to 32 capture requests at a time. When all slots are occupied, up to 64 additional requests can wait for up to 350 milliseconds before the capture handler reads their bodies. The worker returns HTTP 503 with `Retry-After: 1` if the waiting queue is full or the wait expires.

| Buffer setting | Default |
| --- | --- |
| Flush interval | 30 seconds in durable mode or 2 seconds in buffered mode |
| Per worker | 64 MiB and 100,000 rows. The DuckDB writer also limits admission to 1,024 active projects. |
| Per project | 8 MiB and 10,000 rows |
| Concurrent flushes per worker | 8 |

The buffer limits cover pending and in-flight work, including overhead. Size process memory for handlers, native engines, and caches too. Flush retries can keep events in memory beyond the timer. A query can return `delivery.pending_unknown: true` because its worker cannot inspect other workers' buffers. Verify the expected events in SQL before treating a deployment as drained.

If a worker loses its PostgreSQL lease, `/readyz` returns 503 and the worker pauses write admission. The worker retains pending batches in memory and retries after acquiring a fresh lease. Capture authority invalidates on PostgreSQL notifications and pauses when the worker detects that the notification connection has closed or when the last successful version check is 33 seconds old. As workers observe a project quarantine, they reject ingestion for that project with `project_ingestion_quarantined` and `Retry-After: 1`. A successful recovery or flush clears the quarantine. [Instance status and quarantine reasons](instance-status.md#interpret-the-response)

### Durable admission

Set `acceptance.mode` to `"durable"` and set `storage.journal` to a SQLite path on a persistent local volume. Mount the whole parent directory, so the database and its WAL survive together. Give each worker exclusive access to its own journal and use a stable mapping from worker to volume across restarts. Standalone already writes to a local SQLite journal by default.

The worker responds after SQLite commits the complete request. It resumes pending work when the journal reopens and preserves the batch ID across retries. It removes delivered rows after DuckLake commits and the control store confirms publication. Retain the journal across restart and upgrade, and drain it before removing a worker volume or switching its admission mode. A permanently lost volume loses its pending rows. A volume on one node remains tied to that node unless the storage system can move it.

Scope the journal directory to the server user and protect the disk as event data. A deletion fence stops further delivery and removes that project's pending rows when the worker resumes the project. An offline volume can retain payloads until recovery or operator disposal. A point-in-time restore of shared state does not restore worker journals.

### Tune the hosted flush timer

In the hosted profile, set `acceptance.flush_interval` or `PORCUPINE_ACCEPTANCE_FLUSH_INTERVAL` to a duration from `1s` through `30s`. For example, use `"acceptance": {"mode": "buffered", "flush_interval": "10s"}`. When the setting is omitted, durable mode uses a 30-second timer and buffered mode uses a 2-second timer. The `duckdb` writer uses a timer for each project based on its oldest pending event and can flush sooner at 5 MiB or one-third of its nominal event capacity. Requests stay atomic and traffic bursts can still fill the buffer.

With hosted durable admission and the direct writer, set `acceptance.adaptive_flush` or `PORCUPINE_ACCEPTANCE_ADAPTIVE_FLUSH` to `true` to opt in to a shorter timer. After five seconds, the worker checks its charged queue occupancy, including in-flight work. It departs early if occupancy is below 5% of its event capacity and 5% of the smaller of its byte capacity and train limit, process CPU usage is below half of its CPU capacity, and the preceding train cycle took less than five seconds. Otherwise it keeps the configured `flush_interval` as the maximum timer. A configured interval of five seconds or less is unchanged. CPU usage includes active queries and native execution; missing CPU samples keep the longer timer. Pressure departures and byte-limited follow-up groups still bypass the timer. The setting defaults to `false` and does not change journal acknowledgment or the two-exchange warm write path. Busy flush slots, provider latency, and retries can delay publication beyond the timer.

In single five-minute runs offering 100 events/s across ten projects with two scheduled queries/s and dashboard traffic, adaptive departures reduced public query visibility p95 from 54.65 to 26.37 seconds. Both runs acknowledged all scheduled events by cutoff, but PostgreSQL statements increased from 14.26 to 18.33 per second and more small data files accumulated. At 1,000 events/s across 100 projects, the adaptive run retained the 30-second timer and had worse capture and query results than the fixed-timer candidate. Keep the default timer unless the visibility benefit is worth the extra load in your deployment. [PR #265](https://github.com/olup/porcupine/pull/265)

### Choose the hosted live writer

`acceptance.live_writer` defaults to `direct` in hosted mode. Set it to `duckdb` to use the DuckDB writer for all live flushes. `PORCUPINE_HOSTED_LIVE_WRITER` overrides the file.

The direct writer on each worker groups all ready projects once per flush interval. Groups have a 64 MiB charge limit and a 25-second deadline. If the ready work exceeds 64 MiB, the excess can depart in a separate group without waiting for the next tick. A worker can also flush early when its queue reaches 90% of its event or byte capacity, or a project reaches 75% of its nominal capacity. The oldest eligible project gets first choice, then projects under pressure. With durable admission, the worker seals the newly selected journal batches in one SQLite transaction before starting the group. Retries honor backoff and retain the original batch ID. Monitor early and capacity-driven departures with `porcupine_flush_train_departures_total`.

A train object upload can make at most two PUT attempts on transient failures, within the group deadline. If the retry finds an object already at the reserved key, the worker verifies the exact object bytes before accepting it. If transient failures exhaust the attempts, the sealed batch stays queued for retry. The deferral does not itself block further admission, but all existing queue limits and project fences still apply. Permanent failures retain their previous handling.

A warm group of ordinary live events reserves work before S3 uploads and publishes after the uploads on the same PostgreSQL connection. Cold catalogs, UUID index catch-up, identity work, live outputs, and recovery can require more work. [Grouped direct writes](../design/hosted-architecture.md#grouped-direct-writes)

A direct-writer project can use up to twice its nominal queue limits of 10,000 events and 8 MiB. Borrowing requires the whole worker queue, including the new request and in-flight work, to fit within half of both its event and byte capacity. The worker always enforces the full queue limits.

The direct writer supports the pinned unencrypted DuckLake 1.1 layout. A live flush for an encrypted catalog or another incompatible layout uses DuckDB for that project. The worker logs the project and reason and increments `porcupine_direct_live_fallbacks_total{reason}`. DuckDB serves queries and runs imports, mutations, and history cleanup. Hosted compaction uses Go for compatible Parquet and DuckDB for exceptional files. [Hosted maintenance](ducklake-cleanup.md#hosted-profile)

With the direct writer, `acceptance.live_dedup_window` sets the UUID deduplication window on arrival time. It defaults to `48h`. Use `PORCUPINE_HOSTED_LIVE_DEDUP_WINDOW` to override the file. An event with the same UUID arriving outside the window can be accepted again. A replay of the same sealed journal batch still uses its original committed outcome. If two retained events share a UUID, a correction by UUID can be ambiguous. Use the same writer and window on every hosted worker.

A longer timer can combine more events into each flush and reduce S3 requests and CPU. It also delays query visibility. In durable mode, acknowledged requests are already in the SQLite journal and replay after a process restart. A longer timer keeps more pending rows in the journal and the worker buffer, and a permanently lost volume loses more of them. In buffered mode, it increases the time during which a worker crash can lose accepted events. For that reason, buffered mode keeps the 2-second default. Busy flush slots, provider latency, and retries can extend that time beyond the timer.

In two five-minute OVH runs on `5ace119`, the direct writer used 6.72 S3 PUTs/s at 30 seconds and 20.36 at 10 seconds. PostgreSQL used 0.181 and 0.460 CPU-seconds per second, respectively. Both runs offered 1,000 events/s across 100 projects and sent no queries during measurement. A separate 30-second run with public SQL probes reported 59.73 seconds p95 visibility, with 29 of 30 probes resolved. [Measurement setup and results](https://github.com/olup/porcupine/pull/244)

An earlier OVH test used a 2 vCPU worker with a 2 GiB server container, a 15-second timer, and resident engines at 128 MiB and one thread. In durable mode, 20 small projects and 2 large projects at a combined 640 events/s ran without HTTP 503 responses. The oldest pending event reached 17 seconds and the 99th-percentile query visibility was 22 seconds. In the 52-project test, raising the timer from 10 to 20 seconds reduced CPU per 1,000 events by 22% and raised 99th-percentile query visibility from 75 to 93 seconds.

In one hosted test, each case sent 24 HTTP events to one project at one event per second. With a 10-second timer, successful S3 PUTs fell from 55 to 15 without an event webhook and from 94 to 45 with a webhook. The 95th-percentile time from acknowledgment to successful flush rose from 2.147 to 10.148 seconds without a webhook and from 2.172 to 10.172 seconds with one. The test timed flush completion. Query visibility and webhook delivery were outside the measurement. [Measurement run](https://github.com/olup/porcupine/actions/runs/44723693790)

### Size hosted flush concurrency

Set `acceptance.flush_concurrency` or `PORCUPINE_HOSTED_FLUSH_CONCURRENCY` to an integer from 1 through 16. The default is 8 per worker in both hosted modes. The limit applies to live flush dispatch and to the coordinator sessions shared by live flushes and other project writes. The direct writer runs one normal group at a time. Oversized requests and split recovery can use the other flush slots. A project can hold only one write session across workers. Go compaction reads and encodes files before attempting the write lock. It skips busy projects and holds one coordinator slot during its bounded batch of uploads and catalog commits. DuckDB maintenance yields between units when a writer is waiting on the same project.

In an earlier OVH test, an average of 3.48 of the four coordinator slots were busy while the engine and PostgreSQL used about one CPU core combined. On a two-core worker, eight flushes can still saturate CPU if batches grow or provider latency drops. Measure CPU with production-sized batches, queries, and maintenance before raising the limit.

Hosted analytical admission sets aside one query slot while live flushes are active. Queries already running can finish alongside flushes. Fallback compaction and history cleanup use a private engine within the worker memory budget. [Interactive query ceilings](configuration.md#interactive-query-ceilings)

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

An opening or leased engine charges its configured DuckDB memory limit and 16 MiB for native overhead. An idle engine charges its last reported DuckDB memory use, including cached remote Parquet blocks, plus the same overhead. When the total would exceed the engine share, the worker closes the least recently used idle engine. If the least recently used engine is an idle query engine, the worker first looks for idle query engines used at most once or last used more than 30 seconds ago. If active work still occupies the budget, queries return HTTP 429 with `worker_limited` and live flushes retry. The worker can also close idle engines or refuse new engine leases when cgroup usage excluding inactive file pages reaches 80% of the limit.

The Go runtime includes journal data, HTTP handlers, and direct Parquet work. Direct compaction divides the Go space outside the queue and staging limits between its preparation workers. A 2 GiB worker prepares up to two compactions at once and uses up to 38 MiB per unit for each of the input, decoded-row, and Arrow limits. Lower `queue.max_bytes` and `GOMEMLIMIT` settings still apply. The live admission limit takes effect for new requests. A worker can replay a journal that exceeds a newly lowered limit. Direct flushes and compaction share a staged Parquet buffer budget and can run up to 64 PUTs across the worker. A direct PUT starts its [object-request timeout](ducklake-s3.md) after getting a slot, within the group deadline. A successful PUT keeps its result while peers finish. A timed-out PUT leaves the object's state for the upload ledger to reconcile and the sealed batch retries with its original ID.

DuckDB's memory limit covers its buffer manager. The 16 MiB charge and cgroup headroom account for other memory approximately, so measure total process and cgroup usage with your workload. DuckDB can spill up to 256 MiB to each engine's temporary directory.

Budget a PostgreSQL metadata connection for each resident engine that attaches the shared catalog, one session each for capture-authority and maintenance notifications, one for query-owned metadata notifications when enabled, and extra connections for transient engine work. Interactive engines with worker-owned manifests or local catalog copies do not need a resident PostgreSQL attachment. They share the same resident engine budget. Each control coordinator session pins one connection from the control pool. The query-owned metadata listener uses its own connection to the analytical metadata database outside the pools. The control pool allows 16 connections plus one per configured flush slot above four, for 20 by default and 28 at 16 slots. The analytical registry pool has a separate ceiling of `max_open_projects` plus 16, or 80 by default. Multiply the per-worker budget by the number of workers and leave space for other PostgreSQL clients. Lower `max_open_projects` if resident engines exceed the database budget.

### Hosted query caches

Hosted workers use in-memory, project-scoped file manifests for interactive analytics by default when the Parquet cache is enabled. If a manifest is not ready, the first read for a project waits for the worker to load and validate it. Concurrent reads share that work. Once the manifest is ready, the worker gives DuckDB views over local Parquet files or scoped cached ranges without a DuckLake attachment or a PostgreSQL call from the native reader, even when opening a new engine. Credential checks, shared admission, background reconciliation, and writes can still require PostgreSQL. DuckLake remains the durable catalog and write path.

The worker listens for committed catalog-head notifications and refreshes only affected tracked manifests. Direct live and compaction commits update a matching local manifest immediately, and other local file-changing commits require a fresh manifest. The worker also checks tracked catalog heads in batches at the configured live flush interval and after reconnecting, recovering missed notifications. Projects without a manifest or pending hydration are loaded only on demand. Reads on other workers can lag a remote commit until a successful notification refresh or reconciliation. The worker does not admit a manifest whose last successful head check is more than two intervals old. Refresh delays can still cause query retries. The flush timer is not an end-to-end visibility guarantee.

The worker retains up to 256 project manifests, with an estimated metadata budget of 64 MiB in total and 16 MiB per project. Hydration reads at most 25,000 joined file descriptors per project. In-flight reads and refreshes can retain extra metadata.

Projects with unsupported catalog layouts, including mapped files, deletion vectors, unsupported encryption metadata, or inline data or deletes, use the DuckLake reader. Projects with uninitialized legacy registry entries or file sets that exceed the worker's metadata budget can also fall back. Known catalog identity or schema integrity failures reject the read instead of falling back. Monitor fallback attempts by reason with [`porcupine_hosted_query_owned_fallbacks_total{reason}`](observability.md#read-the-dashboard). Set `ducklake.query_owned_metadata: false` or `PORCUPINE_DUCKLAKE_QUERY_OWNED_METADATA=false` to use the DuckLake reader for every project. Disabling the Parquet cache also selects the DuckLake reader, unless you explicitly enable worker-owned metadata, in which case configuration validation fails.

Hosted workers also share eligible concurrent SQL reads of the same published manifest and retain small successful results in a process-local cache. A matching request must use the same project, credential scope, effective limits, SQL text (ignoring outer ASCII whitespace), bindings, and time range; it must still pass authorization. Each request keeps its own deadline and response limits. Queries that cannot pin a supported manifest, use clock-sensitive expressions, or have an effective result limit above 1 MiB follow the ordinary path. The result cache never extends the lifetime of a manifest: a changed or invalidated publication cannot serve cache hits. This does not add any delay to visibility.

By default, the worker retains up to 1,024 completed results with a 16 MiB estimated memory budget and a 256 KiB charge limit per entry, separate from the Parquet cache. It also allows up to 256 distinct shared executions and 32 participants per identical execution. A separate worker-wide limit of 256 participants includes cache hits, cache-only reads, and shared reads. Ordinary query admission still bounds native execution. In-flight responses and per-request copies use additional memory. Use [query result reuse settings](configuration.md#hosted-query-result-reuse) to tune or disable either mechanism. Monitor reuse with `porcupine_hosted_query_result_cache_total{outcome}`. Each worker starts with an empty process-local result cache. Long-window queries with supported exact aggregate shapes may also reuse shared closed-month partials in S3. Only real queries fill those objects; a new file-set version prevents reuse after a late event, mutation, or compaction. The caller still needs current authorization for the project. The shared partial cache is separate from the worker-local whole-result cache.

See the [worker-owned metadata design](../design/query-owned-metadata.md) for snapshot consistency, validation, and resource limits.

The DuckLake reader checks the project catalog head in PostgreSQL and can reuse a validated local metadata copy for the same source, project and stream. A changed head refreshes or rebuilds the copy. A query uses the authoritative DuckLake attachment if the worker cannot make a local copy. With spare engine capacity, the worker can start DuckDB for an authorized read while it waits for admission.

The worker keeps up to 64 detached catalog copies, with a 32 MiB limit per copy and a 128 MiB total limit. Detached copies live in private worker scratch space and older copies make room for newer ones. Copies of encrypted catalogs use a worker-local encryption key. The worker discards the copies on restart.

Hosted workers can reuse Parquet copies from S3 across queries. The cache uses the worker's private, disposable DuckLake scratch space. At startup the worker removes old cache files and budgets 60% of available scratch disk, capped at 65,536 MiB per worker. Set `ducklake.query_parquet_cache_percent` or `PORCUPINE_DUCKLAKE_QUERY_PARQUET_CACHE_PERCENT` to an integer from 1 through 90 to change this share. Alternatively, set `ducklake.query_parquet_cache_mb` or `PORCUPINE_DUCKLAKE_QUERY_PARQUET_CACHE_MB` to a fixed size from 1 through 65,536 MiB. A fixed size takes precedence over the share. Set the MiB setting to `0` to disable caching. Standalone deployments use their existing read path.

The cache evicts least recently used unpinned files to stay within its limit. Speculative fills cannot evict files already used by queries; a query hit promotes a prefetched file to the normal LRU. Files can stay cached when DuckDB closes a project's engine. A worker starts with an empty cache after restart. Before admitting each fill, the cache checks current disk space and outstanding download reservations. Automatic sizing preserves the unallocated share of startup free space; fixed sizing also preserves 10% of startup free space up to 1 GiB. Space checks are best effort and do not reserve capacity from other processes. Allow room for capture, engine spill and other temporary files, and protect the scratch directory as analytical data. The worker-owned reader stages whole files for small selections. Large or compacted selections use aligned 1 MiB range blocks, combining adjacent missing blocks into GETs of up to 8 MiB. Whole files and range spans share the same cache budget. When cache pressure prevents a range fill, the worker streams the missing bytes without storing them. The DuckLake reader streams files larger than 32 MiB from S3 using range requests.

The worker can use a Parquet file's size from validated catalog metadata to skip an S3 metadata request before downloading it. The download must match the recorded size before the worker can cache it. Files without a catalog size use an S3 HEAD request.

With the Parquet cache enabled, hosted interactive engines use one asynchronous read-ahead thread with DuckDB's default memory-governed depth.

## Drain a worker

Remove the worker from the ingress before planned shutdown. Allow ten seconds for HTTP shutdown, 30 seconds for the buffer drain, and time for cleanup. The worker waits up to five more seconds for canceled analytics and maintenance after draining. In-flight flushes and other jobs can extend shutdown. Inspect the worker's shutdown result. If the drain fails in durable mode, restart with the same journal. In buffered mode, use stable producer IDs to retry interrupted writes and verify which acknowledged events reached DuckLake.

For a fleet-wide upgrade, pause producers, wait for expected events to become queryable, then drain every serving worker. Stop their colocated children and all dedicated job runners before taking a recovery point. Interrupted compaction units recover through their leases; there is no requirement to wait for the entire compaction backlog to reach zero. [Upgrade procedure](../hosting.md#upgrade)

## Hosted budgets {#shared-budgets}

Hosted live admission checks a short-lived snapshot of policy and usage before buffering. Workers can admit events ahead of the published usage ledger and exceed the shared event or exception allowance. Exception counts reflect unique rows from published native commits. [Hosted usage accounting](../design/hosted-architecture.md#usage) · [Interactive query limits](tenants.md#interactive-query-limits)

## Hosted query admission

Interactive SQL, catalog, and profile calls reserve a worker slot and a tenant slot. The worker allows up to eight queued reads or twice its slot count, whichever is larger. Each queued read can wait up to two seconds. PostgreSQL counts granted slots across workers against the effective tenant concurrency limit. A worker can reuse a granted slot for up to five seconds from its original grant, with at most two idle seconds between queries. A slot serves one query at a time and stays reserved while the native call runs. Another worker can receive a capacity refusal while a slot is idle.

Each project has its own activity ticket. Creating a ticket checks the project and tenant fences in PostgreSQL. The worker can share a ticket among requests in the same project and worker incarnation for up to 30 seconds, with at most eight idle seconds between queries. Project cleanup waits for outstanding tickets, including queries that have received cancellation but still have a live native call. A query with both a current tenant slot and a current project ticket uses worker-local admission. A cold or expired slot or ticket requires PostgreSQL.

Requests recheck project and credential authority before dispatch. Workers apply a changed tenant policy when the authority cache refreshes and stop reusing slots granted with different limits. A worker stops admitting queries when it detects a listener disconnect or when the last successful version check is 33 seconds old. With a stable policy and working PostgreSQL leases, grants cannot exceed the tenant's configured concurrency. After a decrease, outstanding grants can admit up to their earlier tenant ceiling during the authority cache window, up to 64 per tenant. Already-running native calls keep their slots until return, with the expiry behavior below.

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

Set `ducklake.restore_floor_file` to an absolute path containing one operator-verified RFC3339 timestamp for the earliest supported recovery point. Include secondary backups when choosing the floor. Replace the file atomically on each worker as recovery points expire. Keep the same floor across workers and restore at or after the last floor they used. Missing, invalid, or stale evidence leaves reclamation pending.

If the deployment does not retain any earlier PostgreSQL recovery point, set `ducklake.restore_floor: "none"` (`PORCUPINE_DUCKLAKE_RESTORE_FLOOR=none`) instead of a floor file. This explicitly gives up restoring PostgreSQL to an earlier point: the restored catalog or import metadata may reference permanently deleted S3 objects. In this mode `restore_window` can be omitted; keep the reader duration and safety margin positive and ensure `cleanup_grace` covers their sum. All workers must use the same policy. Neither setting configured means cleanup still waits for evidence. [Cleanup behavior and status](ducklake-cleanup.md#hosted-profile)

### Restore PostgreSQL and S3 together

1. Fence all old writers. Isolate the recovery deployment from client traffic and block destination egress before starting workers. Keep restored outbound jobs paused during verification.
2. Recover PostgreSQL to the chosen point with both control state and DuckLake metadata. Restore access to the S3 objects referenced at that point, including analytical files and pending job inputs. Use the matching server build and retained private configuration.
3. Verify access, representative committed events, and pending job references. Check published checkpoints against retained native proofs. Validate destination decryption before resuming delivery.
4. Reapply credential revocations and deletion instructions recorded after the target. Rotate recovered access when you cannot reconcile credential history. Rotate the [usage epoch](usage.md) under operator control before publishing restored usage reports.
5. Reconnect clients and resume reviewed jobs. Previously delivered work can replay from an older recovery point. Webhook receivers can use stable delivery IDs to deduplicate it.

See the [recovery protocol](../design/hosted-architecture.md#recovery-and-retention) and the [PostgreSQL and S3 restore drill](../design/archive/hosted-restore-drill.md).

<a id="recovery-and-deletion"></a>

### Reclamation after deletion

Project and tenant deletion fence new work before reclamation. Managed project reclamation waits for the grace since object inventory and, unless the operator selected `restore_floor: "none"`, the verified restore floor. Provider requests can outlive a worker. Reclamation relies on those calls settling within the grace. [Hosted deletion protocol](../design/hosted-architecture.md#deletion)
