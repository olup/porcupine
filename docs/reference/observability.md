# Monitor a Porcupine deployment

Porcupine provides an opt-in Prometheus listener, a Grafana dashboard,
and the `visibility-probe` command. Prometheus scrapes each server process,
and Grafana displays the measurements. Run the probe in a dedicated synthetic
project to measure the time from capture acknowledgment to SQL visibility.
[CLI installation](../../cli/README.md#install)

## Enable the private metrics listener

Add `metrics` to your existing server JSON configuration and restart the
server. This example uses port 9464 so Prometheus can keep port 9090 on the
same host.

```json
{
	"metrics": {
		"enabled": true,
		"listen": "127.0.0.1:9464"
	}
}
```

The listener is disabled by default. When enabled, it defaults to
`127.0.0.1:9090` if you omit `listen`. The equivalent server environment
variables are `PORCUPINE_METRICS_ENABLED` and `PORCUPINE_METRICS_LISTEN`.

`GET /metrics` uses a separate listener with no application authentication.
The server accepts an IP address and port on loopback, an RFC 1918 network, or
an IPv6 unique local network. Keep the listener on loopback if Prometheus
shares the network namespace. If Prometheus runs elsewhere, bind to the
worker's private IP, such as `10.10.2.14:9464`, and allow only the scraper to
reach that port. Exclude the port from your public proxy, load balancer, and
container port mappings. For containers on a private network, give Prometheus
direct access to each worker on that network.

## Connect Prometheus and Grafana

Add a scrape job to Prometheus. This example assumes Prometheus shares the
server's network namespace. In a hosted fleet, use service discovery or list
each worker separately using a distinct target address.

```yaml
scrape_configs:
  - job_name: porcupine
    scrape_interval: 15s
    metrics_path: /metrics
    static_configs:
      - targets: ["127.0.0.1:9464"]
```

After reloading Prometheus, check that `up{job="porcupine"}` returns 1 for each
worker. Scraping a load-balanced address mixes samples from different
processes under one target and gives incorrect counter rates. [Prometheus
scrape configuration](https://prometheus.io/docs/prometheus/latest/configuration/configuration/#scrape_config)

Add the Prometheus data source to Grafana and set its scrape interval to match
the target interval. Download
[porcupine-operator.json](../../deployment/observability/porcupine-operator.json).
In Grafana, open **Dashboards**, choose **New**, then **Import dashboard**.
Upload the JSON and select the Prometheus data source. The dashboard defaults to the
`porcupine` server job and the `porcupine-visibility-probe` probe job. Change
the job names from the dashboard if your deployment uses other names. Use
**Worker** to narrow server panels to one or more scrape targets. [Grafana
dashboard import](https://grafana.com/docs/grafana/latest/visualizations/dashboards/build-dashboards/import-dashboards/)

## Read the dashboard

The counters and histograms belong to one server process and reset when it
restarts. A fresh series can have gaps until Prometheus has enough scrapes to
calculate a rate. Fleet rates sum the per-target rates. Fleet percentiles
combine histogram bucket rates before calculating a quantile. [Prometheus
histograms](https://prometheus.io/docs/practices/histograms/)

Queue depth, bytes, and oldest age are snapshots. Check the per-worker panels
for uneven pressure. Standalone samples the SQLite queue every five seconds.
A growing sample age means the dashboard may still show an old snapshot. The
hosted snapshot includes work in flight. Interpret admission and commit
counters using [storage and acknowledgment by profile](../storage.md#deployment-profiles).
The dashboard cannot count work lost before a worker reports it. Read durable
consumption and storage measurements in the authenticated [usage report](usage.md).

| Symptom | What to check |
| --- | --- |
| Scrape availability drops | Check the worker and the private listener. Confirm each replica has its own scrape target. |
| HTTP errors or management and MCP failures increase | Check the endpoint or operation and inspect the affected worker's stderr. |
| Admission rejections, queue depth, or oldest age increase | Check whether only one worker is under pressure. Compare the backlog with flush failures and retries. |
| Hosted drops appear | Check buffering and shutdown logs for recorded discards. Check [instance status](instance-status.md) for affected projects. |
| Query latency increases | Compare time spent in admission and backend execution. Check admission outcomes and per-worker backlog during the same interval. |
| Visibility slows or times out | Check ingestion, flushing, and queries in the same time window. If the probe crosses workers, confirm that both endpoints share the same deployment. |

HTTP ingestion traffic includes validation and authentication failures.
The counter `porcupine_ingestion_rejected_total{route,reason}` counts rejected
POST requests to the live PostHog, native, and Segment ingestion endpoints.
`route` uses the endpoint path without URL parameters. Each rejection
increments the counter once.

| Reason | Request outcome |
| --- | --- |
| `unsupported_encoding` | HTTP 415 for an unsupported compression or media type. |
| `invalid_body` | HTTP 400 for an unreadable body or invalid payload structure. |
| `body_too_large` | HTTP 413 for a wire or decoded size limit. |
| `invalid_credential` | HTTP 401 or a credential validation error, such as mismatched keys. |
| `forbidden` | HTTP 403 for access or origin restrictions. |
| `invalid_event` | HTTP 400 for an event that fails validation after decoding. |
| `unavailable` | HTTP 404 for an unavailable project, HTTP 429, server errors, or a quota rejection carried in a PostHog HTTP 200 response. |

`porcupine_ingestion_project_queue_rejections_total`
counts standalone live requests rejected by a per-project queue limit when
instance capacity was still available for the event. It has no project label.
[Standalone queue limits](reliability.md#acceptance-and-queue-limits)

Admission counters begin after validation. A durable batch can succeed with
only duplicates. The identity-ignored event count is a subset of accepted
durable events in standalone. Hosted throughput counts memory admissions
(`buffered`), SQLite admissions (`journaled`), and events in a successful native
commit (`native_committed`).
The native count includes only commits observed by the worker. Replays
do not increment it. Commits whose response was lost can be missing from
this operational count.

`porcupine_ingestion_timestamp_adjusted_total` counts live timestamp
adjustments before admission, including retry attempts. The `reason` is
`sent_at` for clock skew correction, `offset` for a relative event age, or
`future_clamped` when Porcupine replaces a timestamp with receipt time.

`porcupine_flush_quarantined_projects_total` counts transitions into project
quarantine on a worker, with a `reason` such as `native_evidence_gap`.
Quarantine retains buffered copies. `porcupine_flush_dropped_events_total`
counts event copies discarded after a confirmed request-level rejection or
a durable project deletion fence. Project and batch IDs appear in the flush log.

A standalone flush attempt covers projecting originals and acknowledging
them in the journal. A hosted attempt covers one call to the live flusher.
Retries and split batches can produce several attempts. Use the probe to
measure SQL visibility from the client.

For hosted flushes, `porcupine_flush_phase_duration_seconds{phase}` measures
each phase reached, including failed calls.

| Phase | Measured work |
| --- | --- |
| `coordinator_wait` | Acquire the project write session, including a worker slot, a PostgreSQL connection, and the project advisory lock. |
| `coordinator_held` | Elapsed time from acquiring the project write session through completed release and connection cleanup. Recorded once for each acquired session. |
| `native_write` | DuckLake live write call, including native retries and DuckDB-managed catalog and S3 I/O. The separate effect staging and commit guard calls are excluded. |
| `native_predecessor` | Read the native high-water mark and verify the control checkpoint against the previous proof. |
| `native_proof_lookup` | Look up a prior commit proof for this batch. |
| `native_fence` | Advance the native write fence and effect sequence and check project deletion state. |
| `native_heads` | Look up UUIDs in the native head table to deduplicate the batch. |
| `native_totals` | Read and update native usage totals. |
| `native_event_rows` | Encode the selected event rows, stage them in DuckDB, and insert the native head and current-event rows. |
| `native_proof_insert` | Fingerprint and write the new commit proof. |
| `native_commit` | Execute the native transaction's `tx.Commit()` call after the control guard passes. |
| `effects_stage` | Freeze the output plan, prepare and reserve effects, and upload any immutable effect objects to S3. |
| `commit_guard` | Check the project deletion fence in PostgreSQL before the native commit. |
| `recovery` | Advance the recovery fence and reconcile pending evidence, including any publication during recovery. |
| `publish` | Verify and publish the live batch proof, including any S3 reads and the PostgreSQL publication transaction. |

The native subphases sit inside `native_write` and may repeat across native
transaction retries. They measure the elapsed time of Go calls into DuckDB.
That time can include CPU work, catalog queries, and object store requests
handled by DuckDB. Measuring S3 request latency requires storage-side or
HTTP measurements.

`coordinator_held` also covers staging, publication, and recovery when reached.
Phases overlap and a flush can skip or repeat them. Use the flush attempt
histogram for total elapsed time and `porcupine_flush_retries_total{reason}`
for the subset of attempts reported as `retry`. Reasons group errors by
known causes such as `coordinator_busy`, `write_session_lost`, `native_conflict`,
`object_storage`, `postgres_error`, and `timeout`. Unclassified errors use
`other`.

The direct writer exposes cycle counters with the `porcupine_direct_live_`
prefix. `cycles_total`, `projects_total`, and `events_total` count attempted
groups and their input. `parquet_bytes_total` counts compressed bytes in
attempted uploads. `puts_total` and `catalog_statements_total` count the
writer's attempted object uploads and instrumented catalog statements.

`porcupine_direct_live_cycle_duration_seconds` measures wall time through
completion of the direct path. `porcupine_direct_live_cycle_cpu_seconds`
measures process CPU sampled over the same interval. Concurrent worker work
can contribute to that sample.

`porcupine_direct_live_phase_duration_seconds{phase}` measures group wall time
for each phase. `preflight` covers coordinator acquisition, project and batch
lookup, and event ID reservation. `prepare` covers catalog reads and Parquet
encoding. `stage` covers effect reservation, effect object uploads, and commit
proof staging. `upload` covers Parquet uploads and their upload intent records.
`commit` covers the catalog transaction. `publish` covers effect publication.
`cleanup` covers activity ticket settlement and coordinator release.

`porcupine_direct_live_phase_timeouts_total{phase}` counts project batches
affected by a deadline in a direct writer phase. A shared deadline can affect
more than one batch. `porcupine_direct_live_fallbacks_total{reason}` counts
project batches handed to the DuckDB writer.

`porcupine_ingestion_admission_guard_duration_seconds{outcome}` measures
the worker-local authority guard before hosted live admission. The guard checks
the cached authority's generation and deadline. Cached quarantine refusals also
contribute to this metric. A request can still fail admission after the guard
returns `acquired`.

`porcupine_flush_train_departures_total{trigger,closure}` counts hosted direct-writer groups. The `trigger` label records why the group started. The `closure` label marks a group split by the byte limit. [Hosted flush settings](shared-deployment.md#choose-the-hosted-live-writer)

The query panels group operations as `sql`, `catalog`, and `profile`.
Catalog covers event discovery, including recent event listings that read
DuckLake. Admission includes reserving capacity and registering a usage start.
Standalone commits that start before dispatch. Hosted workers publish starts in
batches. Backend time stops when the backend returns, even if the
request context expired earlier. Used worker slots include reservations
for background work. [Query usage accounting](usage.md#understand-the-numbers)

`porcupine_query_admissions_total` reports concurrency rejections as
`worker_limited` or `tenant_limited` and execution-deadline errors as `timeout`.
The backend duration histogram also reports execution timeouts.
`porcupine_query_shared_permit_duration_seconds{outcome}` measures the shared
PostgreSQL permit transaction when an admission needs one. Its
`porcupine_query_shared_permit_lock_duration_seconds` counterpart measures
the tenant and project policy read that takes exclusive row locks on the
project-scoped permit path. Both measurements include database round trips.

For hosted queries, `porcupine_query_phase_duration_seconds{profile,operation,engine,phase}`
measures elapsed time for each phase the request reaches. The `total` sample
equals the sum of its phases. Requests that fail still report the phases they
reached. Compare phase sums over the same scrape window.

| Phase | Measured work |
| --- | --- |
| `control_auth`, `control`, `shared_permit` | HTTP authentication, project query policy, and the shared PostgreSQL permit, respectively. |
| `admission_queue_wait` | Time to acquire a worker slot, including time spent waiting before a refusal. |
| `engine_open`, `engine_open_wait` | Time to open an analytical engine or wait for another request to open it. |
| `catalog_cache_fill`, `catalog_cache_refresh` | Time to build or refresh the local DuckLake catalog copy. |
| `query_owned_metadata_hit`, `query_owned_metadata_unavailable` | Worker-owned manifest available or unavailable for the read. |
| `query_owned_bind` | Select files and stage whole local Parquet files when applicable. |
| `query_owned_range` | Bind query views through a scoped range route. Range I/O during execution contributes to `native_execute`. |
| `native_execute` | DuckDB execution, including storage reads and any catalog I/O DuckDB performs during execution. |
| `result_encoding` | Result size checks and HTTP response serialization. |

The `engine` label is `warm`, `cold`, `open_wait`, or `none`. For example,
a request refused before it reaches an engine reports `engine="none"`.
For hosted result reuse, the `shared_sql` operation records only the detached native execution. Exclude this operation when aggregating request phase totals; the original request operation still records its wait and response. Query admissions, backend duration, and active query metrics describe native execution scopes, so cache hits and coalesced participants do not each increment them.

For shared closed-month partial results, `porcupine_hosted_query_closed_partial_cache_total{outcome}` counts individual execution units. Outcomes are `hit`, `miss`, and `fill`. The last counts new objects written successfully. A query can contribute several cache decisions, or none if its shape or selected files are ineligible. The process-local whole-result cache counts separate request-level decisions.

The gauges `porcupine_hosted_query_prefetched_objects` and `porcupine_hosted_query_prefetched_bytes` count successful speculative cache publications since process start. The hosted Parquet cache gauges report its limit, charged bytes, demand hits, downloaded bytes and bypassed bytes. A canceled speculative transfer need not publish an entry.

The SQL endpoint accepts the optional `X-Porcupine-Query-Operation` header
for labeling. Recognized values are `trends`, `funnel`, `retention`, and
`visibility`. Other requests to the SQL endpoint report `operation="sql"`.

`porcupine_hosted_query_engines_total{outcome}` counts warm and cold engine leases, evictions, and completed background preparations. Its outcomes are `warm`, `cold`, `evicted`, and `preopened`.

`porcupine_hosted_query_owned_fallbacks_total{reason}` counts fallback attempts from the in-memory manifest reader to DuckLake, including attempts whose fallback read fails. The reasons are `unsupported_layout`, `manifest_capacity`, and `project_not_ready`. The legacy `parquet_cache_capacity` label remains available; a selection larger than the disk cache now uses ranges.

For hosted result reuse, `porcupine_hosted_query_result_cache_total{outcome}` counts the following events:

| Outcome | Meaning |
| --- | --- |
| `hit` | A request found a completed result for the same publication and query key. |
| `miss` | A request initiated a read instead of reusing a result or joining another request. |
| `coalesced` | A request joined an in-flight query with the same key. |
| `bypass` | A result-reuse attempt followed the ordinary read path. |
| `evicted` | A completed entry was removed. |
| `oversized` | A successful result exceeded a cache size limit and was not retained. |
| `limited` | The result-sharing capacity was exhausted. |
| `stale` | A pin was no longer current when attempting reuse. |
| `cancelled` | A participant's context ended. |

Compare `hit` and `coalesced` with the sum of `hit`, `miss` and `coalesced` to measure reuse among eligible requests. These counters describe reuse decisions, not successful HTTP responses. Other outcomes may count additional events for those requests. The gauges `porcupine_hosted_query_result_cache_entries` and `porcupine_hosted_query_result_cache_bytes` report retained entries and their estimated charge. `porcupine_hosted_query_result_flights` and `porcupine_hosted_query_result_waiters` report shared executions and admitted participants (including cache hits and cache-only reads), respectively.

`porcupine_query_watchdog_firings_total{operation}` counts execution scopes
that reach their watchdog deadline. `porcupine_query_project_recoveries_total`
counts quarantines that clear. `porcupine_query_unhealthy_projects` reports
the number of quarantined projects on this worker.

## Hosted background jobs

Hosted HTTP workers sample the shared job queue, catalog file counts, and
compaction debt every minute, whether or not metrics are enabled. Rates use
an observation window of up to five minutes.

| Metric | Meaning |
| --- | --- |
| `porcupine_jobs_configured_slots{kind}` | Reserved slots configured across unexpired worker incarnations; may be paused or occupied. Older workers advertise zero. |
| `porcupine_jobs_pending{kind}` | Units waiting to run or retry, including expired running leases. |
| `porcupine_jobs_running{kind}` | Units with unexpired running leases. |
| `porcupine_jobs_oldest_pending_seconds{kind}` | Age of the oldest pending unit when sampled, or zero when none are pending. |
| `porcupine_jobs_arrivals_per_minute{kind}` | Units enqueued per minute over the last five minutes. |
| `porcupine_jobs_completions_per_minute{kind}` | Units retired per minute, including obsolete units, over the last five minutes. |
| `porcupine_jobs_mean_unit_duration_seconds{kind}` | Mean successful final attempt duration in the same window; zero when unknown. |
| `porcupine_jobs_recommended_runners{kind}` | Recommended total runner count after limits. |
| `porcupine_jobs_uncapped_runners{kind}` | Estimated total runner demand before limits. |
| `porcupine_jobs_postgres_runner_cap{kind}` | Maximum runners supported by the remaining PostgreSQL budget for this kind. |
| `porcupine_jobs_runner_cap_reason{kind,reason}` | Value 1 for the current reason: `none`, `max_runners` or `postgres_budget`. |
| `porcupine_jobs_slots_per_runner` | Configured compaction slots per runner. |
| `porcupine_jobs_export_slots_per_runner` | Configured export slots per runner. |
| `porcupine_jobs_max_recommended_runners` | Configured fleet-wide recommendation limit. |
| `porcupine_jobs_postgres_statements_per_second_budget` | Configured residual PostgreSQL budget for all job kinds. |
| `porcupine_jobs_compaction_debt_files{project_id}` and `{scope="total"}` | Active files below their direct compaction target, per project and across projects. |
| `porcupine_jobs_compaction_debt_bytes{project_id}` and `{scope="total"}` | On-disk bytes of the same files. |
| `porcupine_jobs_active_files{project_id}` | Active data-file count for each ready project catalog in the shared analytical source. Retired files and delete files are excluded. |
| `porcupine_jobs_current_runners` | Unexpired process incarnations advertising compaction slots at the recommendation sample; excludes export-only and older workers without capacity advertisements. |
| `porcupine_jobs_compaction_files_retired_per_runner_minute` | Net files retired by successful direct compaction commits per sampled runner-minute. Zero until measured. |
| `porcupine_jobs_compaction_debt_growth_files_per_minute` | Net change in physical file debt per minute, excluding deleted catalogs. |
| `porcupine_jobs_compaction_debt_growth_bytes_per_minute` | Net change in physical byte debt per minute, excluding deleted catalogs. |
| `porcupine_jobs_recommendation_sample_timestamp_seconds` | Unix timestamp of the last complete recommendation sample, or zero before the first complete sample. |
| `porcupine_jobs_sample_timestamp_seconds` | Unix timestamp of the last successful job queue sample, or zero before the first successful sample. |
| `porcupine_jobs_active_files_sample_timestamp_seconds` | Unix timestamp of the last successful file-count sample, or zero before the first successful sample. |

The job metrics describe shared state, not each worker's local activity.
Use one worker's fresh sample, or aggregate with `max` across workers instead
of summing. A failed metadata read leaves the previous sample and its timestamp
unchanged. When a catalog is deleted, its project series disappears on the
next successful sample. The active-files metric includes project IDs; keep
the metrics listener and storage accessible only to deployment operators.

The compaction recommendation uses physical file debt, not queued units.
The recent direct compaction ledger records the input files retired and output
files created atomically with the commit. Their difference measures net file
retirement. Dividing this by the sampled runner-minutes gives observed
throughput per runner, including idle time. Obsolete units, native fallback
and older ledger formats do not supply physical throughput. Bytes are a separate
diagnostic and a downscale guard; the ledger does not measure net bytes retired.

For each project, estimate its new debt-file rate from its measured net file
retirements plus the change in its below-target file count. Clamp each estimate
to zero before summing so excess debt reduction in a cold project cannot cancel
new work in a loaded project. Add the current debt divided by a 60-minute drain
target and divide by observed per-runner throughput, rounding up. This is an
estimate, not a deadline guarantee: age thresholds and per-project admission
can limit how much debt can be compacted concurrently.

When physical work or a queued unit exists but throughput is not yet measured,
recommend one runner or keep the current pool. Do not assume zero throughput
means zero demand. Increase the recommendation immediately when the estimate
rises; reduce it only after five continuous minutes of lower demand and falling
file debt without rising byte debt, or an empty queue and debt inventory. A
cold empty instance without running jobs needs zero runners. A gap in the
recommendation samples restarts the downscale hold.

For non-compaction kinds, the queue-based model estimates concurrent demand
using Little's law:
`ceil((arrivals_per_minute + pending) * mean_unit_duration_seconds / 60 / slots_per_runner)`.
Use the configured export slots per runner for export units.
All kinds preserve a floor for currently leased running units, subject to caps.
Until a successful duration is observed, use a nominal one-second duration for
the PostgreSQL cap (not for physical throughput).

The PostgreSQL cap models two statements per successful unit (the measured direct-compaction path, not an export measurement):
`floor(remaining_statements_per_second * mean_duration_seconds / (2 * slots_per_runner))`.
It uses each kind’s configured slots, assumes separately sized per-kind runner pools, and allocates both limits across kinds in priority order: import, export,
backfill, cleanup, compact. The configured budget must leave room for capture
trains, queries, idle claims, renewals, retries and native fallback. The cap is
not a database throttle or a guarantee of measured saturation. Compaction and
exports (including SQL-to-S3 pipeline windows) execute through the hosted queue;
other kinds remain reserved. Runners configured for both kinds already provide
capacity to each pool, so account for their existing slots before scaling.

Compaction debt is distinct from active file count. It tracks direct-planner
eligible event files below their current UTC period target, and eligible
non-final unpartitioned heads inputs. It includes inputs waiting for age or
batching thresholds, not only queued units. Native fallback, encrypted catalogs,
final-level rewrites, retired files and delete files are not counted as debt.
The scheduler admits at most one compaction unit per project at a time, so
unit arrival rate may understate unplanned work. Track debt trend alongside
runner recommendations before deciding capacity.

Scale only from recommendation samples no older than two minutes. The
recommendation timestamp is independent of queue and debt sample timestamps;
a failed read cannot refresh it. Different reporting workers have independent
sample histories, so use one stable reporting worker or a maximum over fresh
samples. Use [the operator job backlog](instance-status.md#hosted-job-backlog)
for fresh counts, the same cached recommendation and the leased worker role
inventory.

## Collect server logs

Watchdog entries include `project_id`, `operation`, the last recorded `phase`,
`elapsed_ms` since the keeper registered the scope, and `engine_id`. An
`engine_id` of zero means the scope had yet to identify an engine or start opening one.
Engine IDs are local to the serving process.

Collect stderr from each serving process with a JSON log parser. Filter by
`level` or `msg`. Request failure entries include safe fields such as
`route`, `status`, and `duration_ms`. Operation failures can include
`transport` and `operation`. Keep your supervisor's worker identity so you
can find the process that produced a metric spike. The server uses bounded
labels for metrics and omits request bodies, query text, and credentials
from its request telemetry. Use the dashboard for successful requests and
4xx rates. Background failures can include opaque project and batch IDs.
Startup failure entries include a safe `reason` when Porcupine recognizes
the cause, such as `address_in_use` or `bootstrap_token_required`.

Listener startup entries include `listener` and `address`. If the process exits
with a server error, check `stage`. The values `bind_api` and `bind_metrics`
identify address binding failures, and `open_storage` identifies failures
initializing storage. The values `serve_api` and `serve_metrics` identify a
listener that stopped with an error. At shutdown, `shutdown_http` identifies
an HTTP shutdown error and `close_storage` identifies a storage close error.

## Measure live query visibility

Create a dedicated project. Issue two [API-audience service keys](service-keys.md)
scoped to that project. Grant the writer `events:write` and the reader
`events:read`.

On a builtin standalone instance without OAuth, use a `mixed` project. An
instance administrator can issue separate project-scoped keys with
`create-access-key`. [Authentication and scope](management-api.md#authentication-and-scope)

```sh
porcupine create-access-key --body '{"name":"Visibility probe writer","permissions":["events:write"],"projects":["PROJECT_ID"]}'
porcupine create-access-key --body '{"name":"Visibility probe reader","permissions":["events:read"],"projects":["PROJECT_ID"]}'
```

Store the one-time tokens in your secret store. Provide the writer as
`PORCUPINE_PROBE_INGEST_TOKEN` and the reader as `PORCUPINE_PROBE_QUERY_TOKEN`.
Run the probe with your origins and the same project ID.

```sh
porcupine visibility-probe \
	--ingest-url https://writer.example.com \
	--query-url https://reader.example.com \
	--project PROJECT_ID
```

Omit `--query-url` to use the ingestion origin for both requests. The probe
accepts HTTPS origins and HTTP origins on loopback. To check
cross-worker hosted visibility, use origins that pin capture and queries to
different workers in the same deployment. If both origins load balance, the
worker pair depends on the routing policy.

Each run sends one native `porcupine_visibility_probe` event with a unique
message ID. After the capture acknowledgment, the probe polls SQL for that
event. A visible event exits with status 0. A timeout or failure exits with a
nonzero status. The measurement is from capture acknowledgment to the first
successful poll that sees the event. It includes polling delay and the
read request. Keep probe runs in the dedicated project because they write
real events. By default, the probe waits up to 30 seconds after acknowledgment
and up to five seconds for an individual HTTP request. It waits 250 milliseconds
between polls that return no match.

For continuous measurement, add `--interval 30s` to wait 30 seconds between
runs. Add the probe's listener under your existing Prometheus `scrape_configs`.
The listener defaults to `127.0.0.1:9465` and can be set with
`--metrics-listen`. Keep the listener private using the same network
restrictions as the server metrics listener.

```yaml
  - job_name: porcupine-visibility-probe
    scrape_interval: 15s
    static_configs:
      - targets: ["127.0.0.1:9465"]
```

The visibility histogram contains successful runs. Use the run outcomes
alongside latency to see timeouts, ingestion errors, and query errors.
Use the scrape panel to verify that Prometheus reaches the probe.
