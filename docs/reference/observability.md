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
the hosted PostgreSQL guard before the live request enters the memory buffer.
It covers connection checkout, the shared tenant and project lock reads,
and the deletion and quarantine checks. Outcomes are `acquired`, `fenced`,
`quarantined`, `timeout`, `cancelled`, and `error`. An `acquired` guard
still needs to pass the in-memory capacity check.

The query panels group operations as `sql`, `catalog`, and `profile`.
Catalog covers event discovery, including recent event listings that read
DuckLake. Admission includes reserving capacity and recording the durable
usage start. Backend time stops when the backend returns, even if the
request context expired earlier. Used worker slots include reservations
for background work.

`porcupine_query_admissions_total` reports concurrency rejections as
`worker_limited` or `tenant_limited` and execution-deadline errors as `timeout`.
The backend duration histogram also reports execution timeouts.
`porcupine_query_shared_permit_duration_seconds{outcome}` measures the shared
PostgreSQL permit transaction. Its
`porcupine_query_shared_permit_lock_duration_seconds` counterpart measures
the tenant and project policy read that takes exclusive row locks. This
statement can contend with the ingestion admission guard's shared locks.
Both lock measurements include the database round trips.

`porcupine_query_watchdog_firings_total{operation}` counts execution scopes
that reach their watchdog deadline. `porcupine_query_project_recoveries_total`
counts quarantines that clear. `porcupine_query_unhealthy_projects` reports
the number of quarantined projects on this worker.

Hosted workers expose `porcupine_query_waiters`, `porcupine_query_queued_total`,
and the `porcupine_query_queue_wait_seconds` histogram. The
`porcupine_query_refused_total{reason}` counter separates `capture_pressure`,
`cpu_pressure`, `slot`, `memory`, `deadline`, and `fairness` refusals.
Capture and CPU pressure can refuse a query before it enters the queue.
The queue wait histogram measures only requests that entered the queue. The
`porcupine_hosted_query_engines_total{outcome}` counter tracks warm leases,
cold opens, evictions, and full-memory retries. Divide warm leases by warm plus
cold leases to monitor the warm hit rate. `porcupine_query_coalesced_total`
counts requests served by an already running read.

### Hosted query phases

`porcupine_query_phase_duration_seconds{operation,phase,engine}` measures
elapsed wall time on the worker. A phase starts at its mark and ends at the
next mark or when the query returns. If a query visits a phase more than once,
the histogram records the combined time as one observation. The `total`
observation covers the same time as all the other phases combined. For
interactive SQL, the interval covers query admission and execution through
permit release. HTTP authentication and response encoding fall outside it.
Compare each phase's `_sum` with `total` over the same scrape interval.
Percentiles of individual phases are independent and cannot be added.

The worker labels generic SQL `sql`. On the hosted HTTP SQL endpoint,
`X-Porcupine-Query-Operation` can label the workload `trends`, `funnel`,
`retention`, or `visibility`. The worker ignores other header values. The
label affects metrics only. The other operations are `catalog`, `profile`,
`recent_events`, `schema`, `source_map`, `error_groups`, `delete_selection`,
and `correction_selection`. Metric labels never contain credentials, project
IDs, engine IDs, or SQL.

`engine` is `warm` for a resident lease, `cold` if the query attempts an
open, and `open_wait` if it waits for another opener without attempting an
open of its own. `none` covers paths without engine work, including metadata
reads, early refusals, and followers that receive a coalesced result. One
engine label applies to all phases of an observation. A retry that opens
an engine uses `cold`.

| Work | `phase` values |
| --- | --- |
| Admission | `admission`, `admission_queue_wait`, `shared_permit`, `usage_admission` |
| Coalescing | `coalescing`, `coalescing_probe`, `coalescing_wait` |
| Reader and engine | `read`, `project_scope_lookup`, `engine_lease`, `engine_registry_lookup`, `engine_reservation`, `engine_open_wait`, `engine_open`, `engine_publish` |
| DuckDB connection and SQL | `prepare_sql`, `native_connection`, `pin_native_snapshot`, `bind_result_columns`, `begin_native_transaction`, `native_execute`, `native_result_read`, `native_rows_close`, `native_commit`, `native_transaction_close`, `native_connection_close` |
| Release | `engine_release`, `release` |
| Control metadata and total | `metadata`, `total` |

The 13 operations, 30 phases, and four engine values bound the histogram to
1,560 label combinations per worker. The worker emits only observed series.

The worker records `admission_queue_wait` for requests that enter its local
admission queue. Pressure checks before queue entry are part of `admission`.
`porcupine_query_admission_refusals_total{operation,reason}` attributes
worker admission refusals to the same operation labels. Its reasons
are `capture_pressure`, `cpu_pressure`, `slot`, `memory`, `deadline`, and
`fairness`.
The worker-wide refusal counter also covers memory failures after admission.

`porcupine_query_snapshot_reads_total{snapshot}` counts successful native
reads that already pin a DuckLake snapshot for SQL coalescing. A worker
compares each read with the last completed read for the same normalized SQL,
parameter values, time range, project, and credential scope. `same` means
the previous snapshot matches, `changed` means it differs, and `first` means
the worker has no entry. The worker keeps up to 256 entries in its local
history and evicts the least recently used entry. Entries hold hashes and
the history starts empty after a restart. Queries without an exact snapshot
proof and followers that reuse a concurrent read are outside this metric's
sample.

Native phases include engine acquisition, catalog scope lookup, SQL
preparation, binding, execution, result reads, and cleanup. Time in
`native_execute` can include DuckLake catalog requests, S3 reads, and CPU
work. The worker does not collect native HTTP request or byte totals,
external-file cache hits, or PostgreSQL round trips per query. DuckDB's Go
profiling accessor locks the connection and builds a profiling tree.
`duckdb_external_file_cache()` requires a separate statement and lists cache
entries. PostgreSQL extension logging takes a lock and can include statement
text.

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
