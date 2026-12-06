# Server configuration

These settings belong to the server executable. The standalone API client has its own connection settings.

`porcupine init` creates `porcupine.json` with mode 0600 and random bootstrap and pipeline secrets. It refuses to overwrite an existing file. The server reads that file by default. `--config FILE` takes precedence over `PORCUPINE_CONFIG`. A missing explicitly selected file is an error. Environment settings on the server process override matching JSON values. A host shell's environment is not automatically passed into a container.

Unknown JSON keys, trailing JSON input, and unknown `PORCUPINE_` server variables are errors. `config check` validates local configuration and prints a redacted environment-key view. It does not open databases or contact remote providers. Startup checks the configured database and analytical registry. Confirm analytical S3 access with an ingestion and query before routing traffic.

A fresh builtin instance needs the generated bootstrap token. An already initialized builtin instance may omit it; a configured token must contain at least 16 characters. Changing the configured token does not replace an existing stored credential. [External authentication](external-auth.md) instead uses a trusted operator JWT and rejects bootstrap, SMTP, and builtin provider settings. Preserve generated secrets when applying the [recommended laptop and VM profiles](../hosting.md#configure-the-development-build).

## Configuration sections

The generated file groups settings by purpose. Keep existing generated secrets when editing. Fields below are JSON paths; the detailed capability references retain their environment equivalents.

| Section | Common keys and purpose |
| --- | --- |
| Top level | `profile`, `roles` ([hosted roles](#hosted-background-job-roles)), `listen`, `bootstrap_token`, `allowed_origins`, `trusted_proxies`, `geoip_database` |
| `jobs` | `kinds`, `concurrency`, `export_concurrency`, `memory_mb`: hosted background runner settings. [Hosted roles](#hosted-background-job-roles) |
| `metrics` | `enabled`, `listen`: private Prometheus listener. Requires a checkout with [operator monitoring](observability.md). |
| `acceptance` | `mode` confirms the acknowledgment policy. Standalone defaults to `"durable"`. Hosted requires explicit `"durable"` or `"buffered"` and supports `flush_interval` (30s durable or 2s buffered) and `flush_concurrency` (8 per worker). Hosted durable with the direct writer can opt in to `adaptive_flush` (default false), which shortens the timer when the worker has spare capacity. [Hosted flush settings](shared-deployment.md#tune-the-hosted-flush-timer). Hosted can also set [`live_writer` and `live_dedup_window`](shared-deployment.md#choose-the-hosted-live-writer). |
| `storage` | `journal`, `control`, `ducklake`: standalone paths. Hosted durable admission requires a private persistent `journal` path per worker. Hosted also accepts a disposable `ducklake` path. |
| `queue` | `max_events`, `max_bytes`, and `receipt_retention`. Use `"0"` to keep local receipts (the default) or a duration such as `"720h"` for optional pruning. Standalone also supports `project_max_events` and `project_max_bytes`. [Queue limits](reliability.md#acceptance-and-queue-limits) |
| `query` | `max_concurrent`, `timeout_ms`, `max_rows`, `max_result_bytes`: deployment ceilings; hosted also supports `coalesce`, `result_cache_mb`, and `result_cache_max_bytes` ([hosted query result reuse](#hosted-query-result-reuse)) |
| `usage` | `retention_days` (365), `max_snapshots` (16), `max_snapshot_bytes` (134217728): [numerical history and report capacity](usage.md) |
| `oauth` | `issuer`, `token_lifetime_seconds`, `restore_identity_bootstrap`. See [OAuth configuration](oauth.md#operator-configuration). |
| `auth` | `mode` defaults to `builtin`; `external` selects a resource server with `public_url` and the explicit issuer, JWKS, audiences, algorithms, token types, clock tolerance, and token lifetime in `auth.external`. See the [external contract](external-auth.md). |
| `email` | `admin_email`, `host`, `port`, `tls`, `from`, `username`, `password_file` |
| `oidc` | `issuer`, `client_id`, and either `client_secret` or `client_secret_file` |
| `ducklake` | `encrypted`, `memory_mb`, `threads`, `max_open_projects` ([defaults by profile](hosting-options.md#persistent-storage-and-resources)), `query_owned_metadata` and `query_parquet_cache_mb` ([hosted query caches](shared-deployment.md#hosted-query-caches)), [typed property settings](#hosted-compaction), maintenance/cleanup settings, `postgres_url` or `postgres_url_file`, and analytical `s3` |
| `shared` | `control_database_url` or `control_database_url_file`: hosted PostgreSQL connection |
| `pipeline` | `key` or `key_file` for destination encryption, plus allowed `s3_endpoints` |
| `export` | Separate export-result `s3` settings and job/output limits |
| `import_source` | Durable import source `store`, `directory` or `s3`, encoded/decoded capacity, active-job limit, and retention. [Import source storage](#import-source-storage) |
| `backup` | `directory` or separate backup `s3`, plus `interval`, `timeout`, and `retain` |

`PORCUPINE_PROFILE` and `PORCUPINE_ACCEPTANCE_MODE` override `profile` and
`acceptance.mode`. Buffered acknowledgment requires both `profile: "hosted"`
and an explicit `acceptance.mode`. See the [hosted configuration](shared-deployment.md#configuration)
for PostgreSQL, object storage, and recovery-floor settings.

In standalone the generated control path is the journal path plus `.control`. See [storage by profile](../storage.md#deployment-profiles).

`init` explicitly writes `queue.receipt_retention: "0"`. Optional pruning makes acceptance depend on DuckLake after a project's first prune. Changing back to zero stops pruning but does not restore missing receipts. See the [receipt contract](receipts.md#bounded-receipts).

`ducklake.s3`, `backup.s3`, and `export.s3` have distinct destinations. Common fields are `bucket`, `prefix`, `region`, `endpoint`, `path_style`, `access_key_id`, `secret_access_key`, and `session_token`. Empty explicit credentials use the configured AWS credential chain. Analytical and backup S3 also support `ca_cert_file` and `request_timeout_seconds`. A query destination does not configure analytical storage or backups.

## Hosted background job roles

The hosted server supports three roles: `capture`, `query`, and `jobs`. By default all three are enabled. Set `PORCUPINE_ROLES` to a comma-separated list or pass `--roles` to `porcupine serve`. A hosted worker that leaves background jobs to other processes uses `porcupine serve --roles capture,query`.

A dedicated runner uses `porcupine serve --roles jobs`. It shares the worker's PostgreSQL database and analytical S3 configuration, has no HTTP listener, and does not open a live journal. The **server binary** (not the standalone API CLI) also provides `porcupine job run --kinds compact --until-idle` for a runner that exits when no unit is currently claimable; later eligible units, delayed retries, or other runners may still have work. Use `--kinds export` to claim asynchronous exports and scheduled SQL-to-S3 windows, or `--kinds squash` to refresh the resolved-person layout of stale closed months. The default (`compact,squash,export`) enables all three kinds. Compaction and squash share the same compaction slots and optimistic file replacement.

When serving roles and jobs share a server, the server starts a separate process of the same binary for background jobs. The child uses lower CPU priority and its own memory budget. It pauses new claims under capture or resource pressure. The parent restarts the child after an unexpected exit. Keep this default unless you have sized and verified a separate pool: the measured dedicated configuration matched capture but failed the file-growth gate. See [runner placement and sizing](shared-deployment.md#place-and-size-compaction-runners).

| JSON key | Environment variable | Default |
| --- | --- | --- |
| `roles` | `PORCUPINE_ROLES` | `capture,query,jobs` |
| `jobs.kinds` | `PORCUPINE_JOB_KINDS` | `compact,squash,export` |
| `jobs.concurrency` | `PORCUPINE_JOB_CONCURRENCY` | `1` (1–16 compaction slots per runner) |
| `jobs.export_concurrency` | `PORCUPINE_JOB_EXPORT_CONCURRENCY` | `1` (1–16 export slots per runner) |
| `jobs.max_recommended_runners` | `PORCUPINE_JOB_MAX_RECOMMENDED_RUNNERS` | `16` (1–10,000) |
| `jobs.postgres_statements_per_second` | `PORCUPINE_JOB_POSTGRES_STATEMENTS_PER_SECOND` | `20` (1–1,000,000) |
| `jobs.memory_mb` | `PORCUPINE_JOB_MEMORY_MB` | Derived from the worker's memory budget (192–512 MiB; accepted range 192–32768 MiB) |

The JSON `roles` and `jobs.kinds` fields are arrays of strings. Environment variables use comma-separated lists. The memory setting bounds the colocated child, not the dedicated runner. Set the dedicated process's container or cgroup memory limit separately. The runner reserves separate compaction and export slots. Exports and scheduled SQL-to-S3 windows share the export slots; neither may borrow compaction slots, even when idle. With all kinds selected, the default is two slots in total (one for compaction and squash, one for exports). Previously, `jobs.concurrency` counted shared slots; it now counts compaction slots only. Each selected slot class receives its configured limit, and unselected classes receive zero slots. This prevents queue-slot starvation, not contention for CPU, memory, storage or PostgreSQL. Increase concurrency only after measuring resource use and completed units.

Jobs-only runners use independent engines and Parquet caches, with the cache capped at the configured engine memory limit. The colocated child further caps its range cache to one eighth of its effective memory allocation and reserves at most half of that allocation for the combined resident engine budgets, even when cgroup delegation is unavailable. A native compaction requiring a second engine can still back off if these memory reservations do not fit. Direct Parquet compaction uses its own bounded Go staging buffers instead. The child's RSS watchdog remains a fallback, not a hard limit on file pages charged to the parent cgroup.

Standalone mode continues to run its existing in-process maintenance. Split roles and the job runner require the hosted profile. A hosted process without the capture role does not need a live journal. Keep the original durable journal attached to each capture worker on restart. Changing role placement does not change the acknowledgment mode.

Set the recommendation limits and each kind’s concurrency consistently on reporting workers and the runners for that kind. Recommendations assume independently sized per-kind runner pools; account for existing colocated slots before adding runners. The PostgreSQL budget is the **fleet-wide residual** statements per second available for job units after reserving capacity for trains, interactive queries and other work. Choose it based on measured PostgreSQL capacity; it is an estimate for scaling, not an execution rate limit.

An instance administrator can inspect the queue with `porcupine get-job-backlog` (the `GET /api/v1/jobs/backlog` operator operation). The response includes configured slots and pending and running units by kind, the age of the oldest pending unit, and the active file counts and compaction debt by project, rolling rates, mean duration, and recommended runner counts. The response also lists live worker incarnations and their roles. [Private metrics](observability.md#hosted-background-jobs) expose queue and file counts sampled once per minute. Their sample timestamps indicate staleness.

## Hosted worker memory

The hosted profile derives a memory budget from the worker's Linux memory cgroup. The budget uses 2 GiB when the process has no visible finite limit. `ducklake.memory_mb` and `ducklake.max_open_projects` remain upper bounds. The budget can reduce both effective limits. Hosted live admission also caps `queue.max_bytes` at one-eighth of the worker limit. The worker also sets a Go runtime soft limit and honors a lower `GOMEMLIMIT`. [Worker memory budget](shared-deployment.md#worker-memory-budget)

`ducklake.s3.request_timeout_seconds` or `PORCUPINE_DUCKLAKE_S3_REQUEST_TIMEOUT_SECONDS` limits how long analytical Parquet reads from S3 can wait for progress. The preset is 5 seconds. For hosted direct uploads, the setting still bounds the total duration of each PUT after it gets an upload slot. Query, job, and flush deadlines remain independent. [Analytical S3 timeouts](ducklake-s3.md)

## Hosted compaction

Hosted compaction can store frequent event properties in additional VARCHAR columns. Capture still writes the original JSON. These settings affect new compacted files; they do not change existing files or the public SQL relations.

| JSON key under `ducklake` | Environment equivalent | Default | Accepted range |
| --- | --- | --- | --- |
| `typed_property_min_share` | `PORCUPINE_DUCKLAKE_TYPED_PROPERTY_MIN_SHARE` | 0.01 (1%) | Greater than 0, at most 1 |
| `typed_property_max_columns` | `PORCUPINE_DUCKLAKE_TYPED_PROPERTY_MAX_COLUMNS` | 50 | Integer 0 through 100; 0 disables new typed columns |
| `experimental_person_buckets` | `PORCUPINE_DUCKLAKE_EXPERIMENTAL_PERSON_BUCKETS` | false | Boolean; experimental closed-period layout |

The minimum share expresses the fraction of event rows in a project-scoped compaction unit in which a property key must occur to qualify. The cap limits the number of qualifying keys stored as extra columns. The original JSON remains available for all properties, including those that do not qualify.

The experimental person bucket option changes newly compacted closed-period files to sort by event, person bucket, and occurrence time. It remains disabled by default pending measurement. Existing files and the public SQL relations are unchanged.

## Import source storage

Import source bytes have their own durable storage and capacity reservations, separate from the event queue and analytical data. An upload succeeds only after an immutable block has been verified and registered in the job store. It does not yet count as an accepted event. See [historical imports](../imports.md).

Standalone defaults to `import_source.store: "local"`, with a private `import-sources` directory beside `storage.journal`. Set `import_source.directory` to choose another durable directory. Preserve that directory, including its private `.store` identity file, with backups; moving a restored directory must retain its identity. An in-memory journal needs an explicitly configured durable source store to admit imports.

Hosted defaults to `import_source.store: "s3"` and uses the analytical S3 configuration under its prefix plus `/import-sources`. Hosted cannot select local source storage. To use a separate destination, configure `import_source.s3` with `bucket`, `prefix`, and `region`; optional fields are `endpoint`, `path_style`, `access_key_id`, `secret_access_key`, `session_token`, and `ca_cert_file`. Empty explicit credentials use the AWS credential chain. Selecting S3 disables the local provider. A source store with retained job ownership cannot be replaced silently at startup.

The S3 policy needs `GetObject`, `GetObjectVersion`, `PutObject`, `DeleteObject`, `DeleteObjectVersion`, `ListBucketVersions`, `ListBucketMultipartUploads`, and `AbortMultipartUpload` for its owned bucket/prefix. Inventory includes failed uploads and object versions, not just registered source blocks. [Replacement contract](../design/control-plane-contracts.md#durable-import-source-storage)

| JSON key under `import_source` | Default |
| --- | --- |
| `project_encoded_bytes` | 68,719,476,736 (64 GiB), including reserved metadata |
| `project_decoded_bytes` | 549,755,813,888 (512 GiB) |
| `tenant_encoded_bytes` | 137,438,953,472 (128 GiB), including reserved metadata |
| `tenant_decoded_bytes` | 1,099,511,627,776 (1 TiB) |
| `global_encoded_bytes` | 274,877,906,944 (256 GiB), including reserved metadata |
| `global_decoded_bytes` | 2,199,023,255,552 (2 TiB) |
| `active_jobs` | 4 |
| `retention` | `"168h"` (seven days) |

Metadata reservation adds 4,096 bytes per block and 1,024 bytes per file. Encoded capacity is independent of decoded capacity. These defaults accommodate a 9.52 GB encoded, 54.57 GB decoded source; available capacity still depends on other jobs. Source retention is separate from the maximum 24-hour external execution delegation. Completed delivery, cancellation, failure, and retention expiry schedule cleanup subject to publication, delivery, and restore holds. Terminal job status does not mean physical purge has already finished.

Environment equivalents include `PORCUPINE_IMPORT_SOURCE_STORE`, `PORCUPINE_IMPORT_SOURCE_DIR`, `PORCUPINE_IMPORT_SOURCE_PROJECT_ENCODED_BYTES`, `PORCUPINE_IMPORT_SOURCE_ACTIVE_JOBS`, and `PORCUPINE_IMPORT_SOURCE_RETENTION`. S3 settings include `PORCUPINE_IMPORT_SOURCE_S3_BUCKET`, `PORCUPINE_IMPORT_SOURCE_S3_PREFIX`, and `PORCUPINE_IMPORT_SOURCE_S3_REGION`. Environment values override matching JSON values. Native batch limits are fixed in the policy stored at job creation; upload framing remains 8 MiB decoded per block.

## Hosted cleanup and recovery floor

Hosted file reclamation waits for `ducklake.cleanup_grace` and verified recovery evidence. Set `ducklake.restore_floor_file` (`PORCUPINE_DUCKLAKE_RESTORE_FLOOR_FILE`) to an absolute path containing the earliest supported recovery point as an RFC3339 timestamp. Or, for hosted deployments without earlier PostgreSQL recovery points, set `ducklake.restore_floor: "none"` (`PORCUPINE_DUCKLAKE_RESTORE_FLOOR=none`). These settings are mutually exclusive. If neither is set, reclamation remains pending as before.

With `none`, omit `restore_window` (or leave a nonnegative value, which is ignored). Keep `restore_max_reader_time` and `restore_safety_margin` positive and `cleanup_grace` at least their sum. Existing reader and restore-hold protections still apply. A PostgreSQL restore to an earlier point may reference objects that have already been permanently deleted. Configure this only when you explicitly give up such restores. See [hosted cleanup policy](ducklake-cleanup.md#hosted-profile).

## DuckLake Parquet encryption

Set `ducklake.encrypted` to `true` or `PORCUPINE_DUCKLAKE_ENCRYPTED=true` before initializing a new standalone or hosted analytical store. The default is `false`. Startup rejects a setting that differs from the initialized store's encryption mode. Existing stores created before this setting use `false`. All hosted workers for the same analytical store must use the same value.

With encryption enabled, DuckLake encrypts the Parquet data and delete files it writes to local disk or S3. Both paths require the DuckDB `httpfs` extension, which the server image includes. Porcupine disables data inlining for encrypted standalone catalogs and for all hosted catalogs.

DuckLake generates the file encryption keys and stores them in the catalog. Recovery requires both the catalog and the Parquet files. The catalog, SQLite journal, control database, and export destinations require their own storage protection. [DuckLake encryption](https://www.ducklake.select/docs/stable/duckdb/advanced_features/encryption)

To move a standalone instance from plaintext to encrypted Parquet, use [offline backup recovery into fresh storage](native-backup-recovery.md#restore-with-parquet-encryption).

## Browser ingestion

Native, PostHog, and Segment capture accept cross-origin browser requests from any origin by default. Browsers can call these endpoints without including cookies. Use a `mixed` project's public ingestion key. Project authentication applies to every write.

To restrict browser capture across the instance, set `allowed_origins` to an array of exact HTTP or HTTPS origins, such as `["https://app.example.com", "http://localhost:3000"]`. The environment override `PORCUPINE_ALLOWED_ORIGINS` takes a comma-separated list. Omit the setting or use an empty array for the default. The setting applies to capture and browser feature flag endpoints.

### Country lookup

Set `geoip_database` (or `PORCUPINE_GEOIP_DATABASE`) to a local MMDB file, for example
`/data/GeoLite2-Country.mmdb`. Country and City databases are supported if they provide
`country.iso_code`. Leave the setting empty to disable country lookup. It applies to
eligible PostHog, native, and Segment capture on that server, including cookieless events.
[Eligibility and privacy](../data-and-identity.md#optional-country-lookup)

Supply the database under its provider's license. Porcupine reads the file into memory
at startup and performs lookups locally. For containers, mount the file read-only and
make it readable by the server user. Put the same database on every hosted ingestion
worker and restart the workers after updating it. If the file is missing or invalid,
Porcupine logs a startup warning and continues accepting events without country lookup.
[MaxMind database updates](https://dev.maxmind.com/geoip/updating-databases/)

## Secrets and container paths

A `_file` setting refers to a file readable by the server process. In Docker it is a container path; mount the secret explicitly. The image runs as UID 65532. Choose a value or its file variant, not both.

The initial `email.admin_email` gives that address instance administration through configured email or OIDC sign-in. It is an operator setting, not a tenant member invitation. [Sign-in setup](connect-your-team.md), [email delivery](email-transport.md), and [OIDC configuration](mcp-interactive-oauth.md) describe the required provider values.

## Container setup

Follow the [tagged Compose quickstart](../../README.md#local-setup) to initialize the volume, validate the configuration, and start the server.

The private configuration is `/data/porcupine.json` in `porcupine-data`. `init --docker` selects the container listener and storage paths. Preserve those values when adapting a native example. The Compose example runs standalone. For hosted workers use the [hosted runbook](shared-deployment.md#configuration).

For a source build, run `docker compose build porcupine` first and omit the release overlay. For an existing v0.14.0 volume, use the [fresh-storage cutover procedure](../upgrades.md#move-from-v0140).

## Replace an existing configuration

`porcupine config install --config FILE` reads a complete JSON replacement from stdin, validates it, and atomically installs it with mode 0600. Invalid input leaves the old file unchanged. It does not start or reconfigure a running server; restart after a successful install.

For a container-owned volume, stop the server and edit a private copy. Install it through the same nonroot server image:

```sh
umask 077
porcupine_config_copy=$(mktemp -d)
docker compose -f compose.yaml -f compose.release.yaml stop porcupine
docker compose -f compose.yaml -f compose.release.yaml cp porcupine:/data/porcupine.json "$porcupine_config_copy/porcupine.json"
chmod 600 "$porcupine_config_copy/porcupine.json"
# Edit $porcupine_config_copy/porcupine.json with your local editor.
docker compose -f compose.yaml -f compose.release.yaml run --rm --no-deps -T porcupine config install --config /data/porcupine.json < "$porcupine_config_copy/porcupine.json"
docker compose -f compose.yaml -f compose.release.yaml --profile tools run --rm config-check
docker compose -f compose.yaml -f compose.release.yaml up -d porcupine
```

A plain host copy can change ownership and make a private file unreadable to UID 65532. `config install` writes as the container user. Keep the copy outside source control, remove it when finished, and preserve the complete private configuration with recovery material.

## Interactive query ceilings

A tenant budget can lower a deployment ceiling.

| JSON path | Environment equivalent | Default | Accepted range |
| --- | --- | --- | --- |
| `query.max_concurrent` | `PORCUPINE_QUERY_MAX_CONCURRENT` | 2, or 3 for eligible hosted workers | 2–64 analytical slots per server process |
| `query.timeout_ms` | `PORCUPINE_QUERY_TIMEOUT_MS` | 5,000 | 1–60,000 ms |
| `query.max_rows` | `PORCUPINE_QUERY_MAX_ROWS` | 1,000 | 1–100,000 rows |
| `query.max_result_bytes` | `PORCUPINE_QUERY_MAX_RESULT_BYTES` | 1,048,576 | 256–67,108,864 bytes |

An unset value uses its default. In standalone mode the pool includes the slot used by [exports and scheduled S3 queries](export-api.md#consistency-retries-and-revocation). Hosted exports and scheduled SQL-to-S3 queries use jobs runners instead. These settings do not change per-engine memory budgets or provide process isolation. Configure them within the host's measured resource capacity. Query readers discover their effective limits through `get-event-schema`. [Tenant budgets](tenants.md#interactive-query-limits)

Hosted workers default to three slots when startup `GOMAXPROCS` is at least two, the worker allocates at least 1 GiB to DuckDB engines, and its DuckDB settings allow one thread and at most 256 MiB per engine. An explicit `query.max_concurrent` takes precedence. The hosted worker reserves one analytical slot during live flushes.

The hosted profile also has [metadata timeouts and worker supervision](shared-deployment.md#native-timeouts-and-worker-supervision). Those I/O allowances can extend native execution beyond a SQL deadline. Hosted workers retain execution-scoped reservations and quarantine affected interactive engines; automatic expiry can allow physical concurrency overshoot during a partition. Local mode has no shared reservation keeper.

## Hosted query result reuse

These settings apply to the worker, not to tenant policy. They affect only eligible interactive SQL reads of worker-owned manifests for requests with an effective response limit of at most 1 MiB. They do not change available SQL, response limits, or snapshot visibility. [Hosted query caches](shared-deployment.md#hosted-query-caches)

| JSON path | Environment equivalent | Hosted default | Accepted range |
| --- | --- | --- | --- |
| `query.coalesce` | `PORCUPINE_QUERY_COALESCE` | `true` | Boolean |
| `query.result_cache_mb` | `PORCUPINE_QUERY_RESULT_CACHE_MB` | 16 | 0–256 MiB retained per worker |
| `query.result_cache_max_bytes` | `PORCUPINE_QUERY_RESULT_CACHE_MAX_BYTES` | 262,144 | 256–1,048,576 bytes charged per completed cache entry |

Set `coalesce: false` to run identical concurrent cache misses independently. Set `result_cache_mb: 0` to retain no completed results. Set both to disable result reuse entirely. The per-entry budget charges both the result payload and estimated Go storage overhead; results that exceed it can still be returned under the ordinary query response limits. Standalone deployments do not use either mechanism.
