# Host Porcupine

Start a new instance with the [quickstart](../README.md#quickstart) and install the CLI from the [current release](https://github.com/olup/porcupine/releases/tag/v0.44.0). If you already run Porcupine, check the [upgrade steps](#upgrade) first and match the CLI to your server.

<a id="choose-a-storage-mode"></a>

## Pick a deployment

- For a laptop, start with the [local quickstart](../README.md#local-setup).
- For a standalone VM, configure [HTTPS and persistent storage](#one-vm). To store analytical files in S3, start with the [S3 profile](#one-vm-with-analytical-s3).
- For replaceable workers behind an ingress, follow the [hosted setup and recovery runbook](reference/shared-deployment.md#configuration) and [compaction runner sizing](reference/shared-deployment.md#place-and-size-compaction-runners).

See [storage and acknowledgment by profile](storage.md#deployment-profiles) and [offline image loading](reference/hosting-options.md#load-an-image-without-registry-access).

To pin a Compose deployment to the tested image, download `porcupine-image-digest.txt` from the release. Set `PORCUPINE_IMAGE` to `ghcr.io/olup/porcupine@<digest>` using the file's `sha256:…` value.

<a id="configure-the-development-build"></a>

## Configure the server

For a native setup, build the matching version and initialize its private configuration.

```sh
make build
./bin/porcupine init --config porcupine.json
```

Copy the [configuration example](#laptop) for your deployment to `profile.json` and set its hostname and bucket where applicable. Merge that file into the generated configuration to preserve its secrets and storage paths.

```sh
jq -s '.[0] * .[1]' porcupine.json profile.json |
	./bin/porcupine config install --config porcupine.json
./bin/porcupine config check --config porcupine.json
./bin/porcupine --config porcupine.json
```

See [server configuration](reference/configuration.md) for validation and container setup.

### Laptop

[laptop.json](examples/configuration/laptop.json) sets the OAuth issuer to `http://localhost:8080`. The native defaults listen on `127.0.0.1:8080` and store data under `./data`. Use the generated bootstrap credential for a local test.

### One VM

[vm.json](examples/configuration/vm.json) sets a public HTTPS issuer and trusts a proxy on the same host. Follow the [VM deployment steps](reference/hosting-options.md#single-linux-vm-with-https).

### One VM with analytical S3

Use [vm-s3.json](examples/configuration/vm-s3.json) to [configure a fresh archive on S3](reference/ducklake-s3.md#configure-a-new-deployment).

## Configure access and backups

[Set up the first tenant administrator](reference/tenant-access.md) with builtin sign-in, or configure [external authentication](reference/external-auth.md). Follow the [backup guide](backup-and-restore.md) before storing production data.

## Provision a tenant from a private service

Follow [tenant provisioning](reference/tenants.md#provision-a-tenant-from-a-private-service) if you manage teams from your own application.

## Keep data and resources safe

Review [persistent storage and memory settings](reference/hosting-options.md#persistent-storage-and-resources). Follow the [readiness and delivery checks](reference/instance-status.md#verify-delivery-before-routing-traffic) before routing traffic. To monitor the deployment, follow the [Prometheus, Grafana, and visibility probe setup](reference/observability.md).

## Upgrade

Follow the steps for your installed version.

### Newer-schema refusal during rollback

For binaries with the newer-schema diagnostic, the startup error names the schema, the stored and supported schema versions, and the running binary version. It ends with "this database was upgraded by a newer Porcupine; restore the pre-upgrade recovery point or run the newer version". The refused schema is not modified. Older, already published binaries may only log a generic startup failure. Follow the rollback steps for your version below rather than trying to downgrade the schema in place.

### Upgrade from v0.43.0

v0.44.0 applies native registry migration 25, which rewrites the hosted live deduplication table with compact binary keys in one transaction. Event IDs, arrival times and the deduplication window are unchanged. Control schemas, worker journals, analytical layouts and the public SQL contract are unchanged. Stop the hosted fleet, take a recovery point, and start v0.44.0 on the same storage and journal volumes. The rewrite runs at startup and needs free PostgreSQL disk for a second copy of the table and its indexes plus WAL; on a 3.7-million-row table it took about a minute. Older binaries refuse the newer registry, so returning to v0.43.0 needs the pre-upgrade PostgreSQL recovery point.

### Upgrade from v0.42.0

v0.43.0 applies no migrations. The control schemas, native registry, worker journals, analytical layouts and public SQL contract are unchanged. Drain and restart the hosted fleet. To return to v0.42.0, restart on the previous image with the same storage.

The hosted query Parquet cache now defaults to 60% of the available scratch disk at startup, capped at 64 GiB, instead of 2,048 MiB. Check that the scratch volume has room, or set `ducklake.query_parquet_cache_mb` (or `query_parquet_cache_percent`) explicitly. Workers also write small immutable partial results for closed months to the project's S3 prefix and sweep old versions. [Hosted query caches](reference/shared-deployment.md#hosted-query-caches)

### Upgrade from v0.41.0

v0.42.0 applies no migrations. The control schemas, native registry, worker journals, analytical layouts and public SQL contract are unchanged. Restart standalone instances on the new image, and drain and restart the hosted fleet. To return to v0.41.0, restart on the previous image with the same storage.

### Upgrade from v0.40.0

v0.41.0 applies control migration 48 (indexes for job backlog sampling) and native registry migration 24 (a waiting reason for hosted cleanup). Worker journals, analytical layouts and the public SQL contract are unchanged. Stop the hosted fleet, take a recovery point, and start v0.41.0 on the same storage and journal volumes. Older binaries refuse the newer schemas, so returning to v0.40.0 needs the pre-upgrade PostgreSQL recovery point.

Hosted cleanup without a recovery floor now reports why it waits instead of logging a warning on every pass. Deployments that keep no PostgreSQL point-in-time recovery can set `ducklake.restore_floor: "none"`; deletions then wait only for `cleanup_grace` and active readers, and restoring PostgreSQL to an earlier point is no longer supported. [Hosted cleanup](reference/ducklake-cleanup.md)

### Upgrade from v0.39.0

v0.40.0 applies control migration 47, which records each worker's compaction and export job capacity. The native registry, worker journals, analytical layouts and public SQL contract are unchanged. Stop the hosted fleet, take a recovery point, and start v0.40.0 on the same storage and journal volumes. Older binaries refuse the newer control schema, so returning to v0.39.0 needs the pre-upgrade PostgreSQL recovery point.

Asynchronous exports and scheduled SQL-to-S3 pipelines now run as background jobs on the jobs role instead of interactive query slots, with their own capacity (`jobs.export_concurrency`, default 1) separate from compaction (`jobs.concurrency`). Large or frequent exports are best served by a dedicated runner (`--roles jobs`); on a single small worker a long export competes for CPU with capture and compaction. [Hosted background job roles](reference/configuration.md#hosted-background-job-roles)

### Upgrade from v0.38.0

v0.39.0 applies control migration 46, which adds a trigger so feature flag changes invalidate the workers' flag caches. The native registry, worker journals, analytical layouts, and public SQL contract are unchanged. Stop the hosted fleet, take a recovery point, and start v0.39.0 on the same storage and journal volumes. Older binaries refuse the newer control schema, so returning to v0.38.0 needs a restore of the pre-upgrade PostgreSQL recovery point.

Hosted flag evaluation no longer queries PostgreSQL on warm requests; flag changes, key revocation and project deletion propagate through the same notifications and staleness bound as capture.

A server that finds a schema newer than it supports now stops with one message naming the schema, the stored and supported versions, its own version, and the recovery action. Analytical S3 reads time out when no bytes arrive for `ducklake.s3.request_timeout_seconds` instead of bounding the whole transfer, so large compacted files can download completely on a slow link. [S3 settings](reference/ducklake-s3.md)

### Upgrade from v0.37.0

Hosted compaction now runs as leased background jobs. The default hosted deployment keeps capture and queries in the serving process and starts a supervised compaction child. Imports, exports and history cleanup retain their existing execution paths. Review the [role settings](reference/configuration.md#hosted-background-job-roles) and [runner placement and sizing](reference/shared-deployment.md#place-and-size-compaction-runners) before splitting the fleet. No role changes are required for an existing deployment.

Hosted startup advances the PostgreSQL control schema from 40 to 45 and the PostgreSQL native registry from 16 to 23:

| Schema | Migration | Change |
| --- | --- | --- |
| Control | 41 | Durable job units, leases, deletion fence and worker role registration |
| Control | 42 | Atomic compaction claim and upload reservation |
| Control | 43 | Refresh the queued group at the claim snapshot |
| Control | 44 | Record bounded native fallback reasons |
| Control | 45 | Claim period-bounded compaction groups |
| Native registry | 17 | Job scheduler and initial enqueue functions |
| Native registry | 18 | Attempt-specific upload ledger ownership and prefixes |
| Native registry | 19 | Atomic direct multi-file commit and job completion |
| Native registry | 20 | Independent scheduler, replacing publication-triggered enqueueing |
| Native registry | 21 | Faster scheduling of eligible idle projects |
| Native registry | 22 | Restore the sixteen-file threshold and prioritize eligible direct groups over native continuations |
| Native registry | 23 | Period-aware scheduler and absolute promotion deadlines |

Standalone SQLite control, journal and native registry schemas, hosted worker journals, and the public SQL contract are unchanged. Standalone instances retain in-process maintenance and can restart on the new image.

Use a fleet-wide stop and restart. Do not mix versions: v0.37.0 refuses the newer PostgreSQL schemas and must not run its old compaction loop alongside the new jobs queue.

1. Pause producers and other mutations, including new import and export submissions. Wait for expected events to become queryable, remove all workers from ingress, and drain them. Verify delivery and resolve any drain or recovery errors. Record unfinished import and export progress. [Drain a worker](reference/shared-deployment.md#drain-a-worker)
2. Stop every v0.37.0 process. Take a complete pre-upgrade recovery point covering PostgreSQL control and DuckLake metadata, the referenced S3 objects (including job sources and results), and the persistent journals of all durable capture workers. Keep the v0.37.0 image and private configuration, including credentials and keys. [Hosted recovery](reference/shared-deployment.md#recovery-and-retention)
3. Run `porcupine config check` with the new image and start one v0.38.0 worker using the existing storage and its original durable journal volume. Wait for readiness. In the hosted database, confirm that `SELECT value FROM metadata WHERE key='schema_version';` returns 45 and `SELECT version FROM pc_native_registry_version WHERE id=1;` returns 23. Start the remaining workers on v0.38.0 with their original journals. Include the default colocated jobs role unless a dedicated pool has been sized and verified for the workload.
4. Update the CLI. Verify ingestion, SQL visibility on every capture/query worker, progress of unfinished imports and exports, and compaction queue and file trends with `porcupine get-job-backlog`. Resume traffic only after the delivery and recovery checks pass. [Verify delivery](reference/instance-status.md#verify-delivery-before-routing-traffic) · [Job backlog](reference/instance-status.md#hosted-job-backlog)

To return to v0.37.0 in hosted mode, pause producers and mutations, drain the capture workers, stop the entire v0.38.0 fleet including dedicated runners and colocated children, and preserve the newer recovery state for reconciliation. Restore the complete pre-upgrade recovery point, including PostgreSQL, the referenced S3 object versions and matching copies of all durable worker journals. Restart using the retained v0.37.0 image and configuration; do not downgrade either schema in place. Reconcile writes, imports, exports, credential revocations, deletions and other mutations after the recovery point before restoring traffic. A database restore alone does not restore journals or object versions, and committed work after the recovery point is not automatically recovered. [Restore PostgreSQL and S3 together](reference/shared-deployment.md#restore-postgresql-and-s3-together)

### Upgrade from v0.36.0

Hosted startup applies PostgreSQL native registry migration 16. It extends the upload ledger to track prepared import files before the worker takes the project write fence. For new hosted jobs on supported unencrypted direct-writer layouts, the importer prepares larger contiguous source ranges as sorted monthly Parquet files on disposable local scratch storage. It retains a versioned compact proof of the original row outcomes and commits all physical outputs of a range together. Allow space for up to 1 GiB of staged Parquet per preparation under the private DuckLake scratch directory, in addition to existing cache and spill requirements. [Import processing and recovery](imports.md#resume-after-interruption)

The control schemas, standalone SQLite schemas, worker journal format, and public SQL contract are unchanged. Restart standalone instances on the new image. Existing hosted jobs keep their original processing policy, registered source blocks, manifest, and durable cursor. They do not need to be reuploaded or resubmitted. New hosted jobs use the larger bounded range policy.

Compaction now writes period-bounded, typed-property files as it rewrites existing data; older files stay readable and are rewritten gradually. Set `ducklake.typed_property_max_columns: 0` to stop adding typed columns.

Use a fleet-wide stop and restart rather than a rolling upgrade. Older binaries refuse registry schema 16.

1. Pause producers and other mutations. Stop submitting new imports. Wait for expected events to become queryable, then remove every worker from ingress and drain it. Verify delivery and resolve any drain or recovery errors before continuing. Record the IDs and progress of unfinished imports; do not cancel them merely to upgrade. [Drain a worker](reference/shared-deployment.md#drain-a-worker)
2. Stop all v0.36.0 workers. Take a complete pre-upgrade recovery point covering PostgreSQL control and DuckLake metadata, the referenced S3 objects (including import sources), and persistent worker journals. Keep the v0.36.0 image and private configuration. [Hosted recovery](reference/shared-deployment.md#recovery-and-retention)
3. Run `porcupine config check` with the new image. Start v0.37.0 using the existing storage and each durable worker's original journal volume. Wait for readiness and confirm that `SELECT version FROM pc_native_registry_version WHERE id=1;` returns 16 in the analytical metadata database.
4. Verify ingestion, SQL visibility on every worker, and progress of resumed imports before restoring normal traffic. Uncommitted preparation can be rebuilt from the immutable source and durable cursor. Existing authority and source retention limits still apply. [Verify delivery](reference/instance-status.md#verify-delivery-before-routing-traffic)

To return to v0.36.0, pause producers and other mutations, drain and stop the new fleet, and preserve the newer recovery state for reconciliation. Restore the complete pre-upgrade recovery point, including PostgreSQL and its referenced S3 objects. Restore matching worker journal copies; a PostgreSQL restore does not roll back local journals. Do not try to downgrade the registry in place. Reconcile events, mutations, imports, credential changes, deletions, and jobs since the recovery point before resuming traffic. Accepted import ranges and other writes committed after that point are not restored automatically. [Restore PostgreSQL and S3 together](reference/shared-deployment.md#restore-postgresql-and-s3-together)

### Upgrade from v0.35.0

Hosted startup applies PostgreSQL native registry migration 15. This installs notification triggers for existing and newly created DuckLake catalog streams and project lifecycle changes. Workers with query-owned metadata refresh affected tracked manifests on committed notifications, reconcile after reconnecting, and check tracked catalog heads periodically if notifications are missed. A project without a tracked manifest hydrates its metadata on query demand. Budget one additional PostgreSQL connection per worker with query-owned metadata enabled. [Hosted query caches](reference/shared-deployment.md#hosted-query-caches)

The control schemas, standalone SQLite schemas, worker journal format, analytical file layouts, and public SQL contract are unchanged. Restart standalone instances on the new image.

Use a fleet-wide stop and restart rather than a rolling upgrade. The previous version cannot open registry schema 15.

1. Pause producers and other mutations. Stop submitting new imports. Wait for expected events to become queryable, then remove every worker from ingress and drain it. Verify delivery and resolve any drain or recovery errors before continuing. [Drain a worker](reference/shared-deployment.md#drain-a-worker)
2. Stop all v0.35.0 workers. Take a complete pre-upgrade recovery point covering PostgreSQL control and DuckLake metadata, the referenced S3 objects (including import sources), and persistent worker journals. Keep the v0.35.0 image and private configuration. [Hosted recovery](reference/shared-deployment.md#recovery-and-retention)
3. Run `porcupine config check` with the new image. Start v0.36.0 using the existing storage and each durable worker's original journal volume. Wait for readiness and confirm that `SELECT version FROM pc_native_registry_version WHERE id=1;` returns 15 in the analytical metadata database.
4. Verify ingestion, SQL visibility on every worker, and progress of resumed imports before restoring normal traffic. [Verify delivery](reference/instance-status.md#verify-delivery-before-routing-traffic)
5. For several workers, prefer project-based rendezvous affinity in the ingress for live capture and interactive queries, with fallback to another ready worker with available capacity. Affinity is a routing preference, not project ownership or authorization. Porcupine does not implement the balancer. [Route several workers](reference/shared-deployment.md#route-several-workers)

v0.35.0 refuses to start against the migrated PostgreSQL native registry, even if query-owned metadata is disabled. To return to v0.35.0, pause producers and other mutations, drain and stop the new fleet, and preserve the newer recovery state for reconciliation. Restore the complete pre-upgrade recovery point on compatible storage, including PostgreSQL and its referenced S3 objects. A PostgreSQL restore does not roll back a local worker journal; restore matching journal copies rather than opening the newer journals against older shared state. Reconcile events, mutations, imports, credential changes, deletions, and jobs since the recovery point before resuming traffic. Writes committed after that point are not restored automatically. [Restore PostgreSQL and S3 together](reference/shared-deployment.md#restore-postgresql-and-s3-together)

### Upgrade from v0.34.0

v0.35.0 applies no migrations. The control schemas, native registry, worker journal format, analytical layouts, and public SQL contract are unchanged. Restart standalone instances on the new image.

Hosted direct flush trains seal newly selected journal batches in one SQLite transaction. Transient object upload failures can defer a batch without blocking further admission within the existing queue limits. The durable acknowledgment contract is unchanged. The 30-second durable flush timer remains the default. To opt in to shorter timer departures on lightly loaded workers, set `acceptance.adaptive_flush: true` or `PORCUPINE_ACCEPTANCE_ADAPTIVE_FLUSH=true`. [Hosted flush settings](reference/shared-deployment.md#tune-the-hosted-flush-timer)

Use a fleet-wide restart rather than a rolling upgrade. Mixed-version operation has not been verified.

1. Pause producers and drain all hosted workers. Verify accepted events in SQL and resolve any drain or recovery errors.
2. Stop the fleet. Take a complete recovery point covering PostgreSQL, S3, import sources, and persistent worker journals. Keep the v0.34.0 image and configuration. [Hosted recovery](reference/shared-deployment.md#recovery-and-retention)
3. Run `porcupine config check` with the new image. Start v0.35.0 on the same storage and, in durable mode, the same journal volumes.
4. Wait for readiness. Verify ingestion, SQL visibility on every worker, and progress of any resumed imports before restoring traffic. [Verify delivery](reference/instance-status.md#verify-delivery-before-routing-traffic)

To return to v0.34.0, pause producers and drain the new fleet before stopping it. Restart with the old configuration and the same storage. Remove `acceptance.adaptive_flush` and its environment override before starting the older image, even if the value is false. The schemas do not require a restore.

### Upgrade from v0.33.1

v0.34.0 applies no migrations. The control schemas, native registry, worker journals, analytical layouts, and public SQL contract are unchanged. Restart standalone instances on the new image.

Hosted workers now share identical concurrent SQL reads and keep small successful results per published snapshot, by default. Each request is still authorized and counted on its own, and a new snapshot invalidates its cached results. Set `query.coalesce: false` and `query.result_cache_mb: 0` (or `PORCUPINE_QUERY_COALESCE=false` and `PORCUPINE_QUERY_RESULT_CACHE_MB=0`) to keep the previous behaviour. [Hosted query result reuse](reference/configuration.md#hosted-query-result-reuse)

Drain and restart the hosted fleet as for v0.33.1. To return to v0.33.1, drain and stop the fleet, remove the new `query` settings and their environment overrides, and restart on the previous image with the same storage.

### Upgrade from v0.33.0

v0.33.1 applies no migrations. The control schemas, native registry, worker journals, and public SQL contract are unchanged. Restart standalone instances on the new image.

It fixes hosted capture slowing down on large catalogs: after PostgreSQL refreshed its statistics, the live UUID pruning in each flush train could cost about 54 ms per project and push the train past its five-second commit deadline, so clients received retry responses. If you cannot upgrade immediately, turn off PostgreSQL JIT compilation for the Porcupine database (`ALTER DATABASE <name> SET jit = off`); new connections apply it.

Compaction now writes ZSTD-compressed Parquet with dictionaries only on low-cardinality columns. Flush trains keep their previous encoding. Readers of earlier versions read both. Hosted queries read compacted files through cached 1 MiB column ranges and stage small files whole. [Hosted query caches](reference/shared-deployment.md#hosted-query-caches)

Drain and restart the hosted fleet as for v0.33.0: pause producers, drain every worker, stop the fleet, take a recovery point, start v0.33.1 on the same storage and journal volumes, and verify readiness, ingestion and query visibility before restoring traffic. To return to v0.33.0, drain and stop the fleet and restart on the previous image with the same storage.

### Upgrade from v0.32.0

v0.33.0 applies no migrations. The control schemas, native registry, worker journals, analytical layouts, and public SQL contract are unchanged. Restart standalone instances on the new image.

Hosted interactive queries use worker-owned metadata by default when the Parquet cache is enabled. Unsupported project catalogs still use the DuckLake reader. Remote writes may become visible on another worker only after catalog reconciliation. Set `ducklake.query_owned_metadata: false` or `PORCUPINE_DUCKLAKE_QUERY_OWNED_METADATA=false` to keep the previous query path. [Hosted query caches](reference/shared-deployment.md#hosted-query-caches)

Use a fleet-wide restart rather than a rolling upgrade. Mixed-version operation has not been verified.

1. Pause producers and drain every hosted worker. Verify accepted events in SQL and resolve any drain or recovery errors before continuing.
2. Stop the v0.32.0 fleet. Take a complete recovery point covering PostgreSQL, S3, and persistent worker journals. Keep the old image and configuration. [Hosted recovery](reference/shared-deployment.md#recovery-and-retention)
3. Run `porcupine config check` with the new image. Start v0.33.0 using the existing storage and, in durable mode, the same journal volumes.
4. Wait for readiness. Verify ingestion, query visibility on each worker, and progress of existing import jobs before restoring normal traffic. [Verify delivery](reference/instance-status.md#verify-delivery-before-routing-traffic)

To switch back to the DuckLake reader, disable worker-owned metadata and restart the workers. To return to v0.32.0, drain and stop the v0.33.0 fleet and restart on the previous image and configuration with the same storage. No schema restore is required. Remove the new query metadata setting and its environment override before starting an older server.

### Upgrade from v0.31.1

Standalone v0.32.0 uses the existing SQLite schemas and storage layout. Restart on the new image. To return to v0.31.1, restart on the old image with the same storage.

Hosted startup applies PostgreSQL control migrations 35 through 40 and native registry migration 14. They add capture and query authority invalidation, grouped activity and flush bookkeeping, reusable tenant query permits, and maintenance wakeups. Durable worker journals and the public SQL contract keep their existing formats.

1. Pause producers and remove the old workers from the ingress. Drain all old workers and verify that the expected events are queryable. Resolve drain or recovery errors before continuing.
2. Stop all old workers. Take a complete recovery point covering PostgreSQL, analytical S3 objects, import sources, and persistent worker journals. Keep the old image and configuration. [Hosted recovery](reference/shared-deployment.md#recovery-and-retention)
3. Budget private worker scratch space for the new query Parquet cache, which in v0.32.0 defaults to 2,048 MiB per worker. Use `ducklake.query_parquet_cache_mb: 0` to disable it. Run `porcupine config check` with the new image. [Hosted query caches](reference/shared-deployment.md#hosted-query-caches)
4. Start v0.32.0 with the existing storage and, in durable mode, the same journal volumes. Wait for readiness. Verify ingestion and SQL visibility on a test event before restoring normal traffic. Check progress on any resumed import jobs. [Verify delivery](reference/instance-status.md#verify-delivery-before-routing-traffic)

Older workers refuse the upgraded PostgreSQL schemas. To return to v0.31.1, drain and stop the v0.32.0 fleet, restore the complete pre-upgrade recovery point, and reconcile writes accepted since the upgrade before resuming producers.

### Upgrade from v0.31.0

v0.31.1 reduces repeated JSON decoding and allocations when parsing historical PostHog imports. The upload protocol, stored data, public SQL contract and database schemas are unchanged.

Drain and restart hosted workers on the new image; durable workers replay pending batches and submitted import jobs continue from their durable cursor. Restart standalone instances on the new image. To return to v0.31.0, restart on that image; no restore is needed.

### Upgrade from v0.30.1

v0.31.0 replaces the historical import upload API. Install the matching CLI; old clients cannot upload or resume through the previous protocol. The new CLI uploads immutable compressed source blocks, submits the complete manifest, and can exit with `--wait uploaded` while the server processes the job. The default remains `--wait delivered`. Uploaded source bytes are not accepted events. [Import workflow](imports.md)

Standalone startup applies SQLite journal migration 14 and local control migration 15. Hosted startup applies PostgreSQL control migration 34 and native registry migration 13. These steps add durable source ownership, background job progress and restore holds, and raise the retained hosted proof size limit. Existing accepted events and completed import records are preserved. An unfinished old upload becomes `failed` with `reupload_required`; restart it with its original files and the new CLI. Keep the same producer IDs and logical source so previously accepted rows deduplicate.

1. Stop starting imports with the old protocol. Pause producers, drain every worker, and wait for accepted work and native proof publication to settle. Resolve recovery or shutdown errors before continuing.
2. Stop all v0.30.1 server processes. Keep the old image, CLI, configuration and source files. Take a complete recovery point covering the control and journal databases and analytical storage. [Backup and recovery methods](backup-and-restore.md#choose-a-method)
3. Check durable import-source storage. Standalone defaults to `import-sources` beside its journal database; include that directory in persistent storage and recovery procedures. Hosted defaults to the analytical S3 bucket with an `import-sources` prefix below its configured prefix. All hosted workers must use the same source store. Use `import_source` to configure a replacement, and run `config check` before startup. [Import-source configuration](reference/configuration.md)
4. Start v0.31.0 with the existing data and the matching CLI. Do not mix old and new workers. Wait for readiness, verify live ingestion and SQL visibility, then submit a small import into a fresh project and verify its original timestamps after delivery. Resume producers only after these checks pass.

Older binaries refuse the newer schemas. To return to v0.30.1, drain and stop the new deployment, restore the complete pre-upgrade recovery point, and reconcile writes accepted since the upgrade before resuming producers.

### Upgrade from v0.30.0

v0.30.1 applies no migrations. Historical imports batch canonical writes within each committed chunk, reducing small Parquet files while keeping the existing deduplication and recovery protocol. Hosted workers also reuse verified installed DuckDB extensions and automatically reopen quarantined query engines after stalled scopes return and their reservations clear.

Drain and restart hosted workers on the new image; durable workers replay pending batches after restart. Resume interrupted imports using their existing jobs. To return to v0.30.0, restart on that image; no restore is needed.

### Upgrade from v0.29.0

v0.30.0 applies no migrations. The control schemas, native registry, worker journals and analytical table layouts are unchanged. Standalone keeps its defaults.

Hosted workers now size their engines, Go heap, live admission and direct Parquet buffers from the worker's memory cgroup limit. Without a visible finite limit they budget for 2 GiB, even on a larger host. Give each worker a container or cgroup memory limit that matches the memory it can use. A worker refuses to start when half its limit leaves less than 64 MiB for one DuckDB engine. Under memory pressure, queries can return `worker_limited` instead of `active_project_limit`. [Worker memory budget](reference/shared-deployment.md#worker-memory-budget)

Drain and restart hosted workers on the new image; durable workers replay pending batches after restart. To return to v0.29.0, restart on that image; no restore is needed.

### Upgrade from v0.28.0

Standalone v0.29.0 applies no migrations and keeps its defaults. Restart on the new image.

Hosted startup advances the PostgreSQL DuckLake native registry to version 12. The new steps add the PostgreSQL writer bookkeeping, the Go compaction schedule and the scoped UUID index, and rewrite the existing UUID index. The first use of each existing hosted project copies its writer guard and proof history into PostgreSQL once. The control schema and worker journals are unchanged. v0.28.0 refuses a version 12 registry.

Hosted workers use the direct live writer when `acceptance.live_writer` and `PORCUPINE_HOSTED_LIVE_WRITER` are unset. The direct writer defaults to a 48-hour UUID deduplication window. To keep the DuckDB writer, set either option to `duckdb` before restarting. Use the same writer setting on every hosted worker. Both writers use the same catalogs and replay pending durable batches from the same journal. Keep the journal volume attached when switching writers. [Hosted writer settings and UUID deduplication](reference/shared-deployment.md#choose-the-hosted-live-writer)

Pause producers and drain all hosted workers; earlier binaries must not run alongside v0.29.0. Take a recovery point that covers PostgreSQL, analytical storage and persistent worker journals. Start v0.29.0, wait for readiness, and verify SQL visibility on a test event before resuming producers. To switch back to DuckDB on v0.29.0, set the writer to `duckdb` and restart the workers. To return to v0.28.0, restore the pre-upgrade recovery point and reconcile writes accepted since the upgrade. [Backup and recovery methods](backup-and-restore.md#choose-a-method)

### Upgrade from v0.27.1

Standalone v0.28.0 applies no migrations and keeps its defaults. Restart on the new image.

Hosted startup advances the PostgreSQL DuckLake native registry to version 7. It adds the tables used by the opt-in direct live writer, whichever writer you select. The control schema and worker journals are unchanged. v0.27.1 refuses a version 7 registry.

Hosted defaults change unless you set them explicitly:

- Durable admission flushes every 30 seconds instead of 2. Buffered admission keeps 2 seconds. [Flush timer](reference/shared-deployment.md#tune-the-hosted-flush-timer)
- Each worker runs up to 8 live flushes instead of 4, and its control pool grows to match. [Flush concurrency](reference/shared-deployment.md#size-hosted-flush-concurrency)
- Engines use 256 MiB and one thread instead of 512 MiB and two, and up to 64 stay resident instead of 4. Budget a PostgreSQL connection for each resident engine. [Resident project engines](reference/shared-deployment.md#resident-project-engines)

Pause producers and drain all hosted workers. Take a recovery point that covers PostgreSQL, analytical storage and persistent worker journals. Start v0.28.0, wait for readiness, and verify SQL visibility on a test event before resuming producers. To return to v0.27.1, restore the pre-upgrade recovery point and reconcile writes accepted since the upgrade. [Backup and recovery methods](backup-and-restore.md#choose-a-method)

### Upgrade from v0.27.0

v0.27.1 applies no migrations. The control schemas, worker journals and analytical table layouts are unchanged. Restart workers on the new image; durable workers replay pending batches after restart. To return to v0.27.0, restart on that image; no restore is needed.

### Upgrade from v0.26.0

Startup adds project feature flag definitions in SQLite control migration 14
or PostgreSQL control migration 33. Existing project keys can evaluate flags
in their own mixed project.

Pause producers and drain workers before the upgrade. Take a recovery point
that covers the control database, analytical storage, and persistent worker
journals. Start v0.27.0, wait for readiness, and verify ingestion and SQL
visibility before resuming producers. To return to v0.26.0, restore the
pre-upgrade recovery point and reconcile writes accepted since the upgrade.
[Backup and recovery methods](backup-and-restore.md#choose-a-method)

### Upgrade from v0.25.0

Startup applies SQLite journal migration 13 in standalone mode or PostgreSQL control migration 32 in hosted mode. Both preserve existing mutation and deletion records.

Pause producers and drain all workers before stopping the deployment. Take a complete recovery point for your profile, including the analytical data and any persistent worker journals. Start v0.26.0, wait for readiness, and verify SQL visibility on a test event before resuming producers. [Backup and recovery methods](backup-and-restore.md#choose-a-method)

To roll back, drain and stop the newer deployment. Restore the pre-upgrade recovery point before restarting v0.25.0. Reconcile writes accepted after the upgrade before resuming producers.

### Upgrade from v0.24.0

Existing deployment settings work with v0.25.0. The standalone and shared control schemas are unchanged. Hosted durable admission creates a new SQLite journal on each worker when enabled.

For a switch to durable admission, pause producers and verify all accepted events in SQL. Drain the existing workers, start v0.25.0 with a dedicated persistent journal per worker, and verify `durability: "durable"` and SQL visibility before resuming producers. For rollback, drain those journals before restarting with the previous configuration. [Hosted durable admission](reference/shared-deployment.md#durable-admission)

### Upgrade from v0.23.0

Startup adds durable error issue state and monthly exception accounting. Standalone startup applies SQLite journal migration 12 and control migrations 12 and 13. Hosted startup applies PostgreSQL control migrations 30 and 31.

1. Pause producers and wait for accepted events to become queryable. In hosted mode, drain every worker and resolve shutdown errors before continuing.
2. Stop all v0.23.0 server processes. Keep the v0.23.0 image and private configuration for rollback.
3. Take a complete recovery point. For standalone, capture both SQLite databases and the DuckLake storage together, including any analytical objects in S3. For hosted, coordinate the PostgreSQL recovery point with S3 object versions. [Backup and recovery methods](backup-and-restore.md#choose-a-method)
4. Start v0.24.0 with the existing configuration and storage. In hosted mode, bring up one worker first and wait for readiness before starting the remaining v0.24.0 workers. Update the CLI.
5. Verify that a new test event and a new test exception become queryable. Check the tenant's exception usage before resuming producers. In hosted mode, wait for the durable counters to publish.

Exception counting begins at the upgrade. The first UTC month can be partial, and earlier months show zero metered exceptions. Existing event totals carry forward, and tenants start with no separate exception limit. Set the optional limit after checking usage. Standalone enforces it in the acceptance transaction. Hosted workers use cached policy and published usage, so concurrent workers can overshoot. [Tenant usage and limits](reference/tenants.md#monthly-ingestion-allowance)

v0.23.0 refuses the newer storage schemas. To roll back, drain and stop v0.24.0, restore the complete pre-upgrade recovery point, and start v0.23.0 with its original configuration. Reconcile writes accepted after cutover before resuming producers.

### Upgrade from v0.22.0

Startup adds private source-map storage. Standalone SQLite control advances from version 10 to 11. Hosted PostgreSQL control advances from version 28 to 29.

1. Pause producers and wait for accepted events to become queryable. In hosted mode, drain every worker and resolve shutdown errors before continuing.
2. Stop all v0.22.0 server processes and keep the v0.22.0 image and private configuration.
3. Take a complete recovery point. For standalone, capture both SQLite databases and the DuckLake storage together, including any analytical objects in S3. For hosted, coordinate the PostgreSQL recovery point with S3 object versions. [Backup and recovery methods](backup-and-restore.md#choose-a-method)
4. Start v0.23.0 with the existing configuration and storage, then update the CLI. Check readiness and verify that a new test event becomes queryable before resuming producers.

v0.22.0 refuses the newer control schema in either profile. To roll back, drain and stop v0.23.0, restore the complete pre-upgrade recovery point, and start v0.22.0 with its original configuration. Reconcile writes accepted after cutover before resuming producers.

### Upgrade from v0.21.0

v0.22.0 uses the v0.21.0 storage schemas in both deployment profiles.

1. Keep the v0.21.0 image and private configuration for rollback. Remove `oauth.allow_legacy_keys` and unset its environment override even if set to `false`. Run `config check` with the v0.22.0 server to validate the updated settings. [Removed setting and override](https://github.com/olup/porcupine/blob/v0.22.0/CHANGELOG.md#0220) · [Server configuration](reference/configuration.md)
2. With builtin OAuth enabled, move integrations using legacy Bearer keys to OAuth access tokens or native service keys for the API or MCP audience. Verify operator access before cutover. [OAuth configuration](reference/oauth.md#operator-configuration)
3. Replace `events.event_id` with `events.id` in SQL queries, exports, and deletion predicates. If callers need a result field named `event_id`, use `id AS event_id`. Replace `limits.max_execution_seconds` in schema discovery clients with `limits.max_execution_ms`, in milliseconds. [SQL contract](reference/analytics.md#sql-stability)
4. Pause producers and wait for accepted events to become queryable. In hosted mode, drain every worker and resolve shutdown errors before continuing.
5. Stop v0.21.0 and start v0.22.0 with the updated configuration and existing storage. Update the CLI. Check readiness, verify access and representative queries, and confirm that a new test event becomes queryable before resuming producers.

For offline native restore, use the CLI and server image that match the bundle version. The v0.22.0 restorer requires the original analytical storage identity and numbered schemas in both SQLite files. Direct restore requests must supply `auth_mode` if the destination configuration leaves it unset. [Offline recovery](reference/native-backup-recovery.md)

To roll back, drain and stop v0.22.0, then start v0.21.0 with its original configuration and the same storage. Use the v0.21.0 CLI and verify readiness and delivery before resuming producers.

### Upgrade from v0.20.0

v0.21.0 uses the v0.20.0 storage schemas in both deployment profiles.

1. Pause producers and wait for accepted events to become queryable. In hosted mode, drain every worker and investigate any shutdown errors before continuing.
2. Stop v0.20.0 and start v0.21.0 with the existing configuration and storage.
3. Update the CLI. Check readiness and verify that a new test event becomes queryable before resuming producers.

To roll back, drain and stop v0.21.0, then start v0.20.0 with the same configuration and storage.

### Upgrade from v0.19.6

1. Pause producers and wait for accepted events to become queryable. In hosted mode, drain every worker and investigate any shutdown errors before continuing. A failed drain can leave acknowledged events in worker memory.
2. Stop all v0.19.6 server processes. Keep the v0.19.6 image and private configuration.
3. Take a complete recovery point. For standalone, capture both SQLite databases and the DuckLake storage, including any analytical objects in S3, together. For hosted, coordinate PostgreSQL recovery with S3 object versions. [Backup and recovery methods](backup-and-restore.md#choose-a-method)
4. Start v0.20.0 with the existing configuration and storage. Existing analytical stores keep plaintext Parquet. For a new encrypted store or an offline standalone move to fresh storage, follow the [encryption setup and recovery steps](reference/configuration.md#ducklake-parquet-encryption).
5. Update the CLI. Check readiness and verify that a new test event becomes queryable before resuming producers.

Standalone startup advances the SQLite journal to version 11. Hosted startup advances PostgreSQL control to version 28. The DuckLake native registry advances to version 2 for a local SQLite registry or version 6 for a PostgreSQL registry.

To roll back, drain and stop v0.20.0, restore the complete pre-upgrade recovery point, and start v0.19.6 with its original configuration. Reconcile writes accepted after cutover before resuming producers.

### Upgrade from v0.19.5

1. Pause producers and wait for accepted events to become queryable. In hosted mode, drain every worker and investigate any shutdown errors before continuing. A failed drain can leave acknowledged events in worker memory.
2. Stop all v0.19.5 server processes. Keep the v0.19.5 image and private configuration.
3. Take a complete recovery point. For standalone, capture both SQLite databases and the DuckLake storage, including any analytical objects in S3, together. For hosted, coordinate PostgreSQL recovery with S3 object versions. [Backup and recovery methods](backup-and-restore.md#choose-a-method)
4. Start v0.19.6 with the existing configuration and storage.
5. Update the CLI. Check readiness and verify that a new test event becomes queryable before resuming producers.

v0.19.6 uses the v0.19.5 storage schemas. To roll back, drain and stop v0.19.6, then start v0.19.5 with the same configuration and storage.

### Upgrade from v0.19.4

1. Pause producers and wait for accepted events to become queryable. In hosted mode, drain every worker and check for shutdown errors. Investigate a failed drain before continuing because acknowledged events can still be in worker memory.
2. Stop all v0.19.4 server processes. Keep the v0.19.4 image and private configuration.
3. Take a complete recovery point. For standalone, capture both SQLite databases and the DuckLake storage, including any analytical objects in S3, together. For hosted, coordinate PostgreSQL recovery with S3 object versions. [Backup and recovery methods](backup-and-restore.md#choose-a-method)
4. Start v0.19.5 with the existing configuration and storage.
5. Update the CLI. Check readiness and verify that a new test event becomes queryable before resuming producers.

v0.19.5 uses the v0.19.4 storage schemas. To roll back, drain and stop v0.19.5, then start v0.19.4 with the same configuration and storage.

### Upgrade from v0.19.3

1. Pause producers and wait for accepted events to become queryable. In hosted mode, drain every worker and check for shutdown errors. Investigate a failed drain before continuing because acknowledged events can still be in worker memory.
2. Stop all v0.19.3 server processes. Keep the v0.19.3 image and private configuration.
3. Take a complete recovery point. For standalone, capture both SQLite databases and the DuckLake storage, including any analytical objects in S3, together. For hosted, coordinate PostgreSQL recovery with S3 object versions. [Backup and recovery methods](backup-and-restore.md#choose-a-method)
4. Start v0.19.4 with the existing configuration and storage.
5. Update the CLI. Check readiness and verify that a new test event becomes queryable before resuming producers.

Startup adds the catalog summary tables to the control database. Standalone SQLite control advances to version 10, and hosted PostgreSQL control advances to version 27. The standalone journal and DuckLake schemas stay at their existing versions.

v0.19.3 refuses the newer control schema in both profiles. To roll back, restore the complete pre-upgrade recovery point before starting v0.19.3. Reconcile writes accepted after cutover before resuming producers.

### Upgrade from v0.19.2

1. Pause producers and wait for accepted events to become queryable. In hosted mode, drain every worker and check for shutdown errors. Investigate a failed drain before continuing because acknowledged events can still be in worker memory.
2. Keep the v0.19.2 image and private configuration. Take a complete recovery point before starting v0.19.3. For standalone, capture both SQLite databases and the DuckLake storage, including any analytical objects in S3, together. For hosted, coordinate PostgreSQL recovery with S3 object versions. [Backup and recovery methods](backup-and-restore.md#choose-a-method)
3. Stop any remaining v0.19.2 processes and start v0.19.3 with the existing configuration and storage.
4. Update the CLI. Check readiness and verify that a new test event becomes queryable before resuming producers.

Standalone startup migrates the SQLite journal to version 10 and counts pending events and their charged bytes by project. The migration runs even if you leave the optional [per-project queue limits](reference/reliability.md#acceptance-and-queue-limits) unset. Hosted PostgreSQL control and DuckLake catalog schema versions stay the same.

For standalone rollback, restore the complete pre-upgrade recovery point before starting v0.19.2. v0.19.2 refuses a version 10 journal. Reconcile writes accepted after cutover before resuming producers.

For hosted rollback, use the v0.19.2 configuration. The optional `acceptance.flush_interval` setting requires v0.19.3.

### Upgrade from v0.19.1

1. Pause producers and wait for accepted events to become queryable. In hosted mode, drain every worker and check for shutdown errors.
2. Stop v0.19.1 and start v0.19.2 with the existing configuration and storage.
3. Update the CLI and check readiness. Confirm that a new test event becomes queryable before resuming producers.

### Upgrade from v0.19.0

1. Pause producers and wait for accepted events to become queryable. In hosted mode, drain every worker and check for shutdown errors.
2. Stop v0.19.0 and start v0.19.1 with the existing configuration and storage.
3. Update the CLI and check readiness. Confirm that a new test event becomes queryable before resuming producers.

<a id="upgrade-from-v0180"></a>
<a id="upgrade-from-v0170"></a>
<a id="upgrade-from-v0160"></a>
<a id="upgrade-from-v0151"></a>
<a id="upgrade-from-v0150"></a>
<a id="move-from-v0140"></a>

See the [upgrade history](upgrades.md) for the v0.14.0 cutover and the v0.15.0 through v0.18.0 upgrade steps.
