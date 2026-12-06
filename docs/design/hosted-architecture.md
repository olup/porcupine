# Hosted architecture

Hosted can acknowledge a SQLite commit on the worker volume or use bounded memory admission. Memory admission can lose acknowledged events during a worker crash. Standalone acknowledges live events after its SQLite journal commits. [Standalone architecture](../architecture.md) [Hosting and upgrades](../hosting.md)

Hosted workers share PostgreSQL for control, coordination, operational jobs, and DuckLake metadata. S3 stores Parquet and immutable job inputs and outputs. Workers are replaceable behind an ingress and use disposable scratch space. PostgreSQL holds object references and job state. Event bodies, import parser tails, and mutation bodies live in memory before their respective commit or staging boundary and in S3 when persisted. DuckLake data inlining is disabled. Protect the catalog as sensitive data because its statistics can contain derived event values.

## Configuration

See [Configure hosted workers](../reference/shared-deployment.md#configuration).

## Routing several workers

Prefer project affinity at the ingress for both live capture and interactive analytics. Without affinity, every worker that receives events for a project can produce a separate flush for that project. The workers then compete for the same project write lock and can produce more small Parquet files. Queries for the same project can also duplicate manifest hydration, Parquet downloads, and query execution across workers. Affinity concentrates that work on one worker when capacity permits. It preserves the shared PostgreSQL and S3 architecture and does not require a project owner.

Use highest random weight (HRW), also called rendezvous hashing, to rank workers by a hash of the canonical project ID and each worker's stable, unique identity. Pick the highest-ranked ready worker with available ingress capacity. On worker addition or removal, the ranking among the remaining workers stays the same. Capture and queries use the same project ID and worker ranking. Rotating a key or changing the ingestion protocol does not change the ranking. Hashing raw credentials or client IP addresses would separate requests for the same project and undermine cache reuse.

The worker-owned Parquet cache can warm files on the preferred query-serving incarnation. Its ranking uses the first eight bytes of SHA-256 over the canonical project ID, a zero byte, and the registered incarnation ID, interpreted as an unsigned big-endian integer. The larger score ranks first; ties use ascending incarnation ID. Use those same IDs and ranking at the ingress to benefit from speculative warming. Only live query-role incarnations participate. A restart can change an incarnation ID and hence its rank. Membership refreshes and cache warming are background operations; the ingest and query request handlers do not look up the worker list.

Affinity is a preference, not a reservation. The ingress tracks readiness and in-flight requests per worker. If the preferred worker is unavailable or at its in-flight capacity limit, choose the next eligible worker before forwarding the request. Keep capture capacity available under query load. Readiness alone does not signal query saturation. A busy project can use several workers, subject to the existing shared query permits, admission limits, and project write lock. No worker acquires exclusive project authority or requires a handoff to accept new requests.

The ingress needs to resolve credentials to the same project ID across capture formats. A private credential-to-project map can do this without a PostgreSQL lookup on every request. The map must handle key rotation and distinguish a single-project credential from one that covers several projects. A multi-project bearer credential needs a verified project selector for capture. Queries name the project in the URL. See [routing credentials and transports](../reference/shared-deployment.md#route-several-workers). A routing decision does not authorize a request. Every worker still verifies the credential, the requested project, and the applicable policy and deletion fences. An ingress may forward requests of unknown affinity to an eligible worker for normal validation.

Before forwarding, the ingress can select another worker without replay risk, using bounded in-flight counts and recent admission pressure as signals. After forwarding live capture, try the next worker only if the ingress can prove the first worker rejected the whole request before admission. The current capture concurrency guard does so before entering the capture handler. The hosted buffer also checks capacity, drain state, and local project backpressure before the journal append or memory admission. Only use explicit rejection responses verified against the deployed server version. Error message text is not a stable API code. A generic 503, journal error, connection reset, or response timeout is not proof of rejection. The worker may already have committed the request. Leave uncertain outcomes to producer retries with stable message IDs instead of enabling automatic proxy replays.

Routing new requests elsewhere does not move a worker's pending events. A durable worker killed before flush must restart with its own journal volume to replay acknowledged work. Another worker can accept new requests and publish its own batches during recovery, but cannot read the lost worker's pending SQLite rows. A permanently lost volume loses its pending rows. A buffered worker can lose its acknowledged, uncommitted events when killed. Reconciliation of committed snapshots and effects still uses shared durable evidence. There is no loss or visibility bound based only on the flush timer.

Project-aware routing is an ingress deployment choice, not a built-in Porcupine router. An ingress can expose a project-specific hostname or path prefix and forward the original capture route to a worker. A future optional project routing header or project-qualified capture path in Porcupine could also avoid decoding capture bodies at the ingress. Porcupine exposes neither today. Such a hint must never replace credential-bound project resolution by the receiving worker.

### Measured routing tradeoffs

In a December 2026 benchmark on revision `3f6ca22`, three workers limited to two vCPUs and 2 GiB of memory each shared PostgreSQL and S3. The workload offered 3,000 events per second across 100 projects. Compared with random routing, capture affinity with bounded fallback reduced project write-lock retries from 6,133 to 87 over five minutes. PostgreSQL statements per second fell from 110.6 to 88.9. The capture acknowledgment rate by cutoff rose from 99.955% to 99.989%. The maximum pending event age at cutoff fell from 65.8 to 20.9 seconds.

With both capture and query affinity, the q2 workload's visibility p95 fell from 43.6 to 20.5 seconds. A dashboard workload completed 155 of 500 dashboards, compared with none under random routing and 140 with query-only affinity. The workload still missed the target of all 500 dashboards completing within two seconds. In a separate process-kill test, all 33 affected projects received acknowledgments on their next-ranked worker within 3.1 seconds. The killed worker restarted with its original journal. The audit found all 1,079,849 acknowledged events and no duplicates.

These are single measurements on the same earlier revision, not throughput or recovery guarantees for the current version. Affinity removes most competing live writers, but each worker still reconciles remote project metadata. That reconciliation and maintenance still use PostgreSQL even when the ingress sends no queries to that worker. Project sizes also vary, so hashing can produce unequal load. Monitor capture acknowledgments, oldest pending age, direct train duration, write-lock retries, catalog statements, and query refusals. Preserve fallback rather than pinning a project permanently.

## Live admission and shutdown

Native, PostHog, and Segment live adapters share validation, credential-bound project scope, and UUID normalization. The worker admits the entire request or rejects it. Native HTTP 200 reports the configured durability and includes ordered receipts with `message_id` and `uuid`. The original event ID and duplicate outcome are unknown at admission. The native schema and authenticated input contract advertise the profile's acknowledgment. [Event contract](../reference/native-event-contract.md#acknowledgment-metadata)

Each worker caches successful capture authority by credential hash. Warm requests do not query PostgreSQL for credential scope, project policy, tenant admission, or quarantine. A first-seen browser key, legacy key, or single-project machine credential normally loads this authority in one statement. Other credential combinations and interactive or external grants may need additional reads on the first request. Signed external tokens still pass signing-key and expiry checks on each request. The worker also keeps the shared cookieless key for the current UTC day in memory.

Credential changes, project and tenant fences, ingestion policy edits, and quarantine transitions update the shared capture version and notify workers in the same PostgreSQL transaction. Workers invalidate cached authority on a notification and reconcile the version after subscribing, after reconnecting, and every 30 seconds as a fallback. Workers with configured monthly ingestion limits sample quota counters every 10 seconds. Admission pauses when the worker detects a listener disconnect or when 33 seconds have passed since the start of the last successful version check. The worker rechecks authority before admitting to memory or starting the SQLite commit. A commit already in progress can finish after the deadline. The worker that commits a deletion or revocation invalidates its cache before returning. Flushes still check the authoritative deletion fences, so an event admitted before a worker observes a remote fence can be discarded when its project is deleted.

For tenants with ingestion limits, workers sample the committed usage counters every ten seconds and when the capture version changes. Admission requiring a quota sample pauses once the sample is 13 seconds old or belongs to the previous UTC month. Flushes continue to enforce the authoritative usage accounting.

Hosted feature flag evaluation uses the same capture credential and project policy cache, plus a bounded cache of up to 128 project definition snapshots. Committed rule changes advance the same authority version and invalidate snapshots, including cached projects with no definitions. Evaluation rechecks the authority generation and credential freshness before returning. A warm evaluation runs without PostgreSQL or analytics storage reads. [Feature flags](../feature-flags.md)

Hosted SQL, schema, catalog and event profile requests use the same PostgreSQL notifications and version check for credential authority and project policy. Cache entries are scoped to the credential's API or MCP resource. The worker verifies external access tokens on each request and caches their control-plane project grants. Credential expiry can end authority before the 33-second fallback expires. A queued query rechecks worker authority before dispatch and revalidates the credential and project if the version changed. PostgreSQL grants shared permits against live tenant budgets and records project activity tickets behind deletion fences. Workers reuse valid permits and tickets and publish query usage in batches. The default hosted reader uses a worker-owned manifest of the project catalog, with refreshes on committed catalog notifications, periodic reconciliation of tracked heads, and immediate local commit updates. The alternative DuckLake reader still checks the head on each read. [Worker-owned query metadata](query-owned-metadata.md) Export authorization uses the existing control-plane checks.

The buffer owns the pending event and parsed identity input. It resolves cookieless pseudonyms before enqueueing using shared daily keys and keeps raw peer data out of pending batches. It accounts for pending and in-flight work against worker and project limits, including per-row and per-project overhead. A temporary flush failure puts backpressure on its project, retains the batch ID, and retries with backoff. When the direct writer skips a project because another session holds its project write lock, the buffer retries the original batch and continues admitting requests within the usual limits. [Buffer limits and live delivery](../reference/shared-deployment.md#live-ingestion-and-delivery)

When the matched webhooks exceed a fixed preparation, manifest, or reservation limit, the worker first splits the flush at request boundaries. If a single request still exceeds a limit, the worker commits its events, deduplication heads, identity changes, and usage. It permanently refuses the matched webhook references for that request as a set. A temporary shortage caused by queued outputs delays a flush and triggers a retry. An artifact-free reservation still protects native proof and usage publication when the webhook budget is full. At most one such reservation can be active per project.

On observing the native commit, the worker emits a structured warning per affected pipeline, with the project, batch ID, refusal reason, and number of declined references. `porcupine_webhook_refused_references_total` counts those references by reason across pipelines. A lost commit response can leave the operational signals missing. The committed UUIDs and proof prevent a replay from scheduling previously declined outputs.

Live admission checks the DuckLake projection before acknowledging a request. An invalid projection returns HTTP 400 with `invalid_live_projection`. The reserved event ID and materialized identity snapshot are checked at flush because they depend on the project write session and the current identity state. If the native writer proves that a projection failed before commit, the buffer splits the flush at request boundaries and continues with the other requests. Buffered mode discards the isolated request. Durable mode retains it in the journal and quarantines the project on that worker. The error log includes the project, batch ID, and reason. The `porcupine_flush_dropped_events_total{reason="invalid_live_projection"}` metric counts its discarded event copies.

Missing native evidence or a conflicting immutable pipeline binding quarantines a project. The worker records the reason in PostgreSQL's `hosted_recovery_pending` table. Once a worker observes the marker, new ingestion for that project returns HTTP 503 with `code: "project_ingestion_quarantined"` and `Retry-After: 1`. Other projects continue within the worker limits. The affected worker retains its accepted requests within the existing project and worker budgets. It releases its flush slot between attempts and retries with exponential backoff up to five seconds by default. Successful recovery or a successful flush clears the shared quarantine. Administrators can see the reasons in the [instance status](../reference/instance-status.md#interpret-the-response). A worker crash or a shutdown that exhausts the drain deadline can still lose buffered events that never reached native commit.

Starting with hosted control schema 26, a failed scheduled recovery attempt delays the next one for that project by 30 seconds. All workers read the deadline from PostgreSQL. A new recovery signal makes the project eligible immediately. Buffered flushes can recover on their own retry schedule.

If PostgreSQL is unavailable, the worker answers with HTTP 503 when it cannot validate or admit a request. Buffer limits continue to apply. If its incarnation lease expires, the worker reports HTTP 503 on `/readyz`, cancels in-flight writes, and pauses write admission. A live flush and its effect publication have a 30-second deadline. DuckLake also applies its PostgreSQL metadata and S3 request timeouts. A native provider call can take longer to return if it ignores cancellation. The advisory session remains held until its callback returns when the physical connection survives, and DuckLake's epoch and nonce fence rejects a stale writer after takeover.

The worker keeps acknowledged batches and their IDs throughout the outage. In durable mode it also journals each admitted request, seals batch IDs before dispatch, and removes journal entries after publication. When PostgreSQL returns, the worker acquires a fresh incarnation and retries pending batches. Native proofs and effect checkpoints make retries idempotent. The outage alone does not discard the buffer. In buffered mode a process crash or termination before flush can still lose its pending events.

Shutdown drains the buffer before waiting for canceled analytics and maintenance. If they stay active past the deadline, the worker reports a shutdown error and leaves their native resources open until process exit. [Drain a worker](../reference/shared-deployment.md#drain-a-worker)

## Flush and publication

A PostgreSQL advisory lock ties each project write session to one connection and serializes hosted writers. Blocking acquisition has a five-second default deadline across the local slot, connection, and advisory lock. Live writes, imports, mutations, maintenance, and sealing also use a native fence. Query readers use snapshots and separate permits.

Before acquiring that lock, the worker caps the PostgreSQL backend's supported TCP keepalive settings at 15 seconds idle, 5 seconds between probes, and 3 probes. It caps the Linux TCP user timeout at 30 seconds so unacknowledged data can also trigger disconnect detection. The worker restores the prior socket settings before returning the connection to the control pool. If acquisition or cleanup leaves ownership uncertain, the worker discards the connection. Takeover still depends on PostgreSQL detecting the lost peer and releasing the session lock, and on the successor acquiring the lock and advancing the native fence.

A live flush that reserves outputs follows this sequence:

1. Deduplicate the batch against authoritative DuckLake heads, including tombstones. Only newly retained UUIDs update identity or schedule live effects.
2. Commit the output reservation in PostgreSQL before the first S3 PUT. The reservation records the attempt's ownership and charges tenant and project capacity. Then stage immutable output objects on S3.
3. Recheck the tenant and project deletion fences in a short PostgreSQL transaction. Release those row locks before DuckLake COMMIT. The writer keeps the advisory session and activity ticket through native return. Deletion intent can fence new work during the commit. Sealing waits for active work and settles its outcome.
4. In one DuckLake snapshot, advance the native writer fence, acknowledge the previous committed PostgreSQL publication checkpoint, and commit the new events, heads, identity changes, usage evidence, and proof.
5. Publish output jobs and cumulative usage idempotently in a PostgreSQL transaction that verifies and settles the original reservation. The fresh path carries its committed binding from staging. It verifies the manifest and uses the uploads' S3 checksum validation for webhook bodies already written by this attempt.

The two PostgreSQL transactions serve different recovery points. A worker that dies after PUT leaves a durable reservation identifying the abandoned prefix. A worker that dies after the native commit leaves the proof and reservation its successor needs for publication. Cold recovery reads the durable binding and verifies the immutable bodies, including their size, checksum, and version when present. Before retiring an orphan reservation, it commits a successor fence and checks native history for proof or absence. Cold recovery, imports, mutations, and deletion can still use separate native fence and acknowledgment commits.

With verified DuckLake versions, a worker caches the last snapshot whose proof sequences passed a full audit. Across up to 64 snapshots, it checks PostgreSQL catalog metadata and validates newly appended proof sequences. A cold engine, missing metadata, proof deletion or compaction, and a project seal require a full audit. Cached validation assumes the retained Parquet objects stay immutable.

Delivery and assembly verify the stored bodies they consume. Delivery retries can reach a receiver more than once. Use the stable delivery ID to deduplicate a request whose response was lost. The scheduled body's contents remain fixed after later edits or deletes.

### Grouped direct writes

The direct writer, the hosted default, uses PostgreSQL and S3 for live appends to supported catalogs. Other catalogs fall back to DuckDB per project. It acquires available project advisory locks in project order on one PostgreSQL connection. A group can skip a busy project and continue. The worker keeps each member's activity ticket through the catalog commit and publication. For durable admission, it seals newly selected journal batches in one SQLite transaction before their group starts. If journal sealing fails, the worker leaves the pending queue unchanged.

Hosted durable workers can opt in to adaptive timer departures. Small queues with spare process CPU capacity and short preceding trains use a five-second timer; sustained capture load, busy queries, or slow trains retain the configured interval (at most 30 seconds). The scheduler samples local CPU and charged queue occupancy, without adding PostgreSQL work to capture or timer decisions. Pressure departures, byte-cap continuations, and journal acknowledgment are unchanged. The timer bounds cadence, not end-to-end publication time. [Flush settings](../reference/shared-deployment.md#tune-the-hosted-flush-timer)

For a warm group of ordinary live events, one PostgreSQL call checks lifecycle and recovery state, acquires tenure, and reserves event IDs, activity tickets, and object keys. The worker encodes and uploads Parquet, then uses a second call on the same connection to settle the uploads and commit the DuckLake snapshots, UUID index, native proofs, publication checkpoints, and usage. The commit also returns the activity tickets and releases tenure. Cold catalogs, UUID index catch-up, identity changes, and live outputs can use additional steps.

Train PUTs use the reserved immutable keys and allow at most two attempts within the existing deadline. If a conditional retry receives a precondition failure, the worker accepts the existing object only after checking its length and SHA-256 against the prepared bytes. Exhausted transient upload errors defer the sealed member for retry without imposing new project admission backpressure; pending work still counts toward queue limits. Permanent or fenced failures retain their previous handling.

When a project already has a publication checkpoint and no active live webhook definitions, the direct writer advances its checkpoint and records usage in the same PostgreSQL transaction as the catalog commit. The commit rechecks the previous checkpoint and confirms the project still qualifies. If publication fails before commit, the worker can retry each affected project separately so an unrelated project can make progress. A worker that loses the commit response can read the original proof and checkpoint on retry without counting usage twice. Projects that need output reservations use the separate publication transaction. The durable journal releases each batch only after its committed outcome is known.

The direct writer uses an arrival-time UUID index for live deduplication. It reads only the UUIDs in the sealed batch. The registry stores canonical lowercase UUIDs and namespaced SHA-512 identifiers as tagged binary keys; all other UUIDs retain their original bytes behind a raw tag. This encoding is reversible and does not change event IDs, arrival times or the deduplication window. The age index supports bounded expiry without scanning the live window. Stable batch replay checks durable evidence independently of that window. Cleanup uses the upload inventory and verified recovery floor to reclaim abandoned files. DuckDB opens the same catalogs for reads and maintenance. [Hosted writer settings](../reference/shared-deployment.md#choose-the-hosted-live-writer)

## Imports and mutations

Historical upload requests authorize against the shared project and job state. S3 holds originals, parser state, and serialized rolling-hash state. PostgreSQL stores digests, offsets, and references. Serialized SHA-256 state can contain raw input, so treat it as payload. Commit each import chunk's stable ID and original outcome beside its native changes before advancing its PostgreSQL checkpoint. A retry returns the original outcome rather than reclassifying its committed rows as duplicates. Historical imports skip live webhooks and scheduled receipt-window deliveries.

Explicit event mutations persist a durable intent before success. Immutable S3 objects hold the mutation input. The project writer applies the change once against the expected revision and reconciles the intent after commit. The deletion fence still applies to resumed work. [Correct or delete events](../events.md)

A query deletion stores its selected UUIDs and revisions in one immutable intent. The project writer checks all selected revisions and commits the tombstones and their proof together. Publication cancels pending webhook work for those UUIDs and settles the intent in one PostgreSQL transaction.

## Query permits and output jobs

Hosted SQL, catalog, and profile requests use worker-local slots and reusable tenant permits counted in PostgreSQL. A separate incarnation-bound ticket protects each project whose native execution may still be active. The keeper renews until actual native return, independently of HTTP deadlines. A stuck call or failed permit renewal quarantines that project's interactive engine on the worker. The process stays up and other projects can execute within their limits. A lost heartbeat can free a permit before a partitioned native call returns. Physical concurrency can exceed the configured limit during that window. [Hosted runtime reference](../reference/shared-deployment.md#hosted-query-admission)

Exports and scheduled SQL pipelines share worker capacity with interactive queries. Output jobs recheck creator authority and destination revision. Scheduled SQL-to-S3 delivery pins a reconciled snapshot under the project write session and releases the session before streaming. A stable window key, immutable manifest, and conditional cursor update make a retry recoverable after a lost commit. Live events still in memory when the snapshot is pinned can miss that receipt window. Cleanup uses the attempt's original destination credentials. Published customer outputs stay in the customer's bucket. [Pipelines](../pipelines.md)

## Usage

Usage counts the actual durable transition. Buffered acknowledgment alone adds no hosted usage. Native evidence supplies cumulative accepted live/import counts split by project, UTC day, and source. The control store applies revisions idempotently. Hosted live ingestion checks its tenant allowance before buffering. Cached admission policy can lag the durable `tenant_usage` ledger, which accounts for retained live and import rows at publication. A later budget change leaves already admitted events eligible to flush, subject to deletion fences. The operator report separates live and import usage. Deletion gives no refund.

Hosted workers batch query starts and cumulative observations in PostgreSQL with stable execution IDs. A worker crash can lose unpublished counts and unobserved duration within the bounded per-worker execution queue. Duration measures monotonic time through actual native return. An incomplete execution keeps its last recorded lower bound and unresolved count. Five minutes without an observation marks a hosted execution lost. A resumed observation clears the flag. Output meters count a unique durable delivery acknowledgment or the final published compressed bytes. The operator report retains bounded numerical snapshots for stable pagination and uses an epoch to identify incompatible restored history. Current Parquet usage is a sample of referenced current files, including delete files. Hosted workers sample current-file metadata directly in PostgreSQL. Missing samples are unknown. [Usage metrics and API](../reference/usage.md)

## Deletion

`delete-tenant` requires `instance:admin`. It commits tenant and project fences before returning HTTP 202. `get-tenant-deletion` reads the same durable status, even after the tenant row is gone. Recovery retries unfinished project cleanup. The fence applies to native credentials and external JWTs. Tenant-owned authority is revoked while access to unrelated tenants is preserved. Operator-issued keys and OAuth clients scoped to one tenant record cleanup ownership so deletion can revoke and remove them. Older credentials can be assigned at deletion when their remaining project scope identifies one tenant. [Tenant credential cleanup](../reference/tenants.md#delete-a-tenant)

Hosted project cleanup seals the native writer, waits for conflicting activity, settles retained proofs, and inventories managed objects and multipart uploads. It keeps published customer results and uses exact ownership evidence for unfinished output attempts. Missing destination authority or unresolved activity keeps cleanup pending. Cleanup can reclaim an old incarnation’s tickets after its 30-second lease and 45-second cancellation grace expire. Workers attempt to renew or reacquire their lease every five seconds. `deleting` means work remains. `logically_deleted` reports completed logical cleanup, with `physical_purge: pending_verification`. A tenant tombstone does not prove historical backups or noncurrent object versions are gone. Minimal numerical usage history and opaque deletion identifiers remain.

## Recovery and retention

Background reconciliation finds unpublished live reservations and explicit work queued by ready mutations, import preflight, and reclaimed worker tickets. It yields to a project writer that already holds the lock and rechecks for work after acquiring the lock. Successful live publication removes the reservation in the same PostgreSQL transaction as its checkpoint. A native acknowledgement can lag a durable publication. The next live commit acknowledges that checkpoint in DuckLake, and deletion sealing explicitly acknowledges the final checkpoint. Recovery settles pending work before removing its queue entry. Once recovery settles, an idle project causes no DuckLake commits or S3 writes from reconciliation. An upgrade from control schema 21 queues a one-time check of existing effect streams because those native acknowledgements were recorded only in DuckLake.

Hosted compaction runs in leased background units, reading and rewriting compatible Parquet in Go. Each direct unit reserves an attempt upload prefix and installs replacements and job completion in the same PostgreSQL commit under the project write fence. An independent source-wide scheduler checks due compaction groups every twenty seconds; the publication train does not enqueue jobs. The default serving worker supervises a separate compaction child; a dedicated jobs-only runner is optional. Workers still check history cleanup schedules at the live flush cadence or slower. DuckDB rewrites files with deleted rows, expires eligible snapshots, and reclaims obsolete files after the committed deletion schedule passes the restore floor and configured grace. S3 and webhook requests accepted by a provider can outlive the worker. An object written after reclamation may fall outside the cleanup inventory. Publication requires a valid native proof or current output claim. [Recovery runbook](../reference/shared-deployment.md#recovery-and-retention) · [Cleanup bounds and status](../reference/ducklake-cleanup.md#hosted-profile)

For earlier measurements, see the [flush cost record](archive/hosted-flush-cost.md). The [changelog](../../CHANGELOG.md) records differences between releases.

## Upgrade worker activity tickets

Drain older workers before upgrading from v0.15.0. Tickets created before migration 20 have a NULL incarnation and never expire automatically. If a ticket remains, block all pre-upgrade executors from restarting and verify that provider-side uploads and deliveries have settled. A database operator can remove the verified ticket by project and activity ID with `incarnation_id IS NULL`. No public endpoint clears tickets. [Upgrade guide](../upgrades.md#upgrade-from-v0150)

## Standalone journal inventory

The inventory maps versioned standalone journal tables to their hosted equivalents. Exactly once describes a committed logical effect. At least once describes resumable job processing with finite retries. Best effort describes volatile live admission before the native commit.

<!-- journal-inventory:start -->
| Journal table | Hosted location | Recovery | Responsibility |
| --- | --- | --- | --- |
| `access_keys` | Removed | Exactly once | No local credential anchors. The control store owns credentials. |
| `cookieless_keys` | PostgreSQL | Exactly once | Shared daily secret. |
| `delivery_quarantine` | Removed | Best effort | Memory buffer and flush status. |
| `delivery_ready` | Removed | Best effort | Memory flush scheduling. |
| `event_heads` | DuckLake | Exactly once | UUID, revision, original ID, tombstone. |
| `event_receipts` | Removed | Best effort | Hosted receipts acknowledge memory admission. |
| `events` | Removed | Best effort | No SQL inbox. |
| `export_files` | PostgreSQL | At least once | S3 file and upload references. |
| `export_external_authority` | PostgreSQL | Exactly once | Bounded execution authority without secrets. |
| `export_jobs` | PostgreSQL | At least once | Authorization, query, snapshot, attempt. |
| `identity_links` | DuckLake | Exactly once | Versioned links. |
| `identity_profiles` | DuckLake | Exactly once | Profiles commit with links. |
| `import_source_blocks` | PostgreSQL | Exactly once | Immutable block descriptors and source object references. |
| `import_source_capacity` | PostgreSQL | Exactly once | Reserved source bytes and retained job capacity. |
| `import_source_cleanup` | PostgreSQL | At least once | Scoped cleanup progress and recovery floors. |
| `import_source_writes` | PostgreSQL | At least once | Bounded upload intents and orphan ownership. |
| `import_upload_files` | PostgreSQL | At least once | Source manifests and processing offsets. |
| `import_upload_samples` | PostgreSQL | Exactly once | Bounded line/reason samples. |
| `import_uploads` | PostgreSQL | At least once | Execution authority, processing checkpoints, and batch outcomes. |
| `journal_actor_tenants` | Removed | Exactly once | Job audit state replaces local anchors. |
| `metadata` | PostgreSQL | Exactly once | Durable source, schema, and job keys. |
| `mutation_audit` | PostgreSQL | Exactly once | Revision, request hash, actor, state. |
| `mutation_outbox` | PostgreSQL | At least once | Intent and immutable object reference. |
| `event_deletions` | PostgreSQL | Exactly once | Project-scoped idempotency, match count, and state in `hosted_mutation_intents`. |
| `pipeline_retired_destinations` | PostgreSQL | At least once | Hosted attempts retain destination authority for cleanup. |
| `pipeline_retired_files` | PostgreSQL | At least once | Hosted attempt records retain ownership evidence. |
| `pipeline_s3_files` | PostgreSQL | At least once | File and upload references. |
| `pipeline_s3_runs` | PostgreSQL | At least once | Pipeline/window attempts and snapshots. |
| `pipeline_s3_state` | PostgreSQL | Exactly once | Conditional cursor update. |
| `pipelines` | PostgreSQL | Exactly once | Definitions, creator, encrypted destination secrets. |
| `posthog_import_person_state` | DuckLake | Exactly once | Mappings commit with profiles and snapshots. |
| `project_deletions` | PostgreSQL | Exactly once | Durable project fence. |
| `project_queue_usage` | Removed | Best effort | Hosted worker buffer tracks pending events and bytes per project. Standalone journal table added in v0.19.3. |
| `projects` | PostgreSQL | Exactly once | Authoritative ownership. |
| `queue_usage` | Removed | Best effort | Worker buffer accounting. |
| `tenant_usage` | PostgreSQL | Exactly once | Durable allowance, no refund. |
| `tenants` | PostgreSQL | Exactly once | Authoritative tenant policy. |
| `webhook_cooldowns` | PostgreSQL | At least once | Shared retry state. |
| `webhook_deliveries` | PostgreSQL | At least once | Stable delivery ID and body reference. |
| `webhook_members` | PostgreSQL | Exactly once | Event/revision membership. |
| `webhook_queue_usage` | PostgreSQL | Exactly once | Pending output capacity. |
| `shared_tenant_cache` | Removed | Best effort | Disposable policy cache. |
| `project_deletion_files` | PostgreSQL | At least once | Retention-gated cleanup inventory. |
| `usage_rollups` | PostgreSQL | Exactly once | Revisioned cumulative counters. |
| `usage_executions` | PostgreSQL | At least once | Admitted starts and actual-return observations. |
<!-- journal-inventory:end -->

The hosted registry in PostgreSQL replaces the standalone analytical `registry.sqlite`. It supports cold project discovery and keeps permanent deletion fences. For earlier designs, fixture limits, and source-to-destination notes, see the [archive](archive/README.md).
