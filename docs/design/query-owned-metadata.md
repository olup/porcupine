# Worker-owned query metadata

Status: worker-owned metadata shipped in v0.33.0. Enabled by default in the hosted profile when the local Parquet cache is enabled. Cached range reads extend that reader. [Configuration and fallback](../reference/shared-deployment.md#hosted-query-caches)

The hosted worker gives DuckDB a project-scoped snapshot using local Parquet files or cached byte ranges. DuckDB still binds and executes the original SQL. PostgreSQL and DuckLake remain the durable catalog and write path. The native reader uses neither during execution once its manifest is ready, even when DuckDB must open a new engine. Capture retains its profile-specific acknowledgment. Imports, exports, and write-side selection keep their existing storage paths.

## What the reader takes over

The fallback DuckLake reader validates the native registry entry and reads the DuckLake head from PostgreSQL. It copies eligible catalog metadata into a local DuckDB database and attaches DuckLake to that copy. DuckLake then resolves the snapshot, schema, files and deletes while binding the query. The worker's Parquet cache serves immutable bytes through loopback HTTP. When the copy is unavailable, the fallback reader can attach the PostgreSQL-backed catalog directly. The worker-owned reader removes the DuckLake attachment. See `internal/lake/query_owned_engine.go`, `internal/lake/hosted_query_engine.go`, and `internal/lake/hosted_query_catalog.go`.

| DuckLake responsibility | Porcupine reader |
| --- | --- |
| Snapshot and catalog selection | Activate one committed manifest for the authorized source, project, catalog and stream. Select schema and file rows visible at the same head, with `begin_snapshot <= head` and `end_snapshot` either null or greater than `head`. The manifest must include the complete change or keep the preceding version. |
| File list and statistics | Resolve relative data and delete paths beneath the project's canonical object prefix. For a request `time_range`, use typed `event_time` bounds to omit files that cannot overlap `[from, to)`. Equal-to-`from` maxima still overlap. Missing or undecodable statistics keep the file. A file with exact, non-null time statistics entirely inside the requested window needs no residual time predicate. Other files keep the original time predicate, including nanosecond endpoint handling. DuckDB still handles Parquet row-group and column pruning. Arbitrary SQL predicates still bind in DuckDB, and an unbounded query can require the entire active project file set. |
| Delete files | Associate a visible positional delete file with its catalog data-file ID. Exclude positions using DuckDB's `file_row_number` before exposing projected rows. The comparison must include file identity because positions restart at zero in each file. An empty relation preserves the expected column types. A native compaction may retain row snapshot columns. A file can be read in full only when the pinned head covers its maximum row snapshot. Filter versioned position deletes at the same head. |
| Schema and column mapping | Resolve logical types and stable column IDs from the pinned schema. Project physical fields to the logical names and types. Give `read_parquet` the projected DuckLake field IDs, types and typed null defaults. Additional private columns can be ignored. A file with an explicit mapping needs that mapping applied in addition to the logical schema. The worker falls back to DuckLake for incompatible required columns and files with external mappings. |
| Encryption | Retain each encrypted data and delete file's key with its object reference. Cache ciphertext. Group files by key and pass DuckDB the Parquet footer key inside the trusted scan definition. Keep keys out of logs, API errors, public views and SQL inspection. Unsupported encryption layouts fall back to DuckLake. |
| Inline inserts and deletes | Hosted attachments set the inlining limit to zero and the reader must validate that the catalog has no inline data or delete state. Legacy inline data or deletes fall back to DuckLake until the data is materialized to regular Parquet and verified. |

See the DuckLake specifications for [data files](https://ducklake.select/docs/stable/specification/tables/ducklake_data_file), [column statistics](https://ducklake.select/docs/stable/specification/tables/ducklake_file_column_stats), [delete files](https://ducklake.select/docs/stable/specification/tables/ducklake_delete_file), [schema](https://ducklake.select/docs/stable/specification/tables/ducklake_column), [column mappings](https://ducklake.select/docs/stable/specification/tables/ducklake_column_mapping), [encryption](https://ducklake.select/docs/stable/duckdb/advanced_features/encryption) and [inlining](https://ducklake.select/docs/stable/duckdb/advanced_features/data_inlining).

## Relations and isolation

The worker leases a plain DuckDB engine and binds views on a single connection for the life of the query. File paths and delete references come from an immutable manifest. A query either pins whole selected files until it releases the connection or reads ranges through an authenticated loopback HTTP route. The route allows only the immutable data and delete objects in that query's manifest selection. An engine can stay resident across manifest updates.

`events` is the sole public relation in the [SQL stability contract](../reference/analytics.md#sql-stability). The reader preserves the existing column names and DuckDB types, function allowlist, named bindings, and single read-only `SELECT` validation. The `time_range` semantics across joins, CTEs and subqueries are unchanged, as are the UTC session settings and execution, admission, and response limits.

The local engine uses private temporary views named `_pc_owned_current_events`, `_pc_owned_identity_links`, and `_pc_owned_identity_profiles` in place of the corresponding DuckLake relations.

| Relation | Definition in the local engine |
| --- | --- |
| `events` | The existing events projection over `_pc_owned_current_events`, excluding identity snapshot rows. It resolves `person_id` through `_pc_owned_identity_links` and `person_properties` through `_pc_owned_identity_profiles`, with the existing `COALESCE` behavior. |
| `_pc_events_core` | Reuse the private projection that omits identity resolution. The reader selects it only when the existing SQL validator can prove that the query needs no identity columns. |
| `_pc_owned_current_events` | A private view over the active files, minus positional deletes. The source projection enforces the authenticated project ID. |
| `_pc_owned_identity_links`, `_pc_owned_identity_profiles` | Private views over active files and deletes at the same snapshot as events. A query range limits events only. Resolution uses current identity state for the whole project. |
| `lake.heads`, `lake.catalog_identity`, `lake.project_write_guard`, `lake.schema_version` | Private storage and writer administration relations. The public validator rejects references to them. The SQL engine does not need to expose them. |

The worker derives scope from the normal authentication and authorization path and constructs file paths from verified catalog entries. SQL parameters and client text cannot supply paths or the private view definitions. Metadata and cache keys include the stream incarnation, so a deleted and re-created project cannot reuse the previous stream's files. The reader disables external SQL access and automatic extension loading. DuckDB permits paths only in the project cache and engine directories and the engine's scoped loopback route. Cached Parquet objects stay on the worker's private filesystem. Only trusted setup SQL creates the private views.

## Visibility and resource bounds

The worker hydrates manifests when a project is queried, then refreshes the tracked manifests in the background. Queries and local write activity share per-project hydration jobs. Four jobs can run concurrently, with two slots reserved for queries. Concurrent queries wait on the same job within their request deadline. A single query's cancellation does not cancel the shared job.

Warm and cold DuckDB engines use the same in-memory metadata. A confirmed direct train or compaction applies its file delta at the commit boundary when the manifest matches the predecessor. If a delta misses its predecessor, the worker invalidates that manifest and requests a refresh. Other verified local file-changing commits also invalidate the old manifest and schedule a refresh. PostgreSQL publishes committed snapshot notifications containing the source, project, catalog, stream and snapshot ID. Workers listen on a dedicated connection and refresh only the tracked project that changed. Settings and lifecycle changes also invalidate tracked metadata. Notifications are hints; a worker reconciles its tracked heads after reconnecting and periodically, using the configured live flush interval. The head witness includes the snapshot ID, timestamp, schema version, next catalog ID, and next file ID. Hydration uses a consistent, read-only PostgreSQL snapshot. Publication is atomic. Existing reads retain their pinned manifest.

A remote commit normally becomes visible after notification and refresh. If a notification is missed, the periodic batch check retains the previous visibility bound: one interval plus refresh time when both complete within the flush interval. Delays are possible. Capture-to-query visibility also includes queue residence, train scheduling, uploads, and retries. Authority changes separately from the file poll. The hosted authority cache fails closed 33 seconds after its last successful check. An in-flight query can finish at its leased file set subject to authority rechecks. The reader stops admitting a manifest two poll intervals after its last successful head check. At the default durable interval of 30 seconds, that cutoff is 60 seconds. Each unchanged reconciliation issues a scoped registry lookup and one batched catalog head statement for tracked projects only. With no tracked projects it issues neither statement. New projects hydrate on demand. Read-your-write across arbitrary workers would require a commit witness in the request or a routing guarantee.

The worker admits up to 256 projects. Polling and writes never admit untracked projects. It budgets 64 MiB for retained manifests and 16 MiB per project. Each hydration reads at most 25,000 joined data and delete file descriptors for a project. The byte estimate charges paths, schema, keys, and descriptor overhead. Go map overhead, refresh candidates and snapshots held by in-flight reads add to the retained manifest budget. Engine memory, temporary disk, and cache bytes use separate limits. Cache accounting includes downloads in progress and objects pinned by active queries. The reader chooses its storage path after time pruning and selecting the needed identity tables and delete files. It stages small files as whole objects to reduce S3 round trips. It uses range reads if the selection exceeds the cache capacity, contains an object over 32 MiB, or exceeds 128 MiB with an average object size of at least 4 MiB. A compacted project needs fewer manifest entries, fewer paths to bind, and fewer Parquet footers to open.

### Long-window aggregate execution

For an eligible aggregate query spanning more than 30 days, the reader can divide the selected event files into disjoint execution units under the same manifest pin. Files contained in a closed UTC calendar month are grouped by month, including any late files visible at that snapshot. Files with unknown bounds or spanning periods are assigned once to separate units, with the request predicate retained when necessary. The reader uses the compressed file and delete bytes per execution thread as a sizing estimate; a single oversized file is indivisible. DuckDB's normal memory and temporary-disk limits still apply.

The reader executes units sequentially on the leased engine, releasing each unit's file views before binding the next. It merges only aggregate states whose equality, comparison and accumulation semantics it can preserve exactly (for supported integral and scalar types). Counts, integral sums, minima and maxima can merge across units, including grouped forms. Distinct aggregates across time, joins, identity-dependent queries, windows and other unsupported SQL shapes execute as a single query. This optimization does not precompute aggregate state. The deadline, project scope, manifest snapshot and response limits apply to the complete query, not to each unit separately.

### Shared closed-month partials

An eligible interactive query can reuse a bounded, immutable S3 result for a unit of files entirely within one closed UTC month. The runtime checks the authenticated credential and the project before it admits native execution. The shared key includes the project stream, a worker-independent digest of the authorized grant, normalized SQL and bound values, logical schema, the file-set version for the month, and the exact file subset. It changes when relevant files or positional deletes change. Boundary files and open months still execute normally. Person-dependent SQL and other non-decomposable shapes do not use this cache.

The reader binds query output types against the manifest's empty typed relation. A shared hit avoids scanning the physical files for that unit. A miss executes the real query against its pinned selection and may publish the validated partial, subject to the size limit. The final result still uses the ordinary exact merge and response bounds. Missing or invalid cache objects follow ordinary execution; the cache does not authorize a request or extend the manifest freshness window.

Each object is at most 1 MiB. The key includes its UTC creation day; workers reuse today's objects and retain yesterday's during queries that cross midnight. A bounded background sweep deletes older versions independently of native history cleanup. A sealed project is drained before its cache versions are inventoried and deleted with its artifacts. The derived objects are omitted from native backup inventory and are not event export inputs. Encrypted catalogs do not use the shared partial cache, which would otherwise persist plaintext derived values.

### Cached ranges

DuckDB requests the footer and the columns and row groups it needs. The worker aligns partial GETs to 1 MiB blocks, shortening the last block at the end of the object. It combines consecutive missing blocks into a single S3 GET of at most 8 MiB. Each block indexes its covering disk span, so requests with different offsets can reuse the same bytes. Concurrent requests share in-progress fills. Cache entries include the catalog ID, stream incarnation, object identity, and range bounds, and cache data remains ciphertext for encrypted files.

Whole objects and range spans share the worker disk cache limit. The default is 60% of available scratch disk at startup, capped at 64 GiB; an explicit MiB setting overrides the share. Least-recently-used unpinned entries make room for demand downloads. Speculative fills can replace only other speculative entries; demand hits promote them to the normal LRU. Reserved fills count against the same limit, and the worker checks free space before admitting new fills. When concurrent readers occupy the cache, a range request can stream the missing bytes directly from S3 without storing them. If whole-file staging cannot complete but the query still has time, the reader can retry binding with ranges. A worker with a cache smaller than two blocks reduces block size to fit. The worker starts with an empty cache after restart. See [hosted query cache settings](../reference/shared-deployment.md#hosted-query-caches).

### Preferred-worker prefetch

Workers periodically sample registered live query-serving incarnations and compute the same rendezvous ranking as an ingress that uses those IDs. Direct compaction commits send a speculative hint on the existing catalog notification channel. On the preferred worker, an idle background task verifies the replacement files against the current catalog and prefetches small objects or an aligned footer block for larger objects. No query projection is known before a request arrives, so prefetch does not guess its column chunks.

Prefetch is bounded to one task, 64 queued hints, 64 MiB of selected objects or ranges per hint, and ten seconds per task. Busy workers may drop hints. Foreground capture, flush, and query admission cancel the task without waiting for storage I/O. Prefetched entries cannot evict demand entries, and competing foreground downloads do not wait for speculative fills. This is a cache optimization, not a visibility mechanism; normal reads reconcile missing hints.

### Reusing query results

The hosted interactive SQL path can join identical in-flight reads before allocating an analytical slot. It can also reuse a completed result for the same local manifest publication. The key contains the project, the publication generation, and a digest of the stream incarnation, tenant, credential scope, effective deployment and tenant limits, SQL text, parameters, and time range. The key trims leading and trailing ASCII whitespace (space, tab, carriage return, and newline) from SQL and preserves the interior bytes. Parameter maps have a stable key order, missing and empty maps are equivalent, and range endpoints are canonicalized to UTC. SQL literals and identifiers are not rewritten. There is no pre-aggregation. Clock-sensitive or otherwise ineligible expressions follow the ordinary read path, as do requests without a supported query-owned manifest and requests with an effective query result limit above 1 MiB.

The request obtains its pin from the same manifest selection path as an ordinary read. Publication or invalidation changes the current generation, which immediately makes older keys unusable. A cache hit does not extend the head-check deadline or suppress an authority check. Before returning a result, the runtime verifies the pin and current authority again. A changed pin can trigger an ordinary bounded read; it cannot authorize reuse of an older result. Old entries may remain in memory until another request for the project observes a new generation, eviction, or process exit. This is logical invalidation, not physical erasure.

Each participant is authenticated and authorized separately, receives its own usage record and deadline, and can cancel independently. The shared native read still uses the usual worker and tenant admission, supervision and backend limits. When the last participant leaves, cancellation reaches the shared read. Its reservation stays held until native execution returns. Results and errors are not persisted; only successful, bounded results are retained. The result cache owns its retained values and returns independent copies.

The worker limits the completed cache by entries and estimated bytes, charging the result data, metadata and storage overhead. It evicts least-recently-used entries when it needs space. The count of in-flight keys and participants is separately bounded, including cache hits, cache-only execution, and requests waiting for execution capacity. See [operator settings](../reference/configuration.md#hosted-query-result-reuse) for defaults and overrides.

## Exact person buckets

The owned reader recognizes a fixed set of additive person-count, daily
volume/people, ordered funnel and retention SQL templates. Each executes on
one leased connection and immutable manifest, with disjoint resolved-person
buckets when needed. A native out-of-memory error can split a failed bucket
into two disjoint remainder classes, up to 128 buckets, without using any
partial result from the failed attempt.

The person-count and retention plans start with one bucket. They reduce
raw actors to distinct IDs or activity masks before joining the scoped identity
links. Retention merges masks with bitwise OR for all aliases of each resolved
person, takes the earliest observed period as the cohort, and counts set bits
per cohort. Sparse 64-period blocks keep the state proportional to observed
activity even for all-time queries. A short enough bounded query uses one mask
per person.

The funnel plans resolve identities once per matching event, group compact
step masks into timestamp-ordered lists per person, and score each list in a
single pass. The scorer starts at the first entry event, handles equal-time
steps together, and never restarts the inclusive conversion window. The owned
reader budgets initial buckets from file row counts and configured DuckDB
memory, allowing fewer buckets for this narrower state than the original
full-event plan. The daily volume template retains the original plan and
16,000 physical event rows per MiB estimate. These estimates do not guarantee
memory use: identifier lengths, alias count and skew still matter.

Bucket membership always uses `hash(person_id) % N = i` after resolving
`COALESCE(identity_links.identified_id, distinct_id)`. Counts ignore NULL and
empty resolved identifiers except for the daily volume event count. The owned
raw views enforce the same pinned snapshot, deletes, project scope and hidden
identity-event filtering as the public projection. Go merges the partial
counts and enforces the existing result limits and shared execution deadline.

The optimization is limited to exact whole-query templates. Template matching
accepts whitespace changes and leading recipe comments, not arbitrary semantic
variants or case changes. The recognized funnel recipes do not define
exclusions or breakdowns. Such queries and all other arbitrary SQL keep the
existing execution path, as does the DuckLake fallback. No public function,
API, on-disk encoding or pre-aggregated data is introduced.

The physical layout does not currently supply resolved-person hash statistics,
so bucket retries can scan overlapping files again. The narrower state reduces
blocking work but does not guarantee a latency improvement. A future
compaction layout with stable, versioned bucket columns could prune row
groups, provided identity merges cannot exclude matching aliases. No such
physical pruning is used here.

## Failure semantics and rollout

- A missing or corrupt object fails the query. The range reader checks the upstream response length and range against the requested bytes. A cache miss can download an object already named in the manifest. It cannot change the manifest or silently skip a file. An old cached manifest may race with object cleanup. The retirement grace must cover the maximum manifest age and the maximum remaining query lifetime.
- Compaction publishes the replacement and retirements as one change. Leases over the old manifest scan the old files. New leases after publication use the replacement and cannot address retired files through their range allowlist. Old cached bytes can remain until eviction. Each query scans exactly one set.
- A project seal or deletion denies new admission, invalidates the engine and manifest, and makes the old stream's cached objects eligible for eviction once readers release them. The cache currently reclaims those bytes through eviction or worker restart. Logical deletion does not establish immediate physical cache erasure. A worker that cannot verify current authority fails closed. PostgreSQL remains the source of truth for both project lifecycle and manifest rebuilds.
- Hydration verifies the canonical registry binding, object prefix, and required projected schema. It reads and verifies `catalog_identity` and `schema_version` from the physical files at the pinned head. Prior validation can be reused only while the marker schemas, files, and deletes match. A known invalid identity or version fails closed.
- Unsupported layouts, manifest capacity, and uninitialized older registry entries fall back to DuckLake for the project. The worker counts fallback attempts by reason. Operators can disable the worker-owned reader for all projects. Mapped files, additional encryption layouts, and Puffin deletion vectors remain unsupported by the worker-owned reader. Query time travel is outside the public SQL contract.

The [measurement trace](https://github.com/olup/porcupine/pull/251) counts control SQL and analytical metadata separately. A cold DuckDB engine on a ready worker is distinct from a process bootstrap or a first use of a credential. Credential hydration, a new shared permit, periodic refreshes, and writer activity can still execute PostgreSQL statements. The q2 statement rate measures all worker activity in the same window. Native query traces with a hydrated manifest showed zero PostgreSQL statements on both cold and warm engines. The paired OVH runs measure the entire workload, including all background work.

Prototype measurements and the v0.33.0 restart and upgrade evidence are archived in [query-owned metadata evidence](archive/query-owned-metadata-evidence.md).
