# Offline heavy-query native profile and year fixture

All operations are confined to the dedicated OVH bench. The opt-in harness
builds only with the `benchload` tag. It must not run on a live service or a
production data store.

## Native query profile

Use the same compiled DuckDB and hosted settings as the worker. Build the
test binary on the generator, stop the worker, and run in a transient 2 CPU /
2 GiB cgroup. The profile harness leases the actual query-owned reader, binds
the validated SQL, project views, time window and normal result wrapper, then
runs the query once with native profiling. If DuckDB locks the profiling
setting, it uses a single `EXPLAIN (ANALYZE, FORMAT JSON)` instead. The latter
returns operator statistics, not a result hash.

Environment:

- `HEAVY_QUERY_CONFIG=/var/lib/porcupine-bench/private/porcupine.json`
- `HEAVY_QUERY_LAYOUT_CONFIRM=offline-heavy-1` or `offline-year-1`
- `HEAVY_QUERY_PROJECT_ID`: exact project ID
- `HEAVY_QUERY_PROFILE_PROJECT`: `heavy-1` (default) or `year-1`
- `HEAVY_QUERY_PROFILE_QUERY`: `trend` (default); for the year fixture only,
  `funnel`, `retention`, `distinct`, `url`, `latest`, or `group`
- `HEAVY_QUERY_PROFILE_FROM` and `HEAVY_QUERY_PROFILE_TO`: optional RFC3339
  window; omit both for all time
- `HEAVY_QUERY_PROFILE_RUNS`: 1 or 2, a cold/warm pair when not prestaged
- `HEAVY_QUERY_PROFILE_PRESTAGE=1`: stage scoped views without running the SQL
- `HEAVY_QUERY_PROFILE_THREADS`, `HEAVY_QUERY_PROFILE_CACHE_MB`, and
  `HEAVY_QUERY_PROFILE_MEMORY_MB`:
  optional isolated diagnostic settings
- `HEAVY_QUERY_PROFILE_TIMEOUT_SECONDS`: diagnostic only; the product's
  five-second query deadline is unchanged

Execute `go test -tags benchload ./cmd/porcupine -run '^TestHeavyQueryNativeProfile$' -v`
on the designated worker with those settings. Only the explicit
`HEAVY_QUERY_PROFILE` JSON records should leave the host. They exclude paths,
SQL text, credentials and unbounded native error strings. The longer year
trend and retention result sets use an explicit diagnostic row cap of 2,000.

## Ready-made year seed

The empty `year-1` project must belong to the bench's `heavy-bench` tenant.
Use the same guarded configuration, project ID and
`HEAVY_QUERY_LAYOUT_CONFIRM=offline-year-1`. Build
`go test -tags benchload -c ./cmd/porcupine` on the generator.

The `TestYearSeed` harness uses four phases selected via `YEAR_SEED_PHASE`:

1. `export` on the stopped worker. Initialize an empty native catalog, reserve
   real control-plane event IDs and write a protected scope/schema receipt.
2. `generate` on the generator. Use the receipt and designated S3 configuration
   to generate exact events, heads, identity links and profiles. Write immutable
   product Parquet files directly with the direct writer's field IDs, Snappy
   encoder, and exact statistics. The fixture uses the configured unencrypted
   storage mode; the adapter refuses encrypted catalogs rather than inventing
   another encryption format. Event-time sorting clusters event names then occurrence time within a seven-day
   period anchored at the fixture end and split at existing month boundaries.
   It packs smaller event tails together and uses 8,192-row groups. Files are
   bounded by the product encoder's decoded input limit.
3. `install` on the stopped worker. Check the receipt and catalog predecessor,
   validate every immutable upload's size and ETag, and commit metadata using
   the direct catalog snapshot/file/statistics helpers. Because this is a new
   empty project, the final compacted files receive contiguous implicit row IDs
   with a single append; there are no obsolete files or old row versions to
   represent in explicit compaction row-ID/snapshot columns.
4. `verify` on the stopped worker. Compare physical day/event counts and
   visible event counts with generation totals and compare sample public SQL
   results between the fallback DuckLake and query-owned readers,
   including person resolution.

Use absolute, protected paths via `YEAR_SEED_RECEIPT` and
`YEAR_SEED_MANIFEST`. Copy these and any runtime credentials only between
designated bench hosts; never include credentials in the evidence. The default
is `YEAR_SEED_ROWS=100000000`, `YEAR_SEED_FILE_ROWS=65000`,
`YEAR_SEED_WORKERS=2`, `YEAR_SEED_SORT=event-time`, `YEAR_SEED_PERIOD=week`,
`YEAR_SEED_MINUTES=90`. The generated fields match the earlier heavy fixture
shape, with session-correlated events, skewed actors, identities, weekday/hour
variation, low-cardinality properties and realistic high-cardinality URLs.

These fixtures do not exercise the product's live capture or import paths, or
measure their throughput. They contain raw events, not pre-aggregates,
rollups, or samples. Freeze only after correctness verification; retain the
prior frozen manifest and PostgreSQL snapshot for recovery.

## Weekly layout comparison

`TestHeavyTimeLayout` is an offline rewrite of the exact 2,055,000-row,
15-file `heavy-1` fixture. It stages the rows in a private local Parquet file,
then inserts time-bounded chunks under the existing fenced native transaction.
Each chunk stays within an anchored seven-day UTC period and an existing
year/month partition, sorted by event name and occurrence time, with at most
65,000 rows and an 8,192-row-group target. The harness compares the full
multiset of event rows using row counts and a sum of per-row SHA-256 digests
before committing, then checks exact catalog time bounds and file sizes.

This is a disposable layout-only experiment, not the production compactor:
the native DELETE/INSERT assigns new internal DuckLake row IDs. Public event
IDs and all current_events columns remain identical. Heads, identity tables,
and other projects are unchanged. It uses a 768 MiB native memory limit
inside the worker's 2 GiB cgroup and a ten-minute offline maintenance bound;
the normal worker configuration is not changed. If the rewrite commits but
fails catalog verification, restore the frozen fixture before measuring it.

The optional `HEAVY_QUERY_TIME_LAYOUT_MODE=tiered` rewrites the verified 40-file weekly fixture, keeping weekly periods for the newest 35 days and month boundaries for older data. The year generator accepts the corresponding `YEAR_SEED_PERIOD=tiered` mode. These are alternative benchmark layouts, not scheduled product maintenance policy.

Compare the month-partitioned and weekly layouts on the same trend SQL over
7, 30 and 90 days. Each cold/warm pair starts with a fresh native store.
Freeze maintenance for the experiment and restore the original setting
before restarting the worker.

## Typed projection diagnostics

The tagged `TestHeavyTypedProjectionBuild` and
`TestHeavyTypedProjectionProfile` harnesses isolate JSON extraction, day truncation, and
column I/O on the verified year fixture. They require the stopped bench
worker, the same project guard, and a new protected absolute path in
`HEAVY_QUERY_TYPED_MANIFEST`. Set `HEAVY_QUERY_TYPED_PERIOD=weekly`.

Select the representation with `HEAVY_QUERY_TYPED_MODE`:

- `plan` (default): typed plan string, sorted by occurrence time.
- `day-plan`: typed plan and the exact DuckDB UTC
  `date_trunc('day',event_time)` result, sorted by day, plan and occurrence time.

The builder reads the authoritative, scoped event view and writes one raw
projection row per visible page view, with its timestamp and identity
snapshot and the exact DuckDB string extraction of the plan property. It
uploads immutable diagnostic objects outside the authoritative catalog.
The protected receipt binds them to the original catalog snapshot, and
each profile checks the scope, mode and object identities before execution.
Use a separate receipt for each mode; receipts must match
`HEAVY_QUERY_TYPED_MODE`. The day-plan arm retains the original microsecond
timestamp and checks the stored day against the native UTC truncation on
every row. Its output day is TIMESTAMPTZ, with the same public result schema
as the raw query. The builder and profiler require the UTC connection
setting for this arm.

The day-plan trend reads the day column directly. When both window boundaries
are UTC midnights, its generated CTE can use the stored day in place of
the timestamp: truncation to UTC midnight preserves the comparison to
either inclusive or exclusive whole-day boundary. For a partial-day
window it filters on the original timestamp, exactly as in the raw query.
Both arms retain the project and identity-snapshot restrictions, SQL
policy and result wrapper.

First run the profile harness with `HEAVY_QUERY_TYPED_VERIFY=1` and no time
window; it compares the exact grouped result hash and row count against
the authoritative raw query. This is a correctness check, not a timing
arm. Day-plan additionally accepts a time window in verification mode to
check both whole UTC day boundaries and partial-day boundaries. Then run a fresh native store for each requested time window with
`HEAVY_QUERY_TYPED_VERIFY=0` and `HEAVY_QUERY_PROFILE_RUNS=2`. Do not
reuse a receipt after changing the catalog or resetting the seed.

This is an upper-bound diagnostic for a typed physical representation,
not a new query API or a production index. No aggregate is materialized.
The full original Parquet data and properties remain available for
arbitrary queries. The diagnostic objects are not in the frozen seed and
are removed by the next standard bench reset.
