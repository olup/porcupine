# Offline heavy-fixture bulk loader

This is opt-in benchmark tooling, not a shipped import API or an alternate
ingestion implementation. It builds only with the `benchload` Go build tag.

The native import commit accepts at most 8,192 candidates. The loader instead
uses the hosted direct live flusher, including its normal DuckDB fallback.
That path supports up to 100,000 validated events per batch. It writes normal
Parquet, catalog metadata, identity links and profiles, and event heads. It
reserves numeric event IDs using the project write coordinator and publishes
the normal native effect proof and usage checkpoint. No HTTP requests,
acceptance journal, import manifest or manually registered Parquet are used.

The generator is a port of `ovh-bench/heavy-seed/generate.go`; its PRNG draws,
initial shard sizes (150,000 / 50,000), subsequent shard sizes
(600,000 / 200,000), event and session IDs, distributions and identity events
are unchanged. The occurrence window ends at 2026-12-05 00:00 UTC and spans
90 days. These are **live** canonical rows (`is_imported=false`); identity
commands use live identity semantics, not the historical import reducer.
Simulated receipt time is occurrence plus one second. This sets a realistic
historical arrival distribution rather than making the entire 90-day fixture
appear to have arrived in the product's recent (48-hour) UUID index at once.
Stable source message UUIDs, numeric event ID reservations, native proofs and
heads are still written by the product.

## Run

Build on the generator VM:

```sh
go test -tags benchload -c -o /tmp/porcupine-benchload ./cmd/porcupine
```

Transfer the executable to the designated benchmark worker. Hold the bench
operation lock; stop the worker service and all other traffic. Use a fresh
seed with newly created `heavy-1` and `heavy-2` projects in tenant
`heavy-bench`. Set the project IDs from that fixture.

```sh
sudo env HOME=/var/lib/porcupine-bench/worker \
  HEAVY_BULK_CONFIG=/var/lib/porcupine-bench/private/porcupine.json \
  HEAVY_BULK_CONFIRM=offline-heavy-projects \
  HEAVY_BULK_PROJECT_1="<heavy-1 UUID>" \
  HEAVY_BULK_PROJECT_2="<heavy-2 UUID>" \
  /tmp/porcupine-benchload -test.run '^TestHeavyBulkLoad$' -test.v -test.timeout=40m
```

The config must be a protected regular file at the exact fixture path. The
loader checks the dedicated benchmark PostgreSQL host, database and role,
S3 endpoint, bucket naming convention and prefix, expected project names,
tenant and IDs. It rejects alternate auxiliary storage providers.
It uses a temporary analytical scratch directory and never opens the service's
persistent admission journal. The service has no HTTP listener, and the
loader stops background recovery and compaction before committing events.
Only the loader process disables cleanup and the owned-metadata cache.
The worker's saved settings do not change.

Optional environment variables:

- `HEAVY_BULK_BATCH_ROWS`: 50,000 by default, maximum 100,000. The direct
  writer imposes phase and staging limits; the loader reduces this size on
  proven-absent retryable failures (down to 2,500).
- `HEAVY_BULK_MINUTES`: maximum 30 minutes, stop starting batches after this
  interval (an in-flight native commit can complete).
- `HEAVY_BULK_ROWS_1` and `HEAVY_BULK_ROWS_2`: lower the default targets
  of 90 million and 30 million records, respectively.

One native writer runs at a time. At each original generator shard boundary,
the loader selects the project furthest behind its target fraction. This
keeps the intended 3:1 ratio without competing for the writer's phase
deadlines.

Each committed batch must produce a native proof accounting for every
record. Progress is JSON on `HEAVY_BULK` lines, including project ordinal,
committed rows, track and identify counts, and wall time. The final metrics
line reports the product writer's aggregate phase durations, timeouts and
catalog/object requests.

On a failed flush, the loader acquires a successor session, advances the
normal recovery fence, reconciles effects and invokes the native published
batch check with the original input fingerprint. A successfully recovered
commit advances the original batch; only a proven absent, retryable batch
may be split into smaller ranges, with bounded retries. An unresolved or
nonretryable failure stops that project.

A restart reads the native proof stream, rejects unrelated or noncontiguous
history, reconciles pending publication and starts exactly after the last
committed range. It never re-segments already committed records, even when
the batch size changes. Any uncommitted generation work is disposable. The
generator's shard boundaries and PRNG are unchanged after resume.

After the loader exits, restore normal bench operation before taking a seed
snapshot or running measurements. Verify the analytical counts and fixed
query from the actual worker; the proof count is not a substitute for query
verification.
