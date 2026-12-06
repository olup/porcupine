# Long-window queries: one year and all time on small workers

Status: proposed design, not a released feature. Written on 6 December 2026. Measurements come from the OVH load-test benches and apply to the revisions tested.

## Goal

Trends, funnels, retention, distinct users, breakdowns and ad hoc SQL over 7 days, 30 days, one year and all time on projects with about 100 to 200 million events a year: warm about 1 s for trends and a few seconds for funnels and retention, cold within about 10 s, exact results, no pre-aggregation of metrics or properties.

## What the benches showed

- With typed property columns and data on local disk, plain DuckDB computes a one-year daily trend over 100 million events in about 0.65 s on 2 vCPU; a one-year 3-step funnel takes about 20 s (ClickHouse about 11.5 s on the same machine). Compute is not the main limit for trends.
- Porcupine now writes period-bounded, sorted files with typed columns (#261, and a second pass that types every selected key and keeps a year in about a hundred files). Seven- and 30-day queries meet their warm targets.
- One-year queries stay slow because the worker reads from S3 at about 30 MB/s and its default Parquet cache (2 GiB) is smaller than a year of a large project (about 11 GB), so they are never fully warm.
- One-year funnels, retention and distinct users run out of memory or take minutes; the dominant cost is resolving each event's person (a join with identity links over every row) and grouping events per person.

## How others do it

PostHog (ClickHouse) writes the resolved person on every event, partitions by month, sorts by team, day, event and a user hash, extracts properties into columns and caches results. Mixpanel shards data by user so funnels and retention are computed per user in one ordered pass, on local disks, in parallel. All of them read local disk at query time and spread a long query over many cores.

## Design

1. **Persons on events.** Compaction writes a dense per-project integer `person_idx` resolved at a recorded identity version. Identity merges that happen later (an anonymous visitor identified, two persons merged) go into a small per-project override map from old to final person. Queries apply the map as a dictionary lookup, never as a join over all events. A background `squash` job rewrites a period when its overrides pass a threshold and clears them for that period; closed months are cleaned up this way without frequent rewrites.
2. **Person buckets in closed periods.** Closed months are sorted by event, then person bucket, then time, with row groups aligned to bucket ranges, so per-person queries (funnels, retention, distinct) process one bucket at a time in bounded memory and skip unrelated row groups. Buckets are computed from the final person after overrides; the few events whose person moved bucket are read separately.
3. **Per-person algorithms.** Funnels run as one ordered pass over each person's events (like ClickHouse `windowFunnel`), retention as a per-person activity bitset, distinct users as exact unions of integer sets. Optionally, exact per-file person sets can serve as an index on the universal dimensions (time, person) if measurements justify them; metrics and properties are never pre-aggregated.
4. **Local data through affinity.** The balancer routes a project's capture and queries preferably to one worker (rendezvous hashing, no fixed owner; documented in the hosted architecture). Each worker keeps its projects' hot data on its local disk with a cache sized to the disk, not to memory. When compaction commits new files, the project's preferred worker prefetches them (it learns of the commit through the existing catalog notifications and computes the same rendezvous ranking from the registered workers). Adding or removing a worker moves about 1/N of the projects; a fallback worker reads from S3 cold and warms up.
5. **Shared results of closed months.** A long-window query is split into closed months plus the open period. The exact partial result of a closed month for a given query is immutable while the month's file set does not change, so it can be stored as a small object in S3, keyed by the project, the month's file-set version and a fingerprint of the normalized query and its authorization scope. Any worker reuses it; a compaction, deletion or late event changes the file-set version and the key. Only real queries fill it, and only shapes whose partials merge exactly (counts, sums, grouped counts, per-person states partitioned by person bucket) are cached.
6. **More cores when needed.** For large projects, query workers with more vCPU, or one long query split by month across several workers, reduce compute time; the per-month units above are also the units of distribution.

## Correctness rules

Results are exact and identical to a full scan. Identity semantics are those of the current product (merges apply retroactively through the override map). Caches never cross projects or authorization scopes and are invalidated by any change to the files they summarize. Capture keeps priority over every background job.

## Order of work

1. Disk cache sized to the project's year on its preferred worker (measurement in progress).
2. `person_idx`, identity override map and squash job; person-bucketed closed months.
3. Per-person funnel, retention and distinct on that layout.
4. Prefetch on the preferred worker after compaction.
5. Shared closed-month partial results in S3.
6. Larger query workers and per-month distribution for large projects.
