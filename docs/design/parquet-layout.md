# Lossless Parquet layout for hosted events

Status: proposal, not a released storage format. This changes private event storage, not the public [SQL contract](../reference/analytics.md#sql-stability). The layout work belongs in phase 2 of [background jobs](background-jobs.md#phases), after compaction has moved off the capture worker.

## Decision

Use compaction to write smaller event files without changing the canonical event or its SQL projection. Keep arbitrary identifiers, the full precision of both clocks, all properties and context, and the identity and mutation evidence. Replace redundant physical values only when the encoder can reconstruct the old value exactly.

Keep capture trains on the existing Snappy writer settings. In a matched capture-silent pair, applying ZSTD-1 and the selected encodings to the train increased worker CPU by 4.9% and cumulative train encoding p95 from 4.86 to 5.86 seconds. Capture acknowledged by cutoff fell from 99.876% to 99.702%, despite a 26.9% reduction in direct upload bytes per event. Use the smaller encoding only in Go compaction, which rewrites train files and moves off the capture worker in phase 1 of [background jobs](background-jobs.md#phases).

Compression, sorting, larger row groups, and smaller column representations are independent changes. Measure each before adopting it. In particular, the reference dataset omits product-only columns deliberately. Its file size is not an attainable size for the same product information by definition.

The relevant baseline is the 100 M-row `year-1` fixture from the heavy-query bench record (pass 2): 22,188,562,840 event-file bytes, or 221.89 bytes/event, plus 13,962,440,868 bytes in heads. The visible event count is 99,650,587, with 349,413 hidden identity controls. The total across all 3,150 objects is 36,157,322,940 bytes. The reference comparison stores 56.51 bytes/event with JSON and 66.52 bytes/event with JSON plus typed properties. It omits heads, identity state and product-only event fields. A smaller reduced-schema experiment can establish the cost of those omissions, but cannot establish that they are safe.

The year-1 catalog records the following compressed column-chunk bytes per physical event. These are inventory totals across all files, not estimates from one file. Source: full-year manifest.

| Column or group | Bytes/event | Share of event-file bytes |
| --- | ---: | ---: |
| `uuid` | 128.386 | 57.86% |
| `properties` | 40.501 | 18.25% |
| `message_id` | 8.384 | 3.78% |
| `distinct_id` | 8.051 | 3.63% |
| `event_time` | 6.714 | 3.03% |
| `id` | 6.320 | 2.85% |
| `timestamp` and `timestamp_ms` | 11.484 | 5.18% |
| `received_at` and `received_at_ms` | 11.484 | 5.18% |
| `identity_snapshot` | 0.133 | 0.06% |
| `context` | 0.009 | <0.01% |
| `project_id` | 0.021 | 0.01% |
| `original_snapshot` | 0.007 | <0.01% |
| Other columns | 0.052 | 0.02% |
| Footer and bytes outside column chunks | 0.338 | 0.15% |
| Total | 221.886 | 100% |

The heads relation costs another 139.624 bytes/event, including 124.878 for its UUID column. The year fixture generator uses the real source UUID rule for every event with source `native` and a synthetic `year-v1-%012d` message ID. That explains the enormous UUID cost and makes source UUID reconstruction especially attractive for this dataset. The fixture also has whole-second timestamps, a receipt exactly one second later, and empty context. None is a constraint on production input: a message can have sub-microsecond occurrence time, an unrelated receipt time, arbitrary context, and arbitrary producer identifiers.

The current raw UUID representation dominates. Even before changing the schema, ZSTD compresses hexadecimal digits more efficiently. The most useful schema change is then to omit the source UUID when its exact independent source message ID and project metadata already determine it. A 64-byte full digest saves much less after ZSTD.

Do not add savings from separate experiments as if they were independent. Nor does a proportional reduction in total Parquet bytes imply a proportional query speedup. The owned reader can stage entire objects or read selected ranges. A page-view trend does not need the UUID column for its result, whereas a whole-file download still transfers it. Report whole-file storage and observed cold transfer separately.

## Schema candidate measurements

The offline rewrite samples are 2,148,236 year-1 physical events in 34 files and 360,000 active-small events in 10 files. The small project is an important counterexample to generalizing from the year generator: every UUID in the small sample is a canonical 36-character UUID and equals its message ID. No receipt string in the small sample matches the proposed millisecond-only formatter, despite every occurrence string matching it. All 360,000 contexts are distinct, with a mean of 88.88 original text bytes. Source: schema trials.

| Schema experiment | Active-small bytes/event |
| --- | ---: |
| ZSTD-1, no dictionary, delta integers, 8,192 rows/group (unchanged logical row) | 52.359 |
| ZSTD-1, no dictionary, delta integers, 100,000 rows/group (unchanged logical row) | 51.458 |
| Replace UUID with 16 binary bytes, same 100,000-row options | 47.630 |
| Replace message ID with 16 binary bytes independently, same 100,000-row options | 47.630 |
| Clock/project derivations with literal text residuals, 100,000 rows/group | 47.694 |

| Schema experiment | Year-1 sample bytes/event |
| --- | ---: |
| ZSTD-1, no dictionary, delta integers, 8,192 rows/group (unchanged logical row) | 108.861 |
| ZSTD-1, no dictionary, delta integers, 100,000 rows/group (unchanged logical row) | 108.361 |
| Replace source UUID with 64 binary digest bytes, same 100,000-row options | 107.043 |
| Omit source UUID after exact equality test, nullable literal residual, same 100,000-row options | 43.030 |
| Source UUID, clock and project derivations with literal text residuals, 100,000 rows/group | 38.508 |

Every year-sample UUID is a 148-character source UUID, not a 36-character UUID. Recomputing the existing SHA-512 rule from the stored project, source, and message reproduces all 2,148,236 UUIDs exactly. None equals its message ID. The 64-byte digest trial saves only 1.318 bytes/event over ZSTD-1 with the existing hexadecimal text. That is much less than the benefit of avoiding the redundant UUID entirely, provided its independent message ID and exact lookup semantics are retained. Every year-sample occurrence and receipt string also matches the millisecond formatter. The combined 38.508-byte experiment keeps literal residuals for strings when reconstruction differs. For this all-derived sample those residuals happen to be NULL. It retains properties, context, original and identity snapshots, and the independent message IDs. It does not model production's additional layout discriminators, tags, exceptional row values, or catalog bookkeeping.

The 16-byte trials verify exact lexical reconstruction for every row and change one identifier column at a time. Their savings cannot be added without a combined rewrite. The last trial retains the original full receipt text whenever millisecond reconstruction differs. An implementation can instead preserve its fractional residue as an integer when that exact reconstruction succeeds. The sample uses a single project, so omitting the project column requires the scoped reader rule below. These offline candidates do not modify or register real DuckLake files. No full-year cold or warm query was run with these schema candidates. Scaling the 38.508 bytes/event combined result to the same 100 M fixture gives 3.851 GB of event objects versus the original 22.189 GB, before any production-layout overhead. The earlier cold one-year page-view trend transferred 4.888 GB. The exact Go Arrow writer trial measured 109.599 bytes/event with the chosen compaction properties, corresponding to 10.960 GB at 100 M events after compaction. Recent uncompacted train files retain their Snappy size. If the query read the same complete files at the same proportion of bytes per row, the projected transfer would be 2.414 GB after that transparent change and 0.848 GB after the combined schema rewrite. This is an illustration of whole-file transfer only, not a measured query transfer. Column/range reads, pruning, typed properties, compression of particular event names, and a different file layout change that ratio. These estimates exclude heads and identity relations.

## Which values can disappear from the physical row?

The starting row is `lake.current_events`, defined in [ducklake_projection.go](../../internal/lake/ducklake_projection.go) and written by [direct_parquet.go](../../internal/lake/direct_parquet.go). The table below accounts for each persisted event column. “Derive” means reconstruct the exact stored value, including its type and, for a VARCHAR, its bytes. An equality check at encoding time is the authority. Neither a sample nor a producer name alone establishes an invariant.

| Current physical column | Proposed representation and exact reconstruction |
| --- | --- |
| `id` | Keep the original BIGINT. It is a durable identity, not a row number, and cannot change when a file is sorted. |
| `project_id` | One authenticated project value per file, derived from the catalog scope instead of a per-row string. Encode only if every input row agrees with the scope. |
| `uuid` | Tagged exact encoding, described below. Never truncate or replace an identifier with a new hash. |
| `event` | Keep the exact string. Let Parquet dictionary encoding handle repetition. |
| `distinct_id` | Keep the exact string, including the empty actor permitted by native ingestion. It is not the resolved person. Measure dictionary encoding or a tagged UUID representation separately. |
| `properties` | Keep the exact current VARCHAR. Typed property columns may be added for scan speed, not substituted for the original JSON. |
| `timestamp` | Reconstruct the canonical RFC3339Nano text from `event_time` and the sub-microsecond residue when they agree exactly. Otherwise keep a literal override. |
| `timestamp_ms` | Derive the original Go `UnixMilli()` value from the occurrence timestamp. Keep an override or the old layout if an old row is not an exact match. |
| `event_time` | Keep the TIMESTAMPTZ physical value at its existing microsecond precision for native time filters and file pruning. The public value must not change. |
| `received_at` | Reconstruct the exact UTC RFC3339Nano string from `received_at_ms` and a sub-millisecond residue. Keep literal overrides for any exceptions. |
| `received_at_ms` | Keep the BIGINT, the floor Unix millisecond, as the base for the receipt clock and export windows. |
| `revision` | Keep the UBIGINT. A verified constant per file may be represented once, but a positive revision is not optional. |
| `source_id` | Keep the authenticated producer namespace. A verified file constant may replace the repeated string. The legacy default `posthog` is not a universal source. |
| `message_id` | Tagged exact encoding, including the case where it equals the decoded UUID. Store arbitrary IDs as text. |
| `event_type` | Derive only when the exact value equals the existing mapping of the stored event name. Otherwise keep the original type. |
| `context` | Keep the exact normalized JSON. Optionally encode the omission case only when the byte-exact reconstruction rule below succeeds. |
| `is_imported` | Keep the UTINYINT. If all rows agree, a verified file constant is sufficient. Imports and live traffic can share a period. |
| `identity_snapshot` | Keep the exact snapshot for every control, including no-ops. The empty string for ordinary events is a candidate for constant or sparse encoding. |
| `original_snapshot` | Keep the exact saved mutation predecessor. Empty strings for uncorrected rows can be encoded sparsely. |

File constants are optional optimizations, not new semantic defaults. The manifest needs an explicit representation of each omitted constant, including its value. A missing field without such a declaration is not a constant. Old rows, NULLs, empty strings, and values that fail exact reconstruction must retain their existing meaning. When necessary, preserve the entire old row encoding.

### Identifier representation

[NewID](../../internal/event/event.go) generates a canonical lowercase, hyphenated UUIDv4, which takes 36 bytes as text and 16 bytes as binary. Some accepted identifiers have that form, but not every value named `uuid` is a UUID:

- The live PostHog path accepts a nonempty arbitrary identifier of at most 128 bytes, or generates a UUID when absent. The historical PostHog importer also accepts arbitrary nonblank identifiers up to 128 bytes. An uppercase UUID, a hyphenless string, or `invoice-42` cannot become a canonical UUID without changing observable text.
- Native, Segment, and configured PostHog sources generate `porcupine-ingest-v1:` followed by 128 lowercase hex characters. [prepareIngestionMetadata](../../internal/porcupine/ingestion_metadata.go) computes SHA-512 over project ID, source ID, and message ID, in that order. Each value is preceded by its byte length as an eight-byte unsigned big-endian integer. The collision domain and the full 512-bit digest are part of the current identifier contract.
- The [PostHog person importer](../../internal/importer/posthog.go) generates `porcupine-import-person-v1:` plus the SHA-512 digest of the canonical imported person state. The event row does not retain all inputs to that digest.
- A producer's message ID need not be a UUID. Native ingestion accepts nonblank strings of 1 through 1,024 bytes. Legacy PostHog normally uses the event UUID as its message ID. Ingestion provenance remains immutable after a correction.

Use distinct tags rather than forcing the identifier column to a UUID type:

| Tag | Encoded value | Decoded VARCHAR |
| --- | --- | --- |
| UUID16 | 16 bytes | Convert to 32 lowercase hex digits in byte order and insert hyphens after digits 8, 12, 16, and 20. Choose this encoding only if decode(encode(text)) equals the original text. |
| Source digest | 64 bytes | `porcupine-ingest-v1:` + lowercase hex of the bytes. |
| Source derived | No bytes | Recompute the length-prefixed SHA-512 rule from the retained, independent message ID, project, and source. Use only if the resulting text equals the stored UUID. |
| Import person digest | 64 bytes | `porcupine-import-person-v1:` + lowercase hex of the bytes. |
| Literal | Original bytes | Exactly the original VARCHAR. Covers arbitrary IDs, noncanonical text and old rows. |

For `message_id`, use an equality-tested “same as UUID” tag, UUID16, or the literal text. Never choose both “same as UUID” and “source derived” for the same row. The decoding dependency must be acyclic. A message ID that itself has a recognized digest spelling may use the same binary digest encoding. Keep the original stored ID as the fallback whenever reconstruction differs, including differences introduced by earlier normalization of malformed UTF-8. SQL results, catalog pointers, mutations, and receipt deduplication continue to use the same VARCHAR identifiers as today.

The 16-byte encoding is useful for one subset of messages, not a universal physical UUID format. A 128-bit identifier hash would lose information and introduce aliases. It is not part of this proposal. Prefer binary64 for source digests initially unless the measurements justify source derivation. The latter needs a private, exact SHA-512 decoder for SQL, with no extension to the public function allowlist. A full-file hash scan to answer `WHERE uuid=$uuid` would be unacceptable: preserve exact lookup and pruning through the heads relation or equivalent identifier index. Measure the latency of identifier lookup separately from the reference trend query, which need not decode UUIDs.

Heads are a separate physical relation: `uuid`, `event_id`, `revision`, `is_deleted`, and `received_at`. Do not abolish it to obtain the event-file size of the reference engines. It contains durable receipt and deletion evidence even where no current event exists. The same lossless binary UUID tags, clock encoding, and compression can apply to heads later. Source-derived UUIDs cannot be reconstructed in heads from their own current columns, so use the complete digest or literal there. Keep indexed comparisons and exact deduplication authoritative.

### Both clocks and the original text

All native analytical writes pass through [PrepareLakeProjection](../../internal/lake/ducklake_projection.go), which parses occurrence and receipt strings using Go's RFC3339Nano and writes UTC RFC3339Nano text. This is the canonical text observed by SQL. It can contain nine fractional digits. `event_time` is microsecond-resolution TIMESTAMPTZ in the [Arrow writer](../../internal/lake/direct_parquet.go). Recovering `timestamp` from `event_time` alone would destroy as many as three fractional digits. Recovering either timestamp from milliseconds alone would destroy up to six digits.

Use integer arithmetic, not floating point epoch conversion:

- Parse the original `timestamp` into Unix seconds `s` and nanoseconds `n` within the second. Store the existing `event_time` and the integer `n % 1000` (0–999). If the original `event_time` equals the corresponding floor microsecond, the two values determine `s` and `n`. Format with the same UTC RFC3339Nano rules: four-digit year, `T`, trimmed trailing fractional zeros, and `Z`. A typed zero residue means the time is exactly a microsecond.
- Derive `timestamp_ms` by floor-dividing Unix microseconds by 1000. The positive sub-microsecond residue cannot change the floor millisecond. In particular, a negative epoch with a positive fractional part must not truncate toward zero.
- For receipt time, preserve `received_at_ms` and store `n % 1000000` (0–999,999). Compute the seconds by floor division by 1,000, and the nanoseconds within the second from its nonnegative millisecond remainder and the sub-millisecond residue.

For example, `1969-12-31T23:59:59.999999999Z` has floor epoch microseconds -1, residue 999, and floor epoch milliseconds -1. Truncating either division towards zero changes the public timestamp. This spans the full accepted RFC3339 year range, including pre-1970 times and distant future imported events. An epoch-nanosecond BIGINT alone would not: it overflows outside roughly 1678–2262. Do not use a generic DuckDB cast to VARCHAR as the formatter. Verify the exact string against the old value. If an older writer truncated or rounded a time differently, or the original physical value is NULL, keep the old representation or an explicitly tagged lossless override. Keep `event_time` independently from the raw timestamp in that case.

Live normalization already adjusts client clock hints, offsets, and excessively future occurrence times. The public `timestamp` stores that normalized time, not necessarily the original client spelling. The [timestamp normalizer](../../internal/porcupine/timestamp.go) and [metadata preparation](../../internal/porcupine/ingestion_metadata.go) can preserve original clock hints in context. Reconstruction of `timestamp` must not remove those context values.

### Context, event type, and identity

There is a narrow legacy PostHog context derivation in [event_metadata.go](../../internal/lake/event_metadata.go). It copies the first suitable property value for each key, in the following order:

| Context key | Source property keys |
| --- | --- |
| `browser.name`, `browser.version` | `$browser`, `$browser_version` |
| `device.type` | `$device_type` |
| `os.name`, `os.version` | `$os`, `$os_version` |
| `page.path` | `$pathname`, then `$path` |
| `page.referrer`, `page.search`, `page.title`, `page.url` | `$referrer`, `$search`, `$title`, `$current_url` |
| `locale` | `$browser_language`, then `$locale`, then `locale` |
| `session_id` | `$session_id`, omitted for cookieless events |

The derivation skips missing and empty values, permits numbers rendered as strings for browser and OS versions, and omits empty groups. Use the existing Go encoder's JSON escaping, sorting, and numeric behavior if testing exact equivalence. Explicit native and Segment context accepts arbitrary JSON objects up to 64 KiB and preserves properties that have no counterpart in `properties`. PostHog clock hints `client_timestamp` and `sent_at` can be present only in context. Corrections can change the event name and properties but retain input provenance, including context and event type. As a result, neither field is generally derivable.

One optional layout uses a tag for “equal to the exact legacy context derivation from these properties” and stores the original JSON on every other row. Include a version of the derivation in the layout so future ingestion changes cannot silently change historical output. If JSON processing at query time costs more than the saved bytes, keep all exact context and use ZSTD. A sample where context happens to be `{}` or redundant with properties does not justify dropping it. On the 360,000-row active-small sample, context costs 3,845,746 compressed bytes or 10.68 bytes/event, compared with 0.009 for year-1. This is worth measuring on realistic PostHog and Segment traffic, but the two fixtures give very different answers. Keep the original context for the first compact layout unless the equality-tested derivation is both exact and faster overall.

`PostHogEventType` maps `$pageview` to `pageview`, `$identify` and `$set` to `identify`, and other event names to `track`. Use that exact mapping only if it matches the stored category. A correction can rename a formerly ordinary event, and event type remains the original metadata. Store the override on mismatch.

Identity control rows are private rows, not disposable rows. `IdentitySnapshot` in [types.go](../../internal/lake/types.go) contains:

- `version`: decimal-string event/profile version.
- `identified_id`: the target person identifier.
- `traits`: the resulting JSON profile traits.
- `links`: entries with `anonymous_id`, `identified_id`, and a decimal-string link `version`. A reused link may have a version older than the event.
- Hosted native snapshots additionally contain `is_identified`, defined in [live_commit_types.go](../../internal/lake/live_commit_types.go).

Control ingestion clears the original actor and properties, replacing them with the snapshot. An ignored control still has a nonempty no-op snapshot. The identity overlay is current state, not a copy of every historical control. Neither the current profile nor event name can reconstruct the old snapshot or its link versions. Retain the exact snapshot, and keep empty snapshot text for visible events on decode. On year-1 the identity snapshot costs only 0.133 bytes per physical event. That, and the fact that the visible rows carry an empty string, argues against a new typed identity snapshot encoding before a production-like sample demonstrates a benefit. Retain `identity_links` and `identity_profiles` with their versions and identification state. Public `person_id` remains the current resolved actor via the link table; `person_properties` remains the current traits via the profile table, defaulting to `{}`. These two public fields already derive from the overlay and do not require physical event columns.

Likewise, `original_snapshot` holds the original event name, actor, properties, and timestamp for a corrected event. The current row can contain different values from all four fields. Restoring a corrected event must remain possible. A compact representation can omit an empty snapshot, not a nonempty one.

## Storage format, catalog, and readers

Keep v1 files as they are. Introduce a numbered, private v2 storage layout with independent schema and encoding metadata. Do not make new files look like ordinary old files with missing fields.

Use the numbered native migration registry in `internal/lake` to add compact columns and a layout discriminator to the existing private event table. Current readers already handle field IDs and position deletes. Keeping the same table identity avoids inventing cross-table DuckLake row IDs. The new migration leaves old rows in place. Existing physical fields can be omitted from new files only when their logical values are decoded by the application. DuckLake's generic NULL default for a missing field is not a reconstruction rule. A running old binary must never interpret new files as old rows.

The catalog records the storage layout version of each file, original field IDs, encoded/constant fields, period and sort key, exact file row counts, column bounds, encryption key reference, and delete references. The owning scope remains the catalog's authenticated `(source_id, project_id, catalog_id, stream_id)`. These facts live in metadata, not a PostgreSQL event payload table. Use an explicit per-row layout discriminator too, so the native fallback can decode mixed files without needing the owned reader's per-file manifest. File constants used by the fallback must be available in a verified scoped relation or encoded in the file. If the native reader cannot decode a given layout exactly, do not enable that layout yet.

For `project_id`, the trusted input is the authenticated scope, already validated against the hosted registry and catalog identity. It is not an ingestion field and it is not the object's path. The encoder verifies each old row's project against the scope before dropping the column. The native fallback and owned reader both inject the scoped project VARCHAR in the decoded relation. Preserve the old project filter for v1. Validate the manifest's object/table ownership before exposing any v2 rows. A mismatched project in an input file must fail closed, not become a row for the currently authenticated project. The first implementation should consider eliminating only the constant `project_id`: arbitrary per-file constants require more native-reader metadata mapping and may save little because Parquet already compresses repeated values.

The owned path currently builds private views using [query_owned_views.go](../../internal/lake/query_owned_views.go). It groups files by encryption key, scans by field ID, and anti-joins position deletes to the correct file. Change the builder to group by layout and key as well. Construct a canonical projection for each group, then combine the results with UNION ALL. Apply position deletes to the original file row positions before combining layouts or resolving persons. The manifest needs the original `event_time` bounds to select files without reading them. For an omitted or encoded field, record conservative logical bounds under the existing metadata and encryption policy, or mark its bounds unknown. Never interpret missing physical statistics as evidence that the logical value is NULL or absent. Derive only requested output columns where DuckDB projection pruning permits it. Internal catalog/profile/export paths must use the canonical relation too, rather than reading omitted fields from Parquet directly.

The native DuckLake fallback is equally important. Reuse the same canonical view definitions and decoder helpers for both paths. A private decoded relation replaces reads of raw `lake.current_events` in mutation load and selection, catalog/profile aggregation, recent-event reads, export snapshots, and public event views. The physical writer and compactor still target the actual table. Mutation deletes locate the physical rows via stable IDs and the expected revision within the pinned scope; do not compare raw omitted `uuid` values against a VARCHAR parameter. If a compact representation also reaches the heads table, direct Go receipt lookups and native deduplication must decode it with the same exactness before committing it.

Preserve all names, types, visibility rules and values in the public `events` relation and the private `_pc_events_core` used for person-independent queries. Internal helper functions and layout-specific columns remain outside the public allowlist. Keep the original SQL result metadata, timestamp handling, parameter comparisons, JSON extraction, and event UUID pointers. Do not ask clients to use UUID-typed columns or a different time format.

Mixed-schema support requires explicit tests. Layout validation in `direct_catalog.go`, `query_owned_metadata.go`, and `query_owned_validation.go` currently checks known fields and versions. Extend these checks through the migration owner, including exact field IDs and types. Unknown encodings, unknown schema versions, missing required residuals, missing constants, unrecognized encryption data and malformed tags must fail closed. Existing immutable files hold old data until the restore floor and pinned exports allow cleanup. An older binary is not a rollback plan once v2 files are committed; use an explicit lossless back-conversion job if needed.

## Phase 2 compaction work

The phase-2 runner is the first writer of compact v2 files. Keep L0 live writes, ingestion acknowledgment, exact receipt checks, and the 2-exchange publication path unchanged. Read v1 and v2 files through their respective decoders. The compactor knows the destination period, level, project, and file layout before encoding. It applies positional deletes, preserves the durable event ID and original DuckLake row/snapshot IDs, and sorts by the chosen event/time key inside a bounded period. Test compression and row group options on the actual period layout rather than assuming a huge single file is the desired layout.

The [proposed optimistic commit](background-jobs.md#optimistic-commit-lock-only-when-the-data-is-ready) remains the commit protocol. The runner prepares and verifies immutable outputs and records upload intent before taking the project fence. At commit, validate the stream and schema, input file membership, newly committed deletes and mutations, and file ownership. Reject stale inputs and requeue. Install valid compact files, retire input files, record proof and update the manifest in one catalog snapshot. New unrelated L0 files can stay active. A crash cannot expose half of a layout conversion; a competing write cannot revive a deleted row. Old files remain eligible for pinned snapshots until the restore floor allows cleanup.

Add typed property columns in this phase, but independently measure their size and query benefit. They hold exactly the existing JSON string extraction semantics for each key, including SQL NULL for missing keys or JSON null. A file can omit a typed key; that branch continues evaluating JSON. Only use a typed column where a tested expression rewrite is exact for the supported function, path syntax and result type. Keep the base properties string even when all known keys have typed columns. Layout is not pre-aggregation.

### Implemented additive layout

The phase-2 direct compactor retains all existing physical fields and their
field IDs. It does not implement the proposed identifier, clock, context or
heads encodings above. No DuckLake table schema changes are needed for this
additive layout.

Event outputs carry a period-tier suffix. Their unchanged native partition is
the UTC calendar month. Within that partition the writer splits at the
target UTC hour, day, Monday-start week or month, then sorts by event and
occurrence time. It preserves row and snapshot IDs and uses ZSTD-1
compression. The L1 writer retains the existing small input and output
limits; the closed-period writer sorts larger units on local scratch and
streams bounded batches into larger row groups, up to 1,048,576 rows
in the full-workspace runner. The small runner uses its lower clamp. It stages output files
on disk and registers them in the upload ledger before upload. The final
transaction revalidates the files under the project write fence.

A versioned suffix in the immutable object name describes the ordered property
key list, encoded as URL-safe base64. It is part of the catalog's existing file
path, so the owned reader knows which columns are present before requesting
Parquet data. The extra VARCHAR fields use reserved private field IDs and
names derived from the keys. They hold the results of DuckDB's original
JSON string extraction, including SQL NULL. The writer validates the bare
DuckDB path first: a JSON key such as `$current_url` is not necessarily a
valid scalar arrow path. Invalid or list-valued paths do not prevent other
keys from being materialized. Frequency, key-count and object-name limits
apply before selection. The selected key list is fixed for the file and
the writer extracts each selected value in bounded batches; it does not
drop keys to satisfy a whole-file decoded-memory estimate. The suffix is
a per-file declaration that each advertised column covers every row,
including NULLs. It also stores a private UTC day
timestamp to avoid repeated UTC truncation in supported queries. The base
properties JSON and event timestamp remain authoritative.

The reader only substitutes proven equivalent expressions on supported SQL
shapes. For UTC-day-aligned bounds on a query that uses the materialized
day, the same day column provides an exact time filter. It can also prune
files by exact catalog event-name bounds when the SQL proves one
required event name. It groups files by the extra fields they contain, uses those fields
where available, and derives the values from the canonical event fields in
other branches. The public views and result metadata retain their previous
shape. DuckLake ignores the additive fields and continues to query the
original schema.

The earlier year-1 sample used ZSTD-1 with dictionaries on all columns.
Increasing the row-group size from 100,000 to 1,000,000 reduced compressed
bytes from 124.573 to 114.409 per event. The corresponding active-small
sample fell from 66.894 to 60.016 bytes per event. This was an offline
encoding experiment, not a query measurement of the current writer's
selective dictionaries or typed columns.

In the first product year-1 rewrite (#261), 100 M event rows occupied 11,384,969,123
bytes (113.85 bytes/event, compared with 221.89 raw). All 1,610 event files
carried typed properties and UTC day. Country was present in every file;
the plan column covered only 2,936,394 rows in 117 files because selected
keys competed for the bounded decoded-output budget. The median file had
65,000 rows and one row group. This bounded rewrite did not reach the
larger target file size. See the measured
reference queries in [background jobs](background-jobs.md#measured-phase-2-limits).

The following acceptance gates still apply to the proposed lossless replacement
encodings. This implementation does not remove any of the original fields.

## Acceptance gates before enabling v2

- Compare decoded rows before and after compaction as typed multisets including **private** fields, not just aggregates or projected rows. Verify deterministic byte equality of VARCHARs including JSON, canonical clocks, and original snapshots.
- Cover canonical UUIDs, uppercase and alternative spellings, Unicode/arbitrary legacy IDs, 1,024-byte message IDs, exact native/Segment source digests, imported person digests, duplicate stable-ID retries, and collisions between identifier namespaces. Include malformed encodings and literal fallbacks.
- Cover nine-digit fractional times, each number of fractional digits, pre-1970 and boundary-year values, client offsets, normalized client timestamps, exact microsecond and millisecond boundaries, and receipts that differ from occurrence. Verify all five exposed clock columns and typed filter boundaries.
- Test native and Segment arbitrary context, all legacy PostHog-derived context fields, large JSON numbers, cookieless filtering, immutable provenance after corrections, ignored controls, existing identity links, profile changes, mutation restore and tombstones.
- Run owned and native fallback parity on one mixed-layout project and a second project with similar event values. Include joins, time ranges, property and context JSON expressions, catalog/profile response pointers, recent reads, exports, and the mutation selection path. Assert that public schema discovery and SQL allowlists remain unchanged.
- Verify file and row-position accounting including compaction with deletes, pinned snapshots, encryption, restart recovery, late events, project sealing/deletion, and cleanup of retired objects. Refuse unsupported future and unversioned schemas. Use the real temporary SQLite acceptance tests and native DuckLake fixtures required by AGENTS.md.
- Measure event and heads object bytes separately, including file footers, statistics and delete objects. Measure encoder CPU, peak memory and compaction preparation time. Run 7 d, 30 d, 365 d and all-history queries on both cold and warm caches with unchanged result counts. The phase-2 warm latency targets still apply: at most 300 ms for 7 d and 30 d, and 1 s for 365 d. Capture and PostgreSQL budget must not regress.

Do not enable an encoding on the strength of its size alone. A safe result is smaller files with the exact same recoverable rows, receipts, and query results.
