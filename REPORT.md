# Event Parquet size — December 5, 2026

All sizes are decimal bytes. **Full year: 221.886 bytes/event (22.189 GB) versus 56.510 bytes/event (5.651 GB) in the earlier query-only reference.** The reference did not store the full product schema.

| Column | Full year compressed B/event | Share of full file bytes | Sample year compressed / uncompressed B/event | Active small compressed / uncompressed B/event | Why |
| --- | ---: | ---: | ---: | ---: | --- |
| uuid | 128.386 | 57.86% | 128.389 / 153.521 | 37.260 / 41.162 | 148-byte source SHA-512 text; nearly unique. |
| properties | 40.501 | 18.25% | 40.540 / 246.668 | 5.408 / 63.826 | Repeated JSON keys and values. |
| message_id | 8.384 | 3.78% | 8.388 / 25.639 | 37.260 / 41.162 | Unique event identifier; ordinal-like in year, UUID in small. |
| distinct_id | 8.051 | 3.63% | 8.075 / 19.268 | 1.381 / 3.761 | Repeated actor identifier. |
| event_time | 6.714 | 3.03% | 6.689 / 8.146 | 6.729 / 8.136 | Temporal projection (microseconds). |
| id | 6.320 | 2.85% | 6.329 / 9.639 | 5.992 / 9.987 | Stable numeric event ID. |
| timestamp_ms | 5.839 | 2.63% | 5.819 / 8.146 | 5.777 / 8.136 | Occurrence milliseconds. |
| received_at_ms | 5.839 | 2.63% | 5.819 / 8.146 | 0.039 / 0.556 | Receipt milliseconds. |
| received_at | 5.646 | 2.54% | 5.611 / 21.161 | 0.050 / 0.583 | Receipt text. |
| timestamp | 5.646 | 2.54% | 5.610 / 21.161 | 7.717 / 23.450 | Occurrence text; precision contract. |
| identity_snapshot | 0.133 | 0.06% | 0.135 / 0.659 | 0.002 / 0.002 | Sparse identity payload. |
| project_id | 0.021 | 0.01% | 0.021 / 0.021 | 0.005 / 0.005 | Constant per project. |
| event | 0.013 | 0.01% | 0.013 / 0.013 | 0.017 / 0.256 | Low-cardinality event name. |
| revision | 0.010 | 0.00% | 0.010 / 0.010 | 0.002 / 0.002 | Constant in fixture. |
| source_id | 0.010 | 0.00% | 0.010 / 0.010 | 0.002 / 0.002 | Constant in fixture. |
| event_type | 0.010 | 0.00% | 0.010 / 0.009 | 0.002 / 0.002 | Low-cardinality kind. |
| is_imported | 0.009 | 0.00% | 0.009 / 0.008 | 0.002 / 0.002 | Constant in fixture. |
| context | 0.009 | 0.00% | 0.009 / 0.008 | 10.683 / 93.428 | Year {}; unique context JSON in small. |
| original_snapshot | 0.007 | 0.00% | 0.007 / 0.007 | 0.002 / 0.002 | Empty in fixtures. |
| _ducklake_internal_row_id | — | — | — | 5.966 / 9.941 | Physical DuckLake metadata (9 of 10 files). |
| _ducklake_internal_snapshot_id | — | — | — | 0.026 / 0.410 | Physical DuckLake metadata (9 of 10 files). |
| Outside column chunks | 0.338 | 0.15% | 0.338 / — | 0.094 / — | Footer and framing. |
| **Total** | **221.886** | **100%** | **221.831 / 522.241** | **124.417 / 304.811** | Per physical record. |

The 165.376 B/event gap is mostly product semantics, not metadata: UUID (128.386) accounts for 77.6% of the gap. UUID plus message ID (8.384) and four extra occurrence/receipt projections (22.971) account for 159.741 B/event, or 96.6% of that numerical gap. The reference has event, event time, raw actor, properties and event ordinal; differences in the remaining columns and their encoding/layout account for the rest. A 16-byte UUID cannot represent the source digest.

## File inventory and overhead

| Dataset | Physical rows | Files | Row groups | Bytes | Footer + framing B/event |
| --- | ---: | ---: | ---: | ---: | ---: |
| Year-1 full active event table | 100,000,000 | 1,572 | 12,339 | 22,188,562,840 | 0.338 |
| Year-1 sample | 2,148,236 | 34 | 265 | 476,545,490 | 0.338 |
| Hot project (active files only) | 360,000 | 10 | 10 | 44,789,987 | 0.094 |
| Reference JSON query columns | 100,000,000 | 13 | 12,214 | 5,650,990,340 | Not measured |

Full-year compressed data comes from its exact original writer manifest. The sample comprises 34 files selected by minimum occurrence dates November 8–14 UTC inclusive, not necessarily every event in that interval. The hot project is small seed ordinal 1. A short read-only PostgreSQL snapshot found 10 active files, all in the frozen inventory, 360,000 rows and zero active delete files. The 149 frozen event objects also include retired data; they are excluded from the active-project metric.

All sampled column chunks used Snappy. Dictionary pages are present on every year column chunk (265/265), every hot ordinary column chunk (10/10), and both DuckLake metadata columns (9/9). PLAIN, RLE and RLE_DICTIONARY encodings are listed throughout. PLAIN appears twice in almost every year UUID and properties chunk, consistent with dictionary data plus fallback. The footer API gives encodings and dictionary-page presence, not page-level encoded row counts, so an actual dictionary hit rate cannot be inferred. Uncompressed bytes mean encoded Parquet pages before compression, not raw value lengths. Column chunk sizes include page headers: no separate header/payload measurement was made. Full year footer 33,752,459 bytes plus 18,864 framing bytes exactly accounts for the remaining 33,771,323 bytes. Both samples have plaintext footer magic (no Parquet encryption overhead).

Prior paired [encryption measurements](docs/design/ducklake-parquet-encryption.md#small-local-measurements) report 6,912 extra bytes (0.84%) for 4,000 flushed events (1.728 B/event across events and heads), and 6,876 (0.087%) for 40,000 (0.172 B/event). These separate local DuckLake observations are not ZSTD or hosted overhead forecasts. No encryption setting changed.

The year also has a separate 100M-row heads table: 13.962 GB (139.624 B/event), including 124.878 B/event of UUID. Identity links and profiles have 178,523 rows each, together 6.319 MB (0.063 B/event). None are counted in 22.189 GB event files.

## Offline candidate rewrites

| Configuration | Target row-group rows | Year B/event | Hot B/event | Year write seconds | Hot write seconds |
| --- | ---: | ---: | ---: | ---: | ---: |
| Snappy, all dictionaries | 8,192 | 220.071 | 123.896 | 9.51 | 1.33 |
| ZSTD 1, all dictionaries | 8,192 | 127.191 | 71.450 | 12.21 | 1.34 |
| ZSTD 3, all dictionaries | 8,192 | 131.387 | 72.234 | 18.40 | 1.85 |
| ZSTD 1, no dictionary | 8,192 | 112.251 | 59.424 | 9.44 | 1.02 |
| ZSTD 1, selected low-cardinality dictionaries | 8,192 | 112.286 | 60.377 | 9.08 | 1.06 |
| ZSTD 1, no dictionary + integer DELTA_BINARY_PACKED | 8,192 | 108.861 | 52.359 | 10.20 | 0.85 |
| ZSTD 1, no dictionary + BYTE_STREAM_SPLIT | 8,192 | 112.214 | 55.959 | 9.92 | 0.86 |
| ZSTD 1, all dictionaries | 100,000 | 124.573 | 66.894 | 10.58 | 1.17 |
| ZSTD 1, all dictionaries | 1,000,000 | 114.409 | 60.016 | 9.48 | 1.16 |
| ZSTD 1, no dictionary + integer delta (proxy) | 100,000 | 108.361 | 51.458 | 8.47 | 0.73 |

PyArrow 26.0.1, one local file per candidate, original field values and row order, one measurement each. Times include local encoding and footer inspection at nice +15 and one Arrow CPU thread; they are not flush/compaction measurements. Concatenation changes source file boundaries and remainder groups; the Snappy baseline is slightly smaller than source bytes. The small sample includes two physical DuckLake internal columns in nine files; the rewrite retains these fields and fills nulls for the older file. This is not a valid physical replacement or row-ID migration.

**Choice:** ZSTD 1 beat level 3 on these fixtures. No dictionary on high-cardinality columns reduces year UUID 66.900→65.495, properties 26.930→25.940, distinct ID 5.134→3.911 and message ID 5.203→3.598 B/event; hot distinct ID 1.498→0.432. Delta reduces year ID 3.024→2.434, event_time 3.011→1.444 and timestamp_ms 1.802→1.186 B/event. BYTE_STREAM_SPLIT was tested on fixed-width integer/time columns (no floats); it lost to delta. PyArrow cannot combine selective dictionaries and per-column delta in one writer. Its 100k all-no-dictionary delta row is a proxy, not exact Go output, and it also delta-encodes revision rather than leaving its dictionary. 1M groups reduce dictionary reset overhead but increase unrelated data within a group and may impair pruning. The production 100k cap does not require waiting for 100k live events.

### Go Arrow confirmation (selected production settings)

| Matched per-file rewrite | Year B/event | Hot B/event | Year encode seconds | Hot encode seconds |
| --- | ---: | ---: | ---: | ---: |
| Old Snappy, default dictionaries | 219.983 | 124.417 | 17.051 | 2.684 |
| ZSTD 1, default dictionaries | 127.252 | 76.050 | 21.936 | 3.033 |
| **ZSTD 1, selected dictionary/DELTA_BINARY_PACKED, 100k cap** | **109.599** | **56.166** | **15.126** | **2.166** |

This separate Go Arrow v18.5.1 runner uses the selected production properties and rewrites each original file individually, preserving its physical schema and row order. All three arms used one row group per file: 34 groups for the year sample, 10 for the hot project. The source year sample had 265 groups at nominal 8,192 rows, so the matched Snappy arm isolates encoding changes rather than comparing unequal group layouts. Total selected bytes: 235,445,284 for 2,148,236 year events (50.18% smaller than matched Snappy, 50.59% smaller than source), and 20,219,830 for 360,000 hot events (54.86% smaller). Encode wall time improved in this offline runner; these are not production latency or load-test results.

The selected year columns cost 65.913 UUID, 26.510 properties, 3.632 message ID, 3.951 distinct ID, 2.441 ID and 1.351 event_time B/event. On the hot project, delta brings stable ID from 3.008 (ZSTD default) to 0.014, event_time 6.324→0.574, internal row ID 3.014→0.006; distinct ID 1.124→0.447. Small properties increase 2.336→2.910 versus ZSTD default, but the whole logical schema still becomes substantially smaller. Context stays dictionary encoded at 5.685 B/event in both Go ZSTD arms.

The production policy is ZSTD level 1, default dictionaries except UUID, properties, distinct_id, message_id, timestamp and received_at (PLAIN), and integer/time ID columns with DELTA_BINARY_PACKED and no dictionary. Existing statistics and field mappings remain. Both live and direct compaction use the same encoder. Explicit DuckLake compression or compression-level options fall back to the native writer; encrypted catalogs continue to use the existing encrypted native path. The direct writer never emits plaintext into an encrypted catalog. Go runner source, pin and exact aggregate output are retained in the artifact directory under go-arrow/ (results.txt).

## Schema alternatives (not implemented)

| Exact sample-only transformation, ZSTD 1, no dictionary + integer delta, 100k | Year B/event | Hot B/event |
| --- | ---: | ---: |
| 64-byte source digest suffix | 107.043 | — |
| Canonical UUID, fixed 16 bytes | — | 47.630 |
| Canonical message ID, fixed 16 bytes | — | 47.630 |
| Omit verified source UUID, retain nullable override | 43.030 | — |
| Verified source UUID where possible; text residuals, derive occurrence ms and scoped project ID | 38.508 | 47.694 |

Every year sample UUID is exactly the 20-byte source namespace prefix plus 128 lowercase SHA-512 hex digits. Recomputing the source UUID from eight-byte big-endian length-prefixed project, source and message bytes matched all 2,148,236 original values. Source UUID derivation must use a verified mode and fallback: legacy and arbitrary valid stored values cannot simply be discarded. Binary64 yielded only 1.318 B/event benefit after ZSTD, whereas exact recomputation eliminates nearly all of that column. In hot sample all 360,000 UUIDs and message IDs are canonical 36-character UUIDs and equal; standalone binary16 can replace either. A future alias needs residuals for unequal values. The schema proposals require the [full contract](PROPOSAL.md); they are not blanket data omission policies.

The year occurrence/receipt strings reconstruct exactly from stored milliseconds on all sampled rows. In the hot sample occurrence does too, but none of the receipt strings reconstruct exactly from milliseconds: every original receipt string remains as a residual. Occurrence milliseconds derived from event-time floor match every row in both samples; project ID was constant, reconstructed from scope. The combined year candidate retains received_at_ms, event_time, message_id, source_id and all context/identity data and includes nullable raw UUID and timestamp/receipt overrides. General timestamp precision and mixed versions still need explicit representation; a canonical 64-bit millisecond value alone is insufficient.

Context in year is {} (one distinct value, 2 raw bytes/event). Hot context has 360,000 distinct values and 88.9 raw bytes/event, compressed to 10.683. Year identity_snapshot has 7,297 distinct values in sample; hot identity_snapshot and both original_snapshot columns are empty. No context/identity data is dropped in any transformation.

## Cold storage and query implications

| Measure | Current | Transparent Go measured ratio | Proposed exact-fixture representation |
| --- | ---: | ---: | ---: |
| Whole event table (projected 100M rows) | 22.189 GB measured | 10.960 GB projected | 3.851 GB projected |
| Annual cold staged bytes if identical file mix and uniform ratio | 4.888 GB measured previously | ~2.414 GB conditional | ~0.85 GB conditional |
| Transfer-only floor at 30 MB/s under same assumptions | ~163 s | ~80.5 s | ~28 s |

The earlier heavy-query and reference reports measured annual raw staging at 4.888 GB (not the entire event inventory) and link throughput around 30 MB/s. Conditional projections use the observed candidate/source sample ratio; actual query staging may differ with file mix, row-group pruning and column-selective I/O. Cold and warm DuckDB 30-day/year timings were not repeated: the generator was shared and this was a bounded read-only experiment. Bytes and write diagnostics only. Even the shrinkage does not meet the 5s cold annual target while staging full raw files. The typed day/plan diagnostic and selective reads remain separate levers. Compression does not remove JSON extraction or establish query latency.

## Reproduction

Measurements ran on the existing dedicated porcupine-loadtest-bench-gen, low priority, one Arrow CPU thread and local temp files. The original year seed manifest resided on the generator; the frozen S3 inventory was filtered to source objects. Conditional GET matched each original ETag and object length. The hot project list came from active current_events in a PostgreSQL read-only snapshot. No S3 object or database was changed, no lock, reset, deploy or worker restart occurred. The first attempt selected all retained small event objects and found 724,272 physical rows; rejected as historical. The differing physical schema also prevented the initial small rewrite. The follow-up selected exactly 10 active files and retained internal columns.

Raw evidence and reproducibility scripts are under the neighboring workspace artifact directory **artifacts/parquet-size-2026-12-05/**: sample.jsonl, followup.jsonl, parquet-size-sample.py, parquet-size-followup.py and failed setup logs. These contain aggregate statistics, no raw row values or credentials. Prior reports: artifacts/query-reference-2026-12-05/REPORT.md (query-only reference), artifacts/query-heavy-2026-12-05/REPORT-pass-2.md (year seed and annual raw bytes). No heavy measurements ran on the Mac.

## Verification

- `GOMAXPROCS=2 go test ./internal/lake -run '^TestDirect(Parquet|CompactionParquet)|^TestDirectParquetStagingReservesBufferCapacity$' -short -count=1` passed. The new round-trip covers every event column, heads, deletion and compaction fields, exact codec/encoding and dictionary metadata, field IDs, nulls and min/max statistics. Mixed old Snappy and new ZSTD compaction preserves rows and row/snapshot IDs.
- `GOMAXPROCS=2 go test ./internal/lake -run '^TestDirectParquetRoundTrip$' -short -count=1` passed after adding a direct DuckDB read of the output, including extreme signed IDs, microsecond timestamps and UTF-8 JSON.
- Compilation-only `GOMAXPROCS=2 go test ./internal/lake -run '^$' -short`, `GOMAXPROCS=2 go vet ./internal/lake` and `git diff --check` passed. Full CI validation is on the draft PR; no heavy native suite ran on the Mac.
