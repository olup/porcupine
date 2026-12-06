# Import historical events

Install matching server and CLI releases before importing.

## Import a file or directory

Use an API-audience credential with `imports:write` and `events:write` on the destination project. Set `PORCUPINE_URL` and obtain a [service key](reference/service-keys.md), or use `porcupine login --admin` as an instance administrator. The default read-only CLI login does not permit imports.

Choose one format and run one command:

```sh
porcupine import --project PROJECT_ID --format native ./events.jsonl
porcupine import --project PROJECT_ID --format posthog ./posthog-export/
porcupine import --project PROJECT_ID --format segment ./segment-events.jsonl.gz
```

The command validates JSONL structure and required IDs and dates, computes a source manifest, creates or resumes a job, uploads independently compressed blocks, and submits the complete source. The server then processes the job in the background, including format conversion and semantic validation. Progress goes to stderr. The final JSON summary goes to stdout.

The default `--wait delivered` waits for analytical delivery. To return after the complete source is durably uploaded and queued, use `--wait uploaded`:

```sh
porcupine import --project PROJECT_ID --format posthog --wait uploaded ./posthog-export/
porcupine import status IMPORT_ID --project PROJECT_ID
porcupine import wait IMPORT_ID --project PROJECT_ID --until delivered --timeout 2h
```

After submission, processing continues if the CLI exits or disconnects. A wait timeout does not cancel the job. Uploaded bytes are not accepted events: an uploaded job may still report zero accepted rows. Keep the import ID to inspect progress or wait later.

An agent with local file access can run this command directly. No import script, hand-written manifest, or manually split upload chunks are required.

## Choose the format

| Format | One JSONL record |
| --- | --- |
| `native` | A Porcupine `track`, `pageview`, or `identify` message with `message_id` and the original `timestamp`. [Native contract](reference/native-event-contract.md) |
| `posthog` | One exported event with `uuid`, `event`, `distinct_id`, and `timestamp`. Persons files use PostHog's separate persons model. [Export formats](reference/posthog-import-format.md) |
| `segment` | One Segment `track`, `page`, or `identify` message with `messageId` and the original `timestamp`. HTTP batch envelopes and destination-specific warehouse transformations are not file records. |

Every event needs its original occurrence time and a stable producer ID. The import does not substitute today's time or generate a new ID on each run. The same authenticated logical source and producer ID deduplicate with live capture. Unbound native, Segment, and PostHog sources are separate namespaces. [Retry identity](reference/native-event-contract.md#ids-and-retry-semantics)

For custom data, convert each source row to the native format. A file can contain a backend event with no user:

```json
{"type":"track","message_id":"stock-movement-813","timestamp":"2020-01-02T03:04:05.123456789Z","name":"stock_updated","properties":{"product_id":"sku-42","quantity":3}}
```

Put business values in `properties` and capture metadata in `context`. If the source has no ID, generate one once and save it in the converted file. Do not regenerate IDs for retries or deduplicate repeated occurrences by hashing only their payload. CSV and JSON arrays need conversion to one JSON object per line before import.

## Arrange the files

A directory is scanned recursively for `.jsonl`, `.ndjson`, or `.json` files, optionally followed by `.gz`. Each selected file must contain JSONL, even when its extension is `.json`. Other extensions are skipped. Symbolic links and non-regular input files are rejected. Imports contain at most 4,096 files and each row can occupy at most 1 MiB.

The CLI reads each input twice: once to calculate the manifest, then to upload. Gzip input is decoded as a stream and reframed into independent gzip blocks of up to 8 MiB decoded bytes. The upload stays compressed. The CLI does not load the whole file into memory or create a second payload copy. These block checksums identify the reframed bytes; they are not the checksum of the original gzip container.

For PostHog exports, use an `events/` folder and a `persons/` folder. The server processes persons files first. Automatic detection also recognizes filenames starting with `persons.` or `persons-`. For differently named files, pass `--kind persons` or `--kind events` explicitly. A native or Segment job accepts only the events kind.

Keep the input files unchanged until upload completes. Resume verifies the format, file labels, block sizes, encoding, and checksums against the stored manifest. A submitted manifest is immutable. The server retains accepted records if processing later fails or is cancelled.

## Resume after interruption

Rerun the same command with the same files and credential. The stable manifest identifies the existing server job. The CLI lists registered blocks and uploads the missing ones, including when a previous response was lost. It may reread and decompress local input to reach a missing block. Use the same CLI codec version for resume; a version that cannot reproduce the original encoding must reject the resume.

You can also select the job explicitly:

```sh
porcupine import --project PROJECT_ID --format native --resume IMPORT_ID ./events.jsonl
porcupine import status IMPORT_ID --project PROJECT_ID
```

Uploading, submitting, or cancelling an existing job requires its creator or an instance administrator. A revoked credential cannot resume. An administrator can take responsibility for an existing job without changing its source or manifest.

Network errors and temporary server pressure trigger bounded retries. Redirects are rejected. If retries are exhausted, the command prints the import ID and exits with an error. Repeating the command preserves registered source blocks and accepted progress. An identical block retry returns its registered descriptor; different content for the same ordinal returns a conflict.

The worker processes bounded batches independently of HTTP upload blocks. It restores its durable cursor after a restart and yields between batches. Source storage, classification, and analytical delivery have separate checkpoints.

For unencrypted hosted catalogs with the supported direct-writer layout, the worker prepares historical rows and identity changes before taking the project write fence. It writes accepted events to time-partitioned, sorted ZSTD Parquet files and uploads the files under a bounded attempt ledger. If a logical write changed the analytical snapshot, the worker discards the preparation and retries from the durable cursor. It can retain prepared files after verified direct compaction when the schema and all affected file targets are unchanged. The fence covers validation, a claim of the uploaded files, catalog registration, and proof publication. The worker can also keep an exact temporary receipt index for an initially empty project while it installs every subsequent logical commit. If another writer advances the stream or the temporary index fails, the worker uses the authoritative DuckLake receipt lookup. Other catalog layouts use the existing analytical writer. Standalone imports still use the durable SQLite journal.

New hosted jobs freeze a larger source-range policy: at most 100,000 rows, 64 MiB decoded input, 64 distinct UTC event months, and bounded identity state and receipt evidence. A range containing source-bound digest UUIDs ordinarily stops sooner to fit the compact 8 MiB proof ceiling. Existing hosted jobs retain their original policy, including jobs created before v0.37.0. They resume from their stored manifest and committed cursor without reuploading registered source blocks. Standalone jobs retain the journal policy. Unsupported direct layouts and ranges exceeding native preparation capacity can use smaller ranges. The runner reserves IDs and resolves duplicates and identity effects in source order, then groups the bounded accepted projections by month. Two bounded encoders write sorted, ZSTD Parquet with compaction row groups to private scratch storage. The scratch files are disposable: a restart reconstructs the range from the sealed source and committed cursor. A versioned compact receipt proof retains the original row outcomes and IDs without storing event payloads in PostgreSQL.

The acceptance cut remains a contiguous source range, not an independent month commit. UUID ownership includes tombstones across the project, and later source rows can depend on earlier identity changes in another month. Installing the physical month outputs together preserves the source-order prefix, including cancellation and replay. A concurrent logical write still invalidates the prepared range. On bench F, the larger ranges accepted 11.2 million of a 30 million-row source in an hour after seal, or 3,110 events/s. This was 5.58 times the observed rate on an earlier v0.33.1-based build; the candidate used a newer main base, and no matched current-main control was run. Neither import completed, and the candidate did not meet the throughput target. See the [background jobs design](design/background-jobs.md#imports-as-jobs) for measurements and remaining work.

A cancelled, expired, or failed job is terminal. To upload the same source as a new job, choose an explicit idempotency key:

```sh
porcupine import ./export --project PROJECT_ID --format posthog --idempotency-key retry-2026-12-04 --wait uploaded
```

Rerunning with that key resumes the same replacement job; another key creates another job. `--idempotency-key` accepts 1–200 bytes, must not be blank, and cannot be combined with `--resume`. Without it, the CLI derives the key from the manifest. Stable producer IDs still deduplicate previously accepted events.

## Background authority and cancellation

Native machine keys are suitable for unattended jobs. Each new processing batch checks the key's current permissions, project binding, and revocation. Builtin interactive credentials retain their finite grant checks.

An external human JWT grants an explicit, job-specific execution delegation through `--execution-ttl`, capped at 24 hours. This authority can outlive the submitting access token, but cannot authorize another manifest or continue indefinitely. Expiry or revocation pauses new acceptance; already accepted rows remain. Use a fresh authorized credential to renew the exact job without uploading again:

```sh
porcupine import authorize IMPORT_ID --project PROJECT_ID --execution-ttl 24h
porcupine import cancel IMPORT_ID --project PROJECT_ID
```

A successful cancellation stops subsequent acceptance and retains earlier accepted records. Payload cleanup is tracked separately from job state. Incomplete and paused sources have a visible retention deadline, separate from execution authority expiry. See [deferred work authorization](reference/external-auth.md#native-machine-accounts-and-deferred-work).

## Check the result

The summary contains accepted and duplicate counts, invalid-row counts, and bounded diagnostic samples with file IDs and line numbers. It does not print event contents. CLI preflight errors identify the filename, line, and missing field.

An invalid row discovered by the server produces a completed-with-rejections result. Waiting for the result makes the CLI exit with an error after the summary. A command that waits only for upload cannot report classifications that have not happened yet. Correct the source and rerun. The changed file creates a new manifest; already accepted events deduplicate when their producer IDs and logical source remain unchanged. Accepted records are not rolled back automatically.

Historical identify messages can contribute explicit identity evidence. Their incremental traits are never replayed onto current profiles. PostHog persons files provide the supported profile snapshot format. Native and Segment do not yet have a separate person snapshot encoding. Inspect ignored and unresolved counts before relying on reconstructed identity.

Status separates `source` upload progress, durable `processing` progress, row `counts`, and `delivery`. Classified rows satisfy `rows = accepted + duplicates + ignored + invalid`; unresolved identity is a subset rather than an extra disjoint category. The current state and wait reason explain pauses for authority, capacity, storage, or delivery.

`delivery.ready: true` means classification is complete and its accepted events are available to analytics. In standalone mode the check covers all project events through the import's frozen acceptance cursor, including earlier pending work. Later live traffic does not extend it. Quarantined events produce an explicit failure instead of a false success. In hosted mode, acceptance is already durable in the analytical store and becomes visible in progress after proof publication. This confirms delivery, not that a future SQL call can never encounter a storage outage.

Imported events retain their original timestamps and are marked as history. They appear in ordinary analytics and on-demand exports. They do not trigger individual or batch webhooks, and automatic receipt-window S3 queries exclude them. Identity, corrections, and the project's normal privacy rules still apply.

For clients implementing their own uploader, see the [HTTP upload protocol](reference/posthog-import.md). The API remains the source of operation contracts used by the CLI.
