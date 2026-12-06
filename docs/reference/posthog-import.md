# Historical upload protocol

The import API accepts native, PostHog, and Segment JSONL through durable, independently encoded source blocks. Upload and submission store the source; a background worker classifies and accepts its rows. For file and directory imports with the CLI, see [Import event history](../imports.md).

## Manifest

`POST /api/v1/projects/{id}/imports` requires `imports:write` and `events:write` on the selected project, using an API-audience credential. The JSON body contains `manifest`, `idempotency_key`, and `execution_ttl_seconds`. The authorization operation accepts `execution_ttl_seconds` for renewal. Creation freezes the source manifest, authenticated source binding, batch policy, and execution authority. No analytical work happens in this request.

A source manifest contains a framing version, codec identifier, format, and ordered file summaries. Each summary contains:

| Field | Meaning |
| --- | --- |
| `path` | Clean relative file label, never a server filesystem path. |
| `kind` | `events`, or `persons` for PostHog only. |
| `encoded_bytes` | Sum of encoded block lengths. |
| `decoded_bytes` | Length of the original JSONL byte stream. |
| `block_count` | Number of independent source blocks; zero for an empty file. |
| `blocks_sha256` | SHA-256 of the canonical ordered block descriptors. |

`format` selects `native`, `posthog`, or `segment`. Persons files precede events; files of the same kind sort by UTF-8 path bytes. Reject absolute paths, traversal, backslashes, and duplicate labels. Unicode labels are not normalized. Jobs contain at most 4,096 files, 65,536 blocks, and 512 GiB of decoded data, subject to available source capacity.

The idempotency key is scoped to its project and creator. Reusing it with a different manifest returns `409`. An administrator taking responsibility for an existing job cannot change its frozen format or logical source. Project scope comes from authenticated credentials and the authorized path, never event payloads.

## Operations

Prefix each path with `/api/v1/projects/{id}`. Every operation checks both import permissions and project scope. Writes to an existing job additionally require its creator or an instance administrator.

| Operation ID | Request | Result |
| --- | --- | --- |
| `create-import` | `POST /imports` | `201`: create or recover the frozen manifest and source reservation. |
| `put-import-block` | `PUT /imports/{import_id}/files/{file_id}/blocks/{ordinal}` | `200`: return the descriptor after immutable storage, verification, and metadata registration. |
| `list-import-blocks` | `GET /imports/{import_id}/files/{file_id}/blocks?after=...` | Bounded ordered descriptor page for upload resume. |
| `submit-import` | `POST /imports/{import_id}/submit` | `202`: verify the complete ordered manifest and enqueue processing durably. |
| `list-imports` | `GET /imports` | Bounded progress summaries. |
| `get-import` | `GET /imports/{import_id}` | Source and classification progress, safe row samples, authority, cleanup, and delivery status. |
| `authorize-import` | `POST /imports/{import_id}/authorize` | Renew finite execution authority for this exact manifest. |
| `cancel-import` | `DELETE /imports/{import_id}` | Stop subsequent acceptance; retain previous acceptance and track cleanup. |

Control and status operations are exposed through MCP, where fresh credentials must have the MCP audience. HTTP requires the API audience; the two audiences are not interchangeable. The binary block PUT is HTTP-only. The standalone CLI handles local files, framing, upload resume, submission, and waiting.

## Source blocks

A block descriptor binds its zero-based `ordinal`, `encoding` (`gzip` or `identity`), encoded and decoded byte lengths, and the SHA-256 of each byte representation. Send the encoded body with `Content-Type: application/octet-stream` and exactly one occurrence of each header:

```text
X-Import-Encoding: gzip
X-Import-Encoded-Bytes: ENCODED_LENGTH
X-Import-Decoded-Bytes: DECODED_LENGTH
X-Import-Encoded-SHA256: LOWERCASE_SHA256
X-Import-Decoded-SHA256: LOWERCASE_SHA256
```

Gzip is source metadata, not HTTP `Content-Encoding`. Each gzip block contains exactly one member, with no trailing member or garbage. All non-final blocks decode to exactly 8 MiB; the final block is at most 8 MiB. The encoded body limit is 9 MiB. A row can span blocks, with a maximum supported row size of 1 MiB. Identity encoding requires equal encoded and decoded lengths and hashes.

The server checks encoded length/hash, gzip integrity, decoded length/hash, and the expansion bound before registering progress. It does not parse JSON during PUT. A successful response means durable source registration, not event acceptance. A failed PUT cannot advance uploaded counters. Registered blocks are immutable; an exact retry returns the original descriptor, and a differing descriptor or body conflicts or fails validation. Uploads may arrive in any order.

Submission verifies every ordinal, declared total, and ordered descriptor digest. Missing or mismatched blocks cannot become runnable. An empty file has no blocks. The submitted source cannot be modified.

## Canonical hashes and gzip codecs

Canonical hashing uses binary length-prefixed values rather than JSON serialization. Integers are unsigned 64-bit big-endian after rejecting negatives and overflow. Strings are UTF-8 bytes preceded by their byte length, encoded with the same integer rule. Hashes are lowercase 64-character hexadecimal ASCII.

A block descriptor serializes, in order: ordinal, encoding, encoded bytes, decoded bytes, encoded SHA-256, decoded SHA-256. A file block digest hashes the length-prefixed string `porcupine-import-blocks-v1`, the block count, then the ordered descriptors.

A source manifest hashes the length-prefixed string `porcupine-import-source-v1`, framing version, codec, format, file count, then each ordered file's path, kind, encoded bytes, decoded bytes, block count, and block digest. The server additionally binds the credential-derived source ID before manifest bytes when identifying the job request. These hashes do not claim to identify the original gzip container.

The CLI codec is `gzip-go1.26.11-best-speed-v1`: Go's pinned BestSpeed encoder, zero modification time, empty name/comment/extra fields, OS byte 255, and one independent member per decoded block. Resume must reproduce the same encoded bytes. A CLI that cannot reproduce a stored codec rejects resume. Other clients can use another named gzip codec with their own immutable descriptors; they must follow the same canonical hash and single-member rules. Interoperability vectors live in the repository's `testdata/import-protocol/` directory.

## Processing, authority, and recovery

Submission queues server-owned work. The uploader can disconnect immediately afterward. One bounded batch may cross source blocks or end inside one; upload block boundaries do not dictate analytical transaction boundaries. Hosted version-3 jobs process a contiguous window of one or more bounded parser subranges. A window can classify up to the configured row ceiling, without crossing a file boundary. Its period files, identity changes, row receipt references, and cursor commit together. Only the committed window can advance progress. The runner restores the published decoded cursor and a bounded parser checkpoint after restart. An interrupted native commit is reconciled from its immutable proof before any new acceptance.

Native machine authority is checked again for each new batch, including revocation and project binding. External human credentials grant explicit finite authority for the exact job and manifest, capped at 24 hours. Authority expiry pauses further acceptance without discarding the cursor. A fresh authorized request can renew it. The delegation is separate from the submitting JWT's expiry and from source retention. See [deferred work authorization](external-auth.md#native-machine-accounts-and-deferred-work).

A batch admitted before revocation may finish; no subsequent batch can start under revoked authority. Cancellation obtains the project acceptance boundary before responding, so successful cancellation guarantees no subsequent acceptance. Publishing an already committed proof continues even when execution authority expires. Previous accepted data is never rolled back by cancellation.

## Progress and delivery

Status distinguishes these durable stages:

| Field | Meaning |
| --- | --- |
| `source` | Registered blocks and encoded bytes, declared totals, and upload completion. |
| `processing` | Published decoded cursor and classified rows; transient parse progress is not authoritative. |
| `counts` | Accepted, duplicate, ignored, invalid, and unresolved rows. |
| `delivery` | Readiness and pending/quarantined work through the frozen acceptance cursor. |
| `state`, `wait_reason` | Uploading, queued, processing, paused, or terminal state, plus the reason work is waiting. |
| `cleanup_state` | Payload purge progress, independent of execution state. |

Classified rows satisfy `rows = accepted + duplicates + ignored + invalid`. Unresolved identity is a subset, not an additional disjoint class. Diagnostic samples contain safe file/line information, never event contents.

Standalone acceptance occurs only after the bounded SQLite queue transaction commits. `delivery.ready` waits for analytical delivery of all project work through the import's frozen cursor, including earlier pending work. Later live traffic does not extend the cut. Hosted acceptance is durable in the analytical store at native commit and reported after proof publication. Source storage alone satisfies neither acceptance guarantee.

Successful delivery, cancellation, failure, and retention expiry schedule source cleanup. Sources or parser checkpoints still required by proof publication, journal delivery, or restore holds cannot be purged yet. Audit metadata and terminal counts remain after physical cleanup. Hosted version-3 receipt pages remain available for the lifetime of the native proof, independently of source and parser cleanup.

## Historical semantics

Native and Segment records pass through the same historical acceptance rules as PostHog events. They require stable producer IDs and original timestamps. Explicit historical identity evidence cannot replace live-owned profiles or conflicting links. Incremental trait updates are not replayed as current state. PostHog persons snapshots use their separate ownership and version checks. [PostHog row semantics](posthog-import-format.md)

The configured analytical store determines where imported data is written: local DuckLake files or [analytical S3](ducklake-s3.md). Imports do not enqueue webhooks or enter automatic receipt-window S3 pipelines.
