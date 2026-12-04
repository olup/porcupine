# Durable asynchronous imports

Status: proposed implementation plan, not a released API. Baseline: `bab50d27c4070a283234c4894f46be37cd2fb155` (v0.30.1). This replaces the existing upload protocol; there is no compatibility endpoint, opt-in mode, or second importer.

## Caller contract first

```sh
porcupine import ./askmona-monthly --project PROJECT --format posthog --wait uploaded
# Uploaded and queued. Import JOB; accepted=0 may be entirely normal.
# The process may now exit. Processing continues on the server.

porcupine import status JOB --project PROJECT
porcupine import wait JOB --project PROJECT --until delivered --timeout 2h
porcupine import ./askmona-monthly --project PROJECT --format posthog --resume JOB --wait uploaded
porcupine import cancel JOB --project PROJECT
porcupine import authorize JOB --project PROJECT --execution-ttl 24h
```

Default `--wait delivered` preserves the useful single-command workflow, but `--wait uploaded` explicitly waits only for durable source registration and job submission. Remove `--no-wait`, whose old meaning was durable event acceptance. A wait timeout or disconnected client does not cancel the job. CLI output and exit messages must name the stage reached; never print “accepted” for bytes merely uploaded. Invalid rows produce bounded safe samples and a completed-with-rejections result; unresolved identity has its existing distinct count and semantics.

The CLI keeps `.jsonl`, `.ndjson` and `.gz` inputs and remains CGO-free. It reads a gzip input through Go's gzip reader, divides the decoded byte stream into independently encoded gzip blocks, and uploads compressed blocks. It does not send the 54.57 GB decoded stream over HTTP and does not create another local payload copy. Reframing requires bounded CPU and memory; it does not preserve the original gzip container bytes. File contents, original event timestamps and producer UUIDs are preserved. Ordinary JSONL uses the same protocol; `identity` encoding is also valid for API callers.

All endpoints are registered with Huma, stable operation IDs, and `imports:write` plus `events:write` project authorization. Control and status operations are available through MCP; only the binary block operation is HTTP-only. Regenerate the offline OpenAPI snapshot and CLI catalog with `make cli-generate` and commit both.

| Method and suffix under `/api/v1/projects/{id}/imports` | Operation ID | Result |
| --- | --- | --- |
| `POST /` | `create-import` | 201: frozen project/source/format, ordered file summaries, manifest digest, execution authority and resource reservation; no analytical work |
| `PUT /{job}/files/{file}/blocks/{ordinal}` | `put-import-block` | 200: exact block descriptor durably registered after immutable storage and checksum verification |
| `GET /{job}/files/{file}/blocks?after=...` | `list-import-blocks` | bounded ordered descriptor page, for upload resume |
| `POST /{job}/submit` | `submit-import` | 202: all required blocks present and ordered manifest verified; durable runnable job |
| `GET /`, `GET /{job}` | `list-imports`, `get-import` | bounded progress summaries, authority expiry, current wait reason, retry time, cleanup status |
| `POST /{job}/authorize` | `authorize-import` | 200: fresh bounded execution authority for this exact manifest |
| `DELETE /{job}` | `cancel-import` | 200: no new acceptance after the cancellation cut; previous acceptance retained; cleanup tracked separately |

Creation contains file labels, kind, encoded and decoded byte totals, block count and the SHA-256 of each file's canonical ordered block descriptors. A job digest binds format, source, ordered files and framing version. Scope comes exclusively from authenticated credentials and the authorized path, never event payloads. Person files precede event files, then stable file-label order. Uploads may arrive in any order; processing cannot reorder identity history.

A block descriptor binds ordinal, encoding (`gzip` or `identity`), encoded bytes/SHA-256 and decoded bytes/SHA-256. PUT headers carry these values; the exact public spellings and canonical manifest serialization live in `internal/importer`, with cross-language test vectors. All non-final blocks decode to exactly 8 MiB; the final block is shorter. Empty files have zero blocks. Rows may span blocks. There is no 4096-block assumption: the 4096 limit remains a file-count limit. Job block metadata is separately capped (initial hard maximum 65,536 blocks, 512 GiB decoded), paginated, and accounted against source capacity.

PUT verifies encoded length/hash and gzip integrity plus decoded length/hash with a bounded streaming decoder, but does not parse JSON or execute identity semantics. It rejects trailing garbage and extra gzip members: one independent member per block. A compressed body cap of 9 MiB accommodates incompressible 8 MiB source blocks; decompression must stop and reject at 8 MiB + 1 byte regardless of declared lengths. `identity` must have identical encoded and decoded sizes/digests. Exact ordinal retries return the original durable descriptor; any differing field is 409. Submitted sources are immutable.

Submission hashes the ordered descriptors, verifies all ordinal ranges and declared totals, and transitions `uploading -> queued` in one metadata transaction with its recovery enqueue. Missing/mismatched blocks never become runnable. No whole-file decode is needed during submission: the manifest identifies the exact concatenated decoded blocks by their individual verified cryptographic digests. Source metadata never claims to be the SHA-256 of the original compressed file. CLI preflight uses one pass to compute these deterministic descriptors and validate input, then a second streaming pass to regenerate/upload; gzip headers must be deterministic and the framing version fixed. On reconnect the CLI may reread/decompress local input to the missing block; the server's restart work is bounded independently. A metadata-only sidecar may accelerate local resume, but no source bytes or credentials are stored in it.

### Observable progress

Do not overload `offset_bytes`. Return these separate fields, per file and aggregated where meaningful:

- `source.uploaded_blocks`, `source.uploaded_encoded_bytes`, `source.total_encoded_bytes`, `source.complete`: only immutable bytes registered in the metadata store count. `submitted_at` marks the runnable manifest.
- `processing.decoded_bytes`, `processing.rows`, `processing.complete`: durable classification cursor published with event outcomes. In-memory parse progress is never authoritative. Explicit `verified` source counters may be included but are not event processing.
- `counts.accepted`, `duplicates`, `ignored`, `invalid`, `unresolved`: current historical semantics; `unresolved` is a subset, not an additional disjoint class. Enforce `rows = accepted + duplicates + ignored + invalid`.
- `delivery.ready`, `delivery.pending_through_cursor`, `delivery.quarantined_through_cursor`: preserve the existing standalone watermark guarantee, including prior undelivered project work through the frozen import acceptance cursor. Do not invent an exact imported-events-delivered count from a project-wide watermark. Hosted readiness is true once all classified acceptance has been published; later live traffic never extends either completion cut.
- `state`: `uploading`, `queued`, `processing`, `paused`, `completed`, `cancelled`, `failed`, `expired`; `wait_reason` distinguishes authority, capacity, transient storage and delivery. A completed classification phase can still have pending standalone delivery. `cleanup_state` is independent of execution state.

Hosted accepted events are already durable in the analytical store at native commit; counts become public after proof publication. Standalone accepted events are durable only after the bounded SQLite queue transaction commits; delivery becomes ready only after its analytical drain. Neither profile treats source storage as event acceptance. Historical imports continue to produce no live pipeline output.

## Alternatives and decision

1. **Opaque original file upload followed by background parsing.** This is the smallest HTTP change and transfers the existing gzip bytes unchanged. But arbitrary gzip offsets are not restartable decoder states. A worker restart either decompresses from file start or needs a new indexing/normalization subsystem and a second durable copy. Worse, keeping `ParseChunk` and native commit at 256 KiB leaves at least 208,161 byte-limited analytical commits for this source. Merely moving the loop into a goroutine fails the measured objective. Rejected.
2. **Independently compressed source blocks, server-owned native batches.** A sealed source manifest is the durable queue input. HTTP source storage and native publication are separate; an 8 MiB gzip block can be reopened independently, and batches may cross blocks or end inside one. Existing parser checkpoints, recovery coordinator, proof publication and journal admission remain the acceptance machinery. Selected: one source framing rule removes unbounded gzip replay and avoids a server normalization phase, broker or new service.
3. **Direct client-generated Parquet/native bulk loading.** Potentially high throughput, but it moves canonicalization and historical identity semantics into clients and requires a separate deduplication/replay protocol. It is not the smallest coherent change and would make untrusted client decisions authoritative. Rejected.

The wire block is a storage/retry unit, not an analytical transaction boundary. Native batches are bounded by decoded bytes, completed/classified rows and retained representation budget, with a deterministic policy frozen when the job is created. Initial candidate: 16 MiB decoded, 8,192 classified rows, 128 MiB accounted retained data, one native import batch in flight per process. Benchmark 8/16/32 MiB before selecting the shipped default. Do not retain the old 256 KiB or 1,000-row cap under a renamed constant.

## Existing boundaries to reuse

At this baseline `withHostedImport` acquires coordinator/activity/recovery ownership before even reading or writing status. `uploadImportChunkHeld` parses the HTTP body and calls `commitHostedImportChunk`; `offset_bytes` is therefore an accepted analytical cursor. `CommitImportChunk` atomically commits canonical records, identity, usage and an immutable proof; `checkpointHostedImport` publishes that proof into PostgreSQL. The proof's exact original outcomes must win over reclassification on retry. `hosted_recovery.go` already supplies durable project polling, generation-based wakeups, retry deadlines, incarnation recovery and fenced project sessions. `commitImportHeld` already prepares an explicit no-output stream; do not attach imported history to live destination plans.

Creation, status, source PUT and manifest submission stop acquiring the analytical project writer. They use short control transactions plus lifecycle activity tickets for external object writes. The background runner acquires the existing coordinator only for one bounded processing quantum, calls recovery before selecting the next cursor, and releases it between quanta. Native proof recovery always runs before new work, including on an authorization pause: replaying already committed acceptance is bookkeeping, not a new grant of event authority.

Fresh project initialization (issue #242) belongs to that background writer path: after proving the control project/tenant are active under the existing lifecycle ticket and acquired coordinator, call idempotent `InitializeHostedProject`, then derive the fence, advance it, reconcile and create the no-output stream. Do not require `LookupHostedProjectExisting` to succeed before initialization. No synthetic event, pipeline or default destination is created. Two concurrent first imports/live writes must converge on one catalog/stream; deletion must win through its existing seal/fence.

Source ownership cannot depend on a pre-existing analytical stream: uploads precede catalog initialization. Bind source prefixes to immutable project identity plus job identity and an explicitly allocated upload generation. Retain the namespace in cleanup metadata before the first object PUT. Native parser checkpoints remain bound to the initialized analytical stream.

## Modules and signatures

The exact worker-start contracts are frozen in [async-import-contracts.md](async-import-contracts.md); that handoff supersedes the illustrative signatures below where they differ. These are implementation contracts, not a request for speculative public interfaces. Reuse concrete existing owners. Only source storage needs a provider boundary because both local durable files and S3 are required.

```go
// internal/importer: pure Go, shared deterministic framing and parser rules.
type SourceEncoding string
const SourceIdentity SourceEncoding = "identity"
const SourceGzip SourceEncoding = "gzip"
type SourceBlock struct {
    Ordinal int64
    Encoding SourceEncoding
    EncodedBytes, DecodedBytes int64
    EncodedSHA256, DecodedSHA256 string
}
type BatchPolicy struct {
    Version int
    MaxDecodedBytes int64
    MaxRows, MaxIdentityRows, MaxIdentityIDs int
    MaxRetainedBytes int64
}
type SourceCursor struct { Block, DecodedOffset int64 }
type Batch struct {
    Start, End SourceCursor
    StartBytes, EndBytes int64 // logical decoded file offsets
    State ChunkState          // bounded tail/discarding + line position
    Rows []Row
    Positions []int64
    Failures []RowFailure
    Samples []ImportRowSample
    DecodedSHA256 string       // exact decoded range consumed
    Final bool
}
func BuildBatch(context.Context, io.Reader, ChunkState, BatchPolicy) (Batch, error)
// BuildBatch stops at its budget and returns a resumable cursor, not ErrChunkRows.
// A pending partial row is <= 1 MiB; overlong rows enter discarding state.

// internal/importsource: narrow storage boundary, no event or auth decisions.
type Scope struct { ProjectID, JobID, Generation string }
type ObjectRef struct { Key, VersionID, SHA256 string; Bytes int64 }
type Store interface {
    PutImmutable(context.Context, Scope, SourceBlock, io.Reader) (ObjectRef, error)
    Open(context.Context, Scope, ObjectRef) (io.ReadCloser, error)
    Inventory(context.Context, Scope, string) (Page, error)
    Delete(context.Context, Scope, ObjectRef) error
}
// Page includes a bounded continuation and any unfinished provider upload IDs.
// Separate concrete local and S3 adapters; no arbitrary caller-selected URLs.

// internal/porcupine: API, metadata, authority, runner, acceptance orchestration.
func (m *importManager) putSourceBlock(ctx context.Context, req PutImportBlockInput) (ImportJob, error)
func (m *importManager) submit(ctx context.Context, project, job string) (ImportJob, error)
func (m *importManager) runQuantum(ctx context.Context, project string) (more bool, err error)
func (m *importManager) authorizeExecution(ctx context.Context, job StoredImportJob) (ExecutionLease, error)
func (m *importManager) commitJournalBatch(ctx context.Context, job StoredImportJob, batch importer.Batch) error
func (m *importManager) commitHostedBatch(ctx context.Context, held heldImportProject, job StoredImportJob, batch importer.Batch) error
```

`StoredImportJob` freezes actor identity, tenant, project, bound source, format, manifest hash, framing/batch policy versions, expiration, generation and selected source-store identity. `ExecutionLease` is an internal authority check result, never a new bearer token. Source progress is a descriptor table; processing cursor, checkpoint ref, counts and delivery cursor are independent fields.

The native key can retain the current `ImportChunkKey` logical decoded start/end/phase identity internally (or rename it consistently to `ImportBatchKey`). It must not include request time, worker, compressed PUT boundary, memory pressure or reserved event IDs. Use the existing exact decoded-range SHA-256, frozen manifest hash, parser checkpoint hash and predecessor in the input fingerprint. Versioned batch policy fixes deterministic boundaries; memory exhaustion pauses/retries the same intent instead of silently choosing a different split after reserving IDs. No rows from a later file enter the same transaction.

The `internal/lake` change widens and independently names native batch validation bounds and keeps the existing `CommitImportChunk`/proof protocol. Incorporate heads prefetch commit `6a1f5d55dd901fdc39e31b216c8288370fa203f6` after its owner confirms integration. Prefetch existing UUID heads once per batch; maintain the accepted-in-this-batch map. Preserve sequential historical reducer execution, person source/version ownership, live profile protection, explicit links, deletions and resurrection barriers. Do not assume source-wide absence of identity controls as an API rule. AskMona's absence of identity controls is benchmark input, not a bypass.

### Historical identity batching is part of the change

The existing path is **not** already grouped: `loadNativeHistoricalState` issues three SELECTs per state ID, `applyNativeHistoricalDecision` deletes/inserts each profile and inserts each link immediately, and `saveNativeImportedPerson` deletes/inserts each person immediately (`internal/lake/import_commit.go:416`, `:442`, `:449`). Increasing the event batch alone would preserve this per-row native work for persons and explicit identity controls. Fix it in the native batching unit, not as optional follow-up.

Use the existing `live_identity.go` bulk-read/set-based-write pattern, with a separate historical overlay that retains historical ownership semantics:

```go
// internal/lake/import_identity.go; used only inside the native transaction.
type historicalBatchState struct {
    values map[string]importer.HistoricalIdentityState
    dirtyProfiles, dirtyPersons, newLinks map[string]struct{}
}
func loadHistoricalBatchState(ctx context.Context, tx *sql.Tx, ids []string) (*historicalBatchState, error)
func (s *historicalBatchState) State(target, anonymous string) importer.HistoricalState
func (s *historicalBatchState) Apply(e event.Event, decision importer.HistoricalDecision) (event.Event, error)
func (s *historicalBatchState) Write(ctx context.Context, tx *sql.Tx) error
```

First bulk-prefetch heads and determine the bounded set of explicit `HistoricalStateIDs` needed by potentially new candidates. Bulk-load person ownership, profiles and links with three set-oriented queries (`SEMI JOIN UNNEST` already used by the live adapter). Missing keys have explicit empty state. Iterate candidates in original order: duplicate checks precede reduction; `ReduceHistorical` reads the overlay containing all earlier decisions; assign the reserved event ID; apply the decision to the overlay immediately; serialize that row's identity snapshot with its exact profile/link versions **before** a later row changes them. Keep immutable per-event snapshots in canonical events, while overlay final state holds only the latest value per dirty key. An ignored deletion with `decision.Person` still updates its tombstone with profile version zero; it cannot disappear just because no event was accepted. Same-target repeated persons, anonymous-to-target links and source ownership changes must see previous in-batch decisions.

At the end, batch-delete only replaced profile/person keys and insert each dirty final profile/person exactly once; append only newly created links in one set-oriented write (or bounded appender writes). Existing links are not overwritten. Use bound arrays/appender APIs rather than constructing interpolated SQL. Flush the overlay, canonical events, heads, usage and proof in the **same transaction**. Failure at any point rolls all of them back. The proof still retains every row outcome and its original IDs, versions, timestamps and counts; replay returns it before loading current identity state. Number of identity SQL statements/file-producing insert operations scales with tables and bounded batches, not rows. This preserves current query-visible end state without conflating intermediate event snapshots with final profile state.

A deterministic identity budget complements the event-byte limit: initial candidate caps are 1,024 rows requiring historical state and 2,048 distinct state IDs per batch. These caps apply only to persons/valid explicit identify evidence, not ordinary event rows or unresolved control rows with no state IDs. Existing accepted traits are bounded to 32 KiB and 128 keys (`ingest.MaxTraitsBytes`/`MaxTraitKeys`, enforced by both identity evaluation and person parsing): 2,048 raw profiles are at most 64 MiB, and at most 1,024 new profile snapshots add about 32 MiB before representation overhead. Validate stored trait bounds while loading; malformed oversized persisted state fails explicitly rather than causing unbounded allocation. Account these buffers within the retained budget and measure overhead. Do not decode all profile traits into maps simultaneously; reduction needs only the current row's target/anonymous traits. No adaptive batch-size controller is introduced. If measurement requires smaller fixed limits, change the job policy before release.

Differential tests compare the old sequential reducer/storage result (test reference only) with the overlay across repeated targets, ignored tombstones, earlier/later person versions, conflicting sources, live-owned profiles, anonymous links, duplicate UUIDs and rollback after each flush. Compare every canonical identity snapshot and uint64 version, not just final row counts. Benchmarks must include many persons, repeated identity updates and maximal traits, and record SQL statement/native file counts; the event-only 1,000-row prefetch gain does not establish identity throughput.

## Durable state transitions and failures

**Upload:** authenticate and reserve exact quota/ordinal intent in a short metadata transaction; retain a generation-bound write ticket. Stream/validate a bounded body, then write the immutable object. Reopen or checksum-verify the provider's recorded ref where its contract requires it. A second transaction rechecks actor authority, job state, project/tenant lifecycle and generation and atomically registers the ref plus byte counters. HTTP success follows that commit. Object PUT success followed by metadata failure leaves a tracked orphan, never uploaded progress. Exact retries resolve the same content address. Cancellation/expiry cannot race a late PUT into a resurrected job.

**Processing:** select a runnable job fairly; acquire the existing project session and lifecycle activity ticket, initialize if necessary, reconcile all earlier native proofs, re-read cursor/authority and parse a bounded range from immutable blocks. Reopen the current block and skip at most 8 MiB to restore a decoded position. Restore the existing <=1 MiB parser tail/discarding state from the private checkpoint object. Verify the referenced source block on every read; corrupt/missing source produces an explicit failure or retriable storage status, never a skipped range. Stage the next immutable parser checkpoint, reserve stable event IDs and validate the predecessor, then invoke the existing native transaction. The exact proof publishes file cursor, counts, samples, usage and delivery cut in PostgreSQL. Publication failure is replayed; it never reparses already committed outcomes as fresh events. One quantum processes one batch and yields to recovery/live work/other projects; if more work remains, keep or increment the durable recovery generation so the existing conditional dequeue cannot drop it.

**Standalone:** the same source protocol and batch builder run from a startup-scanned durable queue. Reuse `commitImportChunk`'s receipt admission, savepoints, `AcceptHistoricalTx`, usage and delivery wakeup in a SQLite transaction, with source and accepted cursors separated. Queue-full stops before cursor advancement and retries after drain. Configure deterministic journal batch bounds compatible with its queue capacity; reject invalid server configuration if a maximum legal row cannot fit. A source receipt never bypasses the SQLite acceptance guarantee. This is the integrated no-S3 implementation, not a hosted-only feature.

**Local source durability:** private directory below the configured durable data directory; stream into a bounded temporary file, verify, fsync, atomic no-replace rename into the content-addressed owned namespace, fsync the parent, then register in SQLite. Never use `/tmp` as acknowledged source storage. Source bytes are not loaded into SQLite; only manifests, ownership, counters and refs are. Open paths are constructed from validated owner IDs/digests, not user file labels; refuse symlinks. Partial files and orphan final objects are inventoried and reaped through the same job cleanup state machine.

**Replacement contract:** select exactly one source store (`local` or `s3`) at startup; selecting S3 disables local source storage. Hosted mode requires shared S3. Document durable immutable PUT, cryptographic verification, stable version refs, scoped listing/deletion, retry idempotency, interruption and orphan inventory requirements in `docs/design/control-plane-contracts.md`. An S3-compatible external implementation replaces storage through this contract; it does not replace auth, parsing, proof publication or the job scheduler. Never copy payloads, partial rows, gzip/hash buffers or exception bodies into PostgreSQL. Import metadata does not become an event broker.

## Background authority

Native machine keys remain the simplest unattended credential. Persist their key ID, never the secret. Re-read revocation, actual permissions, project binding and tenant state immediately before every new admission; do not cache authority for the entire job. Existing builtin interactive credentials must also use `currentAuthority`/their grant checks, not just a raw `access_keys` lookup that ignores their finite grant. Revocation or permissions reduction pauses future work with `wait_reason=authorization`; publishing an already committed proof continues.

External human JWTs need an explicit finite job delegation. At create/authorize, require a freshly verified API-audience token with both permissions and exact project/tenant ownership. Accept an explicit `execution_ttl` (CLI sends its chosen value), capped at 24 hours by server policy. Persist only the stable principal ID, issuer/config identity, tenant, exact project/job/manifest, two allowed operations, issuance time, hard expiry, revision and revocation time. This is a bounded authorization to finish this immutable job; it is not storage of the JWT, an indefinite human account, a general service key or permission for later manifests. Authority may outlive that submitting access token only because the explicit job delegation was granted. Document that distinction prominently.

Each batch checks delegation expiry/revocation, issuer still configured, tenant active and current project ownership. A refresh requires a new JWT for the same stable principal/issuer/tenant or an already authorized administrator explicitly taking responsibility; scope can only narrow to the exact original manifest. Delegation cannot authorize new files. Expiry pauses the job and leaves its durable cursor until source retention expires; a human can refresh without reupload. Issuer-side permission revocation is not magically discoverable from an expired JWT: integrations revoke/cancel the job through the authenticated API; otherwise the hard TTL bounds authority. Do not claim online introspection that does not exist.

The acceptance cut must be specified and tested. A batch that has obtained its current execution admission may finish as in-flight work; no later batch may start after key/delegation revocation. Import cancellation is stronger: acquire the existing project session, reconcile admitted work, record terminal state and release; its successful response guarantees no subsequent acceptance. Project/tenant deletion uses the existing admission fence and waits for/drains activity tickets before sealing. Test expiry/revocation during source reads and before native commit; recheck after parsing. Do not hold an authority cache or a database transaction open throughout uploading.

## Cleanup, cancellation and retention

Reserve source capacity in encoded bytes plus a bounded metadata allowance at create; enforce declared decoded capacity separately to bound expansion/work. Creation rejects manifests exceeding configured project/tenant/global capacity. Defaults must accommodate the authorized 9.47 GB compressed, 54.57 GB decoded source; document that reservation size and do not silently use a 128 MiB live-pipeline artifact cap. Two active uploads maximum per process, one processing batch, at most four active jobs remain reasonable initial admission caps; hosted quotas are enforced across workers in control transactions.

Default incomplete/paused source retention: seven days, with an explicit visible `expires_at`; execution TTL is a different field. Cancellation, permanent failure, expiry and successful delivery enqueue payload cleanup. Successful processing alone cannot purge source/checkpoints still required by unpublished proofs, journal delivery recovery or a restore hold. Keep audit metadata, manifest digest, terminal counters and final delivery receipt; purge payload blocks and parser checkpoints once proof publication/acknowledgement and relevant recovery holds permit. Terminal status and physical purge status are separate. A failed PUT's tracked orphan can be reaped without losing a successful retry.

Use a durable upload-intent row before external PUT, existing incarnation/activity deadlines, and two-phase orphan retirement: fence new writes, wait for the bounded in-flight ticket, list exact owned keys/versions/unfinished uploads, delete, then rescan after the provider's completion window. Keep a cleanup tombstone until this late-write window has closed. Namespace listing must recover objects created after PUT but before metadata registration; deleting only registered refs is insufficient. Coordinate with existing managed-artifact/restore holds. Project/tenant deletion inventories source prefixes even when no native catalog was initialized; it also inventories native parser checkpoint prefixes after initialization. Never derive cleanup ownership from caller-supplied paths. Two projects must have disjoint namespaces, counters, quotas, tickets and deletion receipts.

## Schema ownership and deployment

At this baseline the next core steps are journal **14**, local control **15** if local-control-owned authority metadata is needed, and shared PostgreSQL control **34**. Append numbered SQL files through `internal/porcupine/schema_migrations.go`; validate actual next numbers at integration. Journal owns standalone job/file/block/progress metadata and its atomic acceptance cursor. Local control owns credentials, not standalone event acceptance. PostgreSQL control owns hosted job/file/block/progress/authority/source-capacity/write-intent/cleanup metadata. Co-locate job-scoped delegation with its job store, so no local-control migration is required unless implementation finds an existing ownership reason. Do not edit `journal_schema.sql`, `hosted_import_schema.sql`, any released migration, or introduce DDL in startup handlers.

Replace/rebuild the existing import tables through those appended steps to separate upload descriptors, source state and analytical cursor and remove old parser/upload column conflation. Tables need foreign-key project/job ownership, unique `(job,file,ordinal)`, nonnegative bounds, manifest immutability, authority expiry and runnable/cleanup indexes. Source registration and quota release must be transactional and idempotent. Include `import_source_writes`/equivalent durable intent ownership so an unregistered S3 object remains collectible.

No native catalog/registry schema change is necessary merely to increase bounds and reuse the existing decoded-range proof/checkpoint layout. If implementation changes persisted native proof or file-head representation, its owner must append a numbered migration in `internal/lake/hosted_catalog_migrations.go` and/or `native_registry_migrations.go` (and the SQLite registry owner where applicable), with initialization-versus-steps tests. Do not hide a format change in a JSON decoder default. Existing event data, heads, person state and common usage must survive.

Cutover is coordinated, not rolling dual-protocol support: stop new old-protocol imports, drain existing native proof publication/recovery, terminate any remaining old uploading jobs with a clear reupload-required terminal status, then stop old writers, migrate and deploy server plus CLI. Preserve old accepted events and final import metadata/cleanup ownership through explicit SQL migration; do not wipe catalogs or unrelated projects. No old job with missing source objects is made runnable. Retained old proofs remain valid evidence; widening validation bounds does not invalidate their smaller ranges. Test migration from the actual v0.30.1 stores containing both completed and partially accepted imports. API documentation describes only the new contract when it ships.

## Resource and throughput evidence required

The pilot had 1,367 events and 8.39 MB decoded, roughly 32–33 native commits at about 1.607 seconds per 256 KiB. The exact full source is **54,567,900,347 decoded bytes**: aggregate byte-count lower bounds (ceil(total / batch limit)) are **208,161 at 256 KiB; 6,506 at 8 MiB; 3,253 at 16 MiB; 1,627 at 32 MiB**. Per-file tails and row/identity/retained-budget caps increase these lower bounds. The 16 MiB setting removes approximately 64 times the byte-driven commit overhead. At this source's mean size (~5.35 KB/event) 8,192 rows is not the expected binding cap. The old 1,000-row cap would still require at least 10,200 commits and must be independently replaced. These are transaction-count estimates, not an ETA or a demonstrated throughput claim.

The last nonempty native batch **marks its file complete in the same commit** when its consumed decoded offset equals the sealed manifest's file length and EOF/parser-tail handling has finished. `Final=true` is independent of whether start equals end. No mandatory empty finalize transaction follows it. A genuinely empty file needs a terminal checkpoint/metadata transition, and an older checkpoint with pending EOF tail may need a final batch; neither justifies adding an empty native commit to every ordinary file. Native input, outcome and predecessor validators must implement this same rule.

Memory envelope under the 2 GiB pod and 512 MiB DuckDB setting:

- Two encoded PUT buffers at <=9 MiB each, streaming verification, no decoded source retained by upload handlers.
- One worker source decoder/block window at <=8 MiB, parser tail <=1 MiB, decoded batch target 16 MiB.
- Explicit retained representation accounting <=128 MiB for candidates, raw JSON and prepared projections; cap row/property/string/array structure expansion, and avoid constructing a second giant full-input JSON fingerprint buffer. Streaming hash/encoding is preferred. A row-count cap alone is not a heap cap.
- Bounded proof outcomes, reservation vectors and head-prefetch map proportional to <=8,192 rows. Validate actual encoded proof/checkpoint limits independently of event bytes. Native current-input validation and persisted-outcome validation must agree.
- DuckDB's 512 MiB memory setting is not a whole-process guarantee. Reserve headroom for Go heap, native buffers, simultaneous queries/live ingestion and SDK allocations. One background native batch per process is the default until measurement justifies more.

Before shipping, run the real 1,367-row sample plus representative >=100 MiB and >=1 GiB samples at 8/16/32 MiB, same native memory/pod constraints, with realistic properties, duplicates, `$set`, persons, invalid rows, long strings and adversarial tiny-key JSON. Capture compressed wire bytes, native commit count, rows/sec, commit latency, S3 requests, proof size, Go allocations, RSS/cgroup peak, queue occupancy and live-write latency. Require no OOM or unbounded disk spool; target <1.5 GiB observed pod peak under the agreed competing load. Select 16 MiB only if it passes; fall back to 8 MiB with the same protocol if measured overhead exceeds the envelope. Report the measured default, not an invented guarantee. Compaction failures are a separate owned fix and must not be hidden by this importer. Its worker exclusively owns `internal/lake/hosted_maintenance.go` and the diagnostic change in `internal/porcupine/hosted_maintenance.go`; this design does not edit or depend on changing those files.

## Validation and release gates

Every new test calls `t.Parallel()`; slow journeys use `skipInShort(t)`. Compilation-only and short pure-Go checks run independently; reserve the shared local native execution slot only for a running native suite/benchmark.

1. **Protocol/CLI:** deterministic gzip/manifest vectors; `.gz` input stays compressed on wire; empty file; binary corruption; incorrect encoded/decoded lengths; zip bomb; trailing member; reordered/missing/duplicate ordinal; lost PUT response; conflicting retry; resumed CLI produces identical descriptors; no local payload spool; disconnect immediately after submission followed by server completion.
2. **Acceptance/replay:** real temporary SQLite atomic source registration and atomic queue admission; duplicate producer IDs in/across batches and live traffic; queue-full rollback; oversized row spanning many blocks counted once; EOF without newline; parser cap ending inside a block; fixed policy after restart; original native proof returned after crash between native commit and PostgreSQL publication; crash after publication before ACK; checkpoint-put orphan; no duplicate identity/usage/output effects.
3. **Authorization:** native revocation and scope changes between parse and commit; builtin interactive grant expiry; external delegation creation/renewal, JWT audience, stable subject, issuer change, finite expiry, tenant/project reassignment, admin responsibility transfer; no authority extension by upload retries; completed proof publication survives revocation; no payload-derived project IDs.
4. **Lifecycle/fencing:** two workers racing a job; lost coordinator session; stale source-write generation; process loss before/after each durable edge; pause/resume; cancel during PUT/parse/commit; terminal expiry with late S3 PUT; two projects, deleting A leaves B writable and queryable; project/tenant deletion before catalog initialization; no resurrection from stale runner or reused IDs; full object/version/upload inventory and cleanup retries; restore-held objects retained until safe.
5. **Fresh project:** create untouched project, upload/submit first history, query actual events, verify original timestamps and no synthetic event/pipeline. Race first live capture with first import, then run restart and deletion variants.
6. **Semantics:** keep existing native/PostHog/Segment and person/control-event contracts. Test same UUID within one batch; `$identify`, `$create_alias`, `$set`, person deletion/version/source boundaries and live profile precedence; historical ingestion produces no destinations. SQL/MCP/exports observe identical scoped results.
7. **Schema/contract:** initialize versus replay every numbered step; upgrade populated v0.30.1 imports; future/unversioned schema refusal; no PostgreSQL payload columns; Huma permission metadata and MCP operation availability; generated OpenAPI/CLI artifact diff checked in; documentation build and release-version check.
8. **Operational proof:** measurable native commit reduction on real sample, one detached job completed across a restart, source encoded/decoded totals and 10,199,618 source rows reconciled against accepted/duplicate/invalid/ignored outcomes, SQL unique IDs and timestamp/month distribution checked in isolated Démo. Require `make check-full` before claiming the build passes. Deployment/full import remain separate root-owned actions. Delete all local payloads only after the root's complete remote verification; this design task deletes none.

## Clean implementation ownership

Assign each unit to a fresh agent (`fork_turns="none"`); workers are not alone and must not revert others. Use staged interface handoffs instead of editing the same files concurrently.

| Unit | Exclusive files/responsibility | Dependencies and evidence |
| --- | --- | --- |
| A — source framing and parser | `internal/importer/types.go`, `chunk.go`, `manifest.go`, new framing/batch files and their tests | Freeze descriptor serialization, limits and batch result first; pure-Go tests/fixtures |
| B — durable source store | new `internal/importsource/*`; S3/local adapters and storage contract draft | A descriptor/ref boundary; immutable write/fsync, orphan/version inventory tests; no schema edits |
| C — schema and job metadata | `schema_migrations.go`, new `*_v14.sql`/`*_v34.sql`, migration tests, new `import_jobs.go`/`import_source_metadata.go` | A/B contract; owns all migration numbering, SQL transition/CAS/capacity semantics; hand stable functions to D/E |
| D — HTTP, authority, CLI and discovery | replace `import_upload_http.go`, job read model in `import_upload.go`, new `import_authority.go`, `cli/cmd/porcupine/import*.go`, related contract/CLI tests; generated snapshots/catalog only after merge | C transition helpers, A framing. If split into two fresh agents, HTTP/authority and CLI own disjoint files; one designated integrator runs generation |
| E — runner and acceptance | `import_manager.go`, replace `import_upload_stream.go`/`import_upload_pg.go`, `hosted_recovery.go`, minimal service startup/shutdown wiring, `hosted_live_flusher.go`, `hosted_effect_publication.go`, new runner/journal/recovery tests | C/D authority interface; one quantum/fair enqueue, source-vs-acceptance cursor, first-project initialization, exact proof publication |
| F — native batching | `internal/lake/import_commit*.go`, new `import_identity.go` and tests, native prefetch helper/tests, checkpoint-object helpers if needed | Incorporate heads-prefetch commit; batch identity reads/overlay/final writes; consume A limits. Reuse live identity read helpers without taking ownership of unrelated live behavior. Own native schema registry only if a real persisted native change is required, coordinated with C |
| G — lifecycle cleanup | `hosted_import_cleanup.go`, new `import_source_cleanup.go`, narrowly assigned project/tenant deletion hooks and lifecycle tests | B inventory, C cleanup/write-intent helpers, E settlement; wait for stable hook signatures, no shared migration edits |
| H — integration/docs/release | docs/imports and reference guides, external auth/control-plane contracts, generated artifacts if D delegates, end-to-end/bench harness and release checklist | Integrator resolves shared test fixtures and legacy endpoint removal; coordinates long suites and production rollout with root |

Suggested sequence: A/C contract agreement -> B and A implementation -> C metadata -> D and F in parallel -> E -> G -> H full validation. Interface/stub handoffs can unlock earlier parallel work; no stub behavior may ship. Do not create another service, broker, UI, generic task platform or alternative runtime. The existing jobs, fencing, storage and proof owners remain responsible for their domains.
