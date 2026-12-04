# Async import worker contracts — freeze 1

Implementation handoff for [the accepted design](async-import-redesign.md), baseline `bab50d2`. This is a new protocol, not shipped documentation. No legacy endpoint or opt-in path remains. Integration also takes heads prefetch `6a1f5d55dd901fdc39e31b216c8288370fa203f6` and the independently owned compaction fix `f3fb3160d908cdc4aafd956a70fb0812d124c9e6`.

## Ownership and immediate work

A owns `internal/importer/{types,chunk,manifest}.go`, new `source_blocks.go`, `batch.go`, their tests, and `testdata/import-protocol/*`. B owns new `internal/importsource/*`. C owns `schema_migrations.go`, new numbered SQL, schema tests, new `import_jobs.go` and `import_source_metadata.go`. D owns HTTP registration/read models (`import_upload_http.go`, `import_upload.go`), new `import_authority.go`, CLI `import*.go` and contract tests; the root may assign CLI to a separate fresh worker with those exact exclusive CLI files. E owns `import_manager.go`, runner/acceptance replacements for `import_upload_{stream,pg}.go`, `hosted_recovery.go`, startup/shutdown wiring, `hosted_live_flusher.go`, `hosted_effect_publication.go`. F owns `internal/lake/import_commit*.go`, new `import_identity.go`, native prefetch/checkpoint helpers and tests. C alone owns migration numbers. F must request any genuine native-schema step from its owner before changing persistence. Cleanup unit G and integration/docs unit H retain the ownership in the design. Nobody edits the compaction worker's maintenance files.

A and B start independently against the signatures below. C starts SQL/state transitions against those value types. D starts framing/protocol fixtures and CLI without importing the root module. E starts recovery/runner wiring against C's method declarations. F starts native limits and historical identity overlay against A's policy fields. Owners publish exact changed signatures before dependent edits; do not invent parallel alternatives or edit another owner's file.

## A — source and batch values (`internal/importer`)

```go
const SourceBlockBytes int64 = 8 << 20
const MaxEncodedBlockBytes int64 = 9 << 20
const SourceFramingVersion = 1

type SourceBlock struct {
    Ordinal int64 `json:"ordinal"`
    Encoding string `json:"encoding"` // gzip | identity
    EncodedBytes int64 `json:"encoded_bytes"`
    DecodedBytes int64 `json:"decoded_bytes"`
    EncodedSHA256 string `json:"encoded_sha256"`
    DecodedSHA256 string `json:"decoded_sha256"`
}
type SourceFile struct {
    Path string `json:"path"`
    Kind string `json:"kind"`
    EncodedBytes int64 `json:"encoded_bytes"`
    DecodedBytes int64 `json:"decoded_bytes"`
    BlockCount int64 `json:"block_count"`
    BlocksSHA256 string `json:"blocks_sha256"`
}
type SourceManifest struct {
    FramingVersion int `json:"framing_version"`
    Codec string `json:"codec"`
    Format string `json:"format"`
    Files []SourceFile `json:"files"`
}
type BatchPolicy struct {
    Version int
    MaxDecodedBytes int64
    MaxRows, MaxIdentityRows, MaxIdentityIDs int
    MaxRetainedBytes int64
}
type Batch struct {
    Chunk                       // existing rows, positions, state, failures, samples
    ConsumedBytes int64         // decoded bytes consumed from supplied reader
    InputSHA256 string          // digest of exactly those bytes
    Final bool                 // sealed file EOF fully handled in this batch
}
func NormalizeSourceManifest(SourceManifest) (SourceManifest, error)
func WriteBlockDescriptor(io.Writer, SourceBlock) error
func WriteSourceManifest(io.Writer, SourceManifest) error
func VerifySourceBlock(context.Context, io.Reader, SourceBlock) error
func BuildBatch(context.Context, io.Reader, ChunkState, int64, BatchPolicy) (Batch, error)
// int64 argument is remaining decoded file bytes from the published cursor.
// Reader begins at that exact cursor; zero remaining still consumes pending EOF tail.
```

`BuildBatch` uses only source-dependent deterministic budgets (decoded bytes, row count, identity-row/ID counts, retained-input accounting). It stops before the next row would exceed a budget, returns consumed cursor and bounded tail/discarding state, and never requires the caller to reread an unbounded line. It cannot change a previously planned boundary based on process memory or current identity contents. F separately checks native retained-state limits. Candidate constants are 16 MiB, 8,192 rows, 1,024 rows requiring historical state, 2,048 state IDs and 128 MiB retained budget; benchmarks choose the released fixed policy. Actual structs may retain existing field embedding, but names/semantics above are the shared contract.

`Final` can be true with `ConsumedBytes > 0`. The last native batch atomically advances to file length and marks completion after handling EOF, with no extra empty finalize commit. Empty files have zero blocks and no events; E owns the exact empty-file checkpoint transition.

### Hash and gzip interoperability

Canonical hash input is a binary length-prefixed encoding, not implementation-dependent JSON marshaling. Every integer is unsigned 64-bit big-endian after rejecting negatives/overflow. Every string is UTF-8 bytes preceded by that byte count; no Unicode normalization. `WriteBlockDescriptor` writes fields in this order: ordinal, encoding, encoded bytes, decoded bytes, encoded SHA-256, decoded SHA-256. Hashes are lowercase 64-character hexadecimal ASCII. File block digest is SHA-256 of `string("porcupine-import-blocks-v1")`, then block count, then ordered descriptors. The prefix uses the same length-prefix rule.

`WriteSourceManifest` writes `string("porcupine-import-source-v1")`, framing version, codec, format, file count, then each file's path, kind, encoded bytes, decoded bytes, block count and block digest. Files sort persons first, then events, then path UTF-8 byte order; reject duplicate labels and invalid/absolute/traversal/backslash paths. Job request hash additionally binds the credential-derived source ID with the same length-prefixed string encoding before manifest bytes. JSON is only the HTTP representation. The client idempotency key derives from its manifest digest; source binding is server-owned.

CLI codec identifier is **`gzip-go1.26.11-best-speed-v1`**: pinned Go gzip BestSpeed encoder, zero ModTime, empty Name/Comment/Extra, OS=255, independent member per 8 MiB decoded block. Codec and framing versions are frozen in the manifest. A future CLI that cannot reproduce that codec must reject resume explicitly rather than silently produce a changed encoded hash; the original matching CLI can finish uploading. Changing Go's compressor output requires a new codec ID and tests. API callers may use another named gzip codec with their own precomputed immutable descriptors; all decoders must accept any valid single gzip member within limits. Cross-language clients do not need to reproduce Go compression, but must agree on canonical hashes and verify the supplied bytes.

A publishes synthetic fixture JSON, encoded block `.hex`, canonical descriptor/manifest `.hex`, decoded bytes `.hex` and expected digests under `testdata/import-protocol/`. Include empty file, final exact-8-MiB boundary via a generated fixture recipe, missing final newline, UTF-8 payload, path `é/東京.jsonl`, decomposed `é.jsonl` distinct from `é.jsonl`, escaped quotes, reordered descriptors, and gzip trailing member/garbage rejection. Both root tests and CLI tests load these same fixtures through relative test paths. **CLI must not add a root-module dependency, importer import, DuckDB, AWS or CGO requirement.** Its small equivalent encoder uses Go standard library; fixtures prevent divergence. A owns fixture bytes, D owns CLI fixture consumers.

## B — immutable source storage (`internal/importsource`)

```go
type Scope struct { ProjectID, JobID, Generation string }
type Ref struct { Key, VersionID, SHA256 string; Bytes int64 }
type Write struct {
    Scope Scope
    IntentID, FileID string
    Ordinal int64
    SHA256 string
    Bytes int64
}
type Artifact struct { Ref Ref; UploadID string }
type Page struct { Artifacts []Artifact; Next string }
type Store interface {
    ID() string
    PutImmutable(context.Context, Write, io.Reader) (Ref, error)
    Open(context.Context, Scope, Ref) (io.ReadCloser, error)
    Inventory(context.Context, Scope, string) (Page, error)
    InventoryIntent(context.Context, Scope, string, string) (Page, error)
    Delete(context.Context, Scope, Artifact) error
}
```

B has no dependency on A's JSON parser or job metadata. It verifies exact encoded byte length and digest while storing, enforces the universal 9 MiB body cap, returns stable immutable refs and provides scoped orphan/version/unfinished-upload inventory. `InventoryIntent` takes intent ID then cursor and lists the exact intent namespace without scanning all job artifacts. Source prefixes are derived from Scope plus intent/file/ordinal/digest, never path labels. Local writes use private durable temp files, fsync/no-replace rename/fsync-directory; S3 writes use immutable objects. An errored Put may have created an artifact: callers must retain the durable intent and cleanup ownership. B never claims that metadata was registered or events accepted.

**Streaming PUT sequence:** D authenticates headers; C records/reserves an upload intent before bytes leave the service; B streams a limited reader to durable storage while hashing encoded bytes. After B returns, D reopens that exact ref and calls A's streaming `VerifySourceBlock` to check gzip CRC, decoded hash/length, single-member EOF and expansion bound. C registers it only after verification and a final authorization/lifecycle/generation check. This costs a bounded storage read, avoids a whole-body copy, and avoids concurrent pipe/decompression complexity. Huma's registration must use a streaming request-body adapter rather than materializing an unbounded `RawBody`. The request's reader has a hard `MaxEncodedBlockBytes + 1` cap regardless of Content-Length.

Bad encoded hash, truncated upload, failed gzip validation, lost Put response and cancellation all leave the intent owned by the job cleanup machine; record failure/retirement, do not delete the intent first. Cleanup lists the intent/job namespace to find even objects whose successful Put response was lost. Failed validation can never advance uploaded counters or enter a submitted manifest. A registered retry may skip body storage only after matching every descriptor and securely draining/rejecting its bounded body; it must not accept changed content under an old success.

## C — metadata transitions (`internal/porcupine`)

```go
type importCreateRequest struct {
    Manifest importer.SourceManifest
    IdempotencyKey string
    ExecutionTTL time.Duration
}
type importBlockWrite struct {
    IntentID, StoreID string
    Scope importsource.Scope
    FileID string
    Block importer.SourceBlock
    Revision int64
}
type importProgress struct {
    FileID string
    Generation, DecodedOffset, LineNumber int64
    Checkpoint lakeapi.ImportFileCheckpoint
}
type storedImportJob struct {
    ID, ProjectID, TenantID, ActorID, SourceID, State, ManifestSHA256 string
    SourceScope importsource.Scope
    SourceStoreID string
    Manifest importer.SourceManifest
    Policy importer.BatchPolicy
    Authority importExecutionAuthority
    Progress importProgress
    Revision int64
}
func (m *importManager) createJob(context.Context, string, auth.Principal, importCreateRequest) (storedImportJob, error)
func (m *importManager) loadJob(context.Context, string, string) (storedImportJob, error)
func (m *importManager) beginBlockWrite(context.Context, string, string, string, auth.Principal, importer.SourceBlock) (importBlockWrite, error)
func (m *importManager) registerBlock(context.Context, importBlockWrite, importsource.Ref, auth.Principal) error
func (m *importManager) retireBlockWrite(context.Context, importBlockWrite, string) error
func (m *importManager) submitJob(context.Context, string, string, auth.Principal) error
func (m *importManager) nextRunnableJob(context.Context, string) (storedImportJob, bool, error)
func (m *importManager) publishImportProgressTx(context.Context, *sql.Tx, lakeapi.NativeCommitEvidence) error
```

String parameters above are project ID, job ID, and then file ID where present. `loadJob` is a read-only control/journal query, never a project writer lock. Public pagination/read DTOs belong to D; C supplies bounded SQL accessors. `beginBlockWrite` resolves exact retries and conflicts under a short transaction and reserves quota; `registerBlock` performs generation/lifecycle/authority CAS and exact-once counters; retirement preserves orphan ownership. `submitJob` verifies descriptors and enqueues atomically. `nextRunnableJob` assumes E owns execution coordination; it does not claim a second unrelated worker lease. `publishImportProgressTx` is E's existing native proof publication hook implemented against C's new schema, not a new acceptance transaction.

C appends journal step 14/shared-control step 34 (recheck at merge). D owns authority decisions/types below; C owns their persistence columns/SQL via agreed helper calls. E owns journal acceptance SQL integration and terminal processing transitions; C supplies row/CAS helpers instead of also implementing the runner. C and E agree on the final projection columns before either rewrites old progress queries. For a compile-time handoff, C publishes these declarations/value types first without fake successful runtime stubs.

## D — authority and HTTP/CLI adapter

```go
type importExecutionAuthority struct {
    Kind string // native | builtin_interactive | external_delegation
    ActorID, Issuer, IssuerConfigID, TenantID string
    IssuedAt, ExpiresAt time.Time
    Revision int64
    Revoked bool
}
func (m *importManager) grantImportExecution(context.Context, auth.Principal, string, string, string, time.Duration) (importExecutionAuthority, error)
// project, job, frozen manifest hash; only freshly authenticated requests call this.
func (m *importManager) checkImportExecution(context.Context, storedImportJob) error
```

D uses existing `currentAuthority` for native/builtin grants; external delegation binds exact job/manifest and issuer/tenant, capped at 24h. E calls `checkImportExecution` before source parse and immediately before new acceptance. C persists the authority only in the same transaction as creation/renewal. Fresh authority can renew a paused exact job; it cannot change the manifest. D names safe errors/wait reasons; E persists state transitions.

PUT headers are exactly `X-Import-Encoding`, `X-Import-Encoded-Bytes`, `X-Import-Decoded-Bytes`, `X-Import-Encoded-SHA256`, `X-Import-Decoded-SHA256`; ordinal is the path parameter. Require single header occurrences. HTTP body is `application/octet-stream`; gzip is source encoding metadata, not transparent HTTP Content-Encoding. Use registered Huma operation IDs from the design. D owns the binary streaming adapter and its upload slot; B never owns HTTP. D owns CLI two-pass streaming/preflight/codec matching/status/wait, while E owns actual server scheduling. One designated integration owner runs `make cli-generate` after HTTP contracts stabilize and owns generated artifacts.

## E — runner and acceptance boundary

```go
func (m *importManager) runImportQuantum(context.Context, string) (bool, error)
// project ID; true means keep/increment durable recovery work.
func (m *importManager) openImportRange(context.Context, storedImportJob) (io.ReadCloser, error)
// starts exactly at Progress.DecodedOffset, concatenates verified bounded blocks.
func (m *importManager) commitJournalBatch(context.Context, storedImportJob, importer.Batch) error
func (m *importManager) commitHostedBatch(context.Context, heldImportProject, storedImportJob, importer.Batch) error
```

E integrates one quantum with the existing recovery loop, no new broker or generic scheduler. Reconcile native proofs before choosing work; initialize fresh projects under the acquired coordinator/activity ticket; parse bounded input; persist private checkpoint before native commit; recheck execution authority; reserve IDs; commit F's atomic batch; publish through C's SQL hook. Release coordinator after one batch. Standalone uses existing bounded SQLite acceptance and delivery. A partial HTTP upload never wakes acceptance; submission does. A last nonempty batch may finalize. A source read verifies integrity without retaining the entire file. Published status never takes this coordinator.

## F — native batch contract and identity overlay

Keep existing `ImportChunkInput`/`ImportChunkOutcome` fields: `Start`/`ExpectedEnd` are decoded logical byte offsets, `InputSHA256` hashes that exact range, manifest hash identifies the immutable new source manifest, and `Previous` is the published predecessor. Widen independently named native bounds to A's frozen policy. Freeze the existing key's phase values as **`bytes`** (nonempty, nonterminal), **`final-bytes`** (nonempty, terminal), **`finalize`** (empty terminal range for a genuinely necessary EOF-only transition). E maps A's `Batch.Final` plus consumed byte length to this phase; there is no new redundant persisted boolean. `Next.Completed` is true for `final-bytes` or `finalize`. Empty ranges are legal only for actual EOF finalization. Update input/outcome/predecessor validators consistently; C consumes `Next.Completed` and does not infer EOF from the old `phase=finalize` rule. The new phase participates in the existing key/fingerprint, so final bytes have deterministic identity without changing retained proof serialization. Existing old `bytes` and `finalize` proof evidence remains structurally valid with its original fingerprints; this is preservation of accepted data, not retention of the old HTTP protocol. No native schema bump is needed solely for the additional phase value.

```go
func (s *DuckLakeStore) CommitImportChunk(context.Context, ProjectWriteFence, ImportChunkInput, EventIDReservation, func(context.Context, int64) error) (NativeCommitEvidence, error)
// Existing signature stays; F owns internals and its input/outcome fields.
type historicalBatchState struct { /* bounded initial values + dirty final values */ }
func loadHistoricalBatchState(context.Context, *sql.Tx, []string) (*historicalBatchState, error)
func (s *historicalBatchState) State(string, string) importer.HistoricalState
func (s *historicalBatchState) Apply(event.Event, importer.HistoricalDecision) (event.Event, error)
func (s *historicalBatchState) Write(context.Context, *sql.Tx) error
```

F integrates heads prefetch, bulk-loads identity/person state, reduces in source order, updates overlay immediately, freezes each event snapshot with its exact reserved version, and batch-writes final dirty profiles/links/person states once per table within the same transaction as canonical events/usage/proof. Ignored person tombstones still update overlay. F owns native differential/rollback/replay tests, including per-event snapshots, and benchmarks identity-heavy workloads separately. No persistent schema changes merely for helper refactoring; any actual changed proof representation needs explicit version handling/owner migration and a preservation test. Do not silently reinterpret retained proof fingerprints.

Implementation update: F owns appended native registry migration **13**, widening the retained proof size constraint from 2 MiB to **8 MiB** for the independently bounded 8,192-row outcomes, including worst-case escaped producer IDs. The proof representation and existing fingerprints are unchanged. Migration tests preserve an existing row and its original fingerprint, and verify the larger proof bound. This step is required by proof capacity, not by the `final-bytes` phase alone; released registry steps remain unchanged.

## Verification handoff

A: deterministic canonical/gzip fixtures and parser boundary tests. B: streaming/hash/fsync/S3 orphan tests. C: real SQLite/PostgreSQL migration/CAS/quota/lifecycle tests. D: authority expiry/revocation plus CLI fixture/read-only status/disconnect tests. E: detached restart, fresh project, recovery generation, acceptance/publication crash tests. F: original proof replay and differential identity/statement-count tests. All new tests parallel where required, long journeys marked; native suites reserve the shared execution slot. Full release gate remains `make check-full`, docs/version checks, measured 8/16/32 MiB runs, isolated full-source remote verification and only then root-owned local payload deletion.
