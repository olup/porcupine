# Import source storage

`Store` owns encoded source bytes only. Job metadata, quota reservations,
authorization, gzip verification, event acceptance and lifecycle fencing belong
to the import manager. No event payload is stored in control SQL.

`NewLocal(directory)` uses a private `0700` directory on a durable filesystem.
Its private `.store` JSON marker records format version 1 and a random namespace
identity. Back up this marker together with the source files: restoring or moving
the directory preserves `ID()`. Unknown marker versions fail closed. Payload
files are `0600`; directory-relative operations reject symlinks. The Linux and
macOS implementations publish with atomic no-replace rename after file fsync,
then fsync the containing directory before returning success. A failed operation
can leave a discoverable temporary or published file. Cleanup does not recursively
follow unexpected directories or symlinks.

`NewS3(ctx, S3Config)` uses `internal/s3client`: operator-configured endpoint,
region, bucket, prefix, optional static credentials or the standard AWS credential
chain, optional CA certificate, and path-style addressing. The namespace must
be separate from analytical data and export objects. Credentials never participate
in `ID()`, so rotation preserves ownership. The provider needs `GetObject`,
`PutObject`, `DeleteObject`, `ListBucketVersions`, `DeleteObjectVersion`,
`ListBucketMultipartUploads`, and `AbortMultipartUpload` on this namespace.
Versioned reads additionally need `GetObjectVersion`. It accepts no caller URL
and emits no download URLs. `Close()` on both concrete stores releases resources
after callers have stopped using them.

Keys derive from immutable project, job, generation, intent, file, ordinal,
encoded SHA-256 and length. They never use file labels. Repeating an exact write
uses the same final key. S3 uses `If-None-Match: *`, a supplied SHA-256 checksum,
and one streaming network attempt; the caller owns retries. Existing objects are
reopened and verified before an exact retry succeeds. Versions returned by S3
are retained in `Ref` and used for subsequent reads and deletion.

Every write rejects invalid sizes before reading. It persists or transmits at
most the declared encoded length and reads at most that length plus one byte
(always at most 9 MiB + 1). The extra probe byte is discarded, never stored.
Local writes serialize on an intent directory lock and reuse one deterministic
temporary file after failure or process restart. An existing final object is
verified along with the retry body without staging another payload. Failed and
concurrent retries therefore cannot multiply physical bytes for one reservation.
Streaming hash/length checks include the byte beyond `Content-Length`.
Neither adapter buffers a whole block in memory. An invalid or interrupted PUT
can leave bytes behind: retain its durable intent until cleanup has completed.
After a successful PUT, reopen that exact `Ref` and run the importer’s decoded
gzip/hash/length checks before registering the block in control metadata.

Inventory returns at most 1,000 artifacts per page. Always follow `Next`, even
when a page is empty: S3 walks versions (including delete markers) and then
unfinished multipart uploads. Local inventory includes unpublished temporary
files. Cursors identify keys/versions/uploads rather than numeric offsets, so
deleting a page does not shift later pages. Each artifact is checked against the
exact generation; a cursor cannot cross generations. `MatchesIntent` identifies
artifacts belonging to one intent without exposing the key encoding to callers.
`InventoryIntent(ctx, scope, intentID, cursor)` opens only that intent's private
directory or S3 prefix; it never falls back to inventory of the entire job. Its
cursor cannot be reused for another intent. The intent ID must come from the
server's durable metadata. Full scope inventory still includes every intent.
Deletion is idempotent and uses the exact object version or upload ID. It never
creates S3 delete markers to represent a completed cleanup.

Inventory does not fence concurrent writers. The manager must retain lifecycle
activity and upload ownership until the request is finished, enforce a bounded
HTTP read deadline, and wait out active writes before marking cleanup complete.
The S3 request timeout is 60 seconds. A failed/lost response is not proof that
the remote request created no object. A complete inventory after writers have
stopped is the cleanup proof.

Tests use private temporary directories and a loopback S3 HTTP fixture with
synthetic bytes. Run `CGO_ENABLED=0 go test ./internal/importsource` and
`go test -race ./internal/importsource`; no real bucket or customer data is used.
