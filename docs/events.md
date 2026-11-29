# Event correction and deletion API

To change one event, read its revision with `get-event`, then submit `edit-event` or `delete-event` with an idempotency key. Poll `get-event-mutation` for the result. Use `delete-events` to delete events that match a SQL predicate. The same operation names work in the CLI and through the MCP call tool.

Event mutations require project-scoped permissions. Standalone queues them durably in SQLite. Hosted records a durable PostgreSQL intent with an immutable S3 input. A `202` response confirms durable acceptance. Analytical projection happens asynchronously.

## Operations

| Operation ID | Endpoint | Permission | Success |
| --- | --- | --- | --- |
| `get-event` | `GET /api/v1/projects/{id}/events/{uuid}` | `events:read` | `200` |
| `edit-event` | `PATCH /api/v1/projects/{id}/events/{uuid}` | `events:edit` | `202` |
| `delete-event` | `DELETE /api/v1/projects/{id}/events/{uuid}` | `events:delete` | `202` |
| `get-event-mutation` | `GET /api/v1/projects/{id}/event-mutations/{mutation_id}` | `events:read` | `200` |
| `delete-events` | `POST /api/v1/projects/{id}/event-deletions` | `events:read` and `events:delete` | `200` preview, `202` confirmation |
| `get-event-deletion` | `GET /api/v1/projects/{id}/event-deletions/{mutation_id}` | `events:read` | `200` |

Use a [service key](reference/service-keys.md) or [OAuth token](reference/oauth.md) with the required project grant and the audience of the interface. The CLI and HTTP API use the API audience. The same operations are available through [MCP](reference/mcp.md) with the MCP audience. To remove an entire project, use [project deletion](reference/management-api.md#operations).

## Current accepted event

`get-event` returns `event`, `revision`, and `pending`. Private `$identify` and `$set` control records are excluded from event reads and cannot be changed through event mutation endpoints. See [identity](data-and-identity.md) for how to query the resulting profile. The event contains its durable ID, project, UUID, event name, distinct ID, properties, timestamp, and receipt metadata. `revision` is a decimal string. The original revision is `"0"`. Later revisions are positive and can have gaps for an individual event.

`pending: true` means the current mutation awaits analytical acknowledgment. This endpoint reflects an accepted pending correction immediately. The initial ingestion queue's delivery state is separate. A deleted event returns `410`, including while its tombstone is pending. Unknown events return `404`.

SQL and catalog discovery read the latest projected analytical state. They can therefore return an older revision until mutation delivery completes. Delivery status adds `pending_mutations` alongside `pending` original events. No cross-database snapshot joins these states.

DuckLake has no result cache. SQL executes against projected state; it does not wait for pending mutations. `get-event` reads current accepted state, including pending corrections. See [delivery consistency](reference/analytics.md#delivery-consistency-and-errors).

## Full event replacement

`edit-event` accepts this JSON body:

```json
{
	"idempotency_key": "edit-turn-42",
	"expected_revision": "0",
	"snapshot": {
		"event": "conversation_started",
		"distinct_id": "visitor-1",
		"properties": {"client": "acme", "conversation_id": "conversation-42"},
		"timestamp": "2026-11-07T10:00:00Z"
	}
}
```

`snapshot` replaces all four editable fields; properties are not merged. Event name and distinct ID must be nonblank and fit 500 and 1,000 bytes respectively. `properties` must be an object, and `timestamp` must be RFC3339. The timestamp normalizes to UTC. Project, UUID, durable event ID, and original receipt metadata remain unchanged.

Edits preserve the private original accepted snapshot. Readers cannot select it through SQL or discover it in the schema. Corrections do not create identified-person links. A cookieless event's resolved distinct ID cannot change; server-owned cookieless markers and identity day remain enforced, and the usual cookieless property removal still applies. Other events cannot acquire those markers through an edit. The `token` property is removed.

Mutations require a configured analytical backend. Disabled delivery returns `503`. The event must be recoverable from the local queue or analytical store.

## Correct event properties with SQL

Available in development builds after v0.25.0.

| Operation ID | Endpoint | Permission | Success |
| --- | --- | --- | --- |
| `edit-events` | `POST /api/v1/projects/{id}/event-corrections` | `events:read` and `events:edit` | `200` preview, `202` confirmation |
| `get-event-correction` | `GET /api/v1/projects/{id}/event-corrections/{mutation_id}` | `events:read` | `200` |
| `undo-event-correction` | `POST /api/v1/projects/{id}/event-corrections/{mutation_id}/undo` | `events:read` and `events:edit` | `202` |

To rename `plan` to `billing_plan` on historical checkout events, send this body to `edit-events`.

```json
{
	"where": "event = $name AND json_type(properties, '$.plan') = 'VARCHAR' AND NOT json_exists(properties, '$.billing_plan')",
	"properties_sql": "json_merge_patch(properties, json_object('billing_plan', json_extract(properties, '$.plan'), 'plan', NULL))",
	"parameters": {"name": "checkout_completed"},
	"time_range": {"from": "2026-11-01T00:00:00Z", "to": "2026-11-21T00:00:00Z"},
	"dry_run": true,
	"include_rollback": true
}
```

`properties_sql` returns a complete JSON object for every selected event. Start from `properties` when you want to keep other keys. In a JSON merge patch, a null patch value removes a key. Use an explicit JSON object expression when you need to write a JSON null. The selector uses the read-only SQL policy, project scope, and time and result limits of `query-events`. The optional time range uses the event's occurrence time. Exclude already-correct events in `where` to leave more room for changes.

1. Review `matched_count` and the before-and-after samples. Events whose properties would stay the same are skipped. Save `rollback` from the preview if you may need to undo the change. Request a narrower batch if the rollback data exceeds 512 KiB.
2. With the credential that ran the preview, send the same SQL, parameters, and time range with `dry_run: false`, the returned `preview_digest`, and a project-scoped `idempotency_key`. Omit `include_rollback` on confirmation. A different credential or a change in target revisions or values returns `409` and queues no edits. Run a fresh preview with the credential you will use to confirm.
3. Poll `get-event-correction` using the returned `mutation_id`. When the state is `applied`, `changes` lists each edited event's UUID and new revision. Retry an uncertain confirmation with the same request and key.

Porcupine applies the existing event correction rules for reserved properties. The event name, ID, UUID, timestamp, and distinct ID stay the same. Hosted applies the batch in one DuckLake transaction. Standalone durably accepts all rows together and can project them in multiple batches.

To undo an applied job, send its saved `rollback` array unchanged to `undo-event-correction` with a new `idempotency_key`. The server verifies the array belongs to the job. Every event must still be at the revision the job wrote. A newer correction or deletion causes `409` for the entire undo. Undo creates a new correction job with its own ID. To reapply the change later, run a fresh SQL preview. Store the rollback array as you would the original event data.

A selector can return up to 1,000 events, including rows whose properties are already correct. Narrow the predicate or time range on `422 event_correction_match_limit`, `429` from interactive limits, or `413` from a batch, snapshot, or rollback byte limit. A full mutation queue can return `503`.

## Deletion

`delete-event` requires a JSON body even though its method is `DELETE`:

```json
{
	"idempotency_key": "delete-conversation-2026-11-07-1",
	"expected_revision": "1"
}
```

The supplied revision must come from the current event; `"1"` is illustrative. Deletion queues a higher-revision tombstone with blank current and original payloads. It preserves project, UUID, durable event ID, original receipt metadata, and revision. If the original event is still queued, the acceptance transaction removes its SQLite payload and records a receipt atomically. A later revision-zero delivery cannot resurrect the tombstoned event.

After projection, SQL and catalog results exclude the event. For the lifetime of a project, Porcupine retains tombstones to prevent retries from resurrecting an event. Project deletion schedules removal of the project’s physical rows. DuckLake historical snapshots, S3 object versions, SQLite free pages or WAL, and backups can retain prior payloads. Scheduled cleanup rewrites deleted rows, expires snapshots, and removes obsolete files under reader and backup protection. It does not promise physical erasure within 30 days. API deletion is not a guarantee of immediate physical erasure from every copy. See [storage](storage.md) for S3 behavior.

## Delete events matching a query

Send `delete-events` with `dry_run: true` to preview the deletion. Both preview and confirmation require `events:read` and `events:delete` on the target project.

```json
{
	"where": "event = $event",
	"parameters": {"event": "test_checkout"},
	"time_range": {"from": "2026-11-07T00:00:00Z", "to": "2026-11-08T00:00:00Z"},
	"idempotency_key": "delete-test-checkouts-2026-11-07",
	"dry_run": true
}
```

`where` is one DuckDB predicate over the project's projected `events` table. The selector uses the read-only SQL policy and execution limits of `query-events`, including `$name` parameters. The optional `time_range` applies to every `events` reference, including subqueries. `from` is inclusive and `to` is exclusive. Both bounds use RFC3339 occurrence timestamps. Omit `time_range` to select across all time. Pending originals and private identity control records are outside the selection. [Query events](query-events.md)

The `200` preview returns `matched_count`, state `preview`, and up to five UUIDs in `sample_uuids`. It reserves neither the idempotency key nor the selected events. To confirm, send the same predicate, parameters, and time range with `dry_run: false` and `expected_count` set to the preview's count. You can reuse the preview's key. Confirmation runs a fresh selection. A count mismatch returns `409` and queues no tombstones. The check compares counts, so two selections with the same count can contain different events.

Each request can match up to 1,000 events. A larger result returns `422` with `event_deletion_match_limit`. A lower interactive query row or byte budget can return `429` earlier. Narrow `where` or `time_range` before retrying. A pending or newer revision can also cause `409`. Standalone needs enough room to queue the whole group in its mutation outbox. Queue or storage pressure can return `503`.

A `202` response includes `mutation_id`. The same credential and confirmed request return the same ID on retry, including after restart. The key is scoped to the project. Reuse of a confirmed key for a different request or actor returns `409`.

Poll `get-event-deletion` for `state`, `matched_count`, `applied_count`, and `failed_count`. The state is `pending`, `applied`, or `failed`, with `error_code` when a terminal failure is recorded. Acceptance queues all tombstones as one durable unit. Standalone can project them in multiple batches. A confirmed zero-match deletion has a durable ID and no tombstones. After projection, the deleted events disappear from current analytical reads. Exports and pipeline copies already delivered are outside the operation.

## Idempotency, concurrency, and audit

Single-event mutations require `expected_revision` as a nonnegative decimal string within the supported signed 64-bit range. A stale revision returns `409`. Only one mutation per event can be pending. Another mutation returns `409` until acknowledgment.

An idempotency key contains 1 through 200 bytes and cannot be blank. Its scope is the project. The mutation store retains the key hash and a request digest. Repeating the same key, actor credential, operation, event, expected revision, and normalized request returns the existing mutation. Reusing the key for a different actor or request returns `409`. Keep the same key when retrying an uncertain response.

The SQLite mutation outbox is bounded instance-wide by the smaller of the ingestion queue event limit and 1,000 entries, plus a 64 MiB payload budget. A full outbox returns `503`. Ordinary request bodies and edited snapshots are subject to the 1 MiB limit.

Single-event mutation responses and `get-event-mutation` contain `mutation_id`, `project_id`, `uuid`, decimal-string `revision`, `operation`, `state`, `created_at`, and optional `applied_at`. State is `pending`, `applied`, or `failed` if the store records a terminal failure. A lost acknowledgment can leave a visible correction marked pending until retry succeeds.

The audit retains actor, operation, revision, time, idempotency hash, request digest, and status metadata. It retains no before-and-after values. Full pending projection payloads leave the SQLite outbox after analytical acknowledgment in the same transaction that marks the mutation applied. The separate private original snapshot remains in analytical storage through corrections and is blanked by deletion's newest projection.

## Reclaim historical storage

After mutation delivery, current analytics reflect the deletion. DuckLake can retain the old payload in historical snapshots and obsolete files. Porcupine schedules [native cleanup](reference/ducklake-cleanup.md), with deployment-wide retention and reader protection. That cleanup is separate from removing the event from current queries, and from retention of backups or external copies.
