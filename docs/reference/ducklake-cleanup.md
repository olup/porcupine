# Clean up DuckLake history

Porcupine removes a deleted event from analytics after its deletion reaches DuckLake. Older snapshots and Parquet files can still contain the payload. Background cleanup reclaims that history using DuckLake's native rewrite, snapshot expiration and file cleanup operations.

This is separate from event retention. Events that are still active remain queryable regardless of their age.

## Deployment policy

Cleanup is enabled by default. These are instance settings, supplied by the deployment operator. Project credentials and agents cannot change them through the API.

| Environment variable | Default | Purpose |
| --- | --- | --- |
| `PORCUPINE_DUCKLAKE_CLEANUP_ENABLED` | `true` | Set `false` to stop snapshot expiration and obsolete-file cleanup. Normal small-file maintenance continues. |
| `PORCUPINE_DUCKLAKE_SNAPSHOT_RETENTION` | `168h` | Keep historical snapshots for seven days. |
| `PORCUPINE_DUCKLAKE_CLEANUP_GRACE` | `48h` | Wait two days after DuckLake schedules an obsolete file for deletion. |
| `PORCUPINE_DUCKLAKE_CLEANUP_INTERVAL` | `1h` | Minimum interval between successful cleanup cycles for each project catalog. |

Durations use Go syntax, such as `24h` or `30m`, and must be at least `1s`. The defaults leave time for readers and operational investigation. Lower values shorten the history available for recovery; they do not create a secure-erasure guarantee.

The maintenance scheduler considers one due catalog per pass, including registered catalogs that are not currently resident in memory. It uses the existing resident-engine and memory budgets. More projects can extend the effective interval. A failed or busy catalog becomes eligible again after one minute, or the configured interval if shorter. Other catalogs can still progress.

Each cleanup cycle flushes inlined rows, asks DuckLake to rewrite at most one group of files per table containing deleted rows, expires eligible snapshots, and removes eligible obsolete files. Rewriting uses a zero deletion-ratio threshold so a file with only a few deleted rows can eventually be reclaimed. A large backlog can require several cycles. The existing background pass has a 30-second deadline and uses the configured engine memory and thread limits; this is not a separate worker or service.

## Hosted profile

The hosted maintenance loop runs history cleanup under the project's coordinator session and write fence. The same settings apply. Each tick runs one compaction pass and one cleanup pass, each for one claimed project. A cleanup pass rewrites one group of files with deleted rows, expires at most 64 of the oldest snapshots before the retention cutoff, and deletes obsolete files in whole schedule-time groups. The pass normally deletes at most 256 files. DuckLake selects files by timestamp, so if the oldest group exceeds 256 files, the pass deletes that whole group. There is no fixed file-count limit for that group. The worker gives each pass a 30-second deadline. A project with remaining work can become eligible again at once. Otherwise, its next pass waits for `PORCUPINE_DUCKLAKE_CLEANUP_INTERVAL`.

A compaction pass runs bounded units under the project's coordinator session. Each unit is one guarded native transaction. A merge unit merges at most one group of adjacent files per table, toward an 8 MB target. It considers only files smaller than 4 MiB, and reads at most 32 of them across all tables, oldest first. A final unit rewrites at most one group of files with deleted rows per table. DuckLake offers no file limit for that rewrite. After its first unit that changes files, the pass checks before each further unit whether another writer, such as a live flush, waits for the project. If one is waiting, the pass releases the project. The pass also stops starting units after 10 seconds. A live flush therefore waits for at most one bounded unit, including one engine open, rather than the whole pass. In a local test with 40 ms added to each Parquet read, a 32-file unit took about 1.7 seconds. A single unmerged group of 240 files took 11.5 seconds. The 32-file limit assumes that snapshot times follow commit order, which holds for writers serialized by the coordinator. If 32 files contain no mergeable group, such as one file per partition, the pass widens the window. A project whose pass merged files or stopped early becomes eligible again on the next tick, after any project that has waited longer. Otherwise, its next compaction pass waits ten minutes. Each live flush writes about one file per table, so a busy project needs repeated passes to keep its file count bounded.

File deletion requires the restore policy and the recovery floor. Each pass reads `restore_floor_file` again. The worker records a bounded batch after it sees its committed deletion schedule in PostgreSQL. A later pass can delete the batch once that observation precedes both the floor and `now - cleanup_grace`. This protects restore points during the transaction that schedules a file for deletion, as well as readers that were already active. The pass deletes nothing when the policy durations are missing, `cleanup_grace` is shorter than `restore_window + restore_max_reader_time + restore_safety_margin`, or the floor is missing, unreadable or in the future. The grace protects queries and exports on other workers. `restore_max_reader_time` must cover the longest query or export.

For the direct live writer, PostgreSQL records each intended object before upload. Successful commits remove their upload records in the same transaction that registers the files. A cleanup pass checks retained references before reclaiming objects from an abandoned attempt. Reclamation waits for the recorded observation to pass the same restore floor and grace. An interrupted upload whose object has yet to appear stays in the inventory, even if the project is deleted.

For the hosted profile, the status adds `snapshots_expired`, `files_deleted` and `last_error`. `last_error` is `restore_guard`, `failed` or `interrupted`; a later successful pass of the same catalog clears it. A refusal by the restore guard does not count as a failed catalog.

## Reads and interruption

Porcupine keeps a lease for the full lifetime of every query and export. A reader that began before the cleanup horizon delays expiration and file removal for that catalog until its lease ends. Other project catalogs can continue cleanup. An export can therefore retain old files longer than the default grace period.

Cleanup uses native transactional file replacement. It does not take Porcupine's event-projection write mutex. Ingestion still commits to the durable SQLite queue before acknowledging receipt. A native conflict or interrupted pass is reported and retried. On restart, an unfinished cycle becomes eligible for another attempt. Cleanup retains the minimal event tombstones needed to prevent old retries from resurrecting deleted events.

## Inspect progress

An instance administrator can read `ducklake_cleanup` in the existing status response:

```sh
porcupine get-instance-status
```

The HTTP route is `GET /api/v1/status`. In MCP, discover `get-instance-status` through `porcupine_docs`, then execute it through `porcupine_call`.

The report includes the configured retention and grace in seconds, registered/completed/failed/running catalog counts, and the latest attempt and success times. Counts include cold catalogs. `completed_catalogs` means that at least one cycle completed; it does not mean that every historical file has been reclaimed. A failed or interrupted attempt makes the administrator's overall status `degraded` until that catalog succeeds or is deleted. Project-scoped callers do not receive cleanup policy, counts or timestamps.

The report does not list filesystem paths, payloads, project IDs, or native error text. If cleanup stops succeeding, check the deployment logs, available disk, memory and the configured analytical directory before changing retention.

## What this does not erase

This cleanup removes obsolete native snapshots and managed Parquet files. It does not promise physical erasure within 30 days. Backlogs, long readers, repeated failures and disabled cleanup can delay reclamation.

Corrections preserve the original accepted snapshot privately for retry verification. In schema v2, it is stored separately only after correction. That original remains live data until the event is deleted; expiring historical snapshots does not remove it. The minimal deleted-event tombstone contains no event payload.

SQLite free pages and WAL, DuckLake catalog free blocks, stopped-volume backups, filesystem snapshots, S3 object versions, and data already sent to external destinations have separate retention and deletion requirements. This feature does not perform forensic erasure of those copies. It also does not scan the entire analytical directory for orphan files.

Keep a [coordinated backup](../backup-and-restore.md), monitor [instance status](instance-status.md), and distinguish removal from current analytics from reclamation of historical storage.
