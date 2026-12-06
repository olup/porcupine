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
| `PORCUPINE_DUCKLAKE_RESTORE_FLOOR` | Unset | Hosted only. Set `none` to explicitly forgo point-in-time restore. |
| `PORCUPINE_DUCKLAKE_RESTORE_FLOOR_FILE` | Unset | Hosted only. Absolute path to the verified recovery floor; mutually exclusive with `none`. |

Durations use Go syntax, such as `24h` or `30m`, and must be at least `1s`. The defaults leave time for readers and operational investigation. Lower values shorten the history available for recovery; they do not create a secure-erasure guarantee.

The maintenance scheduler considers one due catalog per pass, including registered catalogs that are not currently resident in memory. It uses the existing resident-engine and memory budgets. More projects can extend the effective interval. A failed or busy catalog becomes eligible again after one minute, or the configured interval if shorter. Other catalogs can still progress.

Each cleanup cycle flushes inlined rows, asks DuckLake to rewrite at most one group of files per table containing deleted rows, expires eligible snapshots, and removes eligible obsolete files. Rewriting uses a zero deletion-ratio threshold so a file with only a few deleted rows can eventually be reclaimed. A large backlog can require several cycles. The existing background pass has a 30-second deadline and uses the configured engine memory and thread limits; this is not a separate worker or service.

## Hosted profile

Hosted workers check maintenance schedules at the longest of the configured maintenance interval, the live flush interval, and five seconds. Each pass can claim a history cleanup job. Hosted compaction instead runs on a separate jobs runner. A scheduler runs every 20 seconds, plans due compaction and enqueues only eligible groups. It also checks idle projects with at least sixteen pending file hints, even if their existing native deadline is still in the future. The publication train does not enqueue background jobs. Live departures can wake maintenance when that interval has elapsed. The timer runs whether or not a worker receives events.

A hosted `compact` unit plans one project and one current compaction group. For events, the planner groups compatible Parquet within a UTC month partition and promotes files through hour, day, week (clipped to the month), and month tiers as periods close. Closing a day includes a two-hour allowance. Raw hourly groups become eligible at the file threshold or once at least two files have aged 15 minutes; promotion into closed periods can occur for a single file. The planner avoids rewriting settled groups without pending input. New files in the same group may join the selected claim, within its resource limits. Compatible head files use a separate two-tier small-file merge and a daily sweep. The sweep selects old head files in groups of up to 32 files, 8 MiB and 120,000 rows. [Layout and role settings](configuration.md#hosted-compaction)

The regular group limits include 32 MiB and 100,000 event rows or 300,000 head rows; the runner can reduce them according to its decoding workspace. For event files it prefers a compressed-byte total no greater than one quarter of that workspace to allow for payload expansion. If fewer than two files fit, it may use the original runner limit; eligible singletons can still be promoted. Event compaction sorts rows by event name and time and can write more than one bounded period output.

A unit has a 45-second lease which renews after 15 seconds while work remains in progress. The direct path reserves a project- and attempt-specific object prefix before downloading, encoding, and uploading the replacement files. A short catalog commit obtains the project write fence, checks the processed input set and output ownership, installs all replacements, retires inputs, consumes the current attempt's reservation, and finishes the unit atomically. Retired inputs or other conflicting changes cause the attempt to retry; new files alone do not cause a conflict. This successful direct path uses one claim and one commit statement, excluding lease renewals, scheduler and polling work. Merged Parquet retains the original row IDs and snapshot IDs for time travel and change feeds.

DuckDB handles exceptional files, including files with positional deletes, using the existing bounded maintenance fence. That fallback does not yet finish the queue unit atomically with its catalog commit. DuckDB also runs history cleanup. A cleanup pass rewrites one group of files with deleted rows, expires at most 64 eligible snapshots, and deletes obsolete files in whole schedule-time groups. The pass normally selects at most 256 files. If the oldest group is larger, DuckLake selects the whole group and sends S3 batch deletes of up to 1,000 objects per request. A cleanup pass has a 30-second deadline. A project with remaining work can become eligible again at once. Otherwise, its next pass waits for `PORCUPINE_DUCKLAKE_CLEANUP_INTERVAL`.

By default, file deletion requires the restore policy and a verified recovery floor. Each pass reads `restore_floor_file` again. The worker records a bounded batch after it sees its committed deletion schedule in PostgreSQL. A later pass can delete the batch once that observation precedes both the floor and `now - cleanup_grace`. This protects restore points during the transaction that schedules a file for deletion, as well as readers that were already active. The pass deletes nothing when the policy durations are missing, `cleanup_grace` is shorter than `restore_window + restore_max_reader_time + restore_safety_margin`, or the floor is missing, unreadable or in the future. The grace protects queries and exports on other workers. `restore_max_reader_time` must cover the longest query or export.

For a deployment that keeps no earlier PostgreSQL recovery point, set `ducklake.restore_floor: "none"` (or `PORCUPINE_DUCKLAKE_RESTORE_FLOOR=none`). Do not also configure `restore_floor_file`. The operator no longer needs to supply a recovery floor; physical deletion waits for the committed inventory and `cleanup_grace`, while existing reader and restore-hold checks still apply. `restore_window` can be omitted and is ignored in this mode. Keep positive `restore_max_reader_time` and `restore_safety_margin`, and set `cleanup_grace` to cover their sum.

**Only use `none` if you accept losing the ability to restore PostgreSQL to an earlier point.** Such a restore may reference S3 objects that cleanup has permanently deleted. This applies to obsolete analytical files, abandoned uploads, deleted projects and import source objects. Use the same policy on every worker. Leaving both floor settings unset still prevents hosted physical cleanup.

For the direct live writer PostgreSQL records each intended object before upload. Direct compaction jobs instead record their unique attempt prefix, which authorizes immutable output objects for that attempt only. Successful direct commits consume their upload reservation when registering the replacement files. Abandoned job prefixes are reconciled into exact owned keys for restore-safe cleanup, including attempts whose objects appear after interruption. Completed unit records remain until project deletion; bounded job-history and unresolved-prefix retention are not yet implemented. A cleanup pass checks retained references before reclaiming objects from an abandoned attempt. Reclamation waits for the recorded observation to pass the same grace and, unless `restore_floor` is `none`, the same restore floor. An interrupted upload whose object has yet to appear stays in the inventory, even if the project is deleted. Drain earlier hosted workers before upgrading the compaction scheduler so they do not run the legacy compaction loop alongside the new queue.

For the hosted profile, the status adds `snapshots_expired`, `files_deleted` and `last_error`. `last_error` is `restore_guard`, `failed` or `interrupted`; a later successful pass of the same catalog clears it. A refusal by the restore guard does not count as a failed catalog. `waiting_catalogs` and `waiting_reasons` report how many catalogs last encountered each cleanup guard, including `recovery floor not configured`, `recovery floor older than inventory`, `cleanup grace not elapsed` and `recovery floor unavailable or invalid`. Workers log aggregate waiting counts at INFO no more than once every five minutes; real cleanup failures remain WARN with a safe error code.

## Reads and interruption

Porcupine keeps a lease for the full lifetime of every query and export. A reader that began before the cleanup horizon delays expiration and file removal for that catalog until its lease ends. Other project catalogs can continue cleanup. An export can therefore retain old files longer than the default grace period.

Cleanup uses native transactional file replacement. It does not take Porcupine's event-projection write mutex. Standalone and hosted durable ingestion acknowledge after the SQLite queue commits. Hosted buffered ingestion acknowledges memory admission. A native conflict or interrupted pass is reported and retried. On restart, an unfinished cycle becomes eligible for another attempt. Cleanup retains the minimal event tombstones needed to prevent old retries from resurrecting deleted events.

## Inspect progress

An instance administrator can read `ducklake_cleanup` in the existing status response:

```sh
porcupine get-instance-status
```

The HTTP route is `GET /api/v1/status`. In MCP, discover `get-instance-status` through `porcupine_docs`, then execute it through `porcupine_call`.

The report includes the configured retention and grace in seconds, registered/completed/failed/running catalog counts, and the latest attempt and success times. Counts include cold catalogs. `completed_catalogs` means that at least one cycle completed; it does not mean that every historical file has been reclaimed. A failed or interrupted attempt makes the administrator's overall status `degraded` until that catalog succeeds or is deleted. The administrator also receives `import_source_cleanup` with `waiting_scopes` and `waiting_reasons` for recent distinct source cleanup scopes and retired intents observed on the reporting worker. Counts are not a deployment-wide backlog. `hosted_project_cleanup` reports waiting sealed projects from the worker's most recent completed sweep. Expected waits do not degrade the instance. Project-scoped callers do not receive cleanup policy, counts or timestamps.

The report does not list filesystem paths, payloads, project IDs, or native error text. If cleanup stops succeeding, check the deployment logs, available disk, memory and the configured analytical directory before changing retention.

## What this does not erase

This cleanup removes obsolete native snapshots and managed Parquet files. It does not promise physical erasure within 30 days. Backlogs, long readers, repeated failures and disabled cleanup can delay reclamation.

Corrections preserve the original accepted snapshot privately for retry verification. In schema v2, it is stored separately only after correction. That original remains live data until the event is deleted; expiring historical snapshots does not remove it. The minimal deleted-event tombstone contains no event payload.

SQLite free pages and WAL, DuckLake catalog free blocks, stopped-volume backups, filesystem snapshots, S3 object versions, and data already sent to external destinations have separate retention and deletion requirements. This feature does not perform forensic erasure of those copies. It also does not scan the entire analytical directory for orphan files.

Keep a [coordinated backup](../backup-and-restore.md), monitor [instance status](instance-status.md), and distinguish removal from current analytics from reclamation of historical storage.
