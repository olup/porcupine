package lake

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

const (
	hostedCompactionSchedule = "pc_native_compaction"
	hostedCompactionInterval = 10 * time.Minute
	hostedCompactionRetry    = time.Minute
	hostedCompactionClaimTTL = 2 * time.Minute
	hostedCompactionTimeout  = 30 * time.Second
	// Merge any file below half the 8 MB target. A live flush writes one file
	// per table: at 230 events/s per project a 10 s flush wrote 1.3 MB event
	// files, which a 1 MiB filter never merged. Larger files gain little and
	// would waste the single candidate group DuckLake allows per table.
	hostedMergeFileSize = 4 << 20
	// A merge reads every input Parquet file. On a 2 vCPU worker with remote
	// S3, a pass that merged 241 small files took 12 s, about 50 ms per file,
	// while live flushes give up after 5 s. Keep one unit near 2 s there.
	hostedMergeUnitFiles = 32
	// Start no further unit once a pass has run this long, so the last unit
	// finishes well before hostedCompactionTimeout.
	hostedCompactionBudget = 10 * time.Second
)

func (s *DuckLakeStore) claimHostedMaintenance(ctx context.Context, registry *postgresNativeRegistry, table string, at, next time.Time) (nativeCleanupAttempt, error) {
	if err := s.Mu.Lock(ctx); err != nil {
		return nativeCleanupAttempt{}, err
	}
	if s.closed {
		s.Mu.Unlock()
		return nativeCleanupAttempt{}, errors.New("DuckLake is closed")
	}
	due, err := registry.hostedMaintenanceDue(ctx, table, at)
	s.Mu.Unlock()
	if err != nil {
		if ctx.Err() != nil {
			return nativeCleanupAttempt{}, ctx.Err()
		}
		return nativeCleanupAttempt{}, errors.New("DuckLake source unavailable")
	}
	if !due {
		return nativeCleanupAttempt{}, sql.ErrNoRows
	}
	return registry.claimDue(ctx, table, at, next)
}

// CompactHostedDue checks one registered project. The callback owns project
// activity registration and executes only while the normal coordinator owns
// the project. A claim permits scheduling, never native writes by itself.
func (s *DuckLakeStore) CompactHostedDue(ctx context.Context, now time.Time, coordinator *PostgresProjectCoordinator, run func(context.Context, *ProjectWriteSession) (DuckLakeMaintenanceStats, error)) error {
	if coordinator == nil || run == nil || s.SharedCatalog == nil {
		return ErrHostedProjectNotReady
	}
	ctx, cancel := context.WithTimeout(ctx, hostedCompactionTimeout)
	defer cancel()
	registry := s.registry.(*postgresNativeRegistry)
	attempt, err := s.claimHostedMaintenance(ctx, registry, hostedCompactionSchedule, now, now.Add(hostedCompactionClaimTTL))
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	state := "ok"
	next := now.Add(hostedCompactionInterval)
	layout, work, err := registry.hostedCompactionCandidate(ctx, attempt)
	if err == nil && work {
		key := ProjectWriteKey{SourceID: registry.source, ProjectID: attempt.ProjectID}
		var stats DuckLakeMaintenanceStats
		stats, err = runHostedCompaction(ctx, coordinator, key, run)
		if err == nil && (stats.FilesProcessed > 0 || stats.More) {
			// Another group may be eligible, or the pass yielded to a writer.
			// Recheck the new layout on the next tick. Claims favour the least
			// recently attempted project.
			layout, next = 0, now
		}
	}
	switch {
	case errors.Is(err, ErrProjectWriteBusy):
		state, next, err = "waiting", now.Add(hostedCompactionRetry), nil
	case ctx.Err() != nil:
		state, next = "interrupted", now.Add(hostedCompactionRetry)
	case err != nil:
		state, next = "failed", now.Add(hostedCompactionRetry)
	}
	record, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer stop()
	return errors.Join(err, registry.finishHostedCompaction(record, attempt, state, next, layout))
}

func runHostedCompaction(ctx context.Context, coordinator *PostgresProjectCoordinator, key ProjectWriteKey, run func(context.Context, *ProjectWriteSession) (DuckLakeMaintenanceStats, error)) (stats DuckLakeMaintenanceStats, err error) {
	session, err := coordinator.TryAcquire(ctx, key)
	if err != nil {
		return stats, err
	}
	defer func() { err = errors.Join(err, session.Release()) }()
	return run(ctx, session)
}

// Use only PostgreSQL metadata to detect plausible work in an existing
// catalog. Native compaction still decides eligibility, adjacency and the
// candidate groups. Skip a layout already found idle, even if a heuristic
// matched it. The write guards can generate file churn during idle recovery,
// so changes to those tables do not trigger this scheduler.
func (r *postgresNativeRegistry) hostedCompactionCandidate(ctx context.Context, a nativeCleanupAttempt) (layout int64, work bool, err error) {
	ctx, cancel := r.metadataContext(ctx)
	defer cancel()
	p, err := r.lookup(ctx, a.ProjectID)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && (!p.Ready || p.Deleted)) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	schema := SharedNativeSchema(p.CatalogID)
	var exists bool
	var checked int64
	err = r.db.QueryRowContext(ctx, `SELECT to_regclass($1) IS NOT NULL, checked_layout_snapshot
FROM pc_native_compaction WHERE source_id=$2 AND project_id=$3 AND attempt_id=$4 AND state='running'`,
		schema+".ducklake_data_file", r.source, p.ProjectID, a.ID).Scan(&exists, &checked)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && !exists) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	// SharedNativeSchema derives a fixed-format identifier from the checked
	// catalog ID. Read file additions and current eligibility in one snapshot.
	schema = `"` + schema + `"`
	err = r.db.QueryRowContext(ctx, `WITH tables AS (
	SELECT table_id FROM `+schema+`.ducklake_table
	WHERE end_snapshot IS NULL AND table_name NOT IN ('project_write_guard','hosted_write_guard')
), data AS (
	SELECT table_id,begin_snapshot,end_snapshot,file_size_bytes FROM `+schema+`.ducklake_data_file
	JOIN tables USING(table_id)
), deletes AS (
	SELECT begin_snapshot,end_snapshot FROM `+schema+`.ducklake_delete_file
	JOIN tables USING(table_id)
)
SELECT greatest(coalesce((SELECT max(greatest(begin_snapshot,end_snapshot)) FROM data),0),
	coalesce((SELECT max(greatest(begin_snapshot,end_snapshot)) FROM deletes),0)),
	EXISTS(SELECT 1 FROM deletes WHERE end_snapshot IS NULL)
	OR EXISTS(SELECT 1 FROM data WHERE end_snapshot IS NULL AND file_size_bytes<=$1 GROUP BY table_id HAVING count(*)>1)`, hostedMergeFileSize).Scan(&layout, &work)
	return layout, work && layout != checked, err
}

// hostedMergeWindow bounds the input of one merge unit. DuckLake has no limit
// on input files, but older_than restricts candidates to files whose begin
// snapshot precedes the first snapshot at or after that time. Candidates are
// the files DuckLake would consider, in its begin snapshot order. limited is
// false when every candidate fits in window. Otherwise older admits at most
// window candidates, assuming snapshot times follow commit order, as they do
// for writers serialized by the project coordinator. older is invalid when no
// earlier snapshot boundary exists inside the window.
func (r *postgresNativeRegistry) hostedMergeWindow(ctx context.Context, schema string, window int) (older sql.NullTime, limited bool, err error) {
	ctx, cancel := r.metadataContext(ctx)
	defer cancel()
	// schema is quoted from a checked catalog ID, never request input. The
	// boundary is the last surviving snapshot at or before the first excluded
	// candidate; expiry may have removed the candidate's own snapshot.
	var nonEmpty bool
	err = r.db.QueryRowContext(ctx, `WITH candidates AS (
	SELECT d.begin_snapshot,d.data_file_id FROM `+schema+`.ducklake_data_file d
	WHERE d.end_snapshot IS NULL AND d.file_size_bytes<$1 AND NOT EXISTS(
		SELECT 1 FROM `+schema+`.ducklake_delete_file x WHERE x.data_file_id=d.data_file_id AND x.end_snapshot IS NULL)
), bound AS (
	SELECT (SELECT max(snapshot_id) FROM `+schema+`.ducklake_snapshot WHERE snapshot_id<=c.begin_snapshot) AS id
	FROM candidates c ORDER BY c.begin_snapshot,c.data_file_id OFFSET $2 LIMIT 1
)
SELECT coalesce(b.id>(SELECT min(begin_snapshot) FROM candidates),false),
	coalesce((SELECT snapshot_time+interval '1 microsecond' FROM `+schema+`.ducklake_snapshot WHERE snapshot_id<b.id ORDER BY snapshot_id DESC LIMIT 1),
		(SELECT snapshot_time FROM `+schema+`.ducklake_snapshot WHERE snapshot_id=b.id))
FROM bound b`, hostedMergeFileSize, window).Scan(&nonEmpty, &older)
	if errors.Is(err, sql.ErrNoRows) {
		return sql.NullTime{}, false, nil
	}
	if err != nil {
		return sql.NullTime{}, false, err
	}
	older.Valid = older.Valid && nonEmpty
	return older, true, nil
}

func (r *postgresNativeRegistry) finishHostedCompaction(ctx context.Context, attempt nativeCleanupAttempt, state string, next time.Time, layout int64) error {
	ctx, cancel := r.metadataContext(ctx)
	defer cancel()
	_, err := r.db.ExecContext(ctx, `UPDATE pc_native_compaction SET state=$1,next_attempt=$2,
	checked_layout_snapshot=CASE WHEN $1='ok' THEN $3 ELSE checked_layout_snapshot END
WHERE source_id=$4 AND project_id=$5 AND attempt_id=$6 AND state='running'`,
		state, next.UnixMilli(), layout, r.source, attempt.ProjectID, attempt.ID)
	// A newer claim may have superseded this one while native work was joining.
	return err
}
