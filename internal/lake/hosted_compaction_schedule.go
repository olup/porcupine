package lake

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

const (
	hostedCompactionSchedule = "pc_native_compaction"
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

func runHostedCompaction(ctx context.Context, coordinator *PostgresProjectCoordinator, key ProjectWriteKey, run func(context.Context, *ProjectWriteSession) (DuckLakeMaintenanceStats, error)) (stats DuckLakeMaintenanceStats, err error) {
	session, err := coordinator.TryAcquire(ctx, key)
	if err != nil {
		return stats, err
	}
	defer func() { err = errors.Join(err, session.Release()) }()
	return run(ctx, session)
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
