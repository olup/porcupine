package lake

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

const directLiveUUIDPruneLimit = 1024

func loadDirectLiveUUIDs(ctx context.Context, tx *sql.Tx, scope HostedProjectScope, inputs []LiveCommitInput, earliest time.Time, window time.Duration) (map[string]time.Time, error) {
	uuids := make([][]byte, len(inputs))
	for i, input := range inputs {
		uuids[i] = []byte(input.Event.UUID)
	}
	rows, err := tx.QueryContext(ctx, `SELECT uuid,admitted_at FROM pc_native_direct_live_uuids
WHERE source_id=$1 AND project_id=$2 AND stream_id=$3 AND uuid=ANY($4::bytea[]) AND admitted_at >= $5`,
		scope.Key.SourceID, scope.Key.ProjectID, scope.StreamID, uuids, earliest.Add(-window))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	known := make(map[string]time.Time, len(uuids))
	for rows.Next() {
		var uuid []byte
		var admitted time.Time
		if err := rows.Scan(&uuid, &admitted); err != nil {
			return nil, err
		}
		known[string(uuid)] = admitted
	}
	return known, rows.Err()
}

func writeDirectLiveUUIDs(ctx context.Context, tx *sql.Tx, scope HostedProjectScope, inputs []LiveCommitInput, now time.Time, window time.Duration, stats *DirectLiveCycleStats) error {
	cutoff := now.Add(-window)
	if stats != nil {
		stats.AttemptedPGStatements++
	}
	if _, err := pruneDirectLiveUUIDs(ctx, tx, scope, cutoff, max(directLiveUUIDPruneLimit, 2*len(inputs))); err != nil {
		return err
	}
	uuids := make([][]byte, 0, len(inputs))
	admitted := make([]time.Time, 0, len(inputs))
	for _, input := range inputs {
		at := input.AdmittedAt
		if at.IsZero() {
			at = now
		}
		if !at.Before(cutoff) {
			uuids = append(uuids, []byte(input.Event.UUID))
			admitted = append(admitted, at)
		}
	}
	if len(uuids) == 0 {
		return nil
	}
	if stats != nil {
		stats.AttemptedPGStatements++
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO pc_native_direct_live_uuids(source_id,project_id,stream_id,uuid,admitted_at)
SELECT $1,$2,$3,uuid,max(admitted_at) FROM unnest($4::bytea[],$5::timestamptz[]) AS incoming(uuid,admitted_at) GROUP BY uuid
ON CONFLICT(source_id,project_id,stream_id,uuid) DO UPDATE SET admitted_at=greatest(pc_native_direct_live_uuids.admitted_at,excluded.admitted_at)`,
		scope.Key.SourceID, scope.Key.ProjectID, scope.StreamID, uuids, admitted)
	return err
}

func pruneDirectLiveUUIDs(ctx context.Context, db interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}, scope HostedProjectScope, cutoff time.Time, limit int) (bool, error) {
	result, err := db.ExecContext(ctx, `WITH expired AS (
 SELECT uuid FROM pc_native_direct_live_uuids
 WHERE source_id=$1 AND project_id=$2 AND stream_id=$3 AND admitted_at<$4
 ORDER BY admitted_at,uuid LIMIT $5
)
DELETE FROM pc_native_direct_live_uuids d USING expired
WHERE d.source_id=$1 AND d.project_id=$2 AND d.stream_id=$3 AND d.uuid=expired.uuid AND d.admitted_at<$4`,
		scope.Key.SourceID, scope.Key.ProjectID, scope.StreamID, cutoff, limit)
	if err != nil {
		return false, err
	}
	pruned, err := result.RowsAffected()
	return pruned == int64(limit), err
}

func (r *postgresNativeRegistry) pruneHostedDirectLiveUUIDs(ctx context.Context, scope HostedProjectScope, now time.Time) (bool, error) {
	ctx, cancel := r.metadataContext(ctx)
	defer cancel()
	var window time.Duration
	err := r.db.QueryRowContext(ctx, `SELECT retention_ns FROM pc_native_direct_live_positions
WHERE source_id=$1 AND project_id=$2 AND stream_id=$3`, scope.Key.SourceID, scope.Key.ProjectID, scope.StreamID).Scan(&window)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return pruneDirectLiveUUIDs(ctx, r.db, scope, now.Add(-window), directLiveUUIDPruneLimit)
}

func loadDirectLiveUUIDSnapshot(ctx context.Context, tx *sql.Tx, scope HostedProjectScope) (int64, error) {
	var snapshotID int64
	err := tx.QueryRowContext(ctx, `SELECT snapshot_id FROM pc_native_direct_live_positions
WHERE source_id=$1 AND project_id=$2 AND stream_id=$3`, scope.Key.SourceID, scope.Key.ProjectID, scope.StreamID).Scan(&snapshotID)
	if errors.Is(err, sql.ErrNoRows) {
		return -1, nil
	}
	return snapshotID, err
}

func writeDirectLiveUUIDSnapshot(ctx context.Context, tx *sql.Tx, scope HostedProjectScope, snapshotID int64, window time.Duration) error {
	result, err := tx.ExecContext(ctx, `INSERT INTO pc_native_direct_live_positions(source_id,project_id,stream_id,snapshot_id,retention_ns)
VALUES($1,$2,$3,$4,$5) ON CONFLICT(source_id,project_id,stream_id) DO UPDATE SET
snapshot_id=excluded.snapshot_id,retention_ns=excluded.retention_ns
WHERE pc_native_direct_live_positions.snapshot_id<=excluded.snapshot_id`, scope.Key.SourceID, scope.Key.ProjectID, scope.StreamID, snapshotID, int64(window))
	return directUploadRowCount(result, err, 1)
}

func readDirectDuplicateReceipt(ctx context.Context, db interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, scope HostedProjectScope, batchID string) (string, bool, error) {
	var fingerprint string
	err := db.QueryRowContext(ctx, `SELECT fingerprint FROM pc_native_direct_live_duplicates
WHERE source_id=$1 AND project_id=$2 AND stream_id=$3 AND batch_id=$4`, scope.Key.SourceID, scope.Key.ProjectID, scope.StreamID, batchID).Scan(&fingerprint)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	return fingerprint, err == nil, err
}

// Duplicate-only batches have no native effects. Keep their stable batch
// outcome after the arrival window has expired so a journal retry can't accept
// a batch the writer already rejected as a duplicate.
func writeDirectDuplicateReceipt(ctx context.Context, tx *sql.Tx, scope HostedProjectScope, batchID, fingerprint string) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO pc_native_direct_live_duplicates(source_id,project_id,stream_id,batch_id,fingerprint)
VALUES($1,$2,$3,$4,$5)`, scope.Key.SourceID, scope.Key.ProjectID, scope.StreamID, batchID, fingerprint)
	return err
}
