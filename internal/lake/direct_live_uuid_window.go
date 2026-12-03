package lake

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

const directLiveUUIDPruneLimit = 1024

// Read expired matches too. Selection still compares each input's arrival
// against the window, and an expired match may need an upsert if pruning
// hasn't reached its row yet.
func loadDirectLiveUUIDs(ctx context.Context, tx *sql.Tx, scope HostedProjectScope, inputs []LiveCommitInput) (int64, map[string]time.Time, error) {
	uuids := make([][]byte, len(inputs))
	for i, input := range inputs {
		uuids[i] = []byte(input.Event.UUID)
	}
	rows, err := tx.QueryContext(ctx, `SELECT p.snapshot_id,u.uuid,u.admitted_at
FROM pc_native_direct_live_positions p
LEFT JOIN pc_native_direct_live_uuids u ON u.scope_id=p.scope_id AND u.uuid=ANY($4::bytea[])
WHERE p.source_id=$1 AND p.project_id=$2 AND p.stream_id=$3`,
		scope.Key.SourceID, scope.Key.ProjectID, scope.StreamID, uuids)
	if err != nil {
		return 0, nil, err
	}
	defer rows.Close()
	snapshot := int64(-1)
	var known map[string]time.Time
	for rows.Next() {
		var uuid []byte
		var admitted sql.NullTime
		if err := rows.Scan(&snapshot, &uuid, &admitted); err != nil {
			return 0, nil, err
		}
		if admitted.Valid {
			if known == nil {
				known = make(map[string]time.Time)
			}
			known[string(uuid)] = admitted.Time
		}
	}
	return snapshot, known, rows.Err()
}

func writeDirectLiveUUIDs(ctx context.Context, tx *sql.Tx, scopeID int64, inputs []LiveCommitInput, now time.Time, window time.Duration, insertOnly bool, stats *DirectLiveCycleStats) error {
	cutoff := now.Add(-window)
	if stats != nil {
		stats.AttemptedPGStatements++
	}
	if _, err := pruneDirectLiveUUIDs(ctx, tx, scopeID, cutoff, max(directLiveUUIDPruneLimit, 2*len(inputs))); err != nil {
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
	const insert = `INSERT INTO pc_native_direct_live_uuids(scope_id,uuid,admitted_at)`
	statement := insert + `
SELECT $1,uuid,admitted_at FROM unnest($2::bytea[],$3::timestamptz[]) AS incoming(uuid,admitted_at)`
	if !insertOnly {
		statement = insert + `
SELECT $1,uuid,max(admitted_at) FROM unnest($2::bytea[],$3::timestamptz[]) AS incoming(uuid,admitted_at) GROUP BY uuid
ON CONFLICT(scope_id,uuid) DO UPDATE SET admitted_at=excluded.admitted_at
WHERE pc_native_direct_live_uuids.admitted_at<excluded.admitted_at`
	}
	_, err := tx.ExecContext(ctx, statement, scopeID, uuids, admitted)
	return err
}

func pruneDirectLiveUUIDs(ctx context.Context, db interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}, scopeID int64, cutoff time.Time, limit int) (bool, error) {
	result, err := db.ExecContext(ctx, `DELETE FROM pc_native_direct_live_uuids
WHERE ctid=ANY(ARRAY(
 SELECT ctid FROM pc_native_direct_live_uuids WHERE scope_id=$1 AND admitted_at<$2 ORDER BY admitted_at LIMIT $3
)) AND scope_id=$1 AND admitted_at<$2`, scopeID, cutoff, limit)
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
	var scopeID int64
	err := r.db.QueryRowContext(ctx, `SELECT scope_id,retention_ns FROM pc_native_direct_live_positions
WHERE source_id=$1 AND project_id=$2 AND stream_id=$3`, scope.Key.SourceID, scope.Key.ProjectID, scope.StreamID).Scan(&scopeID, &window)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return pruneDirectLiveUUIDs(ctx, r.db, scopeID, now.Add(-window), directLiveUUIDPruneLimit)
}

func writeDirectLiveUUIDSnapshot(ctx context.Context, tx *sql.Tx, scope HostedProjectScope, snapshotID int64, window time.Duration) (int64, error) {
	var scopeID int64
	err := tx.QueryRowContext(ctx, `INSERT INTO pc_native_direct_live_positions(source_id,project_id,stream_id,snapshot_id,retention_ns)
VALUES($1,$2,$3,$4,$5) ON CONFLICT(source_id,project_id,stream_id) DO UPDATE SET
snapshot_id=excluded.snapshot_id,retention_ns=excluded.retention_ns
WHERE pc_native_direct_live_positions.snapshot_id<=excluded.snapshot_id RETURNING scope_id`,
		scope.Key.SourceID, scope.Key.ProjectID, scope.StreamID, snapshotID, int64(window)).Scan(&scopeID)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, ErrProjectWriteFenceStale
	}
	return scopeID, err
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
