package lake

import (
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"
)

const directLiveUUIDPruneLimit = 1024

// Read expired matches too. Selection compares each input's arrival against
// the window, and an expired match may need an upsert if pruning has not reached it.
const directLiveUUIDWindowSQL = `SELECT i.snapshot_id,
 (SELECT json_object_agg(encode(u.uuid,'hex'),u.admitted_at) FROM pc_native_direct_live_uuids u
  WHERE u.scope_id=i.scope_id AND u.uuid=ANY($4::bytea[])) AS matches
FROM pc_native_direct_live_positions i WHERE i.source_id=$1 AND i.project_id=$2 AND i.stream_id=$3`

type directLiveUUIDWindow struct {
	snapshot int64
	known    map[string]time.Time
}

func directLiveInputUUIDs(inputs []LiveCommitInput) [][]byte {
	uuids := make([][]byte, len(inputs))
	for i, input := range inputs {
		uuids[i] = []byte(input.Event.UUID)
	}
	return uuids
}

func decodeDirectLiveUUIDWindow(snapshot sql.NullInt64, raw []byte) (directLiveUUIDWindow, error) {
	if !snapshot.Valid {
		return directLiveUUIDWindow{snapshot: -1}, nil
	}
	window := directLiveUUIDWindow{snapshot: snapshot.Int64}
	if len(raw) > 0 {
		var encoded map[string]time.Time
		if err := json.Unmarshal(raw, &encoded); err != nil {
			return window, err
		}
		window.known = make(map[string]time.Time, len(encoded))
		for hexUUID, admitted := range encoded {
			uuid, err := hex.DecodeString(hexUUID)
			if err != nil {
				return window, err
			}
			window.known[string(uuid)] = admitted
		}
	}
	return window, nil
}

// Persist the UUID watermark, duplicate receipt or completed uploads together.
// A UUID refreshed in this batch is excluded from pruning so one statement
// never updates and deletes the same row.
func (s *DuckLakeStore) writeDirectLiveIndex(ctx context.Context, tx *sql.Tx, p *directPreparedLive, snapshot int64, completedUploads int) (int64, error) {
	scope := p.member.Batch.Scope
	if completedUploads > 0 {
		if _, err := s.directUploadRegistry(scope, p.fence); err != nil {
			return 0, err
		}
	}
	cutoff := p.now.Add(-p.window)
	uuids := make([][]byte, 0, len(p.effective))
	admitted := make([]time.Time, 0, len(p.effective))
	for _, input := range p.effective {
		at := input.AdmittedAt
		if at.IsZero() {
			at = p.now
		}
		if !at.Before(cutoff) {
			uuids = append(uuids, []byte(input.Event.UUID))
			admitted = append(admitted, at)
		}
	}
	incoming := `SELECT scope_id,uuid,admitted_at FROM position CROSS JOIN unnest($6::bytea[],$7::timestamptz[]) AS incoming(uuid,admitted_at)`
	if !p.uuidInsertOnly {
		incoming = `SELECT scope_id,uuid,max(admitted_at) FROM position
 CROSS JOIN unnest($6::bytea[],$7::timestamptz[]) AS incoming(uuid,admitted_at) GROUP BY scope_id,uuid
 ON CONFLICT(scope_id,uuid) DO UPDATE SET admitted_at=excluded.admitted_at
 WHERE pc_native_direct_live_uuids.admitted_at<excluded.admitted_at`
	}
	limit := 0
	if len(p.effective) > 0 {
		limit = max(directLiveUUIDPruneLimit, 2*len(p.effective))
	}
	p.stats.AttemptedPGStatements++
	var scopeID int64
	var uploaded int
	err := tx.QueryRowContext(ctx, `WITH position AS (
 INSERT INTO pc_native_direct_live_positions(source_id,project_id,stream_id,snapshot_id,retention_ns)
 VALUES($1,$2,$3,$4,$5) ON CONFLICT(source_id,project_id,stream_id) DO UPDATE SET
 snapshot_id=excluded.snapshot_id,retention_ns=excluded.retention_ns
 WHERE pc_native_direct_live_positions.snapshot_id<=excluded.snapshot_id RETURNING scope_id
), pruned AS (
 DELETE FROM pc_native_direct_live_uuids u USING position p
 WHERE u.scope_id=p.scope_id AND u.admitted_at<$8 AND u.ctid=ANY(ARRAY(
  SELECT ctid FROM pc_native_direct_live_uuids
  WHERE scope_id=p.scope_id AND admitted_at<$8 AND uuid<>ALL($6::bytea[]) ORDER BY admitted_at LIMIT $9
 ))
), indexed AS (
 INSERT INTO pc_native_direct_live_uuids(scope_id,uuid,admitted_at)
 `+incoming+`
), receipt AS (
 INSERT INTO pc_native_direct_live_duplicates(source_id,project_id,stream_id,batch_id,fingerprint)
 SELECT $1,$2,$3,$10,$11 FROM position WHERE $11<>''
), uploads AS (
 DELETE FROM pc_native_direct_uploads WHERE source_id=$1 AND project_id=$2 AND stream_id=$3
 AND catalog_id=$12 AND fence_epoch=$13 AND fence_nonce=$14 AND attempt_id=$15 AND NOT retired AND state='uploaded'
 AND EXISTS(SELECT 1 FROM position)
 RETURNING 1
)
SELECT scope_id,(SELECT count(*) FROM uploads) FROM position`, scope.Key.SourceID, scope.Key.ProjectID, scope.StreamID,
		snapshot, int64(p.window), uuids, admitted, cutoff, limit, p.member.Batch.ID, p.duplicateFingerprint,
		scope.CatalogID, p.fence.Epoch, p.fence.AcquisitionID, p.attemptID).Scan(&scopeID, &uploaded)
	if errors.Is(err, sql.ErrNoRows) || err == nil && uploaded != completedUploads {
		return 0, ErrProjectWriteFenceStale
	}
	return scopeID, err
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
