package lake

import (
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"time"
)

const directLiveUUIDPruneLimit = 1024

// Read expired matches too. Selection compares each input's arrival against
// the window, and an expired match may need an upsert if pruning has not reached it.
const directLiveUUIDWindowSQL = `SELECT i.snapshot_id,
 (SELECT json_object_agg(encode(u.uuid_key,'hex'),u.admitted_at) FROM pc_native_direct_live_uuids u
  WHERE u.scope_id=i.scope_id AND u.uuid_key=ANY($4::bytea[])) AS matches
FROM pc_native_direct_live_positions i WHERE i.source_id=$1 AND i.project_id=$2 AND i.stream_id=$3`

type directLiveUUIDWindow struct {
	snapshot int64
	known    map[string]time.Time
}

func directLiveInputUUIDs(inputs []LiveCommitInput) [][]byte {
	uuids := make([][]byte, len(inputs))
	for i, input := range inputs {
		uuids[i] = directLiveUUIDKey(input.Event.UUID)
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
			value, err := directLiveUUIDFromKey(uuid)
			if err != nil {
				return window, err
			}
			window.known[value] = admitted
		}
	}
	return window, nil
}

type directLiveFileMutation struct {
	files, retired, stats string
	claimArgs             []any
	queryOwnedTime        bool
}

// The prepared statistics and pinned snapshot come from the same read. A
// DuckLake writer must claim this snapshot before changing the statistics,
// so a successful claim makes the prepared merge current.
const directLiveCommitClaimCTEs = directSnapshotHeadCTE + `, claimed AS (
 INSERT INTO meta.ducklake_snapshot(snapshot_id,snapshot_time,schema_version,next_catalog_id,next_file_id)
 SELECT snapshot_id+1,clock_timestamp(),schema_version,next_catalog_id,$23 FROM latest
 WHERE snapshot_id=$4::bigint-1 AND schema_version=$19 AND next_catalog_id=$20 AND next_file_id=$21 AND snapshot_time=$22
 RETURNING snapshot_id
), changed AS (
 INSERT INTO meta.ducklake_snapshot_changes(snapshot_id,changes_made,author,commit_extra_info)
 SELECT snapshot_id,$24,CASE WHEN $25<>'' THEN 'porcupine-bookkeeping-v1' END,nullif($25,'') FROM claimed
 RETURNING snapshot_id
), `

// Persist the UUID watermark, duplicate receipt or completed uploads together.
// A UUID refreshed in this batch is excluded from pruning so one statement
// never updates and deletes the same row.
func (s *DuckLakeStore) writeDirectLiveIndex(ctx context.Context, tx *sql.Tx, p *directPreparedLive, snapshot int64, completedUploads int) (int64, error) {
	return s.writeDirectLiveMetadata(ctx, tx, p, snapshot, completedUploads, nil)
}

func (s *DuckLakeStore) writeDirectLiveMetadata(ctx context.Context, tx *sql.Tx, p *directPreparedLive, snapshot int64,
	completedUploads int, mutation *directLiveFileMutation) (int64, error) {
	mutationSQL := directLiveMutationSQL(p, snapshot, mutation)
	if completedUploads > 0 {
		if _, err := s.directUploadRegistry(p.member.Batch.Scope, p.fence); err != nil {
			return 0, err
		}
	}
	p.stats.AttemptedPGStatements++
	var result directLiveMutationResult
	err := tx.QueryRowContext(ctx, "WITH "+mutationSQL.ctes+" SELECT "+mutationSQL.result,
		directCatalogArgs(mutationSQL.args)...).Scan(&result.scopeID, &result.uploaded, &result.snapshotClaimed)
	if err != nil {
		return 0, directSnapshotWriteError(err)
	}
	return result.scopeID.Int64, result.validate(completedUploads)
}

type directLiveMutationResult struct {
	scopeID         sql.NullInt64
	uploaded        int
	snapshotClaimed bool
}

func (r directLiveMutationResult) validate(completedUploads int) error {
	if !r.snapshotClaimed {
		return errDirectSnapshotConflict
	}
	if !r.scopeID.Valid || r.uploaded != completedUploads {
		return ErrProjectWriteFenceStale
	}
	return nil
}

type directLiveMutationQuery struct {
	ctes, result string
	args         []any
}

func directLiveMutationSQL(p *directPreparedLive, snapshot int64, mutation *directLiveFileMutation) directLiveMutationQuery {
	scope := p.member.Batch.Scope
	cutoff := p.now.Add(-p.window)
	uuids := make([][]byte, 0, len(p.effective))
	admitted := make([]time.Time, 0, len(p.effective))
	for _, input := range p.effective {
		at := input.AdmittedAt
		if at.IsZero() {
			at = p.now
		}
		if !at.Before(cutoff) {
			uuids = append(uuids, directLiveUUIDKey(input.Event.UUID))
			admitted = append(admitted, at)
		}
	}
	incoming := `SELECT scope_id,uuid,admitted_at FROM position CROSS JOIN unnest($6::bytea[],$7::timestamptz[]) AS incoming(uuid,admitted_at)`
	if !p.uuidInsertOnly {
		incoming = `SELECT scope_id,uuid,max(admitted_at) FROM position
 CROSS JOIN unnest($6::bytea[],$7::timestamptz[]) AS incoming(uuid,admitted_at) GROUP BY scope_id,uuid
 ON CONFLICT(scope_id,uuid_key) DO UPDATE SET admitted_at=excluded.admitted_at
 WHERE pc_native_direct_live_uuids.admitted_at<excluded.admitted_at`
	}
	limit := 0
	if len(p.effective) > 0 {
		limit = max(directLiveUUIDPruneLimit, 2*len(p.effective))
	}
	args := []any{scope.Key.SourceID, scope.Key.ProjectID, scope.StreamID,
		snapshot, int64(p.window), uuids, admitted, cutoff, limit, p.member.Batch.ID, p.duplicateFingerprint,
		scope.CatalogID, p.fence.Epoch, p.fence.AcquisitionID, p.attemptID}
	prefix, guard, claimed := "", "", "true"
	files, retired, statistics := "$16", "$17", "$18"
	if mutation != nil && len(mutation.claimArgs) > 0 {
		claim := directLiveCommitClaimCTEs
		if mutation.queryOwnedTime {
			claim = strings.Replace(claim, "clock_timestamp()", "statement_timestamp()", 1)
		}
		prefix = p.catalog.sql(claim)
		claimed = "EXISTS (SELECT FROM changed)"
		guard = " WHERE " + claimed
		files = "(SELECT $16::jsonb FROM changed)"
		retired = "(SELECT $17::jsonb FROM changed)"
		statistics = "(SELECT $18::jsonb FROM changed)"
	}
	ctes := prefix + directLiveIndexCTEs(incoming, guard)
	if mutation != nil {
		ctes += p.catalog.sql(", " + directRegisterFileCTEs("$4", files, retired, statistics) +
			directFilePartitionCTE + ", file_stats AS (" + directWriteFileStatsSQL + ")")
		args = append(args, mutation.files, mutation.retired, mutation.stats)
		args = append(args, mutation.claimArgs...)
	}
	return directLiveMutationQuery{ctes: ctes, args: args,
		result: "(SELECT scope_id FROM position),(SELECT count(*) FROM uploads)," + claimed}
}

func directLiveIndexCTEs(incoming, guard string) string {
	return `position AS (
 INSERT INTO pc_native_direct_live_positions(source_id,project_id,stream_id,snapshot_id,retention_ns)
 SELECT $1,$2,$3,$4,$5` + guard + ` ON CONFLICT(source_id,project_id,stream_id) DO UPDATE SET
 snapshot_id=excluded.snapshot_id,retention_ns=excluded.retention_ns
 WHERE pc_native_direct_live_positions.snapshot_id<=excluded.snapshot_id RETURNING scope_id
), pruned AS (
 DELETE FROM pc_native_direct_live_uuids u
 WHERE u.ctid=ANY(ARRAY(
  SELECT ctid FROM pc_native_direct_live_uuids
  WHERE scope_id=(SELECT scope_id FROM position) AND admitted_at<$8 AND uuid_key<>ALL($6::bytea[]) ORDER BY admitted_at LIMIT $9
 )) AND u.scope_id=(SELECT scope_id FROM position) AND u.admitted_at<$8
), indexed AS (
 INSERT INTO pc_native_direct_live_uuids(scope_id,uuid_key,admitted_at)
 ` + incoming + `
), receipt AS (
 INSERT INTO pc_native_direct_live_duplicates(source_id,project_id,stream_id,batch_id,fingerprint)
 SELECT $1,$2,$3,$10,$11 FROM position WHERE $11<>''
), uploads AS (
 DELETE FROM pc_native_direct_uploads WHERE source_id=$1 AND project_id=$2 AND stream_id=$3
 AND catalog_id=$12 AND fence_epoch=$13 AND fence_nonce=$14 AND attempt_id=$15 AND NOT retired AND state='uploaded'
 AND EXISTS(SELECT 1 FROM position)
 RETURNING 1
)`
}

// The uncorrelated TID arrays in both prune statements let PostgreSQL select
// the bounded candidates once, then fetch them by TID rather than scan the
// UUID table for a join with the position. Keep scope and expiry as delete
// filters for concurrent-update rechecks.
// Compute the cutoff at PostgreSQL's microsecond precision, rounding the
// difference down after subtracting the full nanosecond retention window.
const pruneDirectLiveUUIDsSQL = `WITH position AS (
 SELECT scope_id, $4::timestamptz - make_interval(secs => (retention_ns/1000000000)::float8)
  + interval '1 microsecond' * (($5::bigint-retention_ns%1000000000+1000000000)/1000-1000000) AS cutoff
 FROM pc_native_direct_live_positions WHERE source_id=$1 AND project_id=$2 AND stream_id=$3
), pruned AS (
 DELETE FROM pc_native_direct_live_uuids u
 WHERE u.ctid=ANY(ARRAY(
  SELECT ctid FROM pc_native_direct_live_uuids
  WHERE scope_id=(SELECT scope_id FROM position) AND admitted_at<(SELECT cutoff FROM position) ORDER BY admitted_at LIMIT $6
 )) AND u.scope_id=(SELECT scope_id FROM position) AND u.admitted_at<(SELECT cutoff FROM position)
 RETURNING 1
)
SELECT count(*)=$6 FROM pruned`

func pruneDirectLiveUUIDs(ctx context.Context, db interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, scope HostedProjectScope, now time.Time, limit int) (bool, error) {
	var more bool
	err := db.QueryRowContext(ctx, pruneDirectLiveUUIDsSQL, directCatalogArgs([]any{
		scope.Key.SourceID, scope.Key.ProjectID, scope.StreamID, now.Truncate(time.Second), now.Nanosecond(), limit,
	})...).Scan(&more)
	return more, err
}

func (r *postgresNativeRegistry) pruneHostedDirectLiveUUIDs(ctx context.Context, scope HostedProjectScope, now time.Time) (bool, error) {
	ctx, cancel := r.metadataContext(ctx)
	defer cancel()
	return pruneDirectLiveUUIDs(ctx, r.db, scope, now, directLiveUUIDPruneLimit)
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
