package lake

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"time"

	"github.com/olup/porcupine/internal/event"
)

// Preparation is not a project writer. Its immutable keys are owned by an
// attempt with a bounded lifetime, independent of any writer fence. The
// deadline is assigned by PostgreSQL, which also decides when to retire it.
const preparedImportLifetime = 2 * time.Minute

type preparedImportUpload struct {
	attempt string
	keys    []string
}

func (s *DuckLakeStore) prepareImportUpload(ctx context.Context, p *PreparedImportChunk) error {
	scope := p.key.Scope
	r, ok := s.registry.(*postgresNativeRegistry)
	if !ok || s.Remote == nil || r.source != scope.Key.SourceID || s.Remote.sourceID != scope.Key.SourceID ||
		scope.CatalogID != SharedNativeCatalogID(scope.Key.SourceID, scope.Key.ProjectID) {
		return ErrProjectWriteFenceStale
	}
	files := slices.Clone(p.files)
	for _, d := range p.deletes {
		if !d.wholeFile {
			files = append(files, d.file)
		}
	}
	if len(files) == 0 {
		return errors.New("prepared import has no objects to upload")
	}
	attempt := preparedImportUpload{attempt: event.NewID(), keys: make([]string, len(files))}
	seen := make(map[string]bool, len(files))
	for i, f := range files {
		if len(f.data) == 0 || f.size != int64(len(f.data)) {
			return errors.New("invalid prepared import object")
		}
		key, err := s.directUploadKey(scope, f.uri)
		if err != nil {
			return err
		}
		if seen[key] {
			return errors.New("duplicate prepared import object path")
		}
		attempt.keys[i] = key
		seen[key] = true
	}
	ctx, cancel := context.WithTimeout(ctx, directLiveCycleTimeout)
	defer cancel()
	deadline, _ := ctx.Deadline()
	putDeadline := deadline.Add(-min(time.Second, max(0, time.Until(deadline))/2))
	putCtx, cancelPUT := context.WithDeadline(ctx, putDeadline)
	defer cancelPUT()
	if err := r.registerPreparedImportUpload(putCtx, scope, p.tenant, p.high, attempt); err != nil {
		// A lost registration response may have left intents. No PUT was
		// started, so any rows we can reach are safe to mark pending.
		_, _ = r.settlePreparedImportUpload(ctx, scope, attempt, nil, attempt.keys)
		return err
	}
	p.upload = attempt
	upload := &directGroupUpload{catalog: p.catalog, files: files, putCtx: putCtx,
		intent: directUploadIntent{Keys: attempt.keys}, results: make([]directGroupPUTResult, len(files))}
	s.runDirectGroupPUTs([]*directGroupUpload{upload})
	upload.recordPUTs(&DirectLiveCycleStats{})
	cancelPUT()
	uploaded, err := r.settlePreparedImportUpload(ctx, scope, attempt, upload.intent.Uploaded, upload.intent.Pending)
	if upload.err != nil {
		return upload.err
	}
	if err != nil {
		return err
	}
	if uploaded != len(files) {
		return ErrImportPreparationStale
	}
	return nil
}

// Lock both registry rows before registering the inventory. This linearizes
// authorization with stream sealing and deletion, without the project writer
// advisory lock. SKIP LOCKED avoids contending with a live commit.
func (r *postgresNativeRegistry) registerPreparedImportUpload(ctx context.Context, scope HostedProjectScope, tenant string, high int64, attempt preparedImportUpload) error {
	ctx, cancel := r.metadataContext(ctx)
	defer cancel()
	result, err := r.db.ExecContext(ctx, `WITH project AS MATERIALIZED (
 SELECT p.project_id FROM pc_native_projects p JOIN pc_native_hosted_streams h USING(source_id,project_id,catalog_id)
 WHERE p.source_id=$1 AND p.project_id=$2 AND p.catalog_id=$3 AND h.stream_id=$4
 AND p.ready=1 AND p.deleted=0 AND NOT p.direct_uploads_sealed
 AND h.state='open' AND h.identity_ready AND h.next_effect_seq=$5 AND (h.tenant_id IS NULL OR h.tenant_id=$6)
 AND NOT EXISTS(SELECT 1 FROM pc_native_hosted_deletion d WHERE d.source_id=$1 AND d.project_id=$2)
 FOR UPDATE OF p,h SKIP LOCKED
), lifetime AS MATERIALIZED (
 SELECT clock_timestamp()+($9::bigint*INTERVAL '1 second') AS expires FROM project
)
INSERT INTO pc_native_direct_uploads(source_id,project_id,catalog_id,stream_id,attempt_id,object_key,state,prepared_until,next_check_at)
SELECT $1,$2,$3,$4,$7,key,'started',expires,expires FROM lifetime CROSS JOIN unnest($8::text[]) AS k(key)`,
		scope.Key.SourceID, scope.Key.ProjectID, scope.CatalogID, scope.StreamID, high, tenant, attempt.attempt, attempt.keys, int64(preparedImportLifetime/time.Second))
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err == nil && n != int64(len(attempt.keys)) {
		return ErrImportPreparationStale
	}
	return err
}

func (r *postgresNativeRegistry) settlePreparedImportUpload(ctx context.Context, scope HostedProjectScope, attempt preparedImportUpload, uploaded, pending []string) (int, error) {
	if len(uploaded)+len(pending) == 0 {
		return 0, nil
	}
	ctx, cancel := r.metadataContext(ctx)
	defer cancel()
	var count int
	err := r.db.QueryRowContext(ctx, `WITH files AS (
 SELECT object_key,'uploaded' AS state FROM unnest($6::text[]) AS keys(object_key)
 UNION ALL SELECT object_key,'pending' FROM unnest($7::text[]) AS keys(object_key)
), eligible AS MATERIALIZED (
 SELECT u.object_key,files.state FROM files JOIN pc_native_direct_uploads u USING(object_key)
 WHERE u.source_id=$1 AND u.project_id=$2 AND u.catalog_id=$3 AND u.stream_id=$4 AND u.attempt_id=$5
 AND u.prepared_until IS NOT NULL AND u.state='started'
 AND (NOT u.retired OR (files.state='pending' AND u.witnessed_at IS NULL))
 FOR UPDATE OF u SKIP LOCKED
), settled AS (
 UPDATE pc_native_direct_uploads u SET state=e.state FROM eligible e
 WHERE u.source_id=$1 AND u.project_id=$2 AND u.object_key=e.object_key RETURNING u.state
)
SELECT count(*) FILTER(WHERE state='uploaded') FROM settled`, scope.Key.SourceID, scope.Key.ProjectID, scope.CatalogID,
		scope.StreamID, attempt.attempt, uploaded, pending).Scan(&count)
	return count, err
}

// Called only inside the transaction holding the actual current project
// writer fence, after validating the pinned snapshot and stream. Claim the
// exact uploaded inventory before writing the catalog; rollback restores
// the rows if any catalog, proof, or commit operation fails.
func claimPreparedImportUpload(ctx context.Context, tx *sql.Tx, scope HostedProjectScope, attempt preparedImportUpload) error {
	if attempt.attempt == "" || len(attempt.keys) == 0 {
		return ErrImportPreparationStale
	}
	result, err := tx.ExecContext(ctx, `DELETE FROM pc_native_direct_uploads
WHERE source_id=$1 AND project_id=$2 AND catalog_id=$3 AND stream_id=$4 AND attempt_id=$5
AND prepared_until>clock_timestamp() AND NOT retired AND state='uploaded' AND object_key=ANY($6::text[])`,
		scope.Key.SourceID, scope.Key.ProjectID, scope.CatalogID, scope.StreamID, attempt.attempt, attempt.keys)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err == nil && n != int64(len(attempt.keys)) {
		return ErrImportPreparationStale
	}
	return err
}
