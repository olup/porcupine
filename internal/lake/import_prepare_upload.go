package lake

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"time"

	"github.com/olup/porcupine/internal/event"
	"golang.org/x/sync/errgroup"
)

// Preparation is not a project writer. Its immutable keys are owned by an
// attempt with a bounded lifetime, independent of any writer fence. The
// deadline is assigned by PostgreSQL, which also decides when to retire it.
const preparedImportLifetime = 2 * time.Minute
const preparedImportWindowLifetime = 15 * time.Minute

type preparedImportUpload struct {
	attempt  string
	keys     []string
	lifetime time.Duration
}

// Limit imports to a subset of the shared PUT slots. The cap is global to
// the store, including both waves and any simultaneous import preparation.
const preparedImportPUTWorkers = 16

func (s *DuckLakeStore) preparedImportRegistry(scope HostedProjectScope) (*postgresNativeRegistry, error) {
	r, ok := s.registry.(*postgresNativeRegistry)
	if !ok || s.Remote == nil || r.source != scope.Key.SourceID || s.Remote.sourceID != scope.Key.SourceID ||
		scope.CatalogID != SharedNativeCatalogID(scope.Key.SourceID, scope.Key.ProjectID) {
		return nil, ErrProjectWriteFenceStale
	}
	return r, nil
}

func importUploadFiles(files []directFile, deletes []directDelete) []directFile {
	files = slices.Clone(files)
	for _, d := range deletes {
		if !d.wholeFile {
			files = append(files, d.file)
		}
	}
	return files
}

func (s *DuckLakeStore) preparedImportKeys(scope HostedProjectScope, files []directFile, prior []string) ([]string, error) {
	if len(files) == 0 {
		return nil, errors.New("prepared import has no objects to upload")
	}
	keys := make([]string, len(files))
	seen := make(map[string]bool, len(prior)+len(files))
	for _, key := range prior {
		seen[key] = true
	}
	for i, f := range files {
		if err := f.validateStagedObject(); err != nil {
			return nil, err
		}
		key, err := s.directUploadKey(scope, f.uri)
		if err != nil {
			return nil, err
		}
		if seen[key] {
			return nil, errors.New("duplicate prepared import object path")
		}
		keys[i] = key
		seen[key] = true
	}
	return keys, nil
}

func (s *DuckLakeStore) prepareImportUpload(ctx context.Context, p *PreparedImportChunk) error {
	if p.key.PolicyVersion == 3 {
		return s.prepareImportWindowUpload(ctx, p)
	}
	r, err := s.preparedImportRegistry(p.key.Scope)
	if err != nil {
		return err
	}
	files := importUploadFiles(p.files, p.deletes)
	keys, err := s.preparedImportKeys(p.key.Scope, files, nil)
	if err != nil {
		return err
	}
	attempt := preparedImportUpload{attempt: event.NewID(), keys: keys}
	p.upload = attempt
	return s.uploadPreparedImportBatch(ctx, r, p, attempt, nil, files, nil)
}

// The identity, cursor and positional-delete files are ready once the pinned
// reader is closed. Upload them while the period encoders stage the event
// files. Both waves use the same attempt and install in one transaction.
func (s *DuckLakeStore) prepareImportPeriodUpload(ctx context.Context, p *PreparedImportChunk, early []directFile, accepted []PreparedLakeProjection) error {
	r, err := s.preparedImportRegistry(p.key.Scope)
	if err != nil {
		return err
	}
	firstFiles := importUploadFiles(early, p.deletes)
	keys, err := s.preparedImportKeys(p.key.Scope, firstFiles, nil)
	if err != nil {
		return err
	}
	first := preparedImportUpload{attempt: event.NewID(), keys: keys}
	registered := make(chan struct{})
	group, groupCtx := errgroup.WithContext(ctx)
	group.Go(func() error {
		return s.uploadPreparedImportBatch(groupCtx, r, p, first, nil, firstFiles, registered)
	})
	var events []directFile
	var secondKeys []string
	group.Go(func() error {
		var err error
		events, err = p.catalog.stageHistoricalPeriodEvents(groupCtx, accepted)
		if err != nil || len(events) == 0 {
			return err
		}
		secondKeys, err = s.preparedImportKeys(p.key.Scope, events, first.keys)
		if err != nil {
			return err
		}
		select {
		case <-registered:
		case <-groupCtx.Done():
			return context.Cause(groupCtx)
		}
		second := preparedImportUpload{attempt: first.attempt, keys: secondKeys}
		return s.uploadPreparedImportBatch(groupCtx, r, p, second, first.keys, events, nil)
	})
	if err := group.Wait(); err != nil {
		return err
	}
	p.files = append(events, early...)
	p.upload = preparedImportUpload{attempt: first.attempt, keys: append(first.keys, secondKeys...)}
	return nil
}

func (s *DuckLakeStore) uploadPreparedImportBatch(ctx context.Context, r *postgresNativeRegistry, p *PreparedImportChunk, attempt preparedImportUpload, prior []string, files []directFile, registered chan<- struct{}) error {
	scope := p.key.Scope
	ctx, cancel := context.WithTimeout(ctx, directLiveCycleTimeout)
	defer cancel()
	deadline, _ := ctx.Deadline()
	putDeadline := deadline.Add(-min(time.Second, max(0, time.Until(deadline))/2))
	putCtx, cancelPUT := context.WithDeadline(ctx, putDeadline)
	defer cancelPUT()
	var err error
	if len(prior) == 0 {
		err = r.registerPreparedImportUpload(putCtx, scope, p.tenant, p.high, attempt)
	} else {
		err = r.registerPreparedImportUploadBatch(putCtx, scope, p.tenant, p.high, attempt, prior)
	}
	if err != nil {
		// A lost registration response may have left intents. No PUT was
		// started, so any rows we can reach are safe to mark pending.
		_, _ = r.settlePreparedImportUpload(ctx, scope, attempt, nil, attempt.keys)
		return err
	}
	if registered != nil {
		close(registered)
	}
	upload := &directGroupUpload{catalog: p.catalog, files: files, putCtx: putCtx,
		intent: directUploadIntent{Keys: attempt.keys}, results: make([]directGroupPUTResult, len(files))}
	if p.key.PolicyVersion == 2 {
		upload.putSlots = s.importPUTSlots
	}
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
	return r.registerPreparedImportUploadBatch(ctx, scope, tenant, high, attempt, nil)
}

func (r *postgresNativeRegistry) registerPreparedImportUploadBatch(ctx context.Context, scope HostedProjectScope, tenant string, high int64, attempt preparedImportUpload, prior []string) error {
	lifetime := attempt.lifetime
	if lifetime == 0 {
		lifetime = preparedImportLifetime
	}
	if lifetime != preparedImportLifetime && lifetime != preparedImportWindowLifetime {
		return ErrImportPreparationStale
	}
	if prior == nil {
		prior = []string{}
	}
	ctx, cancel := r.metadataContext(ctx)
	defer cancel()
	result, err := r.db.ExecContext(ctx, `WITH project AS MATERIALIZED (
 SELECT p.project_id FROM pc_native_projects p JOIN pc_native_hosted_streams h USING(source_id,project_id,catalog_id)
 WHERE p.source_id=$1 AND p.project_id=$2 AND p.catalog_id=$3 AND h.stream_id=$4
 AND p.ready=1 AND p.deleted=0 AND NOT p.direct_uploads_sealed
 AND h.state='open' AND h.identity_ready AND h.next_effect_seq=$5 AND (h.tenant_id IS NULL OR h.tenant_id=$6)
 AND NOT EXISTS(SELECT 1 FROM pc_native_hosted_deletion d WHERE d.source_id=$1 AND d.project_id=$2)
 FOR UPDATE OF p,h SKIP LOCKED
), prior AS MATERIALIZED (
 SELECT count(*) AS count,min(prepared_until) AS expires FROM pc_native_direct_uploads
 WHERE source_id=$1 AND project_id=$2 AND catalog_id=$3 AND stream_id=$4 AND attempt_id=$7
 AND object_key=ANY($10::text[]) AND state IN ('started','uploaded') AND NOT retired AND prepared_until>clock_timestamp()
), lifetime AS MATERIALIZED (
 SELECT coalesce(prior.expires,clock_timestamp()+($9::bigint*INTERVAL '1 second')) AS expires
 FROM project CROSS JOIN prior WHERE prior.count=cardinality($10::text[])
)
INSERT INTO pc_native_direct_uploads(source_id,project_id,catalog_id,stream_id,attempt_id,object_key,state,prepared_until,next_check_at)
SELECT $1,$2,$3,$4,$7,key,'started',expires,expires FROM lifetime CROSS JOIN unnest($8::text[]) AS k(key) WHERE expires>clock_timestamp()`,
		scope.Key.SourceID, scope.Key.ProjectID, scope.CatalogID, scope.StreamID, high, tenant, attempt.attempt, attempt.keys, int64(lifetime/time.Second), prior)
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
