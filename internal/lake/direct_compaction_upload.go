package lake

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/olup/porcupine/internal/event"
)

// Closed-period PUTs can take longer than the small train objects. Bound
// each upload independently inside the attempt deadline, without mutating
// the shared S3 client's settings. GETs use the usual progress timeout.
func directCompactionTransferTimeout(base time.Duration, size int64) time.Duration {
	return min(40*time.Second, max(base, time.Second+time.Duration(size)*time.Second/(8<<20)))
}

func directCompactionTransferOptions(size int64) func(*s3.Options) {
	return func(options *s3.Options) {
		if client, ok := options.HTTPClient.(*http.Client); ok {
			clone := *client
			clone.Timeout = directCompactionTransferTimeout(client.Timeout, size)
			options.HTTPClient = &clone
		}
	}
}

func (s *DuckLakeStore) prepareClosedCompactionUpload(ctx context.Context, p *preparedHostedCompaction) error {
	scope := p.scope
	r, ok := s.registry.(*postgresNativeRegistry)
	if !ok || s.Remote == nil || r.source != scope.Key.SourceID || s.Remote.sourceID != scope.Key.SourceID ||
		scope.CatalogID != SharedNativeCatalogID(scope.Key.SourceID, scope.Key.ProjectID) {
		return ErrProjectWriteFenceStale
	}
	var files []directFile
	for _, replacement := range p.replacements {
		files = append(files, replacement.outputs...)
	}
	if len(files) == 0 {
		return errors.New("closed compaction has no objects to upload")
	}
	attempt := preparedImportUpload{attempt: event.NewID(), keys: make([]string, len(files))}
	seen := make(map[string]bool, len(files))
	for i, f := range files {
		if err := f.validateStagedObject(); err != nil {
			return err
		}
		key, err := s.directUploadKey(scope, f.uri)
		if err != nil {
			return err
		}
		if seen[key] {
			return errors.New("duplicate prepared compaction object path")
		}
		attempt.keys[i], seen[key] = key, true
	}
	ctx, cancel := context.WithTimeout(ctx, directClosedUploadBudget)
	defer cancel()
	deadline, _ := ctx.Deadline()
	putDeadline := deadline.Add(-min(time.Second, max(0, time.Until(deadline))/2))
	putCtx, cancelPUT := context.WithDeadline(ctx, putDeadline)
	defer cancelPUT()
	if err := r.registerPreparedCompactionUpload(putCtx, scope, attempt); err != nil {
		// A lost registration response may leave rows, but no PUT was sent.
		_, _ = r.settlePreparedImportUpload(ctx, scope, attempt, nil, attempt.keys)
		return err
	}
	p.upload = &directGroupUpload{catalog: p.catalog, prepared: true, files: files, putCtx: putCtx,
		intent: directUploadIntent{AttemptID: attempt.attempt, Keys: attempt.keys}, results: make([]directGroupPUTResult, len(files))}
	s.runDirectGroupPUTs([]*directGroupUpload{p.upload})
	p.upload.recordPUTs(&DirectLiveCycleStats{})
	cancelPUT()
	uploaded, err := r.settlePreparedImportUpload(ctx, scope, attempt, p.upload.intent.Uploaded, p.upload.intent.Pending)
	if p.upload.err != nil {
		return p.upload.err
	}
	if err != nil {
		return err
	}
	if uploaded != len(files) {
		return ErrProjectWriteFenceStale
	}
	return nil
}

// The same prepared inventory and expiry contract as historical imports,
// without the import-only logical high-water restriction: an unrelated
// append is legal, provided the selected files still match at installation.
func (r *postgresNativeRegistry) registerPreparedCompactionUpload(ctx context.Context, scope HostedProjectScope, attempt preparedImportUpload) error {
	ctx, cancel := r.metadataContext(ctx)
	defer cancel()
	result, err := r.db.ExecContext(ctx, `WITH project AS MATERIALIZED (
 SELECT p.project_id FROM pc_native_projects p JOIN pc_native_hosted_streams h USING(source_id,project_id,catalog_id)
 WHERE p.source_id=$1 AND p.project_id=$2 AND p.catalog_id=$3 AND h.stream_id=$4
 AND p.ready=1 AND p.deleted=0 AND NOT p.direct_uploads_sealed
 AND h.state='open' AND h.identity_ready
 AND NOT EXISTS(SELECT 1 FROM pc_native_hosted_deletion d WHERE d.source_id=$1 AND d.project_id=$2)
 FOR UPDATE OF p,h SKIP LOCKED
), lifetime AS MATERIALIZED (
 SELECT clock_timestamp()+($7::bigint*INTERVAL '1 second') AS expires FROM project
)
INSERT INTO pc_native_direct_uploads(source_id,project_id,catalog_id,stream_id,attempt_id,object_key,state,prepared_until,next_check_at)
SELECT $1,$2,$3,$4,$5,key,'started',expires,expires FROM lifetime CROSS JOIN unnest($6::text[]) AS k(key)`,
		scope.Key.SourceID, scope.Key.ProjectID, scope.CatalogID, scope.StreamID, attempt.attempt, attempt.keys, int64(preparedImportLifetime/time.Second))
	return directUploadRowCount(result, err, len(attempt.keys))
}
