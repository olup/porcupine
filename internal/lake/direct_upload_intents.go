package lake

import (
	"context"
	"database/sql"
	"errors"
	"path"
	"regexp"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/olup/porcupine/internal/event"
	"github.com/olup/porcupine/internal/s3client"
)

var directUploadName = regexp.MustCompile(`^ducklake-[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}(-delete)?\.parquet$`)

func (s *DuckLakeStore) directUploadRegistry(scope HostedProjectScope, fence ProjectWriteFence) (*postgresNativeRegistry, error) {
	r, ok := s.registry.(*postgresNativeRegistry)
	if !ok || s.Remote == nil || !validProjectWriteFence(fence) || fence.Key != scope.Key || fence.StreamID != scope.StreamID ||
		r.source != scope.Key.SourceID || s.Remote.sourceID != scope.Key.SourceID ||
		scope.CatalogID != SharedNativeCatalogID(scope.Key.SourceID, scope.Key.ProjectID) {
		return nil, ErrProjectWriteFenceStale
	}
	return r, nil
}

func (s *DuckLakeStore) directUploadKey(scope HostedProjectScope, uri string) (string, error) {
	suffix, ok := strings.CutPrefix(uri, s.Remote.projectPath(scope.Key.ProjectID))
	if !ok || !validDirectUploadSuffix(suffix) {
		return "", errors.New("invalid direct writer object path")
	}
	return s.Remote.ProjectPrefix(scope.Key.ProjectID) + suffix, nil
}

func validDirectUploadSuffix(suffix string) bool {
	return safeHostedDeletionSuffix(suffix) && directUploadName.MatchString(path.Base(suffix))
}

func (s *DuckLakeStore) validateDirectUploadCleanupKey(scope HostedProjectScope, key string) error {
	suffix, ok := strings.CutPrefix(key, s.Remote.ProjectPrefix(scope.Key.ProjectID))
	if !ok || !validDirectUploadSuffix(suffix) {
		return errors.New("invalid direct writer cleanup key")
	}
	return nil
}

// Register the complete inventory and authorize the first PUT. This transaction
// lives in the same PostgreSQL database as the catalog commit and its PITR.
func (s *DuckLakeStore) registerDirectUploadIntent(ctx context.Context, scope HostedProjectScope, fence ProjectWriteFence, uris []string, stats *DirectLiveCycleStats) (string, error) {
	r, err := s.directUploadRegistry(scope, fence)
	if err != nil || len(uris) == 0 {
		return "", err
	}
	keys := make([]string, len(uris))
	for i, uri := range uris {
		keys[i], err = s.directUploadKey(scope, uri)
		if err != nil {
			return "", err
		}
	}
	ctx, cancel := r.metadataContext(ctx)
	defer cancel()
	tx, err := r.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return "", err
	}
	defer tx.Rollback()
	if stats != nil {
		stats.AttemptedPGStatements++
	}
	if err := lockDirectUploadProject(ctx, tx, scope); err != nil {
		return "", err
	}
	attempt := event.NewID()
	if stats != nil {
		stats.AttemptedPGStatements++
	}
	result, err := tx.ExecContext(ctx, `INSERT INTO pc_native_direct_uploads
(source_id,project_id,catalog_id,stream_id,fence_epoch,fence_nonce,attempt_id,object_key,state)
SELECT $1,$2,$3,$4,$5,$6,$7,upload_key,CASE WHEN upload_order=1 THEN 'started' ELSE 'pending' END
FROM unnest($8::text[]) WITH ORDINALITY AS uploads(upload_key,upload_order)
WHERE NOT EXISTS (SELECT 1 FROM pc_native_hosted_deletion WHERE source_id=$1 AND project_id=$2)`,
		scope.Key.SourceID, scope.Key.ProjectID, scope.CatalogID, scope.StreamID, fence.Epoch, fence.AcquisitionID, attempt, keys)
	if err := directUploadRowCount(result, err, len(keys)); err != nil {
		return "", err
	}
	if err := tx.Commit(); err != nil {
		return "", err
	}
	return attempt, nil
}

func lockDirectUploadProject(ctx context.Context, tx *sql.Tx, scope HostedProjectScope) error {
	var one int
	err := tx.QueryRowContext(ctx, `SELECT 1 FROM pc_native_projects WHERE source_id=$1 AND project_id=$2 AND catalog_id=$3 AND ready=1 AND deleted=0 FOR UPDATE`, scope.Key.SourceID, scope.Key.ProjectID, scope.CatalogID).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrProjectWriteFenceStale
	}
	return err
}

const directUploadAttemptFilter = `source_id=$1 AND project_id=$2 AND catalog_id=$3 AND stream_id=$4 AND fence_epoch=$5 AND fence_nonce=$6
AND attempt_id=$7 AND NOT retired`

const completeDirectUploadSQL = `UPDATE pc_native_direct_uploads SET state='uploaded'
WHERE ` + directUploadAttemptFilter + ` AND object_key=$8 AND state='started'`

func (s *DuckLakeStore) completeDirectUpload(ctx context.Context, scope HostedProjectScope, fence ProjectWriteFence, attempt, uri, nextURI string) error {
	r, err := s.directUploadRegistry(scope, fence)
	if err != nil {
		return err
	}
	key, err := s.directUploadKey(scope, uri)
	if err != nil {
		return err
	}
	query := completeDirectUploadSQL
	args := []any{scope.Key.SourceID, scope.Key.ProjectID, scope.CatalogID, scope.StreamID, fence.Epoch, fence.AcquisitionID, attempt, key}
	if nextURI != "" {
		nextKey, err := s.directUploadKey(scope, nextURI)
		if err != nil {
			return err
		}
		// A failed completion must leave the next row pending. If the next row
		// has already retired, the completed PUT can still be recorded.
		query = `WITH completed AS (` + completeDirectUploadSQL + ` RETURNING 1)
UPDATE pc_native_direct_uploads SET state='started'
WHERE ` + directUploadAttemptFilter + ` AND object_key=$9 AND state='pending' AND EXISTS (SELECT 1 FROM completed)`
		args = append(args, nextKey)
	}
	ctx, cancel := r.metadataContext(ctx)
	defer cancel()
	result, err := r.db.ExecContext(ctx, query, args...)
	return directUploadRowCount(result, err, 1)
}

func (s *DuckLakeStore) finishDirectUploadIntent(ctx context.Context, tx *sql.Tx, scope HostedProjectScope, fence ProjectWriteFence, attempt string, count int) error {
	if _, err := s.directUploadRegistry(scope, fence); err != nil {
		return err
	}
	if attempt == "" && count == 0 {
		return nil
	}
	result, err := tx.ExecContext(ctx, `DELETE FROM pc_native_direct_uploads
WHERE `+directUploadAttemptFilter+` AND state='uploaded'`, scope.Key.SourceID, scope.Key.ProjectID,
		scope.CatalogID, scope.StreamID, fence.Epoch, fence.AcquisitionID, attempt)
	return directUploadRowCount(result, err, count)
}

func directUploadRowCount(result sql.Result, err error, want int) error {
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err == nil && count != int64(want) {
		return ErrProjectWriteFenceStale
	}
	return err
}

const directUploadSweepSize = 32

type directUploadCandidate struct {
	key, state string
	witness    sql.NullTime
}

// Reconciliation runs under the successor project session. Retiring a row
// stops the prior owner from starting its PUT or committing a reference. A
// started PUT is a single request. A visible object proves it has materialized;
// absence cannot prove that a disconnected storage server finished handling it.
func (s *DuckLakeStore) reconcileDirectUploads(ctx context.Context, scope HostedProjectScope, fence ProjectWriteFence, now, fileBefore time.Time) (int64, bool, error) {
	r, err := s.directUploadRegistry(scope, fence)
	if err != nil {
		return 0, false, err
	}
	candidates, err := r.retireDirectUploads(ctx, scope, fence, now, fileBefore)
	if err != nil {
		return 0, false, err
	}
	more := len(candidates) > directUploadSweepSize
	candidates = candidates[:min(len(candidates), directUploadSweepSize)]
	if len(candidates) == 0 {
		return 0, false, nil
	}
	names := make([]string, len(candidates))
	for i, c := range candidates {
		if err := s.validateDirectUploadCleanupKey(scope, c.key); err != nil {
			return 0, more, err
		}
		names[i] = path.Base(c.key)
	}
	referenced, err := r.directUploadReferences(ctx, scope, names)
	if err != nil {
		return 0, more, err
	}
	var removed int64
	for i, c := range candidates {
		if referenced[names[i]] {
			if err := r.deferDirectUploadCheck(ctx, scope, c.key, false, now.Add(time.Minute)); err != nil {
				return removed, more, err
			}
			continue
		}
		didRemove, err := s.reconcileDirectUpload(ctx, r, scope, c, now)
		if err != nil {
			return removed, more, err
		}
		removed += didRemove
	}
	return removed, more, nil
}

func (s *DuckLakeStore) reconcileDirectUpload(ctx context.Context, r *postgresNativeRegistry, scope HostedProjectScope, c directUploadCandidate, now time.Time) (int64, error) {
	if !c.witness.Valid {
		settled := c.state != "started"
		if !settled {
			var err error
			settled, err = s.Remote.directUploadAppeared(ctx, c.key)
			if err != nil {
				return 0, err
			}
		}
		return 0, r.deferDirectUploadCheck(ctx, scope, c.key, settled, now.Add(time.Minute))
	}
	var removed int64
	if c.state != "pending" {
		if err := s.Remote.removeDirectUpload(ctx, c.key); err != nil {
			return 0, err
		}
		removed = 1
	}
	return removed, r.removeDirectUpload(ctx, scope, c.key, c.witness.Time)
}

func (r *postgresNativeRegistry) retireDirectUploads(ctx context.Context, scope HostedProjectScope, fence ProjectWriteFence, now, fileBefore time.Time) ([]directUploadCandidate, error) {
	ctx, cancel := r.metadataContext(ctx)
	defer cancel()
	rows, err := r.db.QueryContext(ctx, `WITH eligible AS (
 SELECT object_key FROM pc_native_direct_uploads
 WHERE source_id=$1 AND project_id=$2 AND catalog_id=$3 AND stream_id=$4 AND fence_epoch<$5
 AND next_check_at<=$6 AND (witnessed_at IS NULL OR witnessed_at<$7)
 ORDER BY next_check_at,object_key LIMIT $8
 FOR UPDATE SKIP LOCKED
)
UPDATE pc_native_direct_uploads d SET retired=true FROM eligible
WHERE d.source_id=$1 AND d.project_id=$2 AND d.object_key=eligible.object_key
RETURNING d.object_key,d.state,d.witnessed_at`, scope.Key.SourceID, scope.Key.ProjectID,
		scope.CatalogID, scope.StreamID, fence.Epoch, now, fileBefore, directUploadSweepSize+1)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var candidates []directUploadCandidate
	for rows.Next() {
		var c directUploadCandidate
		if err := rows.Scan(&c.key, &c.state, &c.witness); err != nil {
			return nil, err
		}
		candidates = append(candidates, c)
	}
	return candidates, rows.Err()
}

func (r *postgresNativeRegistry) directUploadReferences(ctx context.Context, scope HostedProjectScope, names []string) (map[string]bool, error) {
	ctx, cancel := r.metadataContext(ctx)
	defer cancel()
	// The UUID filename is unique to an attempt. Check every retained row,
	// including ended records, and absolute or relative versions of the path.
	// A matching filename in any path conservatively keeps the object.
	schema := `"` + SharedNativeSchema(scope.CatalogID) + `"`
	query := strings.ReplaceAll(`WITH files AS (
 SELECT path FROM meta.ducklake_data_file
 UNION ALL SELECT path FROM meta.ducklake_delete_file
 UNION ALL SELECT path FROM meta.ducklake_files_scheduled_for_deletion
), names AS (
 SELECT reverse(split_part(reverse(path),'/',1)) AS filename FROM files
)
SELECT DISTINCT filename FROM names WHERE filename=ANY($1::text[])`, "meta.", schema+".")
	rows, err := r.db.QueryContext(ctx, query, names)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	referenced := make(map[string]bool, len(names))
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		referenced[name] = true
	}
	return referenced, rows.Err()
}

func (r *postgresNativeRegistry) deferDirectUploadCheck(ctx context.Context, scope HostedProjectScope, key string, settled bool, next time.Time) error {
	ctx, cancel := r.metadataContext(ctx)
	defer cancel()
	_, err := r.db.ExecContext(ctx, `UPDATE pc_native_direct_uploads
SET witnessed_at=CASE WHEN $5 THEN coalesce(witnessed_at,clock_timestamp()) END,
 next_check_at=CASE WHEN $5 THEN clock_timestamp() ELSE $6 END
WHERE source_id=$1 AND project_id=$2 AND stream_id=$3 AND object_key=$4 AND retired`,
		scope.Key.SourceID, scope.Key.ProjectID, scope.StreamID, key, settled, next)
	return err
}

func (r *postgresNativeRegistry) removeDirectUpload(ctx context.Context, scope HostedProjectScope, key string, witness time.Time) error {
	ctx, cancel := r.metadataContext(ctx)
	defer cancel()
	_, err := r.db.ExecContext(ctx, `DELETE FROM pc_native_direct_uploads
WHERE source_id=$1 AND project_id=$2 AND stream_id=$3 AND object_key=$4 AND retired AND witnessed_at=$5`,
		scope.Key.SourceID, scope.Key.ProjectID, scope.StreamID, key, witness)
	return err
}

func (s *DuckLakeObjectStore) directUploadAppeared(ctx context.Context, key string) (bool, error) {
	head, err := s.directUploadHead(ctx, key)
	return head != nil, err
}

func (s *DuckLakeObjectStore) directUploadHead(ctx context.Context, key string) (*s3.HeadObjectOutput, error) {
	head, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(s.Config.Bucket), Key: aws.String(key)})
	var missing *types.NotFound
	var response *smithyhttp.ResponseError
	if errors.As(err, &missing) || errors.As(err, &response) && response.HTTPStatusCode() == 404 {
		return nil, nil
	}
	if err != nil {
		return nil, analyticalS3Error(ctx)
	}
	return head, nil
}

func (s *DuckLakeObjectStore) removeDirectUpload(ctx context.Context, key string) error {
	objects, err := s3client.InventoryObjectVersions(ctx, s.client, s.Config.Bucket, key, func(candidate string) bool {
		return candidate == key
	})
	if err != nil {
		return analyticalS3Error(ctx)
	}
	for _, object := range objects {
		if err := s3client.DeleteArtifact(ctx, s.client, s.Config.Bucket, object); err != nil {
			return analyticalS3Error(ctx)
		}
	}
	head, err := s.directUploadHead(ctx, key)
	if err != nil || head == nil {
		return err
	}
	// Some unversioned implementations omit the current object from a
	// version listing. Delete that exact object only if its ETag still matches.
	if aws.ToString(head.VersionId) != "" || aws.ToString(head.ETag) == "" {
		return ErrAnalyticalS3Unavailable
	}
	if _, err := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(s.Config.Bucket), Key: aws.String(key), IfMatch: head.ETag,
	}); err != nil {
		return analyticalS3Error(ctx)
	}
	return nil
}
