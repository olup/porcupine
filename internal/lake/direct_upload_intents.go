package lake

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"path"
	"regexp"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/jackc/pgx/v5"
	"github.com/olup/porcupine/internal/event"
	"github.com/olup/porcupine/internal/s3client"
)

const directUploadUUID = `[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}`

var (
	directUploadName            = regexp.MustCompile(`^ducklake-` + directUploadUUID + `(-delete|-compact-[12])?\.parquet$`)
	directUploadJobName         = regexp.MustCompile(`^ducklake-` + directUploadUUID + `-` + directUploadUUID + `-compact-[12]\.parquet$`)
	directUploadPrefixName      = regexp.MustCompile(`^ducklake-` + directUploadUUID + `-$`)
	directUploadPrefixChildName = regexp.MustCompile(`^` + directUploadUUID + `-`)
)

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
	return safeHostedDeletionSuffix(suffix) && (directUploadName.MatchString(path.Base(suffix)) || directUploadJobName.MatchString(path.Base(suffix)) || directCompactionPeriodTier(suffix) != 0)
}

func (s *DuckLakeStore) validateDirectUploadCleanupKey(scope HostedProjectScope, key string) error {
	suffix, ok := strings.CutPrefix(key, s.Remote.ProjectPrefix(scope.Key.ProjectID))
	if !ok || !validDirectUploadSuffix(suffix) {
		return errors.New("invalid direct writer cleanup key")
	}
	return nil
}

// Receipt pages use a separate namespace. Only an exact prepared-attempt
// ledger row can authorize their orphan cleanup; ordinary catalog upload
// path validation remains Parquet-only.
func (s *DuckLakeStore) validateDirectUploadOwnedKey(scope HostedProjectScope, key, attempt string) error {
	if s.validateDirectUploadCleanupKey(scope, key) == nil {
		return nil
	}
	hash, ok := strings.CutSuffix(path.Base(key), ".json")
	if !ok {
		return errImportReceiptPage
	}
	ref := ImmutableObjectRef{Key: key, SHA256: hash, Bytes: 1}
	owner, valid := importReceiptAttempt(scope, ref)
	if !valid || owner != attempt {
		return errImportReceiptPage
	}
	return s.Remote.validateImportReceiptObject(scope, ref)
}

func (s *DuckLakeStore) validateDirectUploadCleanupPrefix(scope HostedProjectScope, key, attempt string) error {
	suffix, ok := strings.CutPrefix(key, s.Remote.ProjectPrefix(scope.Key.ProjectID))
	if !ok || !safeHostedDeletionSuffix(suffix) || !directUploadPrefixName.MatchString(path.Base(suffix)) ||
		path.Base(suffix) != "ducklake-"+attempt+"-" {
		return errors.New("invalid direct writer cleanup prefix")
	}
	return nil
}

func directUploadPrefixOwns(prefix, key string) bool {
	return strings.HasPrefix(key, prefix) && path.Dir(key) == path.Dir(prefix) && directUploadPrefixChildName.MatchString(strings.TrimPrefix(key, prefix)) &&
		(directUploadJobName.MatchString(path.Base(key)) || directCompactionPeriodTier(key) != 0)
}

type directUploadIntent struct {
	ProjectID string   `json:"project_id"`
	CatalogID string   `json:"catalog_id"`
	StreamID  string   `json:"stream_id"`
	Epoch     int64    `json:"fence_epoch"`
	Nonce     string   `json:"fence_nonce"`
	AttemptID string   `json:"attempt_id"`
	PID       int      `json:"pid"`
	LockHigh  int64    `json:"lock_high"`
	LockLow   int64    `json:"lock_low"`
	Keys      []string `json:"keys,omitempty"`
	Uploaded  []string `json:"uploaded,omitempty"`
	Pending   []string `json:"pending,omitempty"`
}

func (s *DuckLakeStore) directUploadIntent(scope HostedProjectScope, fence ProjectWriteFence, session *ProjectWriteSession, uris []string) (directUploadIntent, error) {
	if _, err := s.directUploadRegistry(scope, fence); err != nil {
		return directUploadIntent{}, err
	}
	if session == nil || session.Fence(scope.StreamID) != fence {
		return directUploadIntent{}, ErrProjectWriteFenceStale
	}
	keys := make([]string, 0, len(uris))
	seen := make(map[string]bool, len(uris))
	for _, uri := range uris {
		key, err := s.directUploadKey(scope, uri)
		if err != nil {
			return directUploadIntent{}, err
		}
		if seen[key] {
			return directUploadIntent{}, errors.New("duplicate direct writer object path")
		}
		seen[key] = true
		keys = append(keys, key)
	}
	high, low := session.lockParts()
	return directUploadIntent{
		ProjectID: scope.Key.ProjectID, CatalogID: scope.CatalogID, StreamID: scope.StreamID,
		Epoch: fence.Epoch, Nonce: fence.AcquisitionID, AttemptID: event.NewID(),
		PID: session.pid, LockHigh: high, LockLow: low, Keys: keys,
	}, nil
}

// Persist authorization for the entire inventory before issuing any PUT.
// The project lock serializes registration with deletion authorization. The
// seal lives on that row so PostgreSQL can recheck it after a concurrent update.
const registerDirectUploadGroupSQL = `WITH members AS MATERIALIZED (
 SELECT i.* FROM json_to_recordset($2::json) AS i(project_id text, catalog_id text, stream_id text,
  fence_epoch bigint, fence_nonce text, attempt_id text, pid int, lock_high bigint, lock_low bigint, keys text[])
 JOIN pg_locks l ON l.pid=i.pid AND l.classid::bigint=i.lock_high AND l.objid::bigint=i.lock_low
 WHERE l.locktype='advisory' AND l.mode='ExclusiveLock' AND l.granted AND l.objsubid=1
 AND l.database=(SELECT oid FROM pg_database WHERE datname=current_database())
), projects AS MATERIALIZED (
 SELECT p.project_id FROM pc_native_projects p JOIN members m USING(project_id)
 WHERE p.source_id=$1 AND p.catalog_id=m.catalog_id AND p.ready=1 AND p.deleted=0 AND NOT p.direct_uploads_sealed
 AND NOT EXISTS (SELECT 1 FROM pc_native_hosted_deletion d WHERE d.source_id=$1 AND d.project_id=p.project_id)
 ORDER BY p.project_id FOR UPDATE OF p SKIP LOCKED
), registered AS (
 INSERT INTO pc_native_direct_uploads (source_id,project_id,catalog_id,stream_id,fence_epoch,fence_nonce,attempt_id,object_key,state)
 SELECT $1,m.project_id,m.catalog_id,m.stream_id,m.fence_epoch,m.fence_nonce,m.attempt_id,keys.object_key,'started'
 FROM projects p JOIN members m USING(project_id)
 CROSS JOIN LATERAL unnest(m.keys) AS keys(object_key)
 WHERE NOT EXISTS (SELECT 1 FROM pc_native_direct_uploads u
  WHERE u.source_id=$1 AND u.project_id=m.project_id AND u.object_key=ANY(m.keys))
 ON CONFLICT DO NOTHING
 RETURNING attempt_id
)
SELECT attempt_id,count(*) FROM registered GROUP BY attempt_id`

// A canceled or failed request may still reach storage. Only requests known
// to have succeeded or never started can leave the started state.
const settleDirectUploadGroupSQL = `WITH members AS (
 SELECT * FROM json_to_recordset($2::json) AS i(project_id text, catalog_id text, stream_id text,
  fence_epoch bigint, fence_nonce text, attempt_id text, uploaded text[], pending text[])
), eligible AS MATERIALIZED (
 SELECT u.project_id,u.object_key,files.state
 FROM members m
 CROSS JOIN LATERAL (
  SELECT object_key,'uploaded' AS state FROM unnest(m.uploaded) AS keys(object_key)
  UNION ALL SELECT object_key,'pending' FROM unnest(m.pending) AS keys(object_key)
 ) files
 JOIN pc_native_direct_uploads u ON u.source_id=$1 AND u.project_id=m.project_id
  AND u.catalog_id=m.catalog_id AND u.stream_id=m.stream_id
  AND u.fence_epoch=m.fence_epoch AND u.fence_nonce=m.fence_nonce
  AND u.attempt_id=m.attempt_id AND u.object_key=files.object_key
 WHERE u.state='started' AND (NOT u.retired OR (files.state='pending' AND u.witnessed_at IS NULL))
 FOR UPDATE OF u SKIP LOCKED
), settled AS (
 UPDATE pc_native_direct_uploads u SET state=e.state FROM eligible e
 WHERE u.source_id=$1 AND u.project_id=e.project_id AND u.object_key=e.object_key
 RETURNING u.attempt_id,u.state
)
SELECT attempt_id,count(*) FILTER (WHERE state='uploaded') FROM settled GROUP BY attempt_id`

func (r *postgresNativeRegistry) writeDirectUploadGroup(ctx context.Context, query string, intents []directUploadIntent) (map[string]int, error) {
	input, err := json.Marshal(intents)
	if err != nil {
		return nil, err
	}
	ctx, cancel := r.metadataContext(ctx)
	defer cancel()
	rows, err := r.db.QueryContext(ctx, query, pgx.QueryExecModeExec, r.source, string(input))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	counts := make(map[string]int, len(intents))
	for rows.Next() {
		var attempt string
		var count int
		if err := rows.Scan(&attempt, &count); err != nil {
			return nil, err
		}
		counts[attempt] = count
	}
	return counts, rows.Err()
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
	key, state, attempt string
	prefix              bool
	witness             sql.NullTime
}

// Reconciliation runs under the successor project session. Retirement fences
// successful settlement and snapshot commits. A started PUT may still reach storage.
// A visible object proves it materialized. Absence leaves it unresolved.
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
	names := make([]string, 0, len(candidates))
	for _, c := range candidates {
		if c.prefix {
			if err := s.validateDirectUploadCleanupPrefix(scope, c.key, c.attempt); err != nil {
				return 0, more, err
			}
			continue
		}
		if err := s.validateDirectUploadOwnedKey(scope, c.key, c.attempt); err != nil {
			return 0, more, err
		}
		names = append(names, path.Base(c.key))
	}
	referenced, err := r.directUploadReferences(ctx, scope, names)
	if err != nil {
		return 0, more, err
	}
	var receiptKeys []string
	for _, c := range candidates {
		if strings.HasSuffix(c.key, ".json") {
			receiptKeys = append(receiptKeys, c.key)
		}
	}
	pinnedReceipts, err := r.importReceiptReferences(ctx, scope, receiptKeys)
	if err != nil {
		return 0, more, err
	}
	var removed int64
	for _, c := range candidates {
		if !c.prefix && (referenced[path.Base(c.key)] || pinnedReceipts[c.key]) {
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
	if c.prefix {
		keys, err := s.Remote.directUploadPrefixKeys(ctx, c.key)
		if err != nil {
			return 0, err
		}
		// A prefix permits an unknown number of late PUTs. Discover exact
		// keys for the ordinary restore-floor/reference checks; never treat
		// the absence of a listing or the presence of one key as settlement
		// of the entire prefix.
		return 0, r.discoverDirectUploadKeys(ctx, scope, c.key, keys, now.Add(time.Minute))
	}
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
 WHERE source_id=$1 AND project_id=$2 AND catalog_id=$3 AND stream_id=$4
 AND (job_id IS NOT NULL OR fence_epoch<$5 OR (prepared_until IS NOT NULL AND prepared_until<=clock_timestamp()))
 AND next_check_at<=$6 AND (witnessed_at IS NULL OR witnessed_at<$7)
 ORDER BY next_check_at,object_key LIMIT $8
 FOR UPDATE SKIP LOCKED
)
UPDATE pc_native_direct_uploads d SET retired=true FROM eligible
WHERE d.source_id=$1 AND d.project_id=$2 AND d.object_key=eligible.object_key
RETURNING d.object_key,d.state,d.witnessed_at,d.attempt_id,d.object_prefix`, scope.Key.SourceID, scope.Key.ProjectID,
		scope.CatalogID, scope.StreamID, fence.Epoch, now, fileBefore, directUploadSweepSize+1)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var candidates []directUploadCandidate
	for rows.Next() {
		var c directUploadCandidate
		if err := rows.Scan(&c.key, &c.state, &c.witness, &c.attempt, &c.prefix); err != nil {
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

func (r *postgresNativeRegistry) discoverDirectUploadKeys(ctx context.Context, scope HostedProjectScope, prefix string, keys []string, next time.Time) error {
	for _, key := range keys {
		if !directUploadPrefixOwns(prefix, key) {
			return ErrProjectWriteFenceStale
		}
	}
	ctx, cancel := r.metadataContext(ctx)
	defer cancel()
	_, err := r.db.ExecContext(ctx, `WITH parent AS (
 UPDATE pc_native_direct_uploads SET next_check_at=$5
 WHERE source_id=$1 AND project_id=$2 AND stream_id=$3 AND object_key=$4 AND retired AND object_prefix
 RETURNING source_id,project_id,catalog_id,stream_id,fence_epoch,fence_nonce,attempt_id,job_id,job_attempt
)
INSERT INTO pc_native_direct_uploads(source_id,project_id,catalog_id,stream_id,fence_epoch,fence_nonce,attempt_id,
 object_key,state,retired,job_id,job_attempt,next_check_at,witnessed_at)
SELECT p.source_id,p.project_id,p.catalog_id,p.stream_id,p.fence_epoch,p.fence_nonce,p.attempt_id,
 key,'started',true,p.job_id,p.job_attempt,clock_timestamp(),clock_timestamp()
FROM parent p CROSS JOIN unnest($6::text[]) key
ON CONFLICT DO NOTHING`, scope.Key.SourceID, scope.Key.ProjectID, scope.StreamID, prefix, next, keys)
	return err
}

func (s *DuckLakeObjectStore) directUploadPrefixKeys(ctx context.Context, prefix string) ([]string, error) {
	owns := func(key string) bool { return directUploadPrefixOwns(prefix, key) }
	versions, err := s3client.InventoryObjectVersions(ctx, s.client, s.Config.Bucket, prefix, owns)
	if err != nil {
		return nil, analyticalS3Error(ctx)
	}
	// Some unversioned stores only expose current objects in ListObjectsV2.
	seen := make(map[string]bool)
	for _, object := range versions {
		seen[object.Key] = true
	}
	pager := s3.NewListObjectsV2Paginator(s.client, &s3.ListObjectsV2Input{Bucket: aws.String(s.Config.Bucket), Prefix: aws.String(prefix)})
	for pager.HasMorePages() {
		page, err := pager.NextPage(ctx)
		if err != nil {
			return nil, analyticalS3Error(ctx)
		}
		for _, object := range page.Contents {
			key := aws.ToString(object.Key)
			if owns(key) {
				seen[key] = true
			}
		}
	}
	keys := make([]string, 0, len(seen))
	for key := range seen {
		keys = append(keys, key)
	}
	return keys, nil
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
