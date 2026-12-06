package lake

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/olup/porcupine/internal/s3client"
)

const queryOwnedPartialSweepLimit = 128

func queryOwnedPartialDate(prefix, key string) (string, bool) {
	suffix, ok := strings.CutPrefix(key, prefix)
	day, name, separator := strings.Cut(suffix, "/")
	digest, json := strings.CutSuffix(name, ".json")
	_, err := time.Parse("20060102", day)
	return day, ok && separator && json && err == nil && validNativeHash(digest)
}

// Query-owned partial writes are single conditional PUTs. Inventory even
// noncurrent versions and delete markers in the exact isolated stream.
func (s *DuckLakeStore) partialCachePage(ctx context.Context, scope HostedProjectScope) (string, []s3client.Artifact, error) {
	prefix, err := s.Remote.hostedStreamObjectPrefix(scope, queryOwnedPartialNamespace)
	if err != nil {
		return "", nil, err
	}
	page, err := s.Remote.client.ListObjectVersions(ctx, &s3.ListObjectVersionsInput{
		Bucket: aws.String(s.Remote.Config.Bucket), Prefix: aws.String(prefix), MaxKeys: aws.Int32(queryOwnedPartialSweepLimit),
	})
	if err != nil {
		return "", nil, analyticalS3Error(ctx)
	}
	refs := make([]s3client.Artifact, 0, len(page.Versions)+len(page.DeleteMarkers))
	appendVersion := func(key, version string) {
		refs = append(refs, s3client.Artifact{Key: key, VersionID: version})
	}
	for _, version := range page.Versions {
		appendVersion(aws.ToString(version.Key), aws.ToString(version.VersionId))
	}
	for _, marker := range page.DeleteMarkers {
		appendVersion(aws.ToString(marker.Key), aws.ToString(marker.VersionId))
	}
	if len(refs) > queryOwnedPartialSweepLimit || len(refs) == 0 && aws.ToBool(page.IsTruncated) {
		return "", nil, s3client.ErrArtifactIdentity
	}
	for _, ref := range refs {
		if _, ok := queryOwnedPartialDate(prefix, ref.Key); !ok || ref.VersionID == "" || len(ref.VersionID) > 1024 {
			return "", nil, s3client.ErrArtifactIdentity
		}
	}
	return prefix, refs, nil
}

// HostedPartialCacheArtifacts returns one bounded page after sealing and
// draining foreground queries. The caller inventories and removes versions
// using the ordinary exact-object project deletion path until empty.
func (s *DuckLakeStore) HostedPartialCacheArtifacts(ctx context.Context, scope HostedProjectScope) ([]s3client.Artifact, error) {
	if err := s.authorizeHostedProjectObjectScope(ctx, scope); err != nil {
		return nil, err
	}
	_, refs, err := s.partialCachePage(ctx, scope)
	return refs, err
}

// The date in each immutable key is its UTC admission day. Retain today's
// and yesterday's objects (including queries spanning midnight); older
// days are lexically first in the stream, so a bounded first-page sweep
// drains expired objects without a persisted cursor or per-query PG writes.
func (s *DuckLakeStore) sweepExpiredQueryOwnedPartials(ctx context.Context, scope HostedProjectScope, now time.Time) (int64, bool, error) {
	return s.sweepQueryOwnedPartials(ctx, scope, now.UTC().AddDate(0, 0, -1).Format("20060102"))
}

// An empty cutoff is reserved for streams whose catalog deletion has
// completed. No current or future query can use such a namespace.
func (s *DuckLakeStore) sweepQueryOwnedPartials(ctx context.Context, scope HostedProjectScope, cutoff string) (int64, bool, error) {
	prefix, refs, err := s.partialCachePage(ctx, scope)
	if err != nil {
		return 0, false, err
	}
	var objects []types.ObjectIdentifier
	for _, ref := range refs {
		day, _ := queryOwnedPartialDate(prefix, ref.Key)
		if cutoff == "" || day < cutoff {
			objects = append(objects, types.ObjectIdentifier{Key: aws.String(ref.Key), VersionId: aws.String(ref.VersionID)})
		}
	}
	if len(objects) == 0 {
		return 0, false, nil
	}
	out, err := s.Remote.client.DeleteObjects(ctx, &s3.DeleteObjectsInput{Bucket: aws.String(s.Remote.Config.Bucket), Delete: &types.Delete{Objects: objects, Quiet: aws.Bool(true)}})
	if err != nil || len(out.Errors) != 0 {
		return 0, false, analyticalS3Error(ctx)
	}
	return int64(len(objects)), len(refs) == queryOwnedPartialSweepLimit, nil
}

// SweepExpiredQueryOwnedPartialsDue is independent of snapshot history and
// recovery-floor settings: these artifacts are replayable, not recovery data.
// The caller holds only an in-memory scan cursor. One bounded registry read
// periodically visits inactive projects too, without foreground query I/O.
func (s *DuckLakeStore) SweepExpiredQueryOwnedPartialsDue(ctx context.Context, after string, now time.Time) (string, error) {
	if s.SharedCatalog == nil || s.Remote == nil || !s.Config.Hosted {
		return "", nil
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	rows, err := s.SharedCatalog.QueryContext(ctx, `
SELECT h.project_id,h.catalog_id,h.stream_id,false AS deleted FROM pc_native_hosted_streams h
JOIN pc_native_projects p USING(source_id,project_id,catalog_id)
WHERE h.source_id=$1 AND h.project_id>$2 AND h.identity_ready AND h.state='open' AND p.ready=1 AND p.deleted=0
UNION ALL
SELECT d.project_id,p.catalog_id,d.stream_id,true AS deleted FROM pc_native_hosted_deletion d
JOIN pc_native_projects p USING(source_id,project_id)
WHERE d.source_id=$1 AND d.project_id>$2 AND p.deleted=1
ORDER BY project_id LIMIT 8`, s.Config.SharedSourceID, after)
	if err != nil {
		return after, err
	}
	type candidate struct {
		scope   HostedProjectScope
		deleted bool
	}
	var scopes []candidate
	for rows.Next() {
		entry := candidate{scope: HostedProjectScope{Key: ProjectWriteKey{SourceID: s.Config.SharedSourceID}}}
		if err := rows.Scan(&entry.scope.Key.ProjectID, &entry.scope.CatalogID, &entry.scope.StreamID, &entry.deleted); err != nil {
			rows.Close()
			return after, err
		}
		scopes = append(scopes, entry)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return after, err
	}
	var failure error
	for _, entry := range scopes {
		// Retry failed and busy namespaces when the next scan wraps. Deleting
		// stale exact versions never interferes with active immutable keys.
		var err error
		if entry.deleted {
			// A disconnected PUT could finish after the final sealed
			// inventory. Tombstones retain the exact stream forever.
			_, _, err = s.sweepQueryOwnedPartials(ctx, entry.scope, "")
		} else {
			_, _, err = s.sweepExpiredQueryOwnedPartials(ctx, entry.scope, now)
		}
		failure = errors.Join(failure, err)
	}
	if len(scopes) < 8 {
		return "", failure
	}
	return scopes[len(scopes)-1].scope.Key.ProjectID, failure
}
