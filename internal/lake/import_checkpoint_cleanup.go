package lake

import (
	"context"
	"errors"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/olup/porcupine/internal/s3client"
)

// SweepAcknowledgedImportCheckpoints removes a bounded page in one terminal
// job/file namespace. The caller holds its project session and proves terminal
// state, restored-artifact holds and the recovery floor. Unlike project deletion,
// this operation cannot remove proofs, canonical data or another file's parser.
// A false result means another scan is required, including after any deletion.
func (s *DuckLakeStore) SweepAcknowledgedImportCheckpoints(ctx context.Context, fence ProjectWriteFence, scope HostedProjectScope, job, file string, limit int) (bool, error) {
	if limit < 1 || limit > 32 || s.Remote == nil {
		return false, errors.New("invalid import checkpoint cleanup limit or storage")
	}
	prefix, err := s.Remote.HostedImportCheckpointPrefix(scope, job, file)
	if err != nil {
		return false, err
	}
	if err := s.authorizeImportCheckpointCleanup(ctx, fence, scope); err != nil {
		return false, err
	}
	owns := func(key string) bool {
		suffix, ok := strings.CutPrefix(key, prefix)
		digest, json := strings.CutSuffix(suffix, ".json")
		return ok && json && validNativeHash(digest)
	}
	versions, err := s.Remote.client.ListObjectVersions(ctx, &s3.ListObjectVersionsInput{Bucket: aws.String(s.Remote.Config.Bucket), Prefix: aws.String(prefix), MaxKeys: aws.Int32(int32(limit))})
	if err != nil {
		return false, analyticalS3Error(ctx)
	}
	var artifacts []s3client.Artifact
	for _, v := range versions.Versions {
		artifacts = append(artifacts, s3client.Artifact{Key: aws.ToString(v.Key), VersionID: aws.ToString(v.VersionId)})
	}
	for _, v := range versions.DeleteMarkers {
		artifacts = append(artifacts, s3client.Artifact{Key: aws.ToString(v.Key), VersionID: aws.ToString(v.VersionId)})
	}
	if len(artifacts) == 0 {
		if aws.ToBool(versions.IsTruncated) {
			return false, s3client.ErrArtifactIdentity
		}
		uploads, err := s.Remote.client.ListMultipartUploads(ctx, &s3.ListMultipartUploadsInput{Bucket: aws.String(s.Remote.Config.Bucket), Prefix: aws.String(prefix), MaxUploads: aws.Int32(int32(limit))})
		if err != nil {
			return false, analyticalS3Error(ctx)
		}
		for _, u := range uploads.Uploads {
			artifacts = append(artifacts, s3client.Artifact{Key: aws.ToString(u.Key), UploadID: aws.ToString(u.UploadId)})
		}
		if len(artifacts) == 0 {
			if aws.ToBool(uploads.IsTruncated) {
				return false, s3client.ErrArtifactIdentity
			}
			return true, nil
		}
	}
	if len(artifacts) > limit {
		return false, s3client.ErrArtifactIdentity
	}
	for _, a := range artifacts {
		if !owns(a.Key) {
			return false, s3client.ErrArtifactIdentity
		}
	}
	if err := s.authorizeImportCheckpointCleanup(ctx, fence, scope); err != nil {
		return false, err
	}
	for _, a := range artifacts {
		if err := s3client.DeleteArtifact(ctx, s.Remote.client, s.Remote.Config.Bucket, a); err != nil {
			return false, analyticalS3Error(ctx)
		}
	}
	return false, nil
}

func (s *DuckLakeStore) authorizeImportCheckpointCleanup(ctx context.Context, fence ProjectWriteFence, scope HostedProjectScope) error {
	if !validProjectWriteFence(fence) || scope.Key != fence.Key || scope.StreamID != fence.StreamID || s.SharedCatalog == nil {
		return ErrProjectWriteFenceStale
	}
	tx, err := s.beginHostedBookkeepingRead(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	state, err := readHostedStream(ctx, tx, scope.Key)
	if err != nil {
		return err
	}
	if state.Scope != scope {
		return ErrProjectWriteFenceStale
	}
	if err := state.authorize(fence, state.Tenant.String, false); err != nil {
		return err
	}
	if state.Ack != state.High {
		return ErrNativeEvidenceGap
	}
	return nil
}
