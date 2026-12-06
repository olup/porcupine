package lake

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
)

const MaxImmutableImportCheckpointBytes int64 = 2 << 20

// HostedImportCheckpointPrefix identifies the parser checkpoint namespace
// reserved for one import file in its existing hosted stream.
func (s *DuckLakeObjectStore) HostedImportCheckpointPrefix(scope HostedProjectScope, job, file string) (string, error) {
	if job == "" || file == "" || len(job) > 200 || len(file) > 200 || scope.Key.SourceID != s.sourceID || scope.Key.ProjectID == "" || scope.CatalogID != SharedNativeCatalogID(scope.Key.SourceID, scope.Key.ProjectID) || len(scope.StreamID) != 36 || !LakePrefixSegmentPattern.MatchString(scope.StreamID) {
		return "", errors.New("immutable import checkpoint object scope is invalid")
	}
	return s.ProjectPrefix(scope.Key.ProjectID) + "imports/" + scope.StreamID + "/" + importCheckpointOwner(job, file) + "/", nil
}

// PutImmutableImportCheckpoint stores bounded private parser state under the
// exact project stream, job and file. It never overwrites an existing object.
func (s *DuckLakeObjectStore) PutImmutableImportCheckpoint(ctx context.Context, scope HostedProjectScope, job, file string, body []byte) (ImmutableObjectRef, error) {
	prefix, err := s.HostedImportCheckpointPrefix(scope, job, file)
	if err != nil {
		return ImmutableObjectRef{}, err
	}
	if len(body) == 0 || int64(len(body)) > MaxImmutableImportCheckpointBytes {
		return ImmutableObjectRef{}, errors.New("immutable import checkpoint object attempt or size is invalid")
	}
	ref := describeImmutableObject(prefix, body)
	return s.putImmutableObject(ctx, ref, body, "immutable import checkpoint", false)
}

func (s *DuckLakeObjectStore) ReadImmutableImportCheckpoint(ctx context.Context, scope HostedProjectScope, job, file string, ref ImmutableObjectRef) ([]byte, error) {
	prefix, err := s.HostedImportCheckpointPrefix(scope, job, file)
	if err != nil {
		return nil, err
	}
	suffix, ok := strings.CutPrefix(ref.Key, prefix)
	if !ok || suffix != ref.SHA256+".json" || !validImmutableObjectRef(ref, MaxImmutableImportCheckpointBytes) {
		return nil, errors.New("immutable import checkpoint object reference is invalid")
	}
	raw, _, err := s.readImmutableObject(ctx, ref, "immutable import checkpoint")
	return raw, err
}

func importCheckpointOwner(job, file string) string {
	raw, _ := json.Marshal([]string{job, file})
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:])
}
