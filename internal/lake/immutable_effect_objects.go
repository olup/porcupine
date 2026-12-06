package lake

import (
	"context"
	"errors"
	"strings"
)

const MaxImmutableEffectObjectBytes int64 = 8 << 20

func (s *DuckLakeObjectStore) hostedStreamObjectPrefix(scope HostedProjectScope, namespace string) (string, error) {
	if scope.Key.SourceID != s.sourceID || scope.Key.ProjectID == "" || scope.CatalogID != SharedNativeCatalogID(scope.Key.SourceID, scope.Key.ProjectID) || len(scope.StreamID) != 36 || !LakePrefixSegmentPattern.MatchString(scope.StreamID) {
		return "", errors.New("immutable effect object scope is invalid")
	}
	return s.ProjectPrefix(scope.Key.ProjectID) + namespace + "/" + scope.StreamID + "/", nil
}

// DescribeImmutableEffectObject computes the exact immutable key without I/O.
// Reservation ownership must cover the returned acquisition prefix before PUT.
func (s *DuckLakeObjectStore) DescribeImmutableEffectObject(scope HostedProjectScope, attemptID string, body []byte) (ImmutableObjectRef, string, error) {
	return s.describeHostedStreamObject(scope, "effects", attemptID, body)
}

func (s *DuckLakeObjectStore) DescribeImmutableMutationObject(scope HostedProjectScope, mutationID string, body []byte) (ImmutableObjectRef, string, error) {
	return s.describeHostedStreamObject(scope, "mutations", mutationID, body)
}

func (s *DuckLakeObjectStore) describeHostedStreamObject(scope HostedProjectScope, namespace, ownerID string, body []byte) (ImmutableObjectRef, string, error) {
	prefix, err := s.hostedStreamObjectPrefix(scope, namespace)
	if err != nil {
		return ImmutableObjectRef{}, "", err
	}
	if len(ownerID) != 36 || !LakePrefixSegmentPattern.MatchString(ownerID) || len(body) == 0 || int64(len(body)) > MaxImmutableEffectObjectBytes {
		return ImmutableObjectRef{}, "", errors.New("invalid immutable effect preparation")
	}
	prefix += ownerID + "/"
	return describeImmutableObject(prefix, body), prefix, nil
}

// PutImmutableEffectObject creates one content-addressed JSON object under an
// isolated acquisition attempt. It never overwrites an existing object.
func (s *DuckLakeObjectStore) PutImmutableEffectObject(ctx context.Context, scope HostedProjectScope, attemptID string, body []byte) (ImmutableObjectRef, error) {
	return s.putHostedStreamObject(ctx, scope, "effects", attemptID, body)
}

func (s *DuckLakeObjectStore) PutImmutableMutationObject(ctx context.Context, scope HostedProjectScope, mutationID string, body []byte) (ImmutableObjectRef, error) {
	return s.putHostedStreamObject(ctx, scope, "mutations", mutationID, body)
}

func (s *DuckLakeObjectStore) putHostedStreamObject(ctx context.Context, scope HostedProjectScope, namespace, ownerID string, body []byte) (ImmutableObjectRef, error) {
	ref, _, err := s.describeHostedStreamObject(scope, namespace, ownerID, body)
	if err != nil {
		return ImmutableObjectRef{}, err
	}
	return s.putImmutableObject(ctx, ref, body, "immutable effect", true)
}

func (s *DuckLakeObjectStore) ReadImmutableEffectObject(ctx context.Context, scope HostedProjectScope, ref ImmutableObjectRef) ([]byte, error) {
	return s.readHostedStreamObject(ctx, scope, "effects", ref)
}

func (s *DuckLakeObjectStore) ReadImmutableMutationObject(ctx context.Context, scope HostedProjectScope, ref ImmutableObjectRef) ([]byte, error) {
	return s.readHostedStreamObject(ctx, scope, "mutations", ref)
}

func (s *DuckLakeObjectStore) readHostedStreamObject(ctx context.Context, scope HostedProjectScope, namespace string, ref ImmutableObjectRef) ([]byte, error) {
	prefix, err := s.hostedStreamObjectPrefix(scope, namespace)
	if err != nil {
		return nil, err
	}
	suffix, ok := strings.CutPrefix(ref.Key, prefix)
	parts := strings.Split(suffix, "/")
	if !ok || len(parts) != 2 || len(parts[0]) != 36 || !LakePrefixSegmentPattern.MatchString(parts[0]) || parts[1] != ref.SHA256+".json" || !validImmutableObjectRef(ref, MaxImmutableEffectObjectBytes) {
		return nil, errors.New("immutable effect object reference is invalid")
	}
	raw, _, err := s.readImmutableObject(ctx, ref, "immutable effect")
	return raw, err
}
