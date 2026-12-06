package lake

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestImmutableObjectConditionalPut(t *testing.T) {
	t.Parallel()
	const source = "53618192-534e-44cd-8faf-d47d100b138c"
	const stream = "7e60570a-f9db-4fc6-9aa4-68fa80ddef40"
	const owner = "2b4387a8-ffb5-428f-9b82-307f85807073"
	body := []byte(`{"immutable":true}`)
	digest := sha256.Sum256(body)
	scope := HostedProjectScope{Key: ProjectWriteKey{SourceID: source, ProjectID: "project"}, CatalogID: SharedNativeCatalogID(source, "project"), StreamID: stream}
	type putFunc func(*DuckLakeObjectStore, context.Context, HostedProjectScope, []byte) (ImmutableObjectRef, error)
	type readFunc func(*DuckLakeObjectStore, context.Context, HostedProjectScope, ImmutableObjectRef) ([]byte, error)
	for _, tc := range []struct {
		name, path, checksum, description string
		maxBytes                          int64
		put                               putFunc
		read                              readFunc
	}{
		{"effect", "effects/" + stream + "/" + owner, base64.StdEncoding.EncodeToString(digest[:]), "immutable effect", MaxImmutableEffectObjectBytes,
			func(s *DuckLakeObjectStore, ctx context.Context, scope HostedProjectScope, body []byte) (ImmutableObjectRef, error) {
				return s.PutImmutableEffectObject(ctx, scope, owner, body)
			}, (*DuckLakeObjectStore).ReadImmutableEffectObject},
		{"mutation", "mutations/" + stream + "/" + owner, base64.StdEncoding.EncodeToString(digest[:]), "immutable effect", MaxImmutableEffectObjectBytes,
			func(s *DuckLakeObjectStore, ctx context.Context, scope HostedProjectScope, body []byte) (ImmutableObjectRef, error) {
				return s.PutImmutableMutationObject(ctx, scope, owner, body)
			}, (*DuckLakeObjectStore).ReadImmutableMutationObject},
		{"checkpoint", fmt.Sprintf("imports/%s/%x", stream, sha256.Sum256([]byte(`["job","file"]`))), "", "immutable import checkpoint", MaxImmutableImportCheckpointBytes,
			func(s *DuckLakeObjectStore, ctx context.Context, scope HostedProjectScope, body []byte) (ImmutableObjectRef, error) {
				return s.PutImmutableImportCheckpoint(ctx, scope, "job", "file", body)
			},
			func(s *DuckLakeObjectStore, ctx context.Context, scope HostedProjectScope, ref ImmutableObjectRef) ([]byte, error) {
				return s.ReadImmutableImportCheckpoint(ctx, scope, "job", "file", ref)
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			const version = "fixture-version"
			key := fmt.Sprintf("archive/%s/%x/%s/%x.json", source, sha256.Sum256([]byte("project")), tc.path, digest)
			var puts, gets atomic.Int32
			var responseMode atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/bucket/"+key {
					t.Errorf("wrong object key: %s", r.URL.Path)
					http.NotFound(w, r)
					return
				}
				w.Header().Set("x-amz-version-id", version)
				switch r.Method {
				case http.MethodPut:
					raw, err := io.ReadAll(r.Body)
					if err != nil || !bytes.Equal(raw, body) || r.ContentLength != int64(len(body)) || r.Header.Get("Content-Type") != "application/json" || r.Header.Get("If-None-Match") != "*" || r.Header.Get("x-amz-checksum-sha256") != tc.checksum {
						t.Error("immutable PUT wire contract changed")
					}
					if puts.Add(1) > 1 {
						w.WriteHeader(http.StatusPreconditionFailed)
						_, _ = io.WriteString(w, "<Error><Code>PreconditionFailed</Code></Error>")
					}
				case http.MethodGet:
					n := gets.Add(1)
					if pin := r.URL.Query().Get("versionId"); (n == 1 && pin != "") || (n > 1 && pin != version) {
						t.Errorf("unexpected version pin %q on GET %d", pin, n)
					}
					switch responseMode.Load() {
					case 1:
						w.Header().Set("x-amz-version-id", "newer")
						_, _ = w.Write(body)
					case 2:
						_, _ = w.Write(bytes.Repeat([]byte("x"), len(body)))
					case 3:
						_, _ = w.Write(append(bytes.Clone(body), 'x'))
					default:
						_, _ = w.Write(body)
					}
				default:
					t.Errorf("unexpected method: %s", r.Method)
					w.WriteHeader(http.StatusMethodNotAllowed)
				}
			}))
			t.Cleanup(server.Close)
			store, err := newDuckLakeObjectStore(t.Context(), DuckLakeS3Config{
				Bucket: "bucket", Prefix: "archive", Region: "us-east-1", Endpoint: server.URL,
				AccessKeyID: "test-id", SecretAccessKey: "test-storage-secret", UsePathStyle: true,
			}, source)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(store.transport.CloseIdleConnections)
			first, err := tc.put(store, t.Context(), scope, body)
			want := ImmutableObjectRef{Key: key, VersionID: version, SHA256: fmt.Sprintf("%x", digest), Bytes: int64(len(body))}
			if err != nil || first != want {
				t.Fatalf("PUT: %v, %v; want %v", first, err, want)
			}
			again, err := tc.put(store, t.Context(), scope, body)
			if err != nil || again != first || puts.Load() != 2 || gets.Load() != 1 {
				t.Fatalf("conditional PUT recovery: %v, %v", again, err)
			}
			raw, err := tc.read(store, t.Context(), scope, first)
			if err != nil || !bytes.Equal(raw, body) {
				t.Fatalf("pinned GET: %s, %v", raw, err)
			}
			for i, message := range []string{"version pin mismatch", "object checksum mismatch", "object size mismatch"} {
				responseMode.Store(int32(i + 1))
				if _, err := tc.read(store, t.Context(), scope, first); err == nil || err.Error() != tc.description+" "+message {
					t.Fatalf("GET must reject %s: %v", message, err)
				}
			}
			other := scope
			other.Key.ProjectID = "other"
			other.CatalogID = SharedNativeCatalogID(source, "other")
			invalid := first
			invalid.VersionID = strings.Repeat("x", 1025)
			oversized := first
			oversized.Bytes = tc.maxBytes + 1
			n := gets.Load()
			if _, err := tc.read(store, t.Context(), other, first); err == nil {
				t.Fatal("cross-project read accepted")
			}
			for _, ref := range []ImmutableObjectRef{invalid, oversized} {
				if _, err := tc.read(store, t.Context(), scope, ref); err == nil {
					t.Fatal("invalid ref accepted")
				}
			}
			if gets.Load() != n {
				t.Fatal("invalid refs reached S3")
			}
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			if _, err := tc.put(store, ctx, scope, body); !errors.Is(err, context.Canceled) {
				t.Fatalf("cancelled PUT: %v", err)
			}
		})
	}
}
