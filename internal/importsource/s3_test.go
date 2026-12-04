package importsource

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

type fixtureVersion struct {
	key, id string
	data    []byte
	marker  bool
}
type fixtureUpload struct{ key, id string }
type s3Fixture struct {
	mu       sync.Mutex
	versions []fixtureVersion
	uploads  []fixtureUpload
	sequence int
	loseNext bool
	puts     int
}

func fixtureStore(t *testing.T) (*S3, *s3Fixture) {
	t.Helper()
	f := &s3Fixture{}
	server := httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(server.Close)
	s, err := NewS3(context.Background(), S3Config{Region: "us-east-1", Bucket: "synthetic-bucket", Prefix: "imports", Endpoint: server.URL, AccessKeyID: "synthetic-access", SecretAccessKey: "synthetic-secret", UsePathStyle: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s, f
}
func xmlText(s string) string {
	var b bytes.Buffer
	_ = xml.EscapeText(&b, []byte(s))
	return b.String()
}
func s3Failure(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	_, _ = fmt.Fprintf(w, "<Error><Code>%s</Code><Message>synthetic fixture failure</Message></Error>", code)
}
func (f *s3Fixture) serve(w http.ResponseWriter, r *http.Request) {
	data, readErr := io.ReadAll(io.LimitReader(r.Body, MaxEncodedBytes+2))
	if readErr != nil {
		s3Failure(w, 400, "IncompleteBody")
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	key := strings.TrimPrefix(r.URL.Path, "/synthetic-bucket/")
	q := r.URL.Query()
	if r.Method == http.MethodGet && q.Has("versions") {
		f.listVersions(w, r)
		return
	}
	if r.Method == http.MethodGet && q.Has("uploads") {
		f.listUploads(w, r)
		return
	}
	switch r.Method {
	case http.MethodPut:
		f.puts++
		for i := len(f.versions) - 1; i >= 0; i-- {
			if f.versions[i].key == key {
				if !f.versions[i].marker && r.Header.Get("If-None-Match") == "*" {
					s3Failure(w, 412, "PreconditionFailed")
					return
				}
				break
			}
		}
		h := sha256.Sum256(data)
		sum := base64.StdEncoding.EncodeToString(h[:])
		if expected := r.Header.Get("X-Amz-Checksum-Sha256"); expected != "" && sum != expected {
			s3Failure(w, 400, "BadDigest")
			return
		}
		if int64(len(data)) != r.ContentLength {
			s3Failure(w, 400, "IncompleteBody")
			return
		}
		f.sequence++
		id := fmt.Sprintf("v%06d", f.sequence)
		f.versions = append(f.versions, fixtureVersion{key: key, id: id, data: data})
		if f.loseNext {
			f.loseNext = false
			conn, _, err := w.(http.Hijacker).Hijack()
			if err == nil {
				_ = conn.Close()
			}
			return
		}
		w.Header().Set("X-Amz-Version-Id", id)
		w.Header().Set("ETag", `"synthetic"`)
		w.WriteHeader(200)
	case http.MethodGet:
		for i := len(f.versions) - 1; i >= 0; i-- {
			v := f.versions[i]
			if v.key == key && (q.Get("versionId") == "" || q.Get("versionId") == v.id) {
				if v.marker {
					break
				}
				w.Header().Set("X-Amz-Version-Id", v.id)
				w.Header().Set("Content-Length", strconv.Itoa(len(v.data)))
				w.WriteHeader(200)
				_, _ = w.Write(v.data)
				return
			}
		}
		s3Failure(w, 404, "NoSuchKey")
	case http.MethodDelete:
		if upload := q.Get("uploadId"); upload != "" {
			for i, u := range f.uploads {
				if u.key == key && u.id == upload {
					f.uploads = append(f.uploads[:i], f.uploads[i+1:]...)
					w.WriteHeader(204)
					return
				}
			}
			s3Failure(w, 404, "NoSuchUpload")
			return
		}
		if q.Get("versionId") == "" {
			s3Failure(w, 400, "MissingVersion")
			return
		}
		for i, v := range f.versions {
			if v.key == key && v.id == q.Get("versionId") {
				f.versions = append(f.versions[:i], f.versions[i+1:]...)
				break
			}
		}
		w.WriteHeader(204)
	default:
		s3Failure(w, 400, "UnsupportedOperation")
	}
}
func (f *s3Fixture) listVersions(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	var values []fixtureVersion
	for _, v := range f.versions {
		if strings.HasPrefix(v.key, q.Get("prefix")) && (v.key > q.Get("key-marker") || v.key == q.Get("key-marker") && v.id > q.Get("version-id-marker")) {
			values = append(values, v)
		}
	}
	sort.Slice(values, func(i, j int) bool {
		if values[i].key == values[j].key {
			return values[i].id < values[j].id
		}
		return values[i].key < values[j].key
	})
	truncated := len(values) > 2
	if truncated {
		values = values[:2]
	}
	w.Header().Set("Content-Type", "application/xml")
	_, _ = fmt.Fprintf(w, "<ListVersionsResult><IsTruncated>%t</IsTruncated>", truncated)
	for _, v := range values {
		tag := "Version"
		if v.marker {
			tag = "DeleteMarker"
		}
		_, _ = fmt.Fprintf(w, "<%s><Key>%s</Key><VersionId>%s</VersionId><Size>%d</Size></%s>", tag, xmlText(v.key), xmlText(v.id), len(v.data), tag)
	}
	if truncated {
		v := values[len(values)-1]
		_, _ = fmt.Fprintf(w, "<NextKeyMarker>%s</NextKeyMarker><NextVersionIdMarker>%s</NextVersionIdMarker>", xmlText(v.key), xmlText(v.id))
	}
	_, _ = io.WriteString(w, "</ListVersionsResult>")
}
func (f *s3Fixture) listUploads(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	var values []fixtureUpload
	for _, u := range f.uploads {
		if strings.HasPrefix(u.key, q.Get("prefix")) && (u.key > q.Get("key-marker") || u.key == q.Get("key-marker") && u.id > q.Get("upload-id-marker")) {
			values = append(values, u)
		}
	}
	sort.Slice(values, func(i, j int) bool {
		if values[i].key == values[j].key {
			return values[i].id < values[j].id
		}
		return values[i].key < values[j].key
	})
	truncated := len(values) > 2
	if truncated {
		values = values[:2]
	}
	w.Header().Set("Content-Type", "application/xml")
	_, _ = fmt.Fprintf(w, "<ListMultipartUploadsResult><IsTruncated>%t</IsTruncated>", truncated)
	for _, u := range values {
		_, _ = fmt.Fprintf(w, "<Upload><Key>%s</Key><UploadId>%s</UploadId></Upload>", xmlText(u.key), xmlText(u.id))
	}
	if truncated {
		u := values[len(values)-1]
		_, _ = fmt.Fprintf(w, "<NextKeyMarker>%s</NextKeyMarker><NextUploadIdMarker>%s</NextUploadIdMarker>", xmlText(u.key), xmlText(u.id))
	}
	_, _ = io.WriteString(w, "</ListMultipartUploadsResult>")
}

func TestS3StreamingImmutableVersionAndRetry(t *testing.T) {
	t.Parallel()
	s, f := fixtureStore(t)
	ctx := context.Background()
	data := []byte("synthetic S3 block\n")
	w := testWrite(data)
	ref, err := s.PutImmutable(ctx, w, bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	if ref.VersionID == "" {
		t.Fatal("missing immutable version")
	}
	again, err := s.PutImmutable(ctx, w, bytes.NewReader(data))
	if err != nil || again != ref {
		t.Fatalf("retry: %+v %v", again, err)
	}
	f.mu.Lock()
	versions := len(f.versions)
	f.mu.Unlock()
	if versions != 1 {
		t.Fatal("conditional retry created version")
	}
	_, err = s.client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(s.prefix + ref.Key), Body: bytes.NewReader([]byte("external overwrite"))})
	if err != nil {
		t.Fatal(err)
	}
	if got := readRef(t, s, w.Scope, ref); !bytes.Equal(got, data) {
		t.Fatal("version pin followed latest object")
	}
	if _, err = s.PutImmutable(ctx, w, bytes.NewReader(data)); !errors.Is(err, ErrIntegrity) && !errors.Is(err, ErrConflict) {
		t.Fatalf("corrupted latest object accepted: %v", err)
	}
	other := w.Scope
	other.ProjectID = "other"
	if _, err = s.Open(ctx, other, ref); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	if err = s.Delete(ctx, other, Artifact{Ref: ref}); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
}

func TestS3LostPutResponseRemainsOwnedAndConverges(t *testing.T) {
	t.Parallel()
	s, f := fixtureStore(t)
	ctx := context.Background()
	data := []byte("lost response")
	w := testWrite(data)
	f.loseNext = true
	if _, err := s.PutImmutable(ctx, w, bytes.NewReader(data)); !errors.Is(err, ErrStorage) {
		t.Fatalf("expected lost response: %v", err)
	}
	a := allArtifacts(t, s, w.Scope)
	if len(a) != 1 {
		t.Fatalf("orphan missing: %+v", a)
	}
	ref, err := s.PutImmutable(ctx, w, bytes.NewReader(data))
	if err != nil || ref != a[0].Ref {
		t.Fatalf("retry changed object: %+v %v", ref, err)
	}
	if len(allArtifacts(t, s, w.Scope)) != 1 {
		t.Fatal("retry duplicated orphan")
	}
}

func TestS3InventoryDeletesAllOwnedVersionsAndUploads(t *testing.T) {
	t.Parallel()
	s, f := fixtureStore(t)
	ctx := context.Background()
	w := testWrite([]byte("source"))
	ref, _ := writeRef(w)
	other := w
	other.Scope.ProjectID = "project-b"
	otherRef, _ := writeRef(other)
	f.versions = []fixtureVersion{{key: s.prefix + ref.Key, id: "v1", data: []byte("first")}, {key: s.prefix + ref.Key, id: "v2", data: []byte("second")}, {key: s.prefix + ref.Key, id: "v3", marker: true}, {key: s.prefix + ref.Key, id: "null", data: []byte("unversioned")}, {key: s.prefix + otherRef.Key, id: "foreign", data: []byte("preserve")}}
	for i := range 5 {
		f.uploads = append(f.uploads, fixtureUpload{key: s.prefix + ref.Key, id: fmt.Sprintf("upload-%d", i)})
	}
	f.uploads = append(f.uploads, fixtureUpload{key: s.prefix + otherRef.Key, id: "foreign"})
	a := allArtifacts(t, s, w.Scope)
	if len(a) != 9 {
		t.Fatalf("inventory omitted owned artifacts: %+v", a)
	}
	for _, artifact := range a {
		if !MatchesIntent(w.Scope, artifact, w.IntentID) {
			t.Fatal("missing intent ownership")
		}
		if MatchesIntent(w.Scope, artifact, "other-intent") {
			t.Fatal("foreign intent matched")
		}
	}
	// Delete while paginating: cursors identify key/version/upload, never offsets.
	after := ""
	for i := 0; i < 20; i++ {
		page, err := s.Inventory(ctx, w.Scope, after)
		if err != nil {
			t.Fatal(err)
		}
		for _, artifact := range page.Artifacts {
			for range 2 {
				if err = s.Delete(ctx, w.Scope, artifact); err != nil {
					t.Fatal(err)
				}
			}
		}
		if page.Next == "" {
			break
		}
		after = page.Next
	}
	if got := allArtifacts(t, s, w.Scope); len(got) != 0 {
		t.Fatalf("owned bytes survived: %+v", got)
	}
	if got := allArtifacts(t, s, other.Scope); len(got) != 2 {
		t.Fatalf("other project changed: %+v", got)
	}
	if _, err := s.Inventory(ctx, other.Scope, encodeCursor(inventoryCursor{Scope: mustScopeKey(t, w.Scope), Phase: "versions"})); !errors.Is(err, ErrInvalid) {
		t.Fatal("foreign cursor accepted")
	}
}
func mustScopeKey(t *testing.T, s Scope) string {
	t.Helper()
	key, err := scopeKey(s)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func TestS3EncodedIntegrityAndHardCap(t *testing.T) {
	t.Parallel()
	s, _ := fixtureStore(t)
	ctx := context.Background()
	w := testWrite([]byte("hello"))
	for _, body := range []string{"hell", "hello!", "xxxxx"} {
		if _, err := s.PutImmutable(ctx, w, strings.NewReader(body)); !errors.Is(err, ErrIntegrity) {
			t.Fatalf("body %q: %v", body, err)
		}
	}
	r := &endlessReader{}
	if _, err := s.PutImmutable(ctx, w, r); !errors.Is(err, ErrIntegrity) {
		t.Fatal(err)
	}
	if r.n != w.Bytes+1 {
		t.Fatalf("unbounded read: %d", r.n)
	}
	// Extra bytes may be discovered after S3 accepted the declared prefix. The
	// durable intent still discovers that object for cleanup, never registration.
	if len(allArtifacts(t, s, w.Scope)) != 1 {
		t.Fatal("successful prefix from invalid upload not owned")
	}
}

func TestS3DeclaredLengthBoundsPhysicalArtifacts(t *testing.T) {
	t.Parallel()
	s, f := fixtureStore(t)
	ctx := context.Background()
	w := testWrite([]byte("x"))
	body := bytes.NewReader(bytes.Repeat([]byte("x"), int(MaxEncodedBytes)))
	if _, err := s.PutImmutable(ctx, w, body); !errors.Is(err, ErrIntegrity) {
		t.Fatal(err)
	}
	if consumed := MaxEncodedBytes - int64(body.Len()); consumed != w.Bytes+1 {
		t.Fatalf("read %d bytes for declaration %d", consumed, w.Bytes)
	}
	// S3 may have committed the valid declared prefix before the extra-byte
	// probe rejects the upload. Invalid retries must neither version nor enlarge it.
	for range 3 {
		if _, err := s.PutImmutable(ctx, w, strings.NewReader("y")); !errors.Is(err, ErrIntegrity) {
			t.Fatal(err)
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	var total int64
	for _, v := range f.versions {
		total += int64(len(v.data))
	}
	if len(f.versions) != 1 || total != w.Bytes {
		t.Fatalf("physical objects=%d bytes=%d reservation=%d", len(f.versions), total, w.Bytes)
	}
}

func TestS3IntentInventoryContainsOnlyExactIntent(t *testing.T) {
	t.Parallel()
	s, f := fixtureStore(t)
	ctx := context.Background()
	w := testWrite([]byte("source"))
	ref, _ := writeRef(w)
	other := w
	other.IntentID = "other-intent"
	otherRef, _ := writeRef(other)
	f.versions = []fixtureVersion{{key: s.prefix + ref.Key, id: "v1", data: []byte("source")}, {key: s.prefix + ref.Key, id: "v2", marker: true}, {key: s.prefix + otherRef.Key, id: "v3", data: []byte("preserve")}}
	f.uploads = []fixtureUpload{{key: s.prefix + ref.Key, id: "upload"}, {key: s.prefix + otherRef.Key, id: "preserve"}}
	var found []Artifact
	after := ""
	for i := 0; i < 10; i++ {
		page, err := s.InventoryIntent(ctx, w.Scope, w.IntentID, after)
		if err != nil {
			t.Fatal(err)
		}
		found = append(found, page.Artifacts...)
		if page.Next == "" {
			break
		}
		if _, err = s.InventoryIntent(ctx, w.Scope, other.IntentID, page.Next); !errors.Is(err, ErrInvalid) {
			t.Fatal("foreign intent cursor accepted")
		}
		after = page.Next
	}
	if len(found) != 3 {
		t.Fatalf("intent inventory: %+v", found)
	}
	for _, a := range found {
		if !MatchesIntent(w.Scope, a, w.IntentID) {
			t.Fatal("foreign intent artifact")
		}
		if err := s.Delete(ctx, w.Scope, a); err != nil {
			t.Fatal(err)
		}
	}
	if all := allArtifacts(t, s, w.Scope); len(all) != 2 {
		t.Fatalf("other intent changed: %+v", all)
	}
}

func TestS3ConfigurationAndStableIdentity(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	config := S3Config{Region: "us-east-1", Bucket: "bucket", Prefix: "imports", Endpoint: "http://127.0.0.1:1", AccessKeyID: "synthetic", SecretAccessKey: "secret"}
	a, err := NewS3(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	config.SecretAccessKey = "rotated"
	b, err := NewS3(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	if a.ID() != b.ID() {
		t.Fatal("credential rotation changed ownership")
	}
	for _, prefix := range []string{"", "../imports", "/imports", "imports/../other", "imports\\other"} {
		config.Prefix = prefix
		if _, err = NewS3(ctx, config); !errors.Is(err, ErrInvalid) {
			t.Fatalf("unsafe prefix %q: %v", prefix, err)
		}
	}
	config.Prefix = "imports"
	config.Endpoint = "http://example.com"
	if _, err = NewS3(ctx, config); !errors.Is(err, ErrInvalid) {
		t.Fatal("cleartext remote endpoint")
	}
}
