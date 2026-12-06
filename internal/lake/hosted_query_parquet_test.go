package lake

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

type hostedParquetS3Fixture struct {
	mu       sync.Mutex
	objects  map[string]string
	requests []hostedParquetS3Request
	onGet    func(string, http.ResponseWriter) bool
}

type hostedParquetS3Request struct {
	method, key, byteRange string
}

func (s *hostedParquetS3Fixture) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	key, ok := strings.CutPrefix(r.URL.Path, "/bucket/")
	if !ok || !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 ") {
		http.Error(w, "unsigned request or wrong bucket", http.StatusForbidden)
		return
	}
	s.mu.Lock()
	s.requests = append(s.requests, hostedParquetS3Request{r.Method, key, r.Header.Get("Range")})
	content, exists := s.objects[key]
	hook := s.onGet
	s.mu.Unlock()
	if !exists {
		http.NotFound(w, r)
		return
	}
	if r.Method == http.MethodGet && hook != nil && hook(key, w) {
		return
	}
	w.Header().Set("ETag", `"immutable"`)
	http.ServeContent(w, r, "test.parquet", time.Time{}, strings.NewReader(content))
}

func (s *hostedParquetS3Fixture) count(method, key, byteRange string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	count := 0
	for _, request := range s.requests {
		if request == (hostedParquetS3Request{method, key, byteRange}) {
			count++
		}
	}
	return count
}

func (s *hostedParquetS3Fixture) total() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.requests)
}

func hostedQueryParquetFixture(t *testing.T, root string, maxBytes int64) (*hostedQueryParquetCache, *hostedParquetS3Fixture) {
	t.Helper()
	return hostedQueryParquetFixtureWithTimeout(t, root, maxBytes, 5)
}

func hostedQueryParquetFixtureWithTimeout(t *testing.T, root string, maxBytes int64, timeoutSeconds int) (*hostedQueryParquetCache, *hostedParquetS3Fixture) {
	t.Helper()
	fixture := &hostedParquetS3Fixture{objects: map[string]string{}}
	server := httptest.NewServer(fixture)
	t.Cleanup(server.Close)
	remote, err := newDuckLakeObjectStore(t.Context(), DuckLakeS3Config{
		Bucket: "bucket", Prefix: "archive", Region: "us-east-1", Endpoint: server.URL, RequestTimeoutSeconds: timeoutSeconds,
		AccessKeyID: "test-id", SecretAccessKey: "test-storage-secret", UsePathStyle: true,
	}, "53618192-534e-44cd-8faf-d47d100b138c")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(remote.transport.CloseIdleConnections)
	cache, err := newHostedQueryParquetCacheBudget(root, remote, maxBytes, DefaultHostedDuckLakeQueryParquetCachePercent)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := cache.Close(); err != nil {
			t.Error(err)
		}
	})
	return cache, fixture
}

func registerHostedQueryParquet(t *testing.T, cache *hostedQueryParquetCache, project string) (string, string, func()) {
	t.Helper()
	source := cache.remote.sourceID
	url, bearer, release, _, err := cache.register(HostedProjectScope{
		Key: ProjectWriteKey{SourceID: source, ProjectID: project}, CatalogID: SharedNativeCatalogID(source, project),
		StreamID: "7e60570a-f9db-4fc6-9aa4-68fa80ddef40",
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(release)
	return url, bearer, release
}

type hostedParquetHTTPResult struct {
	status int
	header http.Header
	body   string
	err    error
}

func hostedParquetRequest(method, url, bearer, byteRange string) hostedParquetHTTPResult {
	r, err := http.NewRequest(method, url, nil)
	if err != nil {
		return hostedParquetHTTPResult{err: err}
	}
	if bearer != "" {
		r.Header.Set("Authorization", "Bearer "+bearer)
	}
	if byteRange != "" {
		r.Header.Set("Range", byteRange)
	}
	response, err := (&http.Client{Timeout: 5 * time.Second}).Do(r)
	if err != nil {
		return hostedParquetHTTPResult{err: err}
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	return hostedParquetHTTPResult{status: response.StatusCode, header: response.Header, body: string(body), err: err}
}

func checkHostedParquetResponse(t *testing.T, r hostedParquetHTTPResult, status int, body string) {
	t.Helper()
	if r.err != nil || r.status != status || r.body != body {
		t.Fatalf("got status %d, body %q, err %v, want status %d and body %q", r.status, r.body, r.err, status, body)
	}
}

func TestHostedQueryParquetCacheRoutesAndRanges(t *testing.T) {
	t.Parallel()
	cache, fixture := hostedQueryParquetFixture(t, t.TempDir(), 1024)
	a, bearerA, releaseA := registerHostedQueryParquet(t, cache, "first")
	b, bearerB, _ := registerHostedQueryParquet(t, cache, "second")
	const file = "main/events/year=2026/month=12/a.parquet"
	keyA := cache.remote.ProjectPrefix("first") + file
	keyB := cache.remote.ProjectPrefix("second") + file
	fixture.mu.Lock()
	fixture.objects[keyA] = "first-data"
	fixture.objects[keyB] = "second-data"
	fixture.mu.Unlock()

	head := hostedParquetRequest(http.MethodHead, a+file, bearerA, "")
	checkHostedParquetResponse(t, head, http.StatusOK, "")
	if size := head.header.Get("Content-Length"); size != "10" {
		t.Fatalf("HEAD content length = %q", size)
	}
	result := hostedParquetRequest(http.MethodGet, a+file, bearerA, "bytes=0-4")
	checkHostedParquetResponse(t, result, http.StatusPartialContent, "first")
	if value := result.header.Get("Content-Range"); value != "bytes 0-4/10" {
		t.Fatalf("content range = %q", value)
	}
	scope := HostedProjectScope{
		Key:       ProjectWriteKey{SourceID: cache.remote.sourceID, ProjectID: "first"},
		CatalogID: SharedNativeCatalogID(cache.remote.sourceID, "first"),
		StreamID:  "7e60570a-f9db-4fc6-9aa4-68fa80ddef40",
	}
	pinned, err := cache.pinQueryOwnedFile(t.Context(), scope, queryOwnedObject{path: file, size: 10})
	if err != nil {
		t.Fatal(err)
	}
	cache.unpinQueryOwnedFiles([]*hostedQueryParquetFile{pinned})
	if filepath.Dir(pinned.path) != cache.projectDir(scope.CatalogID) {
		t.Fatalf("loopback file is outside the directory allowed by the local reader: %s", pinned.path)
	}
	releaseA()
	checkHostedParquetResponse(t, hostedParquetRequest(http.MethodGet, a+file, bearerA, ""), http.StatusNotFound, "404 page not found\n")
	newA, newBearer, _ := registerHostedQueryParquet(t, cache, "first")
	checkHostedParquetResponse(t, hostedParquetRequest(http.MethodGet, newA+file, newBearer, "bytes=-4"), http.StatusPartialContent, "data")
	checkHostedParquetResponse(t, hostedParquetRequest(http.MethodHead, newA+file, newBearer, ""), http.StatusOK, "")
	checkHostedParquetResponse(t, hostedParquetRequest(http.MethodGet, b+file, bearerB, ""), http.StatusOK, "second-data")
	calls := fixture.total()
	for _, request := range []struct{ url, bearer string }{
		{b + file, bearerA},
		{newA + file, ""},
		{newA + "../" + file, newBearer},
		{newA + "%2e%2e/" + file, newBearer},
		{newA + "main%2fevents/a.parquet", newBearer},
		{newA + "main//a.parquet", newBearer},
		{newA + "a.json", newBearer},
		{newA + file + "?versionId=other", newBearer},
	} {
		checkHostedParquetResponse(t, hostedParquetRequest(http.MethodGet, request.url, request.bearer, ""), http.StatusNotFound, "404 page not found\n")
	}
	checkHostedParquetResponse(t, hostedParquetRequest(http.MethodDelete, newA+file, newBearer, ""), http.StatusMethodNotAllowed, "")
	if fixture.total() != calls || fixture.count(http.MethodGet, keyA, "") != 1 || fixture.count(http.MethodGet, keyB, "") != 1 ||
		fixture.count(http.MethodHead, keyA, "") != 2 || cache.downloadBytes.Load() != 21 {
		t.Fatalf("unexpected S3 traffic: %+v", fixture.requests)
	}
}

func testHostedQueryParquetCatalogSizes(t *testing.T) {
	t.Parallel()
	cache, fixture := hostedQueryParquetFixture(t, t.TempDir(), 8<<20)
	source, project := cache.remote.sourceID, "catalog-test"
	dataPath, bearer, release, publishSizes, err := cache.register(HostedProjectScope{
		Key: ProjectWriteKey{SourceID: source, ProjectID: project}, CatalogID: SharedNativeCatalogID(source, project),
		StreamID: "7e60570a-f9db-4fc6-9aa4-68fa80ddef40",
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(release)
	db, err := openDuckDB(t.Context(), "?async_threads=0", "ducklake", "httpfs")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	conn, err := db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	exec := func(statement string) {
		t.Helper()
		if _, err := conn.ExecContext(t.Context(), statement); err != nil {
			t.Fatal(err)
		}
	}
	dir := t.TempDir() + string(os.PathSeparator)
	metadataPath := filepath.Join(t.TempDir(), "catalog.db")
	exec("LOAD ducklake; LOAD httpfs; SET threads=1")
	attach := "ATTACH " + LakeLiteral("ducklake:"+metadataPath) + " AS lake (DATA_INLINING_ROW_LIMIT 0"
	exec(attach + ", DATA_PATH " + LakeLiteral(dir) + ")")
	exec("CREATE TABLE lake.events (id BIGINT)")
	exec("INSERT INTO lake.events VALUES (1), (2), (3)")
	exec("DELETE FROM lake.events WHERE id=2")
	exec("DETACH lake; ATTACH " + LakeLiteral(metadataPath) + " AS query_metadata")
	var snapshot int64
	if err := conn.QueryRowContext(t.Context(), "SELECT max(snapshot_id) FROM query_metadata.main.ducklake_snapshot").Scan(&snapshot); err != nil {
		t.Fatal(err)
	}
	sizes, err := hostedQueryParquetSizes(t.Context(), conn, snapshot)
	if err != nil {
		t.Fatal(err)
	}
	prefix := cache.remote.ProjectPrefix(project)
	err = filepath.WalkDir(dir, func(name string, entry os.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		relative, err := filepath.Rel(dir, name)
		if err != nil {
			return err
		}
		content, err := os.ReadFile(name)
		if err != nil {
			return err
		}
		if sizes[relative] != int64(len(content)) {
			t.Errorf("catalog size of %q = %d, want %d", relative, sizes[relative], len(content))
		}
		fixture.mu.Lock()
		fixture.objects[prefix+relative] = string(content)
		fixture.mu.Unlock()
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(sizes) != 2 {
		t.Fatalf("catalog sizes = %v, want the data and delete Parquet", sizes)
	}
	publishSizes(sizes)

	exec("DETACH query_metadata; SET GLOBAL http_proxy=''; SET GLOBAL http_retries=0")
	exec("CREATE SECRET query_parquet (TYPE http, SCOPE " + LakeLiteral(dataPath) + ", BEARER_TOKEN " + LakeLiteral(bearer) + ")")
	exec(attach + ", DATA_PATH " + LakeLiteral(dataPath) + ", OVERRIDE_DATA_PATH true, CREATE_IF_NOT_EXISTS false)")
	var sum int64
	if err := conn.QueryRowContext(t.Context(), "SELECT sum(id) FROM lake.events").Scan(&sum); err != nil || sum != 4 {
		t.Fatalf("read data and delete Parquet through proxy, sum = %d, error = %v", sum, err)
	}
	for relative := range sizes {
		if heads := fixture.count(http.MethodHead, prefix+relative, ""); heads != 0 {
			t.Errorf("%s took %d upstream HEADs, want zero", relative, heads)
		}
		if gets := fixture.count(http.MethodGet, prefix+relative, ""); gets != 1 {
			t.Errorf("%s took %d full upstream GETs, want one", relative, gets)
		}
	}
	const invalid = "main/events/mismatched.parquet"
	fixture.mu.Lock()
	fixture.objects[prefix+invalid] = "short"
	fixture.mu.Unlock()
	publishSizes(map[string]int64{invalid: 8})
	before := cache.downloadBytes.Load()
	checkHostedParquetResponse(t, hostedParquetRequest(http.MethodGet, dataPath+invalid, bearer, ""), http.StatusBadGateway, "")
	if cache.downloadBytes.Load() != before || fixture.count(http.MethodHead, prefix+invalid, "") != 0 {
		t.Fatal("mismatched object was downloaded or fell back to an upstream HEAD")
	}
}

func TestHostedQueryParquetCacheReservesAndCoalescesDownloads(t *testing.T) {
	t.Parallel()
	cache, fixture := hostedQueryParquetFixture(t, t.TempDir(), 8)
	url, bearer, _ := registerHostedQueryParquet(t, cache, "project")
	prefix := cache.remote.ProjectPrefix("project")
	entered, resume := make(chan struct{}), make(chan struct{})
	var enteredOnce, resumeOnce sync.Once
	unblock := func() { resumeOnce.Do(func() { close(resume) }) }
	defer unblock()
	fixture.mu.Lock()
	fixture.objects[prefix+"a.parquet"] = "abcdefgh"
	fixture.objects[prefix+"b.parquet"] = "12345678"
	fixture.objects[prefix+"large.puffin"] = "larger-than-eight"
	fixture.onGet = func(key string, _ http.ResponseWriter) bool {
		if key == prefix+"a.parquet" {
			enteredOnce.Do(func() { close(entered) })
			<-resume
		}
		return false
	}
	fixture.mu.Unlock()
	first, second := make(chan hostedParquetHTTPResult, 1), make(chan hostedParquetHTTPResult, 1)
	go func() { first <- hostedParquetRequest(http.MethodGet, url+"a.parquet", bearer, "bytes=0-1") }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("download did not reach S3")
	}
	go func() { second <- hostedParquetRequest(http.MethodGet, url+"a.parquet", bearer, "bytes=2-3") }()
	checkHostedParquetResponse(t, hostedParquetRequest(http.MethodGet, url+"b.parquet", bearer, "bytes=0-1"), http.StatusPartialContent, "12")
	checkHostedParquetResponse(t, hostedParquetRequest(http.MethodGet, url+"large.puffin", bearer, "bytes=0-1"), http.StatusPartialContent, "la")
	unblock()
	checkHostedParquetResponse(t, <-first, http.StatusPartialContent, "ab")
	checkHostedParquetResponse(t, <-second, http.StatusPartialContent, "cd")
	if fixture.count(http.MethodGet, prefix+"a.parquet", "") != 1 ||
		fixture.count(http.MethodGet, prefix+"b.parquet", "bytes=0-1") != 1 ||
		fixture.count(http.MethodGet, prefix+"large.puffin", "bytes=0-1") != 1 ||
		cache.downloadBytes.Load() != 8 || cache.bypassedBytes.Load() != 4 {
		t.Fatalf("unexpected S3 traffic: %+v", fixture.requests)
	}
	if size := hostedQueryParquetDiskBytes(t, cache.dir); size != 8 {
		t.Fatalf("cache disk bytes = %d", size)
	}
}

func TestHostedQueryParquetCacheEvictionAndRecovery(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	dir := filepath.Join(root, "hosted-query-parquet")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, ".download-abandoned"), []byte("discard"), 0600); err != nil {
		t.Fatal(err)
	}
	cache, fixture := hostedQueryParquetFixture(t, root, 8)
	if size := hostedQueryParquetDiskBytes(t, dir); size != 0 {
		t.Fatalf("started with %d stale bytes", size)
	}
	url, bearer, _ := registerHostedQueryParquet(t, cache, "project")
	prefix := cache.remote.ProjectPrefix("project")
	fixture.mu.Lock()
	for _, name := range []string{"aaaa", "bbbb", "cccc", "dddd"} {
		fixture.objects[prefix+name+".parquet"] = name
	}
	fixture.mu.Unlock()
	get := func(name string) hostedParquetHTTPResult {
		return hostedParquetRequest(http.MethodGet, url+name+".parquet", bearer, "")
	}
	for _, name := range []string{"aaaa", "bbbb", "aaaa", "cccc", "aaaa", "bbbb"} {
		checkHostedParquetResponse(t, get(name), http.StatusOK, name)
	}
	if fixture.count(http.MethodGet, prefix+"aaaa.parquet", "") != 1 ||
		fixture.count(http.MethodGet, prefix+"bbbb.parquet", "") != 2 {
		t.Fatalf("unexpected LRU traffic: %+v", fixture.requests)
	}
	fixture.mu.Lock()
	fixture.onGet = func(key string, w http.ResponseWriter) bool {
		if key != prefix+"dddd.parquet" {
			return false
		}
		w.Header().Set("Content-Length", strconv.Itoa(4))
		fmt.Fprint(w, "d")
		return true
	}
	fixture.mu.Unlock()
	checkHostedParquetResponse(t, get("dddd"), http.StatusBadGateway, "")
	if size := hostedQueryParquetDiskBytes(t, dir); size != 4 {
		t.Fatalf("interrupted download left %d bytes on disk with one four-byte entry", size)
	}
	fixture.mu.Lock()
	fixture.onGet = nil
	fixture.mu.Unlock()
	checkHostedParquetResponse(t, get("dddd"), http.StatusOK, "dddd")
	if size := hostedQueryParquetDiskBytes(t, dir); size != 8 {
		t.Fatalf("retry left %d bytes on disk", size)
	}
	if err := cache.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("cache directory remains after Close: %v", err)
	}
}

func TestHostedQueryParquetCacheSkipsLargeFilesAndUnavailableDisk(t *testing.T) {
	t.Parallel()
	cache, fixture := hostedQueryParquetFixture(t, t.TempDir(), 2*hostedQueryParquetObjectLimit)
	url, bearer, _ := registerHostedQueryParquet(t, cache, "project")
	prefix := cache.remote.ProjectPrefix("project")
	large := prefix + "large.parquet"
	small := prefix + "small.parquet"
	fixture.mu.Lock()
	fixture.objects[large] = strings.Repeat("x", hostedQueryParquetObjectLimit+1)
	fixture.objects[small] = "yyyy"
	fixture.mu.Unlock()
	checkHostedParquetResponse(t, hostedParquetRequest(http.MethodGet, url+"large.parquet", bearer, "bytes=0-1"), http.StatusPartialContent, "xx")
	if size := hostedQueryParquetDiskBytes(t, cache.dir); size != 0 {
		t.Fatalf("whole-object cutoff left %d bytes on disk", size)
	}
	if err := os.Remove(cache.dir); err != nil {
		t.Fatal(err)
	}
	checkHostedParquetResponse(t, hostedParquetRequest(http.MethodGet, url+"small.parquet", bearer, "bytes=0-1"), http.StatusPartialContent, "yy")
	if fixture.count(http.MethodGet, large, "") != 0 || fixture.count(http.MethodGet, small, "") != 0 ||
		fixture.count(http.MethodGet, large, "bytes=0-1") != 1 || fixture.count(http.MethodGet, small, "bytes=0-1") != 1 {
		t.Fatalf("unexpected S3 traffic: %+v", fixture.requests)
	}
}

func hostedQueryParquetDiskBytes(t *testing.T, dir string) int64 {
	t.Helper()
	var result int64
	err := filepath.WalkDir(dir, func(_ string, entry os.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		result += info.Size()
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func TestHostedQueryParquetProgressingWholeAndRangeReads(t *testing.T) {
	t.Parallel()
	for _, ranged := range []bool{false, true} {
		t.Run(fmt.Sprintf("range=%v", ranged), func(t *testing.T) {
			t.Parallel()
			cache, fixture := hostedQueryParquetFixtureWithTimeout(t, t.TempDir(), 16, 1)
			source, project := cache.remote.sourceID, "project"
			scope := HostedProjectScope{
				Key: ProjectWriteKey{SourceID: source, ProjectID: project}, CatalogID: SharedNativeCatalogID(source, project), StreamID: "stream",
			}
			const object = "slow.parquet"
			key := cache.remote.ProjectPrefix(project) + object
			fixture.mu.Lock()
			fixture.objects[key] = "abcdefgh"
			fixture.onGet = func(_ string, w http.ResponseWriter) bool {
				w.Header().Set("Content-Length", "8")
				if ranged {
					w.Header().Set("Content-Range", "bytes 0-7/8")
					w.WriteHeader(http.StatusPartialContent)
				}
				for i := 0; i < 4; i++ {
					if i != 0 {
						time.Sleep(400 * time.Millisecond)
					}
					fmt.Fprint(w, "abcdefgh"[2*i:2*i+2])
					w.(http.Flusher).Flush()
				}
				return true
			}
			fixture.mu.Unlock()
			if ranged {
				url, bearer, revoke, err := cache.registerOwned(scope)
				if err != nil {
					t.Fatal(err)
				}
				defer revoke()
				paths, release, err := cache.bindOwnedRanges(t.Context(), url, scope, []queryOwnedObject{{path: object, size: 8}})
				if err != nil {
					t.Fatal(err)
				}
				defer release()
				checkHostedParquetResponse(t, hostedParquetRequest(http.MethodGet, paths[object], bearer, "bytes=0-5"), http.StatusPartialContent, "abcdef")
			} else {
				file, err := cache.pinQueryOwnedFile(t.Context(), scope, queryOwnedObject{path: object, size: 8})
				if err != nil {
					t.Fatal(err)
				}
				defer cache.unpinQueryOwnedFiles([]*hostedQueryParquetFile{file})
				content, err := os.ReadFile(file.path)
				if err != nil || string(content) != "abcdefgh" {
					t.Fatalf("whole download = %q, %v", content, err)
				}
			}
			if fixture.total() != 1 || hostedQueryParquetDiskBytes(t, cache.dir) != 8 {
				t.Fatal("progressing response did not leave a complete cache entry")
			}
		})
	}
}

func TestHostedQueryParquetIdleDiscardsPartialAndRetryRecovers(t *testing.T) {
	t.Parallel()
	cache, fixture := hostedQueryParquetFixtureWithTimeout(t, t.TempDir(), 8, 1)
	url, bearer, _ := registerHostedQueryParquet(t, cache, "project")
	key := cache.remote.ProjectPrefix("project") + "a.parquet"
	fixture.mu.Lock()
	fixture.objects[key] = "abcdefgh"
	fixture.onGet = func(_ string, w http.ResponseWriter) bool {
		w.Header().Set("Content-Length", "8")
		fmt.Fprint(w, "abc")
		w.(http.Flusher).Flush()
		time.Sleep(1300 * time.Millisecond)
		return true
	}
	fixture.mu.Unlock()
	checkHostedParquetResponse(t, hostedParquetRequest(http.MethodGet, url+"a.parquet", bearer, ""), http.StatusGatewayTimeout, "")
	if hostedQueryParquetDiskBytes(t, cache.dir) != 0 {
		t.Fatal("idle response left partial bytes on disk")
	}
	fixture.mu.Lock()
	fixture.onGet = nil
	fixture.mu.Unlock()
	checkHostedParquetResponse(t, hostedParquetRequest(http.MethodGet, url+"a.parquet", bearer, ""), http.StatusOK, "abcdefgh")
	if fixture.count(http.MethodGet, key, "") != 2 || hostedQueryParquetDiskBytes(t, cache.dir) != 8 {
		t.Fatal("failed request did not release its reservation for retry")
	}
}

func TestHostedQueryParquetSharedFillCancellation(t *testing.T) {
	t.Parallel()
	cache, fixture := hostedQueryParquetFixture(t, t.TempDir(), 8)
	source, project := cache.remote.sourceID, "project"
	scope := HostedProjectScope{
		Key: ProjectWriteKey{SourceID: source, ProjectID: project}, CatalogID: SharedNativeCatalogID(source, project), StreamID: "stream",
	}
	const name = "a.parquet"
	obj := queryOwnedObject{path: name, size: 8}
	key := hostedQueryParquetKey{catalogID: scope.CatalogID, object: cache.remote.ProjectPrefix(project) + name, stream: scope.StreamID}
	entered, resume := make(chan struct{}), make(chan struct{})
	var resumeOnce sync.Once
	unblock := func() { resumeOnce.Do(func() { close(resume) }) }
	defer unblock()
	fixture.mu.Lock()
	fixture.objects[key.object] = "abcdefgh"
	fixture.onGet = func(_ string, w http.ResponseWriter) bool {
		close(entered)
		<-resume
		return false
	}
	fixture.mu.Unlock()
	ctxA, cancelA := context.WithCancel(t.Context())
	defer cancelA()
	ctxB, cancelB := context.WithCancel(t.Context())
	defer cancelB()
	first, second := make(chan error, 1), make(chan error, 1)
	pin := func(ctx context.Context, ch chan<- error) {
		f, err := cache.pinQueryOwnedFile(ctx, scope, obj)
		cache.unpinQueryOwnedFiles([]*hostedQueryParquetFile{f})
		ch <- err
	}
	go pin(ctxA, first)
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("fill did not start")
	}
	go pin(ctxB, second)
	wait := time.After(2 * time.Second)
	for {
		cache.mu.Lock()
		download := cache.downloads[key]
		both := download != nil && download.waiters == 2
		cache.mu.Unlock()
		if both {
			break
		}
		select {
		case <-wait:
			t.Fatal("second waiter did not join the fill")
		case <-time.After(5 * time.Millisecond):
		}
	}
	cancelA()
	if err := <-first; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled waiter returned %v", err)
	}
	unblock()
	if err := <-second; err != nil {
		t.Fatal(err)
	}
	if fixture.total() != 1 || hostedQueryParquetDiskBytes(t, cache.dir) != 8 {
		t.Fatal("cancelling one waiter interrupted the shared fill")
	}
}

func TestHostedQueryParquetCancelledRangeLeaseStopsLastWaiter(t *testing.T) {
	t.Parallel()
	cache, fixture := hostedQueryParquetFixture(t, t.TempDir(), 16)
	source, project := cache.remote.sourceID, "project"
	scope := HostedProjectScope{
		Key: ProjectWriteKey{SourceID: source, ProjectID: project}, CatalogID: SharedNativeCatalogID(source, project), StreamID: "stream",
	}
	url, bearer, revoke, err := cache.registerOwned(scope)
	if err != nil {
		t.Fatal(err)
	}
	defer revoke()
	const object = "slow.parquet"
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	paths, release, err := cache.bindOwnedRanges(ctx, url, scope, []queryOwnedObject{{path: object, size: 8}})
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	entered, resume := make(chan struct{}), make(chan struct{})
	defer close(resume)
	fixture.mu.Lock()
	fixture.objects[cache.remote.ProjectPrefix(project)+object] = "abcdefgh"
	fixture.onGet = func(_ string, w http.ResponseWriter) bool {
		w.Header().Set("Content-Length", "8")
		w.Header().Set("Content-Range", "bytes 0-7/8")
		w.WriteHeader(http.StatusPartialContent)
		fmt.Fprint(w, "abc")
		w.(http.Flusher).Flush()
		close(entered)
		<-resume
		return true
	}
	fixture.mu.Unlock()
	result := make(chan hostedParquetHTTPResult, 1)
	go func() {
		result <- hostedParquetRequest(http.MethodGet, paths[object], bearer, "bytes=0-5")
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("range fill did not reach S3")
	}
	key := hostedQueryParquetKey{catalogID: scope.CatalogID, object: cache.remote.ProjectPrefix(project) + object,
		stream: scope.StreamID, rangeSize: 8, objectSize: 8}
	cache.mu.Lock()
	fill := cache.downloads[key]
	cache.mu.Unlock()
	if fill == nil {
		t.Fatal("range fill not registered")
	}
	// The native client hasn't closed its socket: the bound query context is
	// nevertheless the lifetime of this request.
	cancel()
	select {
	case got := <-result:
		checkHostedParquetResponse(t, got, http.StatusBadGateway, "")
	case <-time.After(2 * time.Second):
		t.Fatal("cancelled query did not release the loopback request")
	}
	select {
	case <-fill.done:
	case <-time.After(2 * time.Second):
		t.Fatal("last waiter did not cancel the upstream fill")
	}
	if hostedQueryParquetDiskBytes(t, cache.dir) != 0 {
		t.Fatal("cancelled range left partial bytes on disk")
	}
}
