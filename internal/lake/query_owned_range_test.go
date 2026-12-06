package lake

import (
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestQueryOwnedRangeLeasesAndBoundedCache(t *testing.T) {
	t.Parallel()
	cache, fixture := hostedQueryParquetFixture(t, t.TempDir(), 8)
	source := cache.remote.sourceID
	scope := func(project, stream string) HostedProjectScope {
		return HostedProjectScope{
			Key:       ProjectWriteKey{SourceID: source, ProjectID: project},
			CatalogID: SharedNativeCatalogID(source, project),
			StreamID:  stream,
		}
	}
	a, b := scope("a", "stream-a"), scope("b", "stream-b")
	register := func(scope HostedProjectScope) (string, string) {
		t.Helper()
		url, bearer, revoke, err := cache.registerOwned(scope)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(revoke)
		return url, bearer
	}
	urlA, bearerA := register(a)
	urlB, bearerB := register(b)
	const first, second = "main/first.parquet", "main/second.parquet"
	fixture.mu.Lock()
	fixture.objects[cache.remote.ProjectPrefix("a")+first] = "abcdefgh"
	fixture.objects[cache.remote.ProjectPrefix("a")+second] = "ijklmnop"
	fixture.objects[cache.remote.ProjectPrefix("b")+first] = "12345678"
	fixture.mu.Unlock()

	bind := func(url string, scope HostedProjectScope, object string) (string, func()) {
		t.Helper()
		paths, release, err := cache.bindOwnedRanges(t.Context(), url, scope, []queryOwnedObject{{path: object, size: 8}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(release)
		return paths[object], release
	}
	a1, releaseA1 := bind(urlA, a, first)
	a2, _ := bind(urlA, a, second)
	b1, _ := bind(urlB, b, first)
	if _, _, err := cache.bindOwnedRanges(t.Context(), urlA, b, []queryOwnedObject{{path: first, size: 8}}); err == nil {
		t.Fatal("foreign project bound its objects to another route")
	}
	if _, _, err := cache.bindOwnedRanges(t.Context(), urlA, scope("a", "stale"), []queryOwnedObject{{path: first, size: 8}}); err == nil {
		t.Fatal("foreign stream bound its objects to another route")
	}
	for _, objects := range [][]queryOwnedObject{
		{{path: "../other.parquet", size: 8}},
		{{path: "main/other.puffin", size: 8}},
		{{path: first, size: 0}},
		{{path: first, size: 8}, {path: first, size: 9}},
	} {
		if _, _, err := cache.bindOwnedRanges(t.Context(), urlA, a, objects); err == nil {
			t.Fatal("invalid manifest object was authorized")
		}
	}
	head := hostedParquetRequest(http.MethodHead, a1, bearerA, "")
	checkHostedParquetResponse(t, head, http.StatusOK, "")
	if head.header.Get("Content-Length") != "8" || fixture.total() != 0 {
		t.Fatal("HEAD did not use the manifest size")
	}
	get := func(url, bearer, byteRange, want string) {
		t.Helper()
		checkHostedParquetResponse(t, hostedParquetRequest(http.MethodGet, url, bearer, byteRange), http.StatusPartialContent, want)
	}
	get(a1, bearerA, "bytes=0-2", "abc")
	get(a1, bearerA, "bytes=0-2", "abc")
	get(a2, bearerA, "bytes=-3", "nop")
	if fixture.count(http.MethodGet, cache.remote.ProjectPrefix("a")+first, "bytes=0-3") != 1 ||
		fixture.total() != 2 || hostedQueryParquetDiskBytes(t, cache.dir) != 8 {
		t.Fatalf("range cache did not reuse aligned reads: %+v", fixture.requests)
	}

	calls := fixture.total()
	for _, req := range []struct{ url, bearer string }{
		{urlA + first, bearerA},
		{strings.Replace(a1, "0.parquet", "1.parquet", 1), bearerA},
		{b1, bearerA},
		{a1, ""},
	} {
		checkHostedParquetResponse(t, hostedParquetRequest(http.MethodGet, req.url, req.bearer, ""), http.StatusNotFound, "404 page not found\n")
	}
	for _, invalid := range []string{"bytes=8-9", "bytes=3-1", "bytes=-0", "bytes=+1-3", "bytes=0-1,3-4", "bytes=0-9223372036854775808"} {
		checkHostedParquetResponse(t, hostedParquetRequest(http.MethodGet, a1, bearerA, invalid), http.StatusRequestedRangeNotSatisfiable, "")
	}
	if fixture.total() != calls {
		t.Fatal("rejected requests reached the object store")
	}
	get(b1, bearerB, "bytes=0-2", "123")
	get(a1, bearerA, "bytes=0-2", "abc")
	if fixture.count(http.MethodGet, cache.remote.ProjectPrefix("a")+first, "bytes=0-3") != 2 ||
		hostedQueryParquetDiskBytes(t, cache.dir) != 8 {
		t.Fatalf("range cache exceeded budget or failed to evict: %+v", fixture.requests)
	}
	releaseA1()
	checkHostedParquetResponse(t, hostedParquetRequest(http.MethodGet, a1, bearerA, "bytes=0-2"), http.StatusNotFound, "404 page not found\n")
	// Revoking the old snapshot does not revoke another lease.
	get(a2, bearerA, "bytes=-3", "nop")
	checkHostedParquetResponse(t, hostedParquetRequest(http.MethodGet, a2, bearerA, ""), http.StatusOK, "ijklmnop")
	if hostedQueryParquetDiskBytes(t, cache.dir) != 8 {
		t.Fatal("whole GET staged a file on the range route")
	}
	if cache.bypassedBytes.Load() != 8 {
		t.Fatalf("whole GET did not bypass disk cache: %d", cache.bypassedBytes.Load())
	}
	// The same object path in a new project incarnation must never reuse
	// the old stream's cache contents, even when its size is unchanged.
	newA := scope("a", "stream-a-new")
	newURL, newBearer := register(newA)
	fixture.mu.Lock()
	fixture.objects[cache.remote.ProjectPrefix("a")+second] = "qrstuvwx"
	fixture.mu.Unlock()
	newA2, _ := bind(newURL, newA, second)
	calls = fixture.total()
	get(newA2, newBearer, "bytes=-3", "vwx")
	if fixture.total() != calls+1 {
		t.Fatal("new stream reused an old stream's cached range")
	}
	get(a2, bearerA, "bytes=-3", "nop")
	if fixture.total() != calls+1 {
		t.Fatal("new stream disturbed still-leased old stream")
	}
	checkHostedParquetResponse(t, hostedParquetRequest(http.MethodGet, newA2, bearerA, ""), http.StatusNotFound, "404 page not found\n")
}

func TestQueryOwnedRangeWrongObjectSize(t *testing.T) {
	t.Parallel()
	cache, fixture := hostedQueryParquetFixture(t, t.TempDir(), 6)
	source, project := cache.remote.sourceID, "project"
	scope := HostedProjectScope{
		Key:       ProjectWriteKey{SourceID: source, ProjectID: project},
		CatalogID: SharedNativeCatalogID(source, project), StreamID: "stream",
	}
	url, bearer, revoke, err := cache.registerOwned(scope)
	if err != nil {
		t.Fatal(err)
	}
	defer revoke()
	const object = "main/invalid.parquet"
	fixture.mu.Lock()
	fixture.objects[cache.remote.ProjectPrefix(project)+object] = "12345678"
	fixture.mu.Unlock()
	paths, release, err := cache.bindOwnedRanges(t.Context(), url, scope, []queryOwnedObject{{path: object, size: 10}})
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	for _, r := range []string{"bytes=0-2", "bytes=0-6", ""} {
		checkHostedParquetResponse(t, hostedParquetRequest(http.MethodGet, paths[object], bearer, r), http.StatusBadGateway, "")
	}
	if hostedQueryParquetDiskBytes(t, cache.dir) != 0 {
		t.Fatal("a mismatched response was cached")
	}
}

func TestQueryOwnedRangeSelection(t *testing.T) {
	t.Parallel()
	const mib = 1 << 20
	tests := []struct {
		name           string
		count          int
		size, capacity int64
		ranged         bool
	}{
		{"empty", 0, 0, 2048 * mib, false},
		{"small", 20, 1 * mib, 2048 * mib, false},
		{"l0-heavy", 688, 700 << 10, 2048 * mib, false},
		{"l0-over-capacity", 688, 700 << 10, 128 * mib, true},
		{"compacted-small-selection", 3, 32 * mib, 2048 * mib, false},
		{"compacted-heavy", 14, 32 * mib, 2048 * mib, true},
		{"average-threshold", 33, 4 * mib, 2048 * mib, true},
		{"single-large-object", 1, 33 * mib, 2048 * mib, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			objects := make([]queryOwnedObject, tt.count)
			for i := range objects {
				objects[i].size = tt.size
			}
			if got := queryOwnedUseRanges(objects, tt.capacity); got != tt.ranged {
				t.Fatalf("range selection = %v, want %v", got, tt.ranged)
			}
		})
	}
}

func TestQueryOwnedRangeOverlappingCoverage(t *testing.T) {
	t.Parallel()
	const block = queryOwnedRangeBlockBytes
	cache, fixture := hostedQueryParquetFixture(t, t.TempDir(), 4*block)
	source, project := cache.remote.sourceID, "overlaps"
	scope := HostedProjectScope{
		Key:       ProjectWriteKey{SourceID: source, ProjectID: project},
		CatalogID: SharedNativeCatalogID(source, project), StreamID: "stream",
	}
	url, bearer, revoke, err := cache.registerOwned(scope)
	if err != nil {
		t.Fatal(err)
	}
	defer revoke()
	const object = "main/large.parquet"
	content := strings.Repeat("0123456789ABCDEF", 5*block/16)
	key := cache.remote.ProjectPrefix(project) + object
	fixture.mu.Lock()
	fixture.objects[key] = content
	fixture.mu.Unlock()
	paths, release, err := cache.bindOwnedRanges(t.Context(), url, scope, []queryOwnedObject{{path: object, size: int64(len(content))}})
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	get := func(start, end int64) {
		t.Helper()
		got := hostedParquetRequest(http.MethodGet, paths[object], bearer, queryOwnedRangeHeader(start, end-start))
		if got.err != nil || got.status != http.StatusPartialContent || got.body != content[start:end] ||
			got.header.Get("Content-Range") != queryOwnedContentRange(start, end-start, int64(len(content))) {
			t.Fatalf("range %d-%d: status %d, err %v, body bytes %d", start, end, got.status, got.err, len(got.body))
		}
	}
	get(123, block+77)
	if fixture.count(http.MethodGet, key, queryOwnedRangeHeader(0, 2*block)) != 1 || fixture.total() != 1 {
		t.Fatalf("adjacent missing blocks not coalesced: %+v", fixture.requests)
	}
	get(block+33, 2*block+77)
	if fixture.count(http.MethodGet, key, queryOwnedRangeHeader(2*block, block)) != 1 || fixture.total() != 2 {
		t.Fatalf("overlapping range fetched cached data again: %+v", fixture.requests)
	}
	get(10, 3*block-9)
	get(block-1, 2*block+1)
	if fixture.total() != 2 || cache.downloadBytes.Load() != 3*block || hostedQueryParquetDiskBytes(t, cache.dir) != 3*block {
		t.Fatalf("warm union fetched previously cached bytes: %+v", fixture.requests)
	}
	get(3*block+1, 4*block+9)
	if fixture.count(http.MethodGet, key, queryOwnedRangeHeader(3*block, 2*block)) != 1 ||
		hostedQueryParquetDiskBytes(t, cache.dir) > cache.maxBytes {
		t.Fatalf("coalesced spans did not share bounded disk budget: %+v", fixture.requests)
	}
	get(3*block+5, 5*block-1)
	if fixture.total() != 3 {
		t.Fatalf("last span was not cached: %+v", fixture.requests)
	}
}

func TestQueryOwnedRangeCoalescesInflightAndBypassesPressure(t *testing.T) {
	t.Parallel()
	cache, fixture := hostedQueryParquetFixture(t, t.TempDir(), 8)
	source, project := cache.remote.sourceID, "pressure"
	scope := HostedProjectScope{
		Key: ProjectWriteKey{SourceID: source, ProjectID: project}, CatalogID: SharedNativeCatalogID(source, project), StreamID: "stream",
	}
	url, bearer, revoke, err := cache.registerOwned(scope)
	if err != nil {
		t.Fatal(err)
	}
	defer revoke()
	const a, b = "a.parquet", "b.parquet"
	paths, release, err := cache.bindOwnedRanges(t.Context(), url, scope, []queryOwnedObject{{path: a, size: 8}, {path: b, size: 8}})
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	prefix := cache.remote.ProjectPrefix(project)
	entered, resume := make(chan struct{}), make(chan struct{})
	var enteredOnce, resumeOnce sync.Once
	unblock := func() { resumeOnce.Do(func() { close(resume) }) }
	defer unblock()
	fixture.mu.Lock()
	fixture.objects[prefix+a] = "abcdefgh"
	fixture.objects[prefix+b] = "12345678"
	fixture.onGet = func(key string, _ http.ResponseWriter) bool {
		if key == prefix+a {
			enteredOnce.Do(func() { close(entered) })
			<-resume
		}
		return false
	}
	fixture.mu.Unlock()
	first, overlap := make(chan hostedParquetHTTPResult, 1), make(chan hostedParquetHTTPResult, 1)
	go func() { first <- hostedParquetRequest(http.MethodGet, paths[a], bearer, "bytes=0-5") }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("range download did not reach S3")
	}
	go func() { overlap <- hostedParquetRequest(http.MethodGet, paths[a], bearer, "bytes=4-6") }()
	checkHostedParquetResponse(t, hostedParquetRequest(http.MethodGet, paths[b], bearer, "bytes=1-2"), http.StatusPartialContent, "23")
	unblock()
	checkHostedParquetResponse(t, <-first, http.StatusPartialContent, "abcdef")
	checkHostedParquetResponse(t, <-overlap, http.StatusPartialContent, "efg")
	if fixture.count(http.MethodGet, prefix+a, "bytes=0-7") != 1 || fixture.count(http.MethodGet, prefix+b, "bytes=1-2") != 1 || fixture.total() != 2 ||
		cache.downloadBytes.Load() != 8 || cache.bypassedBytes.Load() != 2 || hostedQueryParquetDiskBytes(t, cache.dir) != 8 {
		t.Fatalf("unexpected traffic or cache size: %+v", fixture.requests)
	}
}

func TestQueryOwnedRangeSpanCap(t *testing.T) {
	t.Parallel()
	const size = queryOwnedRangeSpanBytes + queryOwnedRangeBlockBytes + 1
	cache, fixture := hostedQueryParquetFixture(t, t.TempDir(), 2*size)
	source, project := cache.remote.sourceID, "span-cap"
	scope := HostedProjectScope{
		Key: ProjectWriteKey{SourceID: source, ProjectID: project}, CatalogID: SharedNativeCatalogID(source, project), StreamID: "stream",
	}
	url, bearer, revoke, err := cache.registerOwned(scope)
	if err != nil {
		t.Fatal(err)
	}
	defer revoke()
	const object = "large.parquet"
	content := strings.Repeat("x", size)
	key := cache.remote.ProjectPrefix(project) + object
	fixture.mu.Lock()
	fixture.objects[key] = content
	fixture.mu.Unlock()
	paths, release, err := cache.bindOwnedRanges(t.Context(), url, scope, []queryOwnedObject{{path: object, size: size}})
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	result := hostedParquetRequest(http.MethodGet, paths[object], bearer, "bytes=0-")
	if result.err != nil || result.status != http.StatusPartialContent || result.body != content {
		t.Fatalf("range read: status %d, err %v, body bytes %d", result.status, result.err, len(result.body))
	}
	if fixture.total() != 2 || fixture.count(http.MethodGet, key, queryOwnedRangeHeader(0, queryOwnedRangeSpanBytes)) != 1 ||
		fixture.count(http.MethodGet, key, queryOwnedRangeHeader(queryOwnedRangeSpanBytes, size-queryOwnedRangeSpanBytes)) != 1 || cache.downloadBytes.Load() != size {
		t.Fatalf("range did not honor span cap: %+v", fixture.requests)
	}
}

func TestQueryOwnedRangeRejectsIncompleteOrWrongCoverage(t *testing.T) {
	t.Parallel()
	cache, fixture := hostedQueryParquetFixture(t, t.TempDir(), 8)
	source, project := cache.remote.sourceID, "invalid"
	scope := HostedProjectScope{
		Key: ProjectWriteKey{SourceID: source, ProjectID: project}, CatalogID: SharedNativeCatalogID(source, project), StreamID: "stream",
	}
	url, bearer, revoke, err := cache.registerOwned(scope)
	if err != nil {
		t.Fatal(err)
	}
	defer revoke()
	const object = "invalid.parquet"
	paths, release, err := cache.bindOwnedRanges(t.Context(), url, scope, []queryOwnedObject{{path: object, size: 8}})
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	for _, response := range []struct{ coverage, body string }{
		{"bytes 1-4/8", "abcd"},
		{"bytes 0-3/8", "ab"},
	} {
		fixture.mu.Lock()
		fixture.objects[cache.remote.ProjectPrefix(project)+object] = "abcdefgh"
		fixture.onGet = func(_ string, w http.ResponseWriter) bool {
			w.Header().Set("Content-Length", "4")
			w.Header().Set("Content-Range", response.coverage)
			w.WriteHeader(http.StatusPartialContent)
			fmt.Fprint(w, response.body)
			return true
		}
		fixture.mu.Unlock()
		checkHostedParquetResponse(t, hostedParquetRequest(http.MethodGet, paths[object], bearer, "bytes=0-1"), http.StatusBadGateway, "")
		if hostedQueryParquetDiskBytes(t, cache.dir) != 0 {
			t.Fatal("invalid or incomplete response persisted in cache")
		}
	}
	fixture.mu.Lock()
	fixture.onGet = nil
	fixture.mu.Unlock()
	checkHostedParquetResponse(t, hostedParquetRequest(http.MethodGet, paths[object], bearer, "bytes=0-1"), http.StatusPartialContent, "ab")
	if hostedQueryParquetDiskBytes(t, cache.dir) != 4 {
		t.Fatal("retry failed to cache validated coverage")
	}
}

func TestQueryOwnedRangeReusesWholeFile(t *testing.T) {
	t.Parallel()
	cache, fixture := hostedQueryParquetFixture(t, t.TempDir(), 8)
	source, project := cache.remote.sourceID, "whole"
	scope := HostedProjectScope{
		Key: ProjectWriteKey{SourceID: source, ProjectID: project}, CatalogID: SharedNativeCatalogID(source, project), StreamID: "stream",
	}
	url, bearer, revoke, err := cache.registerOwned(scope)
	if err != nil {
		t.Fatal(err)
	}
	defer revoke()
	const object = "whole.parquet"
	fixture.mu.Lock()
	fixture.objects[cache.remote.ProjectPrefix(project)+object] = "abcdefgh"
	fixture.mu.Unlock()
	file, err := cache.pinQueryOwnedFile(t.Context(), scope, queryOwnedObject{path: object, size: 8})
	if err != nil {
		t.Fatal(err)
	}
	defer cache.unpinQueryOwnedFiles([]*hostedQueryParquetFile{file})
	paths, release, err := cache.bindOwnedRanges(t.Context(), url, scope, []queryOwnedObject{{path: object, size: 8}})
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	checkHostedParquetResponse(t, hostedParquetRequest(http.MethodGet, paths[object], bearer, "bytes=2-4"), http.StatusPartialContent, "cde")
	checkHostedParquetResponse(t, hostedParquetRequest(http.MethodGet, paths[object], bearer, ""), http.StatusOK, "abcdefgh")
	wrongPaths, wrongRelease, err := cache.bindOwnedRanges(t.Context(), url, scope, []queryOwnedObject{{path: object, size: 9}})
	if err != nil {
		t.Fatal(err)
	}
	defer wrongRelease()
	checkHostedParquetResponse(t, hostedParquetRequest(http.MethodGet, wrongPaths[object], bearer, "bytes=2-4"), http.StatusBadGateway, "")
	if fixture.total() != 1 || cache.downloadBytes.Load() != 8 || cache.bypassedBytes.Load() != 0 {
		t.Fatalf("whole-file cache was not reused: %+v", fixture.requests)
	}
}
