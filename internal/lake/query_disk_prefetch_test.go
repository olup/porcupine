package lake

import (
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestQueryParquetPrefetchEvictsOnlySpeculativeFiles(t *testing.T) {
	t.Parallel()
	cache, fixture := hostedQueryParquetFixture(t, t.TempDir(), 12)
	p, _ := registerHostedQueryParquetScope(t, cache, "active")
	q, _ := registerHostedQueryParquetScope(t, cache, "background")
	key := func(project, name string) hostedQueryParquetKey {
		return hostedQueryParquetKey{
			catalogID: SharedNativeCatalogID(cache.remote.sourceID, project),
			stream:    "7e60570a-f9db-4fc6-9aa4-68fa80ddef40",
			object:    cache.remote.ProjectPrefix(project) + name + ".parquet",
		}
	}
	active := key("active", "aaaa")
	active2 := key("active", "eeee")
	first := key("background", "bbbb")
	second := key("background", "cccc")
	third := key("background", "dddd")
	fourth := key("background", "ffff")
	fixture.mu.Lock()
	for _, obj := range []hostedQueryParquetKey{active, active2, first, second, third, fourth} {
		fixture.objects[obj.object] = "data"
	}
	fixture.mu.Unlock()
	read := func(route [2]string, name string) {
		t.Helper()
		checkHostedParquetResponse(t, hostedParquetRequest(http.MethodGet, route[0]+name+".parquet", route[1], ""), http.StatusOK, "data")
	}
	contains := func(key hostedQueryParquetKey) bool {
		cache.mu.Lock()
		defer cache.mu.Unlock()
		return cache.files[key] != nil
	}
	read(p, "aaaa")
	for _, obj := range []hostedQueryParquetKey{first, second, third} {
		if !cache.downloadPrefetch(t.Context(), obj, 4) {
			t.Fatalf("prefetch %s", obj.object)
		}
	}
	if !contains(active) || contains(first) || !contains(second) || !contains(third) {
		t.Fatal("prefetch must keep active foreground file and newest speculative files")
	}
	read(q, "cccc")
	read(p, "eeee")
	if !contains(active) || !contains(active2) || !contains(second) || contains(third) {
		t.Fatal("foreground pressure failed to evict the remaining speculative file")
	}
	if cache.downloadPrefetch(t.Context(), fourth, 4) {
		t.Fatal("speculative download displaced foreground file")
	}
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.pendingBytes != 0 || cache.usedBytes != 12 {
		t.Fatalf("used/pending bytes = %d/%d", cache.usedBytes, cache.pendingBytes)
	}
	if cache.hits.Load() != 1 || cache.downloadBytes.Load() != 20 || cache.prefetchedObjects.Load() != 3 || cache.prefetchedBytes.Load() != 12 {
		t.Fatalf("unexpected cache activity: hits=%d, downloaded=%d, prefetched=%d objects/%d bytes", cache.hits.Load(), cache.downloadBytes.Load(), cache.prefetchedObjects.Load(), cache.prefetchedBytes.Load())
	}
}

func registerHostedQueryParquetScope(t *testing.T, cache *hostedQueryParquetCache, project string) ([2]string, func()) {
	t.Helper()
	url, bearer, release := registerHostedQueryParquet(t, cache, project)
	return [2]string{url, bearer}, release
}

func TestQueryParquetPrefetchDoesNotBlockDemand(t *testing.T) {
	t.Parallel()
	cache, fixture := hostedQueryParquetFixture(t, t.TempDir(), 12)
	url, bearer, _ := registerHostedQueryParquet(t, cache, "active")
	key := hostedQueryParquetKey{
		catalogID: SharedNativeCatalogID(cache.remote.sourceID, "active"),
		stream:    "7e60570a-f9db-4fc6-9aa4-68fa80ddef40",
		object:    cache.remote.ProjectPrefix("active") + "object.parquet",
	}
	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	var served atomic.Bool
	fixture.mu.Lock()
	fixture.objects[key.object] = "data"
	fixture.onGet = func(string, http.ResponseWriter) bool {
		if served.CompareAndSwap(false, true) {
			close(started)
			<-release
		}
		return false
	}
	fixture.mu.Unlock()

	done := make(chan struct{})
	go func() {
		defer close(done)
		cache.downloadPrefetch(t.Context(), key, 4)
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("prefetch did not start")
	}
	// The foreground reader must get its own object from S3, not wait for
	// the speculative fill, which is still blocked.
	checkHostedParquetResponse(t, hostedParquetRequest(http.MethodGet, url+"object.parquet", bearer, ""), http.StatusOK, "data")
	unblock()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("prefetch did not finish")
	}

	cache.mu.Lock()
	defer cache.mu.Unlock()
	if elem := cache.files[key]; elem == nil || elem.Value.(*hostedQueryParquetFile).prefetched ||
		cache.usedBytes != 4 || cache.pendingBytes != 0 || cache.prefetchedObjects.Load() != 0 || cache.prefetchedBytes.Load() != 0 {
		t.Fatal("racing prefetch published over the foreground entry or leaked its reservation")
	}
	if got := hostedQueryParquetDiskBytes(t, cache.dir); got != 4 {
		t.Fatalf("racing prefetch left %d bytes on disk", got)
	}
}

func TestQueryParquetDiskBudgetEvictionUnderExternalPressure(t *testing.T) {
	t.Parallel()
	cache, fixture := hostedQueryParquetFixture(t, t.TempDir(), 12)
	url, bearer, _ := registerHostedQueryParquet(t, cache, "active")
	prefix := cache.remote.ProjectPrefix("active")
	fixture.mu.Lock()
	for _, name := range []string{"aaaa", "bbbb", "cccc"} {
		fixture.objects[prefix+name+".parquet"] = name
	}
	fixture.mu.Unlock()
	cache.mu.Lock()
	free := int64(100)
	cache.diskHeadroom = 10
	// Model the free disk as reduced by used cache bytes and unrelated
	// writes. No need to consume real scratch space.
	cache.availableBytes = func() (int64, error) { return free - cache.usedBytes, nil }
	cache.mu.Unlock()
	read := func(name string) {
		t.Helper()
		checkHostedParquetResponse(t, hostedParquetRequest(http.MethodGet, url+name+".parquet", bearer, ""), http.StatusOK, name)
	}
	read("aaaa")
	cache.mu.Lock()
	free = 14
	cache.mu.Unlock()
	read("bbbb")
	if got := hostedQueryParquetDiskBytes(t, cache.dir); got != 4 {
		t.Fatalf("cache failed to reclaim disk space: %d", got)
	}
	cache.mu.Lock()
	free = 9
	cache.mu.Unlock()
	read("cccc")
	if got := hostedQueryParquetDiskBytes(t, cache.dir); got != 0 {
		t.Fatalf("cache filled despite disk pressure: %d", got)
	}
}
