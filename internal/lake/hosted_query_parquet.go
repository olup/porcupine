package lake

import (
	"container/list"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/olup/porcupine/internal/s3client"
)

// Large objects continue to use S3 ranges even when they fit in the worker
// cache. DuckDB may read only a footer or selected columns from these objects.
const hostedQueryParquetObjectLimit = 32 << 20

type hostedQueryParquetCache struct {
	remote         *DuckLakeObjectStore
	dir            string
	maxBytes       int64
	diskHeadroom   int64
	availableBytes func() (int64, error)
	address        string
	server         *http.Server
	ctx            context.Context
	cancel         context.CancelFunc

	mu           sync.Mutex
	closed       bool
	routes       map[string]hostedQueryParquetRoute
	files        map[hostedQueryParquetKey]*list.Element
	blocks       map[hostedQueryParquetKey]*list.Element
	downloads    map[hostedQueryParquetKey]*hostedQueryParquetDownload
	lru          list.List
	usedBytes    int64 // Includes reserved download bytes and files held by readers.
	pendingBytes int64 // Full sizes reserved by downloads, including partial writes.

	requests          sync.WaitGroup
	closeOnce         sync.Once
	closeErr          error
	hits              atomic.Uint64
	downloadBytes     atomic.Uint64
	bypassedBytes     atomic.Uint64
	prefetchedBytes   atomic.Uint64
	prefetchedObjects atomic.Uint64
}

type hostedQueryParquetRoute struct {
	catalogID string
	prefix    string
	stream    string
	bearer    string
	sizes     map[string]int64
	// A non-nil leases map makes this an owned reader route. Every
	// request must name a currently leased, manifest-listed object.
	leases map[string]hostedQueryRangeLease
}

type hostedQueryRangeLease struct {
	ctx     context.Context
	objects map[string]queryOwnedObject
}

type hostedQueryParquetKey struct {
	catalogID string
	object    string
	stream    string
	// Zero rangeSize identifies a whole-object cache entry.
	rangeStart, rangeSize, objectSize int64
}

type hostedQueryParquetFile struct {
	key        hostedQueryParquetKey
	path       string
	size       int64
	readers    int
	prefetched bool
}

type hostedQueryParquetDownload struct {
	done      chan struct{}
	status    int
	wholeFile bool
	waiters   int
	cancel    context.CancelFunc
}

func newHostedQueryParquetCache(root string, remote *DuckLakeObjectStore, maxBytes int64) (*hostedQueryParquetCache, error) {
	return newHostedQueryParquetCacheBudget(root, remote, maxBytes, DefaultHostedDuckLakeQueryParquetCachePercent)
}

func newHostedQueryParquetCacheBudget(root string, remote *DuckLakeObjectStore, maxBytes int64, share int) (*hostedQueryParquetCache, error) {
	if root == "" || remote == nil || remote.client == nil || maxBytes < 0 || share < 1 || share > MaxDuckLakeQueryParquetCachePercent || remote.Config.RequestTimeoutSeconds <= 0 {
		return nil, errors.New("invalid hosted query Parquet cache configuration")
	}
	dir := filepath.Join(root, "hosted-query-parquet")
	// This child belongs to the worker. A restart discards cached files and
	// downloads interrupted by a crash.
	if err := os.RemoveAll(dir); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	availableBytes := func() (int64, error) { return queryDiskAvailable(dir) }
	available, err := availableBytes()
	if err != nil {
		return nil, errors.Join(err, os.RemoveAll(dir))
	}
	maxBytes, headroom := queryParquetDiskBudget(available, maxBytes, share)
	if maxBytes <= 0 {
		return nil, errors.Join(errors.New("no scratch disk space available for hosted query cache"), os.RemoveAll(dir))
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return nil, errors.Join(err, os.RemoveAll(dir))
	}
	ctx, cancel := context.WithCancel(context.Background())
	c := &hostedQueryParquetCache{
		remote: remote, dir: dir, maxBytes: maxBytes, diskHeadroom: headroom, availableBytes: availableBytes, address: listener.Addr().String(), ctx: ctx, cancel: cancel,
		routes: make(map[string]hostedQueryParquetRoute), files: make(map[hostedQueryParquetKey]*list.Element),
		downloads: make(map[hostedQueryParquetKey]*hostedQueryParquetDownload),
		blocks:    make(map[hostedQueryParquetKey]*list.Element),
	}
	c.server = &http.Server{
		Handler: http.HandlerFunc(c.serveHTTP), BaseContext: func(net.Listener) context.Context { return ctx },
		ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16 << 10,
	}
	go func() { _ = c.server.Serve(listener) }()
	return c, nil
}

func (c *hostedQueryParquetCache) register(scope HostedProjectScope) (dataPath string, bearer string, release func(), publishSizes func(map[string]int64), err error) {
	return c.registerRoute(scope, false)
}

func (c *hostedQueryParquetCache) registerOwned(scope HostedProjectScope) (string, string, func(), error) {
	dataPath, bearer, release, _, err := c.registerRoute(scope, true)
	return dataPath, bearer, release, err
}

func (c *hostedQueryParquetCache) registerRoute(scope HostedProjectScope, owned bool) (dataPath string, bearer string, release func(), publishSizes func(map[string]int64), err error) {
	if scope.Key.SourceID != c.remote.sourceID || scope.Key.ProjectID == "" || scope.StreamID == "" ||
		scope.CatalogID != SharedNativeCatalogID(scope.Key.SourceID, scope.Key.ProjectID) {
		return "", "", nil, nil, ErrProjectWriteFenceStale
	}
	id, bearer := rand.Text(), rand.Text()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return "", "", nil, nil, net.ErrClosed
	}
	route := hostedQueryParquetRoute{catalogID: scope.CatalogID, prefix: c.remote.ProjectPrefix(scope.Key.ProjectID), stream: scope.StreamID, bearer: bearer}
	if owned {
		route.leases = make(map[string]hostedQueryRangeLease)
	}
	c.routes[id] = route
	release = func() {
		c.mu.Lock()
		delete(c.routes, id)
		c.mu.Unlock()
	}
	publishSizes = func(sizes map[string]int64) {
		c.mu.Lock()
		if route, ok := c.routes[id]; ok {
			route.sizes = sizes
			c.routes[id] = route
		}
		c.mu.Unlock()
	}
	return "http://" + c.address + "/" + id + "/", bearer, release, publishSizes, nil
}

func (c *hostedQueryParquetCache) Close() error {
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		clear(c.routes)
		c.mu.Unlock()
		c.cancel()
		err := c.server.Close()
		c.requests.Wait()
		c.closeErr = errors.Join(err, os.RemoveAll(c.dir))
	})
	return c.closeErr
}

func (c *hostedQueryParquetCache) serveHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	id, relative, ok := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
	if !ok || r.Host != c.address || r.URL.EscapedPath() != r.URL.Path || r.URL.RawQuery != "" || r.URL.ForceQuery ||
		len(relative) > 1024 || !safeHostedDeletionSuffix(relative) ||
		(path.Ext(relative) != ".parquet" && path.Ext(relative) != ".puffin") {
		http.NotFound(w, r)
		return
	}
	c.mu.Lock()
	route, exists := c.routes[id]
	bearer, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !exists || subtle.ConstantTimeCompare([]byte(bearer), []byte(route.bearer)) != 1 {
		c.mu.Unlock()
		http.NotFound(w, r)
		return
	}
	size := route.sizes[relative]
	owned := route.leases != nil
	var leaseCtx context.Context
	if owned {
		lease, alias, ok := strings.Cut(relative, "/")
		rangeLease := route.leases[lease]
		object, exists := rangeLease.objects[alias]
		if !ok || !exists {
			c.mu.Unlock()
			http.NotFound(w, r)
			return
		}
		relative, size = object.path, object.size
		leaseCtx = rangeLease.ctx
	}
	c.requests.Add(1)
	c.mu.Unlock()
	defer c.requests.Done()

	key := hostedQueryParquetKey{catalogID: route.catalogID, object: route.prefix + relative, stream: route.stream}
	if value := r.Header.Get("Range"); value != "" && (!strings.HasPrefix(value, "bytes=") || strings.Contains(value, ",")) {
		w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Accept-Ranges", "bytes")
	if leaseCtx != nil {
		ctx, cancel := context.WithCancel(leaseCtx)
		stop := context.AfterFunc(r.Context(), cancel)
		defer cancel()
		defer stop()
		if r.Context().Err() != nil {
			cancel()
		}
		r = r.WithContext(ctx)
	}
	if r.Method == http.MethodHead {
		c.serveHead(w, r, key, size)
		return
	}
	if owned {
		c.serveOwnedRange(w, r, key, size)
		return
	}
	c.serveGet(w, r, key, size)
}

func (c *hostedQueryParquetCache) serveHead(w http.ResponseWriter, r *http.Request, key hostedQueryParquetKey, size int64) {
	c.mu.Lock()
	elem := c.files[key]
	if elem != nil {
		if size <= 0 {
			size = elem.Value.(*hostedQueryParquetFile).size
		}
		c.touch(elem)
	}
	c.mu.Unlock()
	if size <= 0 {
		head, status := c.head(r.Context(), key.object)
		if status != 0 {
			w.WriteHeader(status)
			return
		}
		size = *head.ContentLength
	}
	// With the content type set and a HEAD request ServeContent only seeks.
	http.ServeContent(w, r, "", time.Time{}, io.NewSectionReader(nil, 0, size))
}

func (c *hostedQueryParquetCache) serveGet(w http.ResponseWriter, r *http.Request, key hostedQueryParquetKey, size int64) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		w.WriteHeader(http.StatusBadGateway)
		return
	}
	elem := c.files[key]
	hit := elem != nil
	download := c.downloads[key]
	if elem == nil {
		if download == nil {
			download = c.startDownload(key, size, false)
		}
		if err := c.waitForDownload(r.Context(), download); err != nil {
			c.mu.Unlock()
			w.WriteHeader(hostedQueryObjectStatus(err))
			return
		}
		elem = c.files[key]
	}
	if elem != nil {
		file := elem.Value.(*hostedQueryParquetFile)
		if size > 0 && file.size != size {
			c.mu.Unlock()
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		f, err := os.Open(file.path)
		if err == nil {
			file.readers++
			if hit {
				c.hits.Add(1)
			}
			c.touch(elem)
			c.mu.Unlock()
			defer func() {
				_ = f.Close()
				c.mu.Lock()
				file.readers--
				c.mu.Unlock()
			}()
			http.ServeContent(w, r, "", time.Time{}, f)
			return
		}
	}
	c.mu.Unlock()
	if download != nil && download.status != 0 {
		w.WriteHeader(download.status)
		return
	}
	c.serveRemoteRange(w, r, key.object)
}

// startDownload and waitForDownload are called with c.mu held. Sharing a
// download lets overlapping requests complete after one client disconnects,
// while the last waiter leaving (or worker shutdown) cancels the fill.
func (c *hostedQueryParquetCache) startDownload(key hostedQueryParquetKey, size int64, wholeFile bool) *hostedQueryParquetDownload {
	ctx, cancel := context.WithCancel(c.ctx)
	download := &hostedQueryParquetDownload{done: make(chan struct{}), wholeFile: wholeFile, cancel: cancel}
	c.downloads[key] = download
	c.eachOwnedBlock(key, func(block hostedQueryParquetKey) { c.downloads[block] = download })
	c.requests.Add(1)
	go func() {
		defer c.requests.Done()
		defer cancel()
		status := c.download(ctx, key, size, wholeFile)
		c.mu.Lock()
		download.status = status
		delete(c.downloads, key)
		c.eachOwnedBlock(key, func(block hostedQueryParquetKey) { delete(c.downloads, block) })
		close(download.done)
		c.mu.Unlock()
	}()
	return download
}

func (c *hostedQueryParquetCache) waitForDownload(ctx context.Context, download *hostedQueryParquetDownload) error {
	download.waiters++
	c.mu.Unlock()
	select {
	case <-download.done:
	case <-ctx.Done():
	}
	c.mu.Lock()
	download.waiters--
	if download.waiters == 0 {
		download.cancel()
	}
	return ctx.Err()
}

func (c *hostedQueryParquetCache) projectDir(catalogID string) string {
	return filepath.Join(c.dir, catalogID)
}

func (c *hostedQueryParquetCache) download(ctx context.Context, key hostedQueryParquetKey, size int64, wholeFile bool) int {
	return c.downloadFile(ctx, key, size, wholeFile, false)
}

// Prefetch never waits for or displaces foreground work. Foreground downloads
// can proceed while a speculative download is running; only one may publish.
func (c *hostedQueryParquetCache) downloadPrefetch(ctx context.Context, key hostedQueryParquetKey, size int64) bool {
	c.mu.Lock()
	if size <= 0 || size > c.maxBytes || c.closed || ctx.Err() != nil || c.prefetchConflict(key, size) {
		c.mu.Unlock()
		return false
	}
	c.requests.Add(1)
	c.mu.Unlock()
	defer c.requests.Done()
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(c.ctx, cancel)
	defer stop()
	defer cancel()
	return c.downloadFile(ctx, key, size, true, true) == 0 && c.prefetchCached(key)
}

// Called with mu held. Whole objects and aligned spans must not overlap
// foreground downloads or existing copies.
func (c *hostedQueryParquetCache) prefetchConflict(key hostedQueryParquetKey, size int64) bool {
	whole := key
	whole.rangeStart, whole.rangeSize, whole.objectSize = 0, 0, 0
	if c.files[whole] != nil || c.downloads[whole] != nil {
		return true
	}
	span := key
	if span.rangeSize == 0 {
		span.rangeSize, span.objectSize = size, size
	}
	conflict := false
	c.eachOwnedBlock(span, func(block hostedQueryParquetKey) {
		conflict = conflict || c.blocks[block] != nil || c.downloads[block] != nil
	})
	return conflict
}

func (c *hostedQueryParquetCache) prefetchCached(key hostedQueryParquetKey) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.files[key] != nil
}

func (c *hostedQueryParquetCache) downloadFile(ctx context.Context, key hostedQueryParquetKey, size int64, wholeFile, prefetch bool) int {
	input := &s3.GetObjectInput{Bucket: aws.String(c.remote.Config.Bucket), Key: aws.String(key.object)}
	if key.rangeSize > 0 {
		input.Range = aws.String(queryOwnedRangeHeader(key.rangeStart, key.rangeSize))
	}
	if size <= 0 {
		head, status := c.head(ctx, key.object)
		if status != 0 {
			return status
		}
		size, input.IfMatch = *head.ContentLength, head.ETag
	}
	if size == 0 || (!wholeFile && size > hostedQueryParquetObjectLimit) || !c.reserve(size, prefetch) {
		return 0
	}
	var keepReservation bool
	defer func() {
		c.mu.Lock()
		c.pendingBytes -= size
		if !keepReservation {
			c.usedBytes -= size
		}
		c.mu.Unlock()
	}()
	localDir := c.projectDir(key.catalogID)
	if err := os.Mkdir(localDir, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return 0
	}
	temp, err := os.CreateTemp(localDir, ".download-")
	if err != nil {
		return 0
	}
	defer func() {
		_ = temp.Close()
		if !keepReservation {
			// A partial file that cannot be removed still consumes its reservation.
			if err := os.Remove(temp.Name()); err != nil && !errors.Is(err, os.ErrNotExist) {
				keepReservation = true
			}
		}
	}()
	obj, err := c.remote.client.GetObject(ctx, input, c.readProgressOption())
	if err != nil {
		return hostedQueryObjectStatus(err)
	}
	defer obj.Body.Close()
	if obj.ContentLength == nil || *obj.ContentLength != size {
		return http.StatusBadGateway
	}
	if key.rangeSize > 0 {
		if aws.ToString(obj.ContentRange) != queryOwnedContentRange(key.rangeStart, key.rangeSize, key.objectSize) {
			return http.StatusBadGateway
		}
	} else if obj.ContentRange != nil {
		return http.StatusBadGateway
	}

	// Never write more than the reserved size, even if the store sends more
	// data than its headers declared. Confirm the whole body before publishing.
	written, copyErr := io.Copy(temp, io.LimitReader(obj.Body, size))
	c.downloadBytes.Add(uint64(written))
	closeErr := temp.Close()
	var diskErr *os.PathError
	if errors.As(copyErr, &diskErr) || closeErr != nil {
		return 0
	}
	if copyErr != nil {
		return hostedQueryObjectStatus(copyErr)
	}
	_, eof := io.CopyN(io.Discard, obj.Body, 1)
	if written != size || eof != io.EOF {
		return hostedQueryObjectStatus(eof)
	}
	if ctx.Err() != nil {
		return hostedQueryObjectStatus(ctx.Err())
	}
	digestInput := key.stream + "\x00" + key.object
	if key.rangeSize > 0 {
		digestInput += "\x00" + queryOwnedContentRange(key.rangeStart, key.rangeSize, key.objectSize)
	}
	digest := sha256.Sum256([]byte(digestInput))
	filename := filepath.Join(localDir, hex.EncodeToString(digest[:]))
	c.mu.Lock()
	defer c.mu.Unlock()
	if prefetch && (c.closed || ctx.Err() != nil || c.prefetchConflict(key, size)) {
		return 0
	}
	if err := os.Rename(temp.Name(), filename); err != nil {
		return 0
	}
	file := &hostedQueryParquetFile{key: key, path: filename, size: size, prefetched: prefetch}
	var elem *list.Element
	if prefetch {
		// Demand entries stay ahead of speculative entries in the LRU.
		// Among speculative entries, keep the newest copies first.
		mark := c.lru.Back()
		for mark != nil && mark.Value.(*hostedQueryParquetFile).prefetched {
			mark = mark.Prev()
		}
		if mark == nil {
			elem = c.lru.PushFront(file)
		} else {
			elem = c.lru.InsertAfter(file, mark)
		}
	} else {
		elem = c.lru.PushFront(file)
	}
	c.files[key] = elem
	c.eachOwnedBlock(key, func(block hostedQueryParquetKey) {
		c.blocks[block] = elem
	})
	keepReservation = true
	if prefetch {
		c.prefetchedBytes.Add(uint64(size))
		c.prefetchedObjects.Add(1)
	}
	return 0
}

// Called with mu held. A demand hit promotes a speculative entry to the
// normal LRU and protects it from later speculative fills.
func (c *hostedQueryParquetCache) touch(elem *list.Element) {
	elem.Value.(*hostedQueryParquetFile).prefetched = false
	c.lru.MoveToFront(elem)
}

func (c *hostedQueryParquetCache) reserve(size int64, prefetch bool) bool {
	if size > c.maxBytes {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return false
	}
	available, err := c.availableBytes()
	if err != nil {
		return false
	}
	// In-flight files may not yet be reflected in free space. Charge their
	// full reservation conservatively to preserve space for capture/spill.
	space := available - c.diskHeadroom - c.pendingBytes
	evicted := false
	for elem := c.lru.Back(); elem != nil && (size > c.maxBytes-c.usedBytes || size > space); {
		previous := elem.Prev()
		file := elem.Value.(*hostedQueryParquetFile)
		if prefetch && !file.prefetched {
			break
		}
		if file.readers == 0 {
			if err := os.Remove(file.path); err == nil || errors.Is(err, os.ErrNotExist) {
				evicted = true
				space += file.size
				c.usedBytes -= file.size
				delete(c.files, file.key)
				c.eachOwnedBlock(file.key, func(block hostedQueryParquetKey) {
					delete(c.blocks, block)
				})
				c.lru.Remove(elem)
			}
		}
		elem = previous
	}
	if evicted {
		available, err = c.availableBytes()
		if err != nil {
			return false
		}
		space = available - c.diskHeadroom - c.pendingBytes
	}
	if size > c.maxBytes-c.usedBytes || size > space {
		return false
	}
	c.usedBytes += size
	c.pendingBytes += size
	return true
}

func (c *hostedQueryParquetCache) readProgressOption() func(*s3.Options) {
	return s3client.ReadProgressOption(time.Duration(c.remote.Config.RequestTimeoutSeconds) * time.Second)
}

func (c *hostedQueryParquetCache) head(ctx context.Context, key string) (*s3.HeadObjectOutput, int) {
	head, err := c.remote.client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String(c.remote.Config.Bucket), Key: aws.String(key),
	}, c.readProgressOption())
	if err != nil {
		return nil, hostedQueryObjectStatus(err)
	}
	if head.ContentLength == nil || *head.ContentLength < 0 {
		return nil, http.StatusBadGateway
	}
	return head, 0
}

func (c *hostedQueryParquetCache) serveRemoteRange(w http.ResponseWriter, r *http.Request, key string) {
	input := &s3.GetObjectInput{Bucket: aws.String(c.remote.Config.Bucket), Key: aws.String(key)}
	if value := r.Header.Get("Range"); value != "" {
		input.Range = aws.String(value)
	}
	obj, err := c.remote.client.GetObject(r.Context(), input, c.readProgressOption())
	if err != nil {
		w.WriteHeader(hostedQueryObjectStatus(err))
		return
	}
	defer obj.Body.Close()
	if obj.ContentLength == nil || *obj.ContentLength < 0 || (input.Range == nil) != (obj.ContentRange == nil) {
		w.WriteHeader(http.StatusBadGateway)
		return
	}
	w.Header().Set("Content-Length", strconv.FormatInt(*obj.ContentLength, 10))
	if obj.ContentRange != nil {
		w.Header().Set("Content-Range", *obj.ContentRange)
		w.WriteHeader(http.StatusPartialContent)
	}
	n, err := io.CopyN(w, obj.Body, *obj.ContentLength)
	c.bypassedBytes.Add(uint64(n))
	if err != nil {
		panic(http.ErrAbortHandler)
	}
}

func hostedQueryObjectStatus(err error) int {
	if errors.Is(err, context.DeadlineExceeded) {
		return http.StatusGatewayTimeout
	}
	var response interface{ HTTPStatusCode() int }
	if errors.As(err, &response) {
		switch status := response.HTTPStatusCode(); status {
		case http.StatusNotFound, http.StatusRequestedRangeNotSatisfiable:
			return status
		}
	}
	return http.StatusBadGateway
}

// HostedQueryParquetStats returns the configured cache limit, the charged
// disk bytes (including in-flight reservations), successful demand lookup
// hits, cache fill bytes and streamed bypass bytes since worker startup.
func (s *DuckLakeStore) HostedQueryParquetStats() (limit, used int64, hits, downloaded, bypassed uint64) {
	if s == nil || s.queryParquet == nil {
		return 0, 0, 0, 0, 0
	}
	c := s.queryParquet
	c.mu.Lock()
	used = c.usedBytes
	c.mu.Unlock()
	return c.maxBytes, used, c.hits.Load(), c.downloadBytes.Load(), c.bypassedBytes.Load()
}
