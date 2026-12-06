package lake

import (
	"container/list"
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// Keep a distinct immutable allowlist per bound connection. Aliases avoid
// exposing metadata-supplied object names to httpfs URL and glob parsing.
func (c *hostedQueryParquetCache) bindOwnedRanges(dataPath string, scope HostedProjectScope, objects []queryOwnedObject) (map[string]string, func(), error) {
	prefix := "http://" + c.address + "/"
	id, ok := strings.CutPrefix(dataPath, prefix)
	if !ok || !strings.HasSuffix(id, "/") {
		return nil, nil, errQueryOwnedMetadata
	}
	id = strings.TrimSuffix(id, "/")
	lease := rand.Text()
	sizes := make(map[string]queryOwnedObject, len(objects))
	paths := make(map[string]string, len(objects))
	known := make(map[string]int64, len(objects))
	for i, object := range objects {
		if object.size <= 0 || len(object.path) > 1024 || !safeHostedDeletionSuffix(object.path) || path.Ext(object.path) != ".parquet" {
			return nil, nil, errQueryOwnedMetadata
		}
		if size, ok := known[object.path]; ok && size != object.size {
			return nil, nil, errQueryOwnedMetadata
		}
		known[object.path] = object.size
		alias := strconv.Itoa(i) + ".parquet"
		sizes[alias] = object
		paths[object.path] = dataPath + lease + "/" + alias
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	route, ok := c.routes[id]
	if !ok || route.leases == nil || route.catalogID != scope.CatalogID || route.stream != scope.StreamID ||
		scope.Key.SourceID != c.remote.sourceID || route.prefix != c.remote.ProjectPrefix(scope.Key.ProjectID) {
		return nil, nil, ErrProjectWriteFenceStale
	}
	route.leases[lease] = sizes
	return paths, func() {
		c.mu.Lock()
		delete(route.leases, lease)
		c.mu.Unlock()
	}, nil
}

func queryOwnedRangeHeader(start, length int64) string {
	return fmt.Sprintf("bytes=%d-%d", start, start+length-1)
}

func queryOwnedContentRange(start, length, size int64) string {
	return fmt.Sprintf("bytes %d-%d/%d", start, start+length-1, size)
}

func queryOwnedParseRange(value string, size int64) (start, length int64, valid bool) {
	if size <= 0 {
		return 0, 0, false
	}
	if value == "" {
		return 0, size, true
	}
	raw, ok := strings.CutPrefix(value, "bytes=")
	if !ok {
		return 0, 0, false
	}
	a, b, ok := strings.Cut(raw, "-")
	if !ok {
		return 0, 0, false
	}
	parse := func(s string) (int64, bool) {
		for _, c := range s {
			if c < '0' || c > '9' {
				return 0, false
			}
		}
		n, err := strconv.ParseInt(s, 10, 64)
		return n, err == nil && n >= 0
	}
	if a == "" {
		n, ok := parse(b)
		if !ok || n == 0 {
			return 0, 0, false
		}
		n = min(n, size)
		return size - n, n, true
	}
	start, ok = parse(a)
	if !ok || start >= size {
		return 0, 0, false
	}
	end := size - 1
	if b != "" {
		n, ok := parse(b)
		if !ok || n < start {
			return 0, 0, false
		}
		end = min(end, n)
	}
	return start, end - start + 1, true
}

func (c *hostedQueryParquetCache) serveOwnedRange(w http.ResponseWriter, r *http.Request, key hostedQueryParquetKey, size int64) {
	start, length, valid := queryOwnedParseRange(r.Header.Get("Range"), size)
	if !valid {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", size))
		w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
		return
	}
	partial := r.Header.Get("Range") != ""

	// A prior local query may already have populated this whole object.
	c.mu.Lock()
	if elem := c.files[key]; elem != nil {
		if elem.Value.(*hostedQueryParquetFile).size != size {
			c.mu.Unlock()
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		if file, ok := c.openCachedSpan(elem); ok {
			c.hits.Add(1)
			c.mu.Unlock()
			defer c.closeCachedRange(file)
			http.ServeContent(w, r, "", time.Time{}, file.handle)
			return
		}
	}
	c.mu.Unlock()

	if !partial {
		// Whole GETs bypass disk when there is no previously staged file.
		c.streamOwnedRange(w, r, key, length, false)
		return
	}
	key.rangeStart, key.rangeSize, key.objectSize = start, length, size
	written := false
	begin := func() {
		if !written {
			writeOwnedRangeHeaders(w, key, length, true)
			written = true
		}
	}
	fail := func(status int) {
		if written {
			panic(http.ErrAbortHandler)
		}
		w.WriteHeader(status)
	}
	end := start + length
	for pos := start; pos < end; {
		block := c.ownedBlock(key, pos)
		file, status := c.cacheOwnedBlock(r.Context(), block, end)
		if status != 0 {
			fail(status)
			return
		}
		if file != nil {
			span := file.file.key
			n := min(end-pos, span.rangeStart+span.rangeSize-pos)
			begin()
			_, err := io.CopyN(w, io.NewSectionReader(file.handle, pos-span.rangeStart, n), n)
			c.closeCachedRange(file)
			if err != nil {
				panic(http.ErrAbortHandler)
			}
			pos += n
			continue
		}
		// Cache pressure or unavailable disk: stream only the requested
		// intersection with this missing block, validating upstream headers.
		bypass := block
		bypass.rangeStart = pos
		bypass.rangeSize = min(end-pos, block.rangeStart+block.rangeSize-pos)
		body, status := c.fetchOwnedRange(r.Context(), bypass, bypass.rangeSize, true)
		if status != 0 {
			fail(status)
			return
		}
		begin()
		n, err := io.CopyN(w, body, bypass.rangeSize)
		_ = body.Close()
		c.bypassedBytes.Add(uint64(n))
		if err != nil {
			panic(http.ErrAbortHandler)
		}
		pos += n
	}
}

type hostedCachedRange struct {
	handle *os.File
	file   *hostedQueryParquetFile
}

// c.mu is held on entry and exit.
func (c *hostedQueryParquetCache) openCachedSpan(elem *list.Element) (*hostedCachedRange, bool) {
	file := elem.Value.(*hostedQueryParquetFile)
	f, err := os.Open(file.path)
	if err != nil {
		return nil, false
	}
	file.readers++
	c.touch(elem)
	return &hostedCachedRange{handle: f, file: file}, true
}

func (c *hostedQueryParquetCache) closeCachedRange(f *hostedCachedRange) {
	_ = f.handle.Close()
	c.mu.Lock()
	f.file.readers--
	c.mu.Unlock()
}

const (
	queryOwnedRangeBlockBytes = 1 << 20
	queryOwnedRangeSpanBytes  = 8 << 20
)

func (c *hostedQueryParquetCache) ownedBlock(key hostedQueryParquetKey, pos int64) hostedQueryParquetKey {
	blockBytes := min(int64(queryOwnedRangeBlockBytes), max(1, c.maxBytes/2))
	key.rangeStart = pos - pos%blockBytes
	key.rangeSize = min(blockBytes, key.objectSize-key.rangeStart)
	return key
}

// Aligned blocks index one shared disk span. This keeps a coalesced upstream
// GET in one file while allowing every later overlapping request to find it.
func (c *hostedQueryParquetCache) eachOwnedBlock(span hostedQueryParquetKey, visit func(hostedQueryParquetKey)) {
	end := span.rangeStart + span.rangeSize
	for pos := span.rangeStart; pos < end; {
		block := c.ownedBlock(span, pos)
		visit(block)
		pos += block.rangeSize
	}
}

func (c *hostedQueryParquetCache) cacheOwnedBlock(ctx context.Context, key hostedQueryParquetKey, requestEnd int64) (*hostedCachedRange, int) {
	c.mu.Lock()
	if elem := c.blocks[key]; elem != nil {
		file, ok := c.openCachedSpan(elem)
		if ok {
			c.hits.Add(1)
		}
		c.mu.Unlock()
		return file, 0
	}
	download := c.downloads[key]
	if download == nil {
		// Claim only contiguous absent blocks. A covering span or an
		// overlapping in-flight download terminates this span.
		download = &hostedQueryParquetDownload{done: make(chan struct{})}
		span := key
		c.downloads[key] = download
		maxSpan := min(int64(queryOwnedRangeSpanBytes), c.maxBytes)
		for pos := span.rangeStart + span.rangeSize; pos < requestEnd; {
			block := c.ownedBlock(key, pos)
			if c.blocks[block] != nil || c.downloads[block] != nil || block.rangeSize > maxSpan-span.rangeSize {
				break
			}
			c.downloads[block] = download
			span.rangeSize += block.rangeSize
			pos += block.rangeSize
		}
		c.mu.Unlock()
		timeout := c.requestTimeout
		if deadline, ok := ctx.Deadline(); ok {
			timeout = min(timeout, time.Until(deadline))
		}
		bounded, cancel := context.WithTimeout(c.ctx, timeout)
		download.status = c.download(bounded, span, span.rangeSize, true)
		cancel()
		c.mu.Lock()
		c.eachOwnedBlock(span, func(block hostedQueryParquetKey) {
			delete(c.downloads, block)
		})
		close(download.done)
	} else {
		c.mu.Unlock()
		select {
		case <-download.done:
		case <-ctx.Done():
			return nil, hostedQueryObjectStatus(ctx.Err())
		}
		c.mu.Lock()
	}
	defer c.mu.Unlock()
	if download.status != 0 {
		return nil, download.status
	}
	if elem := c.blocks[key]; elem != nil {
		file, _ := c.openCachedSpan(elem)
		return file, 0
	}
	return nil, 0
}

func writeOwnedRangeHeaders(w http.ResponseWriter, key hostedQueryParquetKey, length int64, partial bool) {
	w.Header().Set("Content-Length", strconv.FormatInt(length, 10))
	if partial {
		w.Header().Set("Content-Range", queryOwnedContentRange(key.rangeStart, length, key.objectSize))
		w.WriteHeader(http.StatusPartialContent)
	}
}

func (c *hostedQueryParquetCache) fetchOwnedRange(ctx context.Context, key hostedQueryParquetKey, length int64, partial bool) (io.ReadCloser, int) {
	input := &s3.GetObjectInput{Bucket: aws.String(c.remote.Config.Bucket), Key: aws.String(key.object)}
	if partial {
		input.Range = aws.String(queryOwnedRangeHeader(key.rangeStart, length))
	}
	obj, err := c.remote.client.GetObject(ctx, input)
	if err != nil {
		return nil, hostedQueryObjectStatus(err)
	}
	if obj.ContentLength == nil || *obj.ContentLength != length ||
		partial && aws.ToString(obj.ContentRange) != queryOwnedContentRange(key.rangeStart, length, key.objectSize) ||
		!partial && obj.ContentRange != nil {
		_ = obj.Body.Close()
		return nil, http.StatusBadGateway
	}
	return obj.Body, 0
}

func (c *hostedQueryParquetCache) streamOwnedRange(w http.ResponseWriter, r *http.Request, key hostedQueryParquetKey, length int64, partial bool) {
	body, status := c.fetchOwnedRange(r.Context(), key, length, partial)
	if status != 0 {
		w.WriteHeader(status)
		return
	}
	defer body.Close()
	writeOwnedRangeHeaders(w, key, length, partial)
	n, err := io.CopyN(w, body, length)
	c.bypassedBytes.Add(uint64(n))
	if err != nil {
		panic(http.ErrAbortHandler)
	}
}
