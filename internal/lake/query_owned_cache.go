package lake

import (
	"context"
	"fmt"
	"net/http"
	"time"
)

func (c *hostedQueryParquetCache) pinQueryOwnedFile(ctx context.Context, scope HostedProjectScope, obj queryOwnedObject) (*hostedQueryParquetFile, error) {
	if scope.Key.SourceID != c.remote.sourceID || scope.Key.ProjectID == "" || scope.StreamID == "" ||
		scope.CatalogID != SharedNativeCatalogID(scope.Key.SourceID, scope.Key.ProjectID) ||
		!safeHostedDeletionSuffix(obj.path) || obj.size <= 0 {
		return nil, ErrProjectWriteFenceStale
	}
	key := hostedQueryParquetKey{catalogID: scope.CatalogID, object: c.remote.ProjectPrefix(scope.Key.ProjectID) + obj.path, stream: scope.StreamID}
	c.mu.Lock()
	defer c.mu.Unlock()
	var waited bool
	firstAttempt := true
	for {
		if c.closed || ctx.Err() != nil {
			return nil, errQueryOwnedMetadata
		}
		if elem := c.files[key]; elem != nil {
			f := elem.Value.(*hostedQueryParquetFile)
			if f.size != obj.size {
				return nil, errQueryOwnedMetadata
			}
			f.readers++
			if firstAttempt {
				c.hits.Add(1)
			}
			c.touch(elem)
			return f, nil
		}
		firstAttempt = false
		download := c.downloads[key]
		if download != nil {
			c.mu.Unlock()
			select {
			case <-download.done:
			case <-ctx.Done():
				c.mu.Lock()
				return nil, ctx.Err()
			}
			c.mu.Lock()
			// A loopback reader may bypass the cache for a large file.
			// A local view still needs its whole contents on disk.
			waited = download.wholeFile || download.status != 0
			continue
		}
		if waited {
			return nil, errQueryOwnedMetadata
		}
		download = &hostedQueryParquetDownload{done: make(chan struct{}), wholeFile: true}
		c.downloads[key] = download
		c.mu.Unlock()
		timeout := c.requestTimeout
		if deadline, ok := ctx.Deadline(); ok {
			timeout = min(timeout, time.Until(deadline))
		}
		bounded, cancel := context.WithTimeout(c.ctx, timeout)
		download.status = c.download(bounded, key, obj.size, true)
		cancel()
		c.mu.Lock()
		delete(c.downloads, key)
		close(download.done)
		if download.status != 0 {
			return nil, fmt.Errorf("%w: Parquet object download returned %s", errQueryOwnedMetadata, http.StatusText(download.status))
		}
		waited = true
	}
}

func (c *hostedQueryParquetCache) unpinQueryOwnedFiles(files []*hostedQueryParquetFile) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, file := range files {
		if file != nil {
			file.readers--
		}
	}
}
