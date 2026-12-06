package lake

import (
	"context"
	"fmt"
	"net/http"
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
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if c.closed {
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
		if download == nil {
			if waited {
				return nil, errQueryOwnedMetadata
			}
			download = c.startDownload(key, obj.size, true)
		}
		if err := c.waitForDownload(ctx, download); err != nil {
			return nil, err
		}
		if download.status != 0 {
			return nil, fmt.Errorf("%w: Parquet object download returned %s", errQueryOwnedMetadata, http.StatusText(download.status))
		}
		// A loopback reader may bypass the cache for a large file.
		// A local view still needs its whole contents on disk.
		waited = download.wholeFile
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
