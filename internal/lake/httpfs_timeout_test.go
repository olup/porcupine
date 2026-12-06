package lake

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"
	"time"
)

func TestDuckLakeS3HTTPFSQueryOwnedLeaseCancellation(t *testing.T) {
	t.Parallel()
	// HTTPFS is installed only by the native S3 suite fixture.
	_ = nativeS3Fixture(t)
	cache, fixture := hostedQueryParquetFixture(t, t.TempDir(), 8<<20)
	const project, object = "native-cancel", "main/read.parquet"
	source := cache.remote.sourceID
	scope := HostedProjectScope{
		Key: ProjectWriteKey{SourceID: source, ProjectID: project}, CatalogID: SharedNativeCatalogID(source, project),
		StreamID: "stream-test",
	}
	db, err := openDuckDB(t.Context(), "?threads=1&async_threads=0", "httpfs")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.ExecContext(t.Context(), "LOAD httpfs"); err != nil {
		t.Fatal(err)
	}
	store := &DuckLakeStore{Remote: cache.remote, queryParquet: cache}
	projectLake := &ProjectLake{DB: db, directory: t.TempDir(), query: &hostedQueryEngine{}}
	if err := store.attachQueryOwnedEngine(t.Context(), projectLake, scope); err != nil {
		t.Fatal(err)
	}
	defer projectLake.query.revoke()
	var timeout int
	if err := db.QueryRowContext(t.Context(), "SELECT current_setting('http_timeout')").Scan(&timeout); err != nil || timeout != queryOwnedLoopbackTimeoutSeconds {
		t.Fatalf("unexpected owned loopback timeout: %d, %v", timeout, err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	paths, release, err := cache.bindOwnedRanges(ctx, projectLake.query.ownedDataPath, scope, []queryOwnedObject{{path: object, size: 8}})
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	unblock := make(chan struct{})
	defer close(unblock)
	canceled := make(chan time.Time, 1)
	var once sync.Once
	fixture.mu.Lock()
	fixture.objects[cache.remote.ProjectPrefix(project)+object] = "abcdefgh"
	fixture.onGet = func(key string, w http.ResponseWriter) bool {
		once.Do(func() {
			canceled <- time.Now()
			cancel()
		})
		// Only the proxy can unblock the native HTTP read promptly.
		// A fallback prevents a failed test from waiting for the 61s guard.
		select {
		case <-unblock:
		case <-time.After(3 * time.Second):
		}
		w.WriteHeader(http.StatusServiceUnavailable)
		return true
	}
	fixture.mu.Unlock()
	var length int64
	err = db.QueryRowContext(ctx, fmt.Sprintf("SELECT octet_length(content) FROM read_blob(%s)", LakeLiteral(paths[object]))).Scan(&length)
	returned := time.Now()
	select {
	case canceledAt := <-canceled:
		if err == nil || returned.Sub(canceledAt) > 2*time.Second || ctx.Err() != context.Canceled {
			t.Fatalf("owned HTTPFS query did not return on lease cancellation: elapsed=%s err=%v", returned.Sub(canceledAt), err)
		}
	default:
		t.Fatalf("native query did not exercise the canceled S3 read: %v", err)
	}
}

func TestDuckLakeS3HTTPFSReadTimeoutTracksTransferSpeed(t *testing.T) {
	t.Parallel()
	// HTTPFS is installed only by the native S3 suite fixture.
	_ = nativeS3Fixture(t)
	skipInShort(t)
	const chunkSize = 8 << 10
	content := bytes.Repeat([]byte("p"), 4*chunkSize)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start, length, valid := queryOwnedParseRange(r.Header.Get("Range"), int64(len(content)))
		if !valid {
			w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
			return
		}
		w.Header().Set("Content-Length", strconv.FormatInt(length, 10))
		w.Header().Set("Accept-Ranges", "bytes")
		if r.Header.Get("Range") != "" {
			w.Header().Set("Content-Range", queryOwnedContentRange(start, length, int64(len(content))))
			w.WriteHeader(http.StatusPartialContent)
		}
		if r.Method == http.MethodHead {
			return
		}
		if r.URL.Path == "/stall" {
			_, _ = w.Write(content[start : start+1])
			w.(http.Flusher).Flush()
			select {
			case <-r.Context().Done():
			case <-time.After(4 * time.Second):
			}
			return
		}
		for pos := start; pos < start+length; {
			end := min(pos+chunkSize, start+length)
			_, _ = w.Write(content[pos:end])
			w.(http.Flusher).Flush()
			pos = end
			if pos < start+length {
				select {
				case <-time.After(450 * time.Millisecond):
				case <-r.Context().Done():
					return
				}
			}
		}
	}))
	defer server.Close()
	db, err := openDuckDB(t.Context(), "?threads=1&async_threads=0", "httpfs")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.ExecContext(t.Context(), "LOAD httpfs; SET GLOBAL http_proxy=''; SET GLOBAL http_retries=0; SET GLOBAL http_timeout=1"); err != nil {
		t.Fatal(err)
	}
	read := func(name string) (int64, error) {
		var length int64
		err := db.QueryRowContext(t.Context(), fmt.Sprintf("SELECT octet_length(content) FROM read_blob(%s)", LakeLiteral(server.URL+name))).Scan(&length)
		return length, err
	}
	start := time.Now()
	if n, err := read("/progress"); err != nil || n != int64(len(content)) || time.Since(start) <= time.Second {
		t.Fatalf("healthy slow transfer failed: bytes=%d elapsed=%s error=%v", n, time.Since(start), err)
	}
	start = time.Now()
	if _, err := read("/stall"); err == nil || time.Since(start) > 3500*time.Millisecond {
		t.Fatalf("stalled native read did not time out: elapsed=%s error=%v", time.Since(start), err)
	}
}
