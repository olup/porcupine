//go:build linux || darwin

package lake

import (
	"context"
	"io"
	"testing"
	"time"
)

func TestDuckLakeCopyFIFOProbe(t *testing.T) {
	t.Parallel()
	store := openLakeStorageTest(t, t.TempDir(), 1)
	p, release, err := store.LeaseProject(context.Background(), "fifo-probe")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	conn, err := p.DB.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var bytes int64
	err = copyDuckLakeExport(ctx, conn, p.directory, "SELECT i, CAST(i AS VARCHAR) AS v FROM range(10000) r(i)", nil, func(reader io.Reader) error { var err error; bytes, err = io.Copy(io.Discard, reader); return err })
	if err != nil || bytes == 0 {
		t.Fatalf("native COPY stream: bytes=%d err=%v", bytes, err)
	}
	t.Logf("native COPY streamed %d bytes", bytes)
}

func TestDuckLakeS3CopyFIFOQueryOwnedEngine(t *testing.T) {
	t.Parallel()
	// The native S3 suite prepares httpfs; ordinary CI does not install it.
	// Keep the actual cache route isolated on the in-process HTTP fixture.
	nativeS3Fixture(t)
	root := t.TempDir()
	cache, _ := hostedQueryParquetFixture(t, root, 1<<20)
	store := &DuckLakeStore{
		Root: root, Remote: cache.remote, queryParquet: cache,
		Config: DuckLakeConfig{MemoryLimitMB: 64, Threads: 1},
	}
	scope := HostedProjectScope{
		Key:       ProjectWriteKey{SourceID: cache.remote.sourceID, ProjectID: "owned-export"},
		CatalogID: SharedNativeCatalogID(cache.remote.sourceID, "owned-export"),
		StreamID:  "owned-export-stream",
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	p, err := store.prepareHostedQueryEngine(ctx, scope.Key.ProjectID, true)
	if err != nil {
		t.Fatal(err)
	}
	defer p.close()
	if err = store.attachQueryOwnedEngine(ctx, p, scope); err != nil {
		t.Fatal(err)
	}
	conn, err := p.DB.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	var raw []byte
	err = copyDuckLakeExport(ctx, conn, p.directory, "SELECT 42 AS result", nil, func(reader io.Reader) error {
		var err error
		raw, err = io.ReadAll(reader)
		return err
	})
	if err != nil || string(raw) != "{\"result\":42}\n" {
		t.Fatalf("sealed query-owned engine COPY streamed %q: %v", raw, err)
	}
}

func TestDuckLakeCopyFIFOBlockedWriterCancellationProbe(t *testing.T) {
	t.Parallel()
	store := openLakeStorageTest(t, t.TempDir(), 1)
	p, release, err := store.LeaseProject(context.Background(), "fifo-cancel")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	conn, err := p.DB.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- copyDuckLakeExport(ctx, conn, p.directory, "SELECT i, repeat('x',4096) AS v FROM range(10000000) r(i)", nil, func(reader io.Reader) error {
			if _, err := io.ReadFull(reader, make([]byte, 32<<10)); err != nil {
				return err
			}
			close(started)
			<-ctx.Done()
			return ctx.Err()
		})
	}()
	select {
	case <-started:
	case err := <-done:
		t.Fatalf("COPY stopped before backpressure: %v", err)
	case <-time.After(3 * time.Second):
		cancel()
		t.Fatal("COPY did not produce prefix")
	}
	time.Sleep(100 * time.Millisecond)
	start := time.Now()
	cancel()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("unexpectedly completed enormous unread export")
		}
		t.Logf("blocked writer cancelled in %s: %v", time.Since(start), err)
	case <-time.After(3 * time.Second):
		t.Fatal("blocked native writer did not stop")
	}
	var n int
	if err = p.DB.QueryRow("SELECT 1").Scan(&n); err != nil || n != 1 {
		t.Fatalf("connection after cancelled COPY: %d %v", n, err)
	}
}
