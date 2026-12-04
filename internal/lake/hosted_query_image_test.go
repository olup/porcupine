package lake

import (
	"database/sql"
	"errors"
	"os"
	"strconv"
	"testing"
)

func TestHostedQueryCatalogImageRoundTrip(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	open := func() *sql.DB {
		t.Helper()
		db, err := openDuckDB(ctx, "?async_threads=0&threads=1&memory_limit=64MiB", "httpfs")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		if _, err := db.ExecContext(ctx, "LOAD httpfs"); err != nil {
			t.Fatal(err)
		}
		return db
	}
	for _, encrypted := range []bool{false, true} {
		cache, err := newHostedQueryImages(t.TempDir(), encrypted)
		if err != nil {
			t.Fatal(err)
		}
		image := cache.allocate()
		image.head.scope.Key.ProjectID = "image"
		db := open()
		if err := cache.attach(ctx, db, image); err != nil {
			t.Fatal("attach image", encrypted, err)
		}
		if _, err := db.ExecContext(ctx, "CREATE TABLE query_metadata.example (n INT); INSERT INTO query_metadata.example VALUES (1)"); err != nil {
			t.Fatal(err)
		}
		if _, err := db.ExecContext(ctx, "SET enable_external_access=false; SET lock_configuration=true; INSERT INTO query_metadata.example VALUES (2)"); err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		file, err := os.Stat(image.path)
		if err != nil {
			t.Fatal(err)
		}
		wal, err := os.Stat(image.path + ".wal")
		if err != nil {
			t.Fatal("close did not retain the WAL", err)
		}
		cache.keep(image)
		if cache.bytes != file.Size()+wal.Size() {
			t.Fatalf("cache accounts for %d bytes, want database and WAL", cache.bytes)
		}
		if encrypted {
			wrongCache := hostedQueryImages{key: "wrong"}
			wrong := open()
			if err := wrongCache.attach(ctx, wrong, image); !errors.Is(err, errHostedQueryCatalog) {
				t.Fatalf("encrypted catalog accepted the wrong key: %v", err)
			}
			_ = wrong.Close()
		}
		reopened := open()
		if err := cache.attach(ctx, reopened, cache.take("image")); err != nil {
			t.Fatal("reopen image", encrypted, err)
		}
		var count int
		if err := reopened.QueryRowContext(ctx, "SELECT sum(n) FROM query_metadata.example").Scan(&count); err != nil || count != 3 {
			t.Fatalf("reopened image contents = %d, %v", count, err)
		}
		if err := reopened.Close(); err != nil {
			t.Fatal(err)
		}
		image.remove()
	}
}

func TestHostedQueryCatalogImageBounds(t *testing.T) {
	t.Parallel()
	cache, err := newHostedQueryImages(t.TempDir(), false)
	if err != nil {
		t.Fatal(err)
	}
	var oldest *hostedQueryImage
	for i := range hostedQueryImagesMaxBytes/hostedQueryImageMaxBytes + 1 {
		image := cache.allocate()
		image.head.scope.Key.ProjectID = strconv.Itoa(i)
		if i == 0 {
			oldest = image
		}
		file, err := os.Create(image.path)
		if err != nil {
			t.Fatal(err)
		}
		if err := errors.Join(file.Truncate(hostedQueryImageMaxBytes), file.Close()); err != nil {
			t.Fatal(err)
		}
		cache.keep(image)
	}
	if _, err := os.Stat(oldest.path); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("oldest catalog is still present", err)
	}
	if cache.bytes != hostedQueryImagesMaxBytes {
		t.Fatalf("detached catalog bytes = %d, want %d", cache.bytes, hostedQueryImagesMaxBytes)
	}
}
