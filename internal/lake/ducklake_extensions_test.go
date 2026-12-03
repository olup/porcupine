package lake

import (
	"database/sql"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestVerifiedDuckDBExtensionFallsBackAfterFileReplacement(t *testing.T) {
	t.Parallel()

	// CI can start with an empty extension directory.
	installer, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	_, err = installer.ExecContext(t.Context(), "INSTALL ducklake")
	installer.Close()
	if err != nil {
		t.Fatal(err)
	}

	names := []string{"ducklake"}
	var cache extensionCache
	cache.prepare(names)
	verified := cache.files["ducklake"]
	if verified.info == nil {
		t.Fatal("DuckDB did not verify the installed extension")
	}

	assertEngine := func(wantLoaded bool) *sql.DB {
		t.Helper()
		db, err := cache.open(t.Context(), "", names)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		var loaded, unsigned bool
		err = db.QueryRowContext(t.Context(), "SELECT loaded,current_setting('allow_unsigned_extensions') FROM duckdb_extensions() WHERE extension_name='ducklake'").Scan(&loaded, &unsigned)
		if err != nil || loaded != wantLoaded || unsigned {
			t.Fatalf("loaded=%v, unsigned=%v, err=%v, want loaded=%v and unsigned=false", loaded, unsigned, err, wantLoaded)
		}
		return db
	}
	assertEngine(true)

	// Give the cache a private copy of the signed file so the test can replace
	// it without modifying the shared installation or a mapped library.
	directory := t.TempDir()
	source := filepath.ToSlash(filepath.Join(directory, "ducklake.duckdb_extension"))
	input, err := os.Open(verified.path)
	if err != nil {
		t.Fatal(err)
	}
	defer input.Close()
	copyFile, err := os.Create(source)
	if err != nil {
		t.Fatal(err)
	}
	_, copyErr := io.Copy(copyFile, input)
	if err := errors.Join(copyErr, copyFile.Close()); err != nil {
		t.Fatal(err)
	}
	// The files may live on a host mount that rounds timestamps set by Chtimes.
	mtime := time.Unix(1_700_000_000, 0)
	if err := os.Chtimes(source, mtime, mtime); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(source)
	if err != nil {
		t.Fatal(err)
	}
	cache.files["ducklake"] = verifiedExtension{path: source, info: info}
	if paths := cache.verifiedPaths(names); len(paths) != 1 || paths[0] != source {
		t.Fatalf("expected the matching file to be eligible for reuse, got %v", paths)
	}

	replacement := filepath.Join(directory, "replacement")
	if err := os.WriteFile(replacement, []byte("unverified extension"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(replacement, info.Size()); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(replacement, mtime, mtime); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(replacement, source); err != nil {
		t.Fatal(err)
	}
	after, err := os.Stat(source)
	if err != nil {
		t.Fatal(err)
	}
	if after.Size() != info.Size() || !after.ModTime().Equal(info.ModTime()) {
		t.Fatalf("replacement size=%d mtime=%s, want size=%d mtime=%s",
			after.Size(), after.ModTime().Format(time.RFC3339Nano), info.Size(), info.ModTime().Format(time.RFC3339Nano))
	}
	if paths := cache.verifiedPaths(names); len(paths) != 0 {
		t.Fatalf("the replacement retained eligibility for reuse: %v", paths)
	}
	db := assertEngine(false)
	if _, err := db.ExecContext(t.Context(), "LOAD "+LakeLiteral(source)); err == nil {
		t.Fatal("the signed fallback accepted the replacement")
	}
	if _, err := db.ExecContext(t.Context(), "LOAD ducklake"); err != nil {
		t.Fatalf("the signed fallback could not load an installed extension: %v", err)
	}
}
