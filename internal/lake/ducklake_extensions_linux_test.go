package lake

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"
)

func TestVerifiedDuckDBExtensionFallsBackAfterFileReplacement(t *testing.T) {
	t.Parallel()

	// Linux CI starts with an empty extension directory.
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
	if verified.path == "" {
		t.Fatal("DuckDB did not verify the installed extension in a sealed file")
	}
	t.Cleanup(func() {
		os.RemoveAll(cache.directory.Name())
		cache.directory.Close()
		verified.handle.Close()
	})
	if verified.digest == ([32]byte{}) {
		t.Fatal("verified extension has no SHA-256 digest")
	}
	if _, err := verified.handle.WriteAt([]byte("changed"), 0); err == nil {
		t.Fatal("the verified copy accepts writes")
	}
	source := filepath.Join(t.TempDir(), "ducklake.duckdb_extension")
	if err := os.Symlink(verified.source, source); err != nil {
		t.Fatal(err)
	}
	verified.source = source
	cache.files["ducklake"] = verified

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
	replacement := filepath.Join(t.TempDir(), "replacement")
	if err := os.WriteFile(replacement, []byte("unverified extension"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(replacement, source); err != nil {
		t.Fatal(err)
	}
	db := assertEngine(false)
	if _, err := db.ExecContext(t.Context(), "LOAD "+LakeLiteral(source)); err == nil {
		t.Fatal("the signed fallback accepted the replacement")
	}
	if _, err := db.ExecContext(t.Context(), "LOAD ducklake"); err != nil {
		t.Fatalf("the signed fallback could not load an installed extension: %v", err)
	}
}
