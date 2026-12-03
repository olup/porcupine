package lake

import (
	"context"
	"database/sql"
	"log/slog"
	"os"
	"path/filepath"
	"sync"

	_ "github.com/duckdb/duckdb-go/v2"
)

var processExtensions extensionCache

type verifiedExtension struct {
	path string
	info os.FileInfo
}

type extensionCache struct {
	mu      sync.Mutex
	files   map[string]verifiedExtension
	changed sync.Once
}

// prepare verifies each requested extension at most once per process. A
// missing or unsupported extension keeps the existing signed load behavior.
func (c *extensionCache) prepare(names []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var pending []string
	if c.files == nil {
		c.files = make(map[string]verifiedExtension)
	}
	for _, name := range names {
		if _, attempted := c.files[name]; !attempted {
			c.files[name] = verifiedExtension{}
			pending = append(pending, name)
		}
	}
	if len(pending) != 0 {
		c.verify(pending)
	}
}

func (c *extensionCache) verify(names []string) {
	home, err := os.UserHomeDir()
	if err != nil || !filepath.IsAbs(home) {
		return
	}
	// An absolute LOAD uses DuckDB's core signature check without install metadata.
	db, err := sql.Open("duckdb", "?threads=1&async_threads=0&"+noExtensionAutoload)
	if err != nil {
		return
	}
	defer db.Close()
	var version, platform string
	if err := db.QueryRow("SELECT version()").Scan(&version); err != nil {
		return
	}
	if err := db.QueryRow("PRAGMA platform").Scan(&platform); err != nil {
		return
	}
	for _, name := range names {
		path := filepath.ToSlash(filepath.Join(home, ".duckdb", "extensions", version, platform, name+".duckdb_extension"))
		c.files[name] = c.verifyFile(db, name, path)
	}
}

func (c *extensionCache) verifyFile(db *sql.DB, name, path string) verifiedExtension {
	file := verifiedExtension{path: path}
	info, err := os.Stat(path)
	if err != nil {
		c.warnChanged(name)
		return file
	}
	if !info.Mode().IsRegular() {
		return file
	}
	// On Windows, SameFile reads the volume and file index on its first call.
	// Capture them before LOAD, together with the size and modification time.
	if !os.SameFile(info, info) {
		return file
	}
	// LOAD would skip signature verification if a dependency had already loaded the name.
	var loaded bool
	if err := db.QueryRow("SELECT EXISTS (SELECT 1 FROM duckdb_extensions() WHERE extension_name=? AND loaded)", name).Scan(&loaded); err != nil || loaded {
		return file
	}
	if _, err := db.Exec("LOAD " + LakeLiteral(path)); err != nil {
		return file
	}
	after, err := os.Stat(path)
	if err != nil || !sameExtensionFile(info, after) {
		c.warnChanged(name)
		return file
	}
	file.info = info
	return file
}

func sameExtensionFile(before, after os.FileInfo) bool {
	return os.SameFile(before, after) && before.Size() == after.Size() && before.ModTime().Equal(after.ModTime())
}

func (c *extensionCache) warnChanged(name string) {
	c.changed.Do(func() {
		slog.Warn("DuckDB extension file changed or is unavailable, using signed loads", "extension", name)
	})
}

func (c *extensionCache) verifiedPaths(names []string) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	paths := make([]string, 0, len(names))
	for _, name := range names {
		file := c.files[name]
		if file.path == "" {
			continue
		}
		info, err := os.Stat(file.path)
		if err != nil || (file.info != nil && !sameExtensionFile(file.info, info)) {
			c.warnChanged(name)
			continue
		}
		if file.info != nil {
			paths = append(paths, file.path)
		}
	}
	if len(paths) != len(names) {
		return nil
	}
	return paths
}

const noExtensionAutoload = "autoinstall_known_extensions=false&autoload_known_extensions=false"

func openDuckDB(ctx context.Context, dsn string, names ...string) (*sql.DB, error) {
	return processExtensions.open(ctx, dsn, names)
}

func (c *extensionCache) open(ctx context.Context, dsn string, names []string) (*sql.DB, error) {
	c.prepare(names)
	paths := c.verifiedPaths(names)
	if len(paths) == 0 {
		return sql.Open("duckdb", dsn)
	}
	// The paths must live on a trusted filesystem. A file can change between
	// the stat and LOAD, or be edited in place with its size and mtime preserved.
	separator := "?"
	if dsn != "" {
		separator = "&"
	}
	db, err := sql.Open("duckdb", dsn+separator+"allow_unsigned_extensions=true&"+noExtensionAutoload)
	if err != nil {
		return nil, err
	}
	for _, path := range paths {
		if _, err := db.ExecContext(ctx, "LOAD "+LakeLiteral(path)); err != nil {
			db.Close()
			return sql.Open("duckdb", dsn)
		}
	}
	// DuckDB allows this setting to go from true to false on a running
	// database. Drop the privilege before any SQL outside this function.
	if _, err := db.ExecContext(ctx, "SET GLOBAL allow_unsigned_extensions=false"); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

func (s *DuckLakeStore) duckDBExtensions() []string {
	names := []string{"ducklake"}
	if s.SharedCatalog != nil {
		names = append(names, "postgres_scanner")
	}
	if s.Remote != nil {
		names = append(names, s.Remote.Config.duckDBExtensions()...)
	} else if s.Config.Encrypted {
		names = append(names, "httpfs")
	}
	return names
}
