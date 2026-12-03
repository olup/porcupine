package lake

import (
	"context"
	"database/sql"
	"log/slog"
	"os"
	"sync"

	_ "github.com/duckdb/duckdb-go/v2"
)

var processExtensions extensionCache

type verifiedExtension struct {
	source string
	info   os.FileInfo
	path   string
	digest [32]byte
	handle *os.File
}

type extensionCache struct {
	mu        sync.Mutex
	files     map[string]verifiedExtension
	changed   sync.Once
	directory *os.File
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

func (c *extensionCache) verifiedPaths(names []string) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	paths := make([]string, 0, len(names))
	for _, name := range names {
		file := c.files[name]
		if file.path == "" {
			return nil
		}
		info, err := os.Stat(file.source)
		if err != nil || !os.SameFile(info, file.info) || info.Size() != file.info.Size() || !info.ModTime().Equal(file.info.ModTime()) {
			c.changed.Do(func() {
				slog.Warn("DuckDB extension file changed, using signed loads", "extension", name)
			})
			return nil
		}
		paths = append(paths, file.path)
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
