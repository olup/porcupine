package lake

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"time"
)

const (
	hostedQueryImageMaxBytes  = 32 << 20
	hostedQueryImagesMaxBytes = 128 << 20
)

// Detached images have no DuckDB engine or Parquet route. The store mutex
// protects the cache. An opening or resident engine owns its image exclusively.
type hostedQueryImages struct {
	dir   string
	key   string
	idle  map[string]*hostedQueryImage
	bytes int64
}

type hostedQueryImage struct {
	path       string
	head       hostedQueryHead
	clone      hostedQueryCatalogClone
	basePath   string
	rebase     bool
	bytes      int64
	detachedAt time.Time
}

func newHostedQueryImages(root string, encrypted bool) (*hostedQueryImages, error) {
	dir := filepath.Join(root, "hosted-query-catalogs")
	if err := os.RemoveAll(dir); err != nil {
		return nil, err
	}
	if err := os.Mkdir(dir, 0700); err != nil {
		return nil, err
	}
	images := &hostedQueryImages{dir: dir, idle: make(map[string]*hostedQueryImage)}
	if encrypted {
		var key [32]byte
		rand.Read(key[:])
		images.key = hex.EncodeToString(key[:])
	}
	return images, nil
}

func (c *hostedQueryImages) allocate() *hostedQueryImage {
	if c == nil {
		return nil
	}
	return &hostedQueryImage{path: filepath.Join(c.dir, rand.Text()+".duckdb")}
}

func (c *hostedQueryImages) attach(ctx context.Context, db *sql.DB, image *hostedQueryImage) error {
	path := ":memory:"
	if image != nil {
		path = image.path
		// Eviction closes DuckDB under the engine registry lock. Let the next
		// opener recover any committed WAL outside that lock.
		if _, err := db.ExecContext(ctx, "PRAGMA disable_checkpoint_on_shutdown"); err != nil {
			return errHostedQueryCatalog
		}
	}
	statement := "ATTACH " + LakeLiteral(path) + " AS " + hostedQueryMetadataCatalog
	if image != nil && c.key != "" {
		statement += " (ENCRYPTION_KEY " + LakeLiteral(c.key) + ")"
	}
	if _, err := db.ExecContext(ctx, statement); err != nil {
		return errHostedQueryCatalog
	}
	return nil
}

func (c *hostedQueryImages) take(project string) *hostedQueryImage {
	if c == nil {
		return nil
	}
	image := c.idle[project]
	if image != nil {
		delete(c.idle, project)
		c.bytes -= image.bytes
	}
	return image
}

func (c *hostedQueryImages) keep(image *hostedQueryImage) {
	info, err := os.Lstat(image.path)
	if err != nil || !info.Mode().IsRegular() {
		image.remove()
		return
	}
	image.bytes = info.Size()
	wal, err := os.Lstat(image.path + ".wal")
	if err == nil && wal.Mode().IsRegular() {
		image.bytes += wal.Size()
	} else if !errors.Is(err, os.ErrNotExist) {
		image.remove()
		return
	}
	if image.bytes <= 0 || image.bytes > hostedQueryImageMaxBytes {
		image.remove()
		return
	}
	project := image.head.scope.Key.ProjectID
	c.take(project).remove()
	for c.bytes+image.bytes > hostedQueryImagesMaxBytes || len(c.idle) >= MaxDuckLakeOpenProjects {
		var oldest *hostedQueryImage
		for _, candidate := range c.idle {
			if oldest == nil || candidate.detachedAt.Before(oldest.detachedAt) {
				oldest = candidate
			}
		}
		c.take(oldest.head.scope.Key.ProjectID).remove()
	}
	image.detachedAt = time.Now()
	c.idle[project] = image
	c.bytes += image.bytes
}

func (image *hostedQueryImage) remove() {
	if image != nil {
		_ = os.Remove(image.path)
		_ = os.Remove(image.path + ".wal")
	}
}
