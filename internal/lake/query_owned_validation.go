package lake

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"slices"

	"github.com/olup/porcupine/internal/buildinfo"
)

var (
	errQueryOwnedUnsupported = errors.New("unsupported query-owned catalog layout")
	errQueryOwnedHeadChanged = errors.New("query-owned catalog head changed during hydration")
	errQueryOwnedIntegrity   = errors.New("invalid query-owned catalog")
)

func queryOwnedUnsupported(layout string) error {
	return fmt.Errorf("%w: %s", errQueryOwnedUnsupported, layout)
}

func queryOwnedMarkerTable(name string) bool {
	return name == "catalog_identity" || name == "schema_version"
}

func queryOwnedMarkerFiles(m, previous *queryOwnedManifest) (map[string][]queryOwnedFile, bool) {
	files := make(map[string][]queryOwnedFile, 2)
	reuse := previous != nil && previous.head.scope == m.head.scope
	if reuse {
		for _, name := range []string{"catalog_identity", "schema_version"} {
			a, b := m.tables[name], previous.tables[name]
			if a.id != b.id || a.path != b.path || !slices.Equal(a.columns, b.columns) {
				reuse = false
				break
			}
		}
	}
	for id, f := range m.files {
		if !queryOwnedMarkerTable(f.table) {
			continue
		}
		files[f.table] = append(files[f.table], f)
		if reuse {
			old := previous.files[id]
			reuse = old.table == f.table && old.queryOwnedObject == f.queryOwnedObject &&
				old.rows == f.rows && slices.Equal(old.deletes, f.deletes)
		}
	}
	if reuse {
		oldCount := 0
		for _, file := range previous.files {
			if queryOwnedMarkerTable(file.table) {
				oldCount++
			}
		}
		reuse = oldCount == len(files["catalog_identity"])+len(files["schema_version"])
	}
	return files, reuse
}

// Every marker row is read from the same immutable file set as the manifest.
// Reusing a prior proof requires the same stream, schema, files and deletes.
func (s *DuckLakeStore) validateQueryOwnedMarkers(ctx context.Context, m, previous *queryOwnedManifest) error {
	files, reuse := queryOwnedMarkerFiles(m, previous)
	if reuse {
		return nil
	}
	if len(files["catalog_identity"]) == 0 || len(files["schema_version"]) == 0 {
		return fmt.Errorf("%w: missing catalog identity or schema version", errQueryOwnedIntegrity)
	}
	cache := s.queryParquet
	objects := make([]queryOwnedObject, 0, len(files["catalog_identity"])+len(files["schema_version"]))
	for _, markerFiles := range files {
		for _, file := range markerFiles {
			objects = append(objects, file.queryOwnedObject)
			objects = append(objects, file.deletes...)
		}
	}
	var bytes int64
	for _, object := range objects {
		if object.size > cache.maxBytes-bytes {
			return errQueryOwnedCapacity
		}
		bytes += object.size
	}
	pinned := make([]*hostedQueryParquetFile, 0, len(objects))
	defer func() { cache.unpinQueryOwnedFiles(pinned) }()
	paths := make(map[string]string, len(objects))
	for _, object := range objects {
		file, err := cache.pinQueryOwnedFile(ctx, m.head.scope, object)
		if err != nil {
			return err
		}
		pinned = append(pinned, file)
		paths[object.path] = file.path
	}

	db, err := openDuckDB(ctx, "?async_threads=0&threads=1&memory_limit=32MiB&"+noExtensionAutoload)
	if err != nil {
		return err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	for _, statement := range []string{
		"LOAD parquet",
		"SET allowed_directories=[" + LakeLiteral(cache.projectDir(m.head.scope.CatalogID)+string(os.PathSeparator)) + "]",
		"SET enable_external_access=false",
	} {
		if _, err := db.ExecContext(ctx, statement); err != nil {
			return err
		}
	}
	identity := queryOwnedTableSQL(m.tables["catalog_identity"], files["catalog_identity"], paths, m.head.snapshot)
	version := queryOwnedTableSQL(m.tables["schema_version"], files["schema_version"], paths, m.head.snapshot)
	var identityCount, versionCount int
	var actualIdentity sql.NullString
	var actualVersion sql.NullInt64
	err = db.QueryRowContext(ctx, `WITH identity AS (SELECT id FROM (`+identity+`) LIMIT 2),
  version AS (SELECT version FROM (`+version+`) LIMIT 2)
SELECT (SELECT count(*) FROM identity), (SELECT min(id) FROM identity),
       (SELECT count(*) FROM version), (SELECT min(version) FROM version)`).
		Scan(&identityCount, &actualIdentity, &versionCount, &actualVersion)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// DuckDB errors can include the scan SQL and its Parquet key.
		return fmt.Errorf("%w: cannot read catalog markers from Parquet", errQueryOwnedMetadata)
	}
	if identityCount != 1 || !actualIdentity.Valid || actualIdentity.String != m.head.scope.CatalogID {
		return fmt.Errorf("%w: DuckLake project catalog identity", errQueryOwnedIntegrity)
	}
	if versionCount != 1 || !actualVersion.Valid || actualVersion.Int64 < 1 {
		return fmt.Errorf("%w: DuckLake application schema version", errQueryOwnedIntegrity)
	}
	if actualVersion.Int64 > hostedLakeSchemaVersion {
		return fmt.Errorf("%w: %w", errQueryOwnedIntegrity, buildinfo.SchemaTooNew("DuckLake catalog", int(actualVersion.Int64), hostedLakeSchemaVersion))
	}
	return nil
}
