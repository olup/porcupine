package lake

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
)

// HostedActiveFileCounts reads data-file counts from registered, ready shared
// catalogs in a single metadata snapshot. It never opens a DuckDB engine or
// accesses S3. If a concurrent drop invalidates the read, return an error
// instead of publishing an incomplete result.
func (s *DuckLakeStore) HostedActiveFileCounts(ctx context.Context) (map[string]int64, error) {
	registry, ok := s.registry.(*postgresNativeRegistry)
	if !ok || !s.Config.Hosted {
		return nil, errors.New("hosted analytical registry unavailable")
	}
	ctx, cancel := registry.metadataContext(ctx)
	defer cancel()
	tx, err := registry.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, `SELECT project_id,catalog_id FROM pc_native_projects
WHERE source_id=$1 AND ready=1 AND deleted=0 ORDER BY project_id`, registry.source)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var projects, catalogs []string
	for rows.Next() {
		var project, catalog string
		if err := rows.Scan(&project, &catalog); err != nil {
			return nil, err
		}
		if catalog != SharedNativeCatalogID(registry.source, project) {
			return nil, errors.New("shared analytical catalog identity changed")
		}
		projects, catalogs = append(projects, project), append(catalogs, catalog)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	counts := make(map[string]int64, len(projects))
	// Bound query text and PostgreSQL planning cost while avoiding per-project
	// exchanges. All chunks share the transaction's repeatable-read snapshot.
	const catalogsPerQuery = 128
	for offset := 0; offset < len(catalogs); offset += catalogsPerQuery {
		end := min(offset+catalogsPerQuery, len(catalogs))
		var selects []string
		for i := offset; i < end; i++ {
			// The validated catalog ID generates a fixed prefix and hexadecimal
			// digits only. Project IDs never enter the SQL statement.
			selects = append(selects, fmt.Sprintf(`SELECT %d AS ordinal,count(*) AS files FROM "%s".ducklake_data_file WHERE end_snapshot IS NULL`,
				i, SharedNativeSchema(catalogs[i])))
		}
		if err := readHostedActiveFileChunk(ctx, tx, strings.Join(selects, " UNION ALL "), projects, counts); err != nil {
			return nil, err
		}
	}
	return counts, tx.Commit()
}

func readHostedActiveFileChunk(ctx context.Context, tx *sql.Tx, query string, projects []string, counts map[string]int64) error {
	files, err := tx.QueryContext(ctx, query)
	if err != nil {
		return err
	}
	defer files.Close()
	for files.Next() {
		var ordinal int
		var count int64
		if err := files.Scan(&ordinal, &count); err != nil {
			return err
		}
		counts[projects[ordinal]] = count
	}
	return files.Err()
}
