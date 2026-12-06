package lake

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

// HostedFileInventory counts live data files and the direct-compaction debt
// within them. Event debt uses the planner's bounded inputs below the current
// UTC period target. Heads debt counts eligible non-final merge inputs. Neither
// count implies that an individual unit is ready: age and batching thresholds,
// final-period rewrites, daily sweeps and native fallback are not debt here.
type HostedFileInventory struct {
	ActiveFiles int64
	DebtFiles   int64
	DebtBytes   int64
}

// HostedActiveFileCounts reads data-file counts from registered, ready shared
// catalogs in a single metadata snapshot.
func (s *DuckLakeStore) HostedActiveFileCounts(ctx context.Context) (map[string]int64, error) {
	inventory, err := s.readHostedFileInventory(ctx, hostedActiveCountSQL)
	if err != nil {
		return nil, err
	}
	counts := make(map[string]int64, len(inventory))
	for project, files := range inventory {
		counts[project] = files.ActiveFiles
	}
	return counts, nil
}

// HostedFileInventory reads file counts and debt together in one repeatable-read
// metadata transaction. It never opens DuckDB or accesses S3. A concurrent drop
// that invalidates a read fails the sample instead of publishing partial data.
func (s *DuckLakeStore) HostedFileInventory(ctx context.Context) (map[string]HostedFileInventory, error) {
	return s.hostedFileInventoryAt(ctx, time.Now().UTC())
}

func (s *DuckLakeStore) hostedFileInventoryAt(ctx context.Context, at time.Time) (map[string]HostedFileInventory, error) {
	if s.Config.Encrypted {
		// Encrypted stores use native compaction rather than the direct planner.
		return s.readHostedFileInventory(ctx, hostedActiveCountSQL)
	}
	return s.readHostedFileInventory(ctx, hostedFileInventorySQL,
		hostedCompactionInputBytes, hostedCompactionUnitBytes, hostedCompactionEventsRows, hostedCompactionHeadsRows,
		at.Add(-hostedCompactionEventAge), at, hostedCompactionSweepHeads)
}

const hostedActiveCountSQL = `SELECT count(*) AS active_files,0::bigint AS debt_files,0::bigint AS debt_bytes
FROM meta.ducklake_data_file WHERE end_snapshot IS NULL`

// Reuse the planner's input inventory and current targets, stopping before
// file-ranking and ready-unit selection. Only inventory parameters are bound;
// the normal (non-sweep) heads eligibility applies. Restrict the event metadata
// fold to bounded, not-final inputs before reading partition/column metadata;
// unlike the planner we do not need already-final files to select a merge.
var hostedFileInventorySQL = strings.NewReplacer(
	"$12", "$5", "$14", "$6", "$13", "$7", "$8", "false",
	"AND d.end_snapshot IS NULL AND d.file_size_bytes BETWEEN 1 AND $1",
	"AND d.partition_id IS NULL AND d.end_snapshot IS NULL AND d.file_size_bytes BETWEEN 1 AND $1",
	"WHERE d.end_snapshot IS NULL AND d.file_size_bytes>0 AND d.record_count>0",
	fmt.Sprintf(`WHERE d.end_snapshot IS NULL AND d.file_size_bytes BETWEEN 1 AND %d AND d.record_count BETWEEN 1 AND %d
   AND coalesce(d.path !~ '-period-4\.parquet$',true)`, directClosedCompactionInputBytes, directClosedCompactionMaxRows),
	"meta.ducklake_file_partition_value v JOIN event_tables t USING(table_id)",
	"meta.ducklake_file_partition_value v JOIN event_active d USING(table_id,data_file_id)",
	"meta.ducklake_file_column_stats st JOIN event_time_columns c USING(table_id,column_id)",
	"meta.ducklake_file_column_stats st JOIN event_time_columns c USING(table_id,column_id) JOIN event_active d USING(table_id,data_file_id)",
).Replace(`WITH ` + hostedCompactionHeadsInventorySQL + `, ` + hostedCompactionEventInventorySQL + `, debt AS (
 SELECT file_size_bytes FROM active WHERE partition_id IS NULL AND NOT final
 UNION ALL
 SELECT file_size_bytes FROM event_bounded WHERE bounded AND level<target
)
SELECT (SELECT count(*) FROM meta.ducklake_data_file WHERE end_snapshot IS NULL) AS active_files,
 count(*) AS debt_files,coalesce(sum(file_size_bytes),0)::bigint AS debt_bytes
FROM debt`)

func (s *DuckLakeStore) readHostedFileInventory(ctx context.Context, query string, args ...any) (map[string]HostedFileInventory, error) {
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
	// Disable JIT compilation for this read-only transaction. The large UNION
	// can otherwise trigger compilation just to sample small catalog tables.
	// Set it in the existing registry read to avoid an extra exchange.
	rows, err := tx.QueryContext(ctx, `WITH settings AS MATERIALIZED (SELECT set_config('jit','off',true) AS jit)
SELECT project_id,catalog_id FROM pc_native_projects CROSS JOIN settings
WHERE source_id=$1 AND ready=1 AND deleted=0 AND settings.jit='off' ORDER BY project_id`, registry.source)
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
	inventory := make(map[string]HostedFileInventory, len(projects))
	// Bound query text and PostgreSQL planning cost while avoiding per-project
	// exchanges. All chunks share the transaction's repeatable-read snapshot.
	const catalogsPerQuery = 128
	for offset := 0; offset < len(catalogs); offset += catalogsPerQuery {
		end := min(offset+catalogsPerQuery, len(catalogs))
		var selects []string
		for i := offset; i < end; i++ {
			// The validated catalog ID generates a fixed prefix and hexadecimal
			// digits only. Project IDs never enter the SQL statement.
			catalogQuery := strings.ReplaceAll(query, "meta.", `"`+SharedNativeSchema(catalogs[i])+`".`)
			selects = append(selects, fmt.Sprintf("SELECT %d AS ordinal, inventory.* FROM (%s) inventory", i, catalogQuery))
		}
		if err := readHostedFileInventoryChunk(ctx, tx, strings.Join(selects, " UNION ALL "), projects, inventory, args); err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return inventory, nil
}

func readHostedFileInventoryChunk(ctx context.Context, tx *sql.Tx, query string, projects []string, inventory map[string]HostedFileInventory, args []any) error {
	files, err := tx.QueryContext(ctx, query, directCatalogArgs(args)...)
	if err != nil {
		return err
	}
	defer files.Close()
	for files.Next() {
		var ordinal int
		var result HostedFileInventory
		if err := files.Scan(&ordinal, &result.ActiveFiles, &result.DebtFiles, &result.DebtBytes); err != nil {
			return err
		}
		inventory[projects[ordinal]] = result
	}
	return files.Err()
}
