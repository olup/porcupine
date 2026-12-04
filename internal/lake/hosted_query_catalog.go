package lake

import (
	"context"
	"database/sql"
	"errors"
	"path"
	"slices"

	"github.com/jackc/pgx/v5/pgtype"
)

const hostedQueryMetadataCatalog = "query_metadata"
const hostedQueryDuckLakeExtension = "417a9117f5"
const hostedQueryMaxMetadataBytes = 16 << 20
const hostedQueryMaxMetadataRows = 250_000
const hostedQueryMaxFileSizeHintBytes = 1 << 20

var errHostedQueryCatalog = errors.New("unsupported hosted query catalog")

type hostedQueryMetadataTable struct {
	name   string
	filter string
}

const hostedQueryCurrent = " WHERE r.end_snapshot IS NULL"

// Parquet scans use field IDs and the current DuckLake 1.1 definitions.
// Historical schema definitions are used by inlining and compaction, which
// have no entry points on the read-only mirror.
var hostedQueryStableMetadata = []hostedQueryMetadataTable{
	{"metadata", ""},
	{"snapshot_changes", " LIMIT 0"},
	{"schema", hostedQueryCurrent},
	{"table", hostedQueryCurrent},
	{"view", hostedQueryCurrent},
	{"tag", hostedQueryCurrent},
	{"column_tag", hostedQueryCurrent},
	{"view_column_tag", hostedQueryCurrent},
	{"column", hostedQueryCurrent},
	{"partition_info", hostedQueryCurrent},
	{"partition_column", " WHERE r.partition_id IN (SELECT partition_id FROM meta.ducklake_partition_info WHERE end_snapshot IS NULL)"},
	{"files_scheduled_for_deletion", " LIMIT 0"},
	{"inlined_data_tables", " LIMIT 0"},
	{"schema_versions", " LIMIT 0"},
	{"macro", hostedQueryCurrent},
	{"macro_impl", " WHERE r.macro_id IN (SELECT macro_id FROM meta.ducklake_macro WHERE end_snapshot IS NULL)"},
	{"macro_parameters", " WHERE r.macro_id IN (SELECT macro_id FROM meta.ducklake_macro WHERE end_snapshot IS NULL)"},
	{"sort_info", hostedQueryCurrent},
	{"sort_expression", " WHERE r.sort_id IN (SELECT sort_id FROM meta.ducklake_sort_info WHERE end_snapshot IS NULL)"},
}

// The reader only serves the latest snapshot. Both mapping tables can gain rows
// while the schema version stays fixed, since they use the file ID sequence.
var hostedQueryMutableMetadata = []hostedQueryMetadataTable{
	{"snapshot", " ORDER BY snapshot_id DESC LIMIT 1"},
	{"data_file", " WHERE " + hostedQueryVisibleFiles},
	{"delete_file", " WHERE end_snapshot IS NULL AND " + hostedQueryFileExists},
	{"file_column_stats", " WHERE " + hostedQueryFileExists},
	{"file_variant_stats", " WHERE " + hostedQueryFileExists},
	{"file_partition_value", " WHERE " + hostedQueryFileExists},
	{"table_stats", " WHERE " + hostedQueryVisibleTable},
	{"table_column_stats", " WHERE " + hostedQueryVisibleTable},
	{"column_mapping", " WHERE " + hostedQueryMappingExists},
	{"name_mapping", " WHERE " + hostedQueryMappingExists},
}

var hostedQueryMetadataTables = slices.Concat(hostedQueryStableMetadata, hostedQueryMutableMetadata)

const hostedQueryVisibleTable = `table_id IN (
 SELECT table_id FROM meta.ducklake_table WHERE end_snapshot IS NULL
 AND table_name NOT IN ('native_commit_proofs','live_commit_proofs')
)`

const hostedQueryVisibleFiles = "end_snapshot IS NULL AND " + hostedQueryVisibleTable

const hostedQueryFileExists = `EXISTS (
 SELECT 1 FROM meta.ducklake_data_file WHERE data_file_id=r.data_file_id AND ` + hostedQueryVisibleFiles + `
)`

const hostedQueryMappingExists = `EXISTS (
 SELECT 1 FROM meta.ducklake_data_file WHERE mapping_id=r.mapping_id AND ` + hostedQueryVisibleFiles + `
)`

type hostedQueryMetadataBudget struct {
	bytes int
	rows  int
}

func (b *hostedQueryMetadataBudget) add(values [][]byte) bool {
	b.rows++
	for _, value := range values {
		b.bytes += len(value)
	}
	return b.bytes <= hostedQueryMaxMetadataBytes && b.rows <= hostedQueryMaxMetadataRows
}

func hostedQueryParquetSizes(ctx context.Context, local *sql.Conn, snapshot int64) (map[string]int64, error) {
	rows, err := local.QueryContext(ctx, `
WITH files AS (
 SELECT table_id,begin_snapshot,path,file_size_bytes
 FROM query_metadata.main.ducklake_data_file WHERE end_snapshot IS NULL AND path_is_relative
 UNION ALL
 SELECT table_id,begin_snapshot,path,file_size_bytes
 FROM query_metadata.main.ducklake_delete_file WHERE end_snapshot IS NULL AND path_is_relative
), paths AS (
 SELECT (CASE WHEN s.path='' THEN '' ELSE rtrim(s.path, '/') || '/' END) ||
        (CASE WHEN t.path='' THEN '' ELSE rtrim(t.path, '/') || '/' END) ||
        f.path AS relative_path, f.file_size_bytes
 FROM files f
 JOIN query_metadata.main.ducklake_table t USING(table_id)
 JOIN query_metadata.main.ducklake_schema s USING(schema_id)
 WHERE f.begin_snapshot <= $1
   AND t.begin_snapshot <= $1 AND (t.end_snapshot IS NULL OR t.end_snapshot > $1)
   AND s.begin_snapshot <= $1 AND (s.end_snapshot IS NULL OR s.end_snapshot > $1)
   AND t.path_is_relative AND s.path_is_relative AND s.parent_schema_id IS NULL
   AND length(s.path)+length(t.path)+length(f.path) <= 1024
)
SELECT relative_path, min(file_size_bytes)
FROM paths
GROUP BY relative_path
HAVING count(file_size_bytes)=count(*) AND min(file_size_bytes)>0 AND min(file_size_bytes)=max(file_size_bytes)`, snapshot)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	sizes := make(map[string]int64)
	budget := hostedQueryMaxFileSizeHintBytes
	for rows.Next() {
		var relative string
		var size int64
		if err := rows.Scan(&relative, &size); err != nil {
			return nil, err
		}
		if len(relative) <= 1024 && safeHostedDeletionSuffix(relative) && path.Ext(relative) == ".parquet" {
			budget -= len(relative) + 32 // Estimate the string header, value, and map overhead.
			if budget < 0 {
				return nil, errHostedQueryCatalog
			}
			sizes[relative] = size
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return sizes, nil
}

func hostedQueryMetadataType(oid uint32) (string, bool) {
	switch oid {
	case pgtype.Int8OID:
		return "BIGINT", true
	case pgtype.BoolOID:
		return "BOOLEAN", true
	case pgtype.TextOID, pgtype.VarcharOID:
		return "VARCHAR", true
	case pgtype.TimestamptzOID:
		return "TIMESTAMPTZ", true
	case pgtype.UUIDOID:
		return "UUID", true
	default:
		return "", false
	}
}
