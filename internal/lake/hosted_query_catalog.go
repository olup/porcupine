package lake

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"path"
	"slices"
	"strconv"
	"strings"

	duckdb "github.com/duckdb/duckdb-go/v2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/stdlib"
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

// DuckLake 1.1 caches definitions and table schema history by schema_version.
// Keep that history for older Parquet and copy it only when attaching.
var hostedQueryStableMetadata = []hostedQueryMetadataTable{
	{"metadata", ""},
	{"snapshot_changes", " LIMIT 0"},
	{"schema", ""},
	{"table", ""},
	{"view", ""},
	{"tag", ""},
	{"column_tag", ""},
	{"view_column_tag", ""},
	{"column", ""},
	{"partition_info", ""},
	{"partition_column", ""},
	{"files_scheduled_for_deletion", " LIMIT 0"},
	{"inlined_data_tables", " LIMIT 0"},
	{"schema_versions", ""},
	{"macro", ""},
	{"macro_impl", ""},
	{"macro_parameters", ""},
	{"sort_info", ""},
	{"sort_expression", ""},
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
	{"table_stats", ""},
	{"table_column_stats", ""},
	{"column_mapping", ""},
	{"name_mapping", ""},
}

var hostedQueryMetadataTables = slices.Concat(hostedQueryStableMetadata, hostedQueryMutableMetadata)

const hostedQueryVisibleFiles = `end_snapshot IS NULL AND table_id NOT IN (
 SELECT table_id FROM meta.ducklake_table WHERE table_name IN ('native_commit_proofs','live_commit_proofs')
)`

const hostedQueryFileExists = `EXISTS (
 SELECT 1 FROM meta.ducklake_data_file WHERE data_file_id=r.data_file_id AND ` + hostedQueryVisibleFiles + `
)`

type hostedQueryCatalog struct {
	postgres     *sql.DB
	head         hostedQueryHead
	basePath     string
	dataPath     string
	encrypted    bool
	clone        hostedQueryCatalogClone
	publishSizes func(map[string]int64)
}

type hostedQueryCatalogClone struct {
	shape        string
	stableBudget hostedQueryMetadataBudget
}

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

func newHostedQueryCatalog(ctx context.Context, db *sql.DB, store *DuckLakeStore, head hostedQueryHead, dataPath string, publishSizes func(map[string]int64), image *hostedQueryImage) (*hostedQueryCatalog, error) {
	scope := head.scope
	if store.SharedCatalog == nil || store.Remote == nil || scope.Key.SourceID != store.Config.SharedSourceID || scope.Key.ProjectID == "" ||
		scope.CatalogID != SharedNativeCatalogID(scope.Key.SourceID, scope.Key.ProjectID) || scope.StreamID == "" {
		return nil, errHostedQueryCatalog
	}
	basePath := store.Remote.projectPath(scope.Key.ProjectID)
	if dataPath == "" {
		dataPath = basePath
	}
	c := &hostedQueryCatalog{postgres: store.SharedCatalog, basePath: basePath, dataPath: dataPath,
		encrypted: store.Config.Encrypted, publishSizes: publishSizes}
	var extension string
	err := db.QueryRowContext(ctx, `SELECT extension_version FROM duckdb_extensions() WHERE extension_name='ducklake' AND loaded`).Scan(&extension)
	if err != nil || extension != hostedQueryDuckLakeExtension {
		return nil, fmt.Errorf("%w: DuckLake extension revision", errHostedQueryCatalog)
	}
	if err := store.queryImages.attach(ctx, db, image); err != nil {
		return nil, err
	}
	if image != nil && image.head == head {
		if image.basePath != c.basePath || image.rebase != (c.dataPath != c.basePath) {
			return nil, errHostedQueryCatalog
		}
		c.head, c.clone = head, image.clone
		if c.publishSizes != nil {
			if local, err := db.Conn(ctx); err == nil {
				c.publishFileSizes(ctx, local)
				_ = local.Close()
			}
		}
	} else if err := c.copy(ctx, db, head, false); err != nil {
		return nil, err
	}
	metadataPath, metadataOptions := ":memory:", ""
	if image != nil {
		// DuckLake reuses the already attached database only when its path
		// matches the metadata path in this attachment.
		metadataPath = image.path
		if store.queryImages.key != "" {
			metadataOptions = ", META_ENCRYPTION_KEY " + LakeLiteral(store.queryImages.key)
		}
	}
	attach := fmt.Sprintf(`ATTACH %s AS lake (METADATA_CATALOG '%s', METADATA_SCHEMA 'main',
 DATA_PATH %s, OVERRIDE_DATA_PATH %t, CREATE_IF_NOT_EXISTS false, AUTOMATIC_MIGRATION false,
 DUCKLAKE_VERSION '1.1', DATA_INLINING_ROW_LIMIT 0, ENCRYPTED %t%s)`,
		LakeLiteral("ducklake:"+metadataPath), hostedQueryMetadataCatalog, LakeLiteral(c.dataPath), c.dataPath != c.basePath, c.encrypted, metadataOptions)
	if _, err := db.ExecContext(ctx, attach); err != nil {
		if metadataOptions != "" {
			return nil, errHostedQueryCatalog
		}
		return nil, err
	}
	return c, nil
}

func (c *hostedQueryCatalog) refresh(ctx context.Context, db *sql.DB, head hostedQueryHead) error {
	if head.scope != c.head.scope || head.settings != c.head.settings ||
		head.witness.schemaVersion != c.head.witness.schemaVersion || head.witness.nextFileID <= c.head.witness.nextFileID {
		return errHostedQueryCatalog
	}
	return c.copy(ctx, db, head, true)
}

func (c *hostedQueryCatalog) copy(ctx context.Context, db *sql.DB, head hostedQueryHead, refresh bool) error {
	pgConn, err := c.postgres.Conn(ctx)
	if err != nil {
		return err
	}
	defer pgConn.Close()
	local, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer local.Close()
	localTx, err := local.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer localTx.Rollback()
	clone := c.clone
	if err := pgConn.Raw(func(driverConn any) error {
		conn, ok := driverConn.(*stdlib.Conn)
		if !ok {
			return errHostedQueryCatalog
		}
		remote, err := conn.Conn().BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
		if err != nil {
			return err
		}
		defer remote.Rollback(ctx)
		if err := c.copyTables(ctx, remote, local, localTx, head, refresh, &clone); err != nil {
			return err
		}
		return remote.Commit(ctx)
	}); err != nil {
		return err
	}
	if err := localTx.Commit(); err != nil {
		return err
	}
	c.head, c.clone = head, clone
	c.publishFileSizes(ctx, local)
	return nil
}

func (c *hostedQueryCatalog) publishFileSizes(ctx context.Context, local *sql.Conn) {
	if c.publishSizes != nil {
		// An unsupported file layout can continue to use S3 HEAD.
		sizes, _ := hostedQueryParquetSizes(ctx, local, c.head.snapshot)
		c.publishSizes(sizes)
	}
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

func (c *hostedQueryCatalog) copyTables(ctx context.Context, remote pgx.Tx, local *sql.Conn, localTx *sql.Tx, head hostedQueryHead, refresh bool, clone *hostedQueryCatalogClone) error {
	scope := head.scope
	schema := SharedNativeSchema(scope.CatalogID)
	qualified := strings.NewReplacer("meta.", pgx.Identifier{schema}.Sanitize()+".")
	tables := make([]string, len(hostedQueryMetadataTables))
	for i, table := range hostedQueryMetadataTables {
		tables[i] = "ducklake_" + table.name
	}
	var batch pgx.Batch
	// Check the relation shape even on refresh so that changes to an attachment's
	// retained tables still invalidate it.
	batch.Queue(qualified.Replace(`
SELECT s.snapshot_id,s.schema_version,s.next_catalog_id,s.next_file_id,s.snapshot_time,
 (SELECT value FROM meta.ducklake_metadata WHERE scope IS NULL AND key='version'),
 (SELECT value FROM meta.ducklake_metadata WHERE scope IS NULL AND key='data_path'),
 (SELECT value FROM meta.ducklake_metadata WHERE scope IS NULL AND key='encrypted'),
 `+hostedQuerySettingsSQL("meta")+`, catalog_shape.signature,
 EXISTS (SELECT 1 FROM meta.ducklake_metadata WHERE key='data_inlining_row_limit' AND value<>'0')
 OR EXISTS (SELECT 1 FROM meta.ducklake_inlined_data_tables)
 OR catalog_shape.unsupported,
 EXISTS (SELECT 1 FROM pc_native_hosted_streams h JOIN pc_native_projects p USING (source_id,project_id)
         WHERE h.source_id=$3 AND h.project_id=$4 AND h.catalog_id=$5 AND h.stream_id=$6
           AND h.state='open' AND h.identity_ready AND p.catalog_id=h.catalog_id AND p.ready=1 AND p.deleted=0)
FROM meta.ducklake_snapshot s
CROSS JOIN (
 SELECT coalesce(md5(string_agg(ROW(r.oid,a.attnum,a.attname,a.atttypid,a.atttypmod)::text, ','
                               ORDER BY r.relname,a.attnum)), '') AS signature,
        coalesce(bool_or(NOT (r.relname=ANY($2::text[]))), false) AS unsupported
 FROM pg_catalog.pg_namespace n
 JOIN pg_catalog.pg_class r ON r.relnamespace=n.oid
 LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid=r.oid AND a.attnum>0 AND NOT a.attisdropped
 WHERE n.nspname=$1 AND r.relkind IN ('r','p','v','f','m') AND starts_with(r.relname,'ducklake_')
) catalog_shape
ORDER BY s.snapshot_id DESC LIMIT 1`),
		schema, tables, scope.Key.SourceID, scope.Key.ProjectID, scope.CatalogID, scope.StreamID)
	copyTables := hostedQueryMetadataTables
	if refresh {
		copyTables = hostedQueryMutableMetadata
	}
	for _, table := range copyTables {
		batch.Queue(qualified.Replace("SELECT r.* FROM meta.ducklake_" + table.name + " r" + table.filter))
	}
	batchCtx, cancel := context.WithCancel(ctx)
	results := remote.SendBatch(batchCtx, &batch)
	defer func() {
		// Stop streaming on rejection before Close drains unread results.
		cancel()
		_ = results.Close()
	}()
	var observed directSnapshot
	var version, path, encryption, settings, shape string
	var unsupported, open bool
	if err := results.QueryRow().Scan(&observed.id, &observed.schemaVersion, &observed.nextCatalogID, &observed.nextFileID, &observed.time,
		&version, &path, &encryption, &settings, &shape, &unsupported, &open); err != nil {
		return err
	}
	if unsupported || !open || version != "1.1" || path != c.basePath || encryption != strconv.FormatBool(c.encrypted) || settings != head.settings ||
		(refresh && clone.shape != shape) ||
		observed.id != head.snapshot || observed.schemaVersion != head.witness.schemaVersion || observed.nextCatalogID != head.witness.nextCatalogID ||
		observed.nextFileID != head.witness.nextFileID || !observed.time.Equal(head.witness.time) {
		return errHostedQueryCatalog
	}
	clone.shape = shape
	budget := clone.stableBudget
	for i, copied := range copyTables {
		table := "ducklake_" + copied.name
		rows, err := results.Query()
		if err != nil {
			return fmt.Errorf("read hosted query metadata %s: %w", table, err)
		}
		err = c.copyTable(ctx, local, localTx, table, rows, &budget)
		if err != nil {
			cancel()
		}
		rows.Close()
		if err != nil {
			return fmt.Errorf("copy hosted query metadata %s: %w", table, err)
		}
		if !refresh && i+1 == len(hostedQueryStableMetadata) {
			clone.stableBudget = budget
		}
	}
	return results.Close()
}

func (c *hostedQueryCatalog) copyTable(ctx context.Context, local *sql.Conn, tx *sql.Tx, table string, rows pgx.Rows, budget *hostedQueryMetadataBudget) error {
	fields := rows.FieldDescriptions()
	columns := make([]string, len(fields))
	pathColumn := slices.IndexFunc(fields, func(f pgconn.FieldDescription) bool { return f.Name == "path_is_relative" })
	for i, field := range fields {
		typ, ok := hostedQueryMetadataType(field.DataTypeOID)
		if !ok {
			return errHostedQueryCatalog
		}
		columns[i] = pgx.Identifier{field.Name}.Sanitize() + " " + typ
	}
	// Drop the previous storage at commit instead of accumulating deleted rows.
	name := hostedQueryMetadataCatalog + ".main." + table
	statement := "CREATE OR REPLACE TABLE " + name + " (" + strings.Join(columns, ",") + ")"
	if _, err := tx.ExecContext(ctx, statement); err != nil {
		return err
	}
	return local.Raw(func(raw any) error {
		conn, ok := raw.(driver.Conn)
		if !ok {
			return errHostedQueryCatalog
		}
		appender, err := duckdb.NewAppender(conn, hostedQueryMetadataCatalog, "main", table)
		if err != nil {
			return err
		}
		return errors.Join(c.appendRows(rows, appender, pathColumn, budget), appender.CloseWithCancel(ctx))
	})
}

func (c *hostedQueryCatalog) appendRows(rows pgx.Rows, appender *duckdb.Appender, pathColumn int, budget *hostedQueryMetadataBudget) error {
	values := make([]driver.Value, len(rows.FieldDescriptions()))
	for rows.Next() {
		if !budget.add(rows.RawValues()) {
			return fmt.Errorf("%w: metadata copy exceeds its size limit", errHostedQueryCatalog)
		}
		row, err := rows.Values()
		if err != nil {
			return err
		}
		if c.dataPath != c.basePath && pathColumn >= 0 && row[pathColumn] != true {
			return errHostedQueryCatalog
		}
		for i, value := range row {
			if uuid, ok := value.([16]byte); ok {
				value = duckdb.UUID(uuid)
			}
			values[i] = value
		}
		if err := appender.AppendRow(values...); err != nil {
			return err
		}
	}
	return rows.Err()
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
