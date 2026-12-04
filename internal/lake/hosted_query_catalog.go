package lake

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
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

var errHostedQueryCatalog = errors.New("unsupported hosted query catalog")

// A reader gets the latest catalog and never performs time travel or maintenance.
// Keep schema, partition and mapping history: old Parquet can still be active.
// The snapshot and file visibility rules below are tied to DuckLake 1.1.
var hostedQueryMetadataTables = []struct {
	name   string
	filter string
}{
	{"metadata", ""},
	{"snapshot", " ORDER BY snapshot_id DESC LIMIT 1"},
	{"snapshot_changes", " LIMIT 0"},
	{"schema", ""},
	{"table", ""},
	{"view", ""},
	{"tag", ""},
	{"column_tag", ""},
	{"view_column_tag", ""},
	{"data_file", " WHERE " + hostedQueryVisibleFiles},
	{"delete_file", " WHERE end_snapshot IS NULL AND " + hostedQueryFileExists},
	{"file_column_stats", " WHERE " + hostedQueryFileExists},
	{"file_variant_stats", " WHERE " + hostedQueryFileExists},
	{"file_partition_value", " WHERE " + hostedQueryFileExists},
	{"column", ""},
	{"table_stats", ""},
	{"table_column_stats", ""},
	{"partition_info", ""},
	{"partition_column", ""},
	{"files_scheduled_for_deletion", " LIMIT 0"},
	{"inlined_data_tables", " LIMIT 0"},
	{"column_mapping", ""},
	{"name_mapping", ""},
	{"schema_versions", ""},
	{"macro", ""},
	{"macro_impl", ""},
	{"macro_parameters", ""},
	{"sort_info", ""},
	{"sort_expression", ""},
}

const hostedQueryVisibleFiles = `end_snapshot IS NULL AND table_id NOT IN (
 SELECT table_id FROM meta.ducklake_table WHERE table_name IN ('native_commit_proofs','live_commit_proofs')
)`

const hostedQueryFileExists = `EXISTS (
 SELECT 1 FROM meta.ducklake_data_file WHERE data_file_id=r.data_file_id AND ` + hostedQueryVisibleFiles + `
)`

type hostedQueryCatalog struct {
	postgres *sql.DB
	scope    HostedProjectScope
	basePath string
	dataPath string
	// These are attachment options DuckLake loads once. Refresh must keep them.
	encrypted bool
	settings  string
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

func newHostedQueryCatalog(ctx context.Context, db *sql.DB, store *DuckLakeStore, head hostedQueryHead, dataPath string) (*hostedQueryCatalog, error) {
	scope := head.scope
	if store.SharedCatalog == nil || store.Remote == nil || scope.Key.SourceID != store.Config.SharedSourceID || scope.Key.ProjectID == "" ||
		scope.CatalogID != SharedNativeCatalogID(scope.Key.SourceID, scope.Key.ProjectID) || scope.StreamID == "" {
		return nil, errHostedQueryCatalog
	}
	basePath := store.Remote.projectPath(scope.Key.ProjectID)
	if dataPath == "" {
		dataPath = basePath
	}
	c := &hostedQueryCatalog{postgres: store.SharedCatalog, scope: scope, basePath: basePath, dataPath: dataPath,
		encrypted: store.Config.Encrypted, settings: head.settings}
	var extension string
	err := db.QueryRowContext(ctx, `SELECT extension_version FROM duckdb_extensions() WHERE extension_name='ducklake' AND loaded`).Scan(&extension)
	if err != nil || extension != hostedQueryDuckLakeExtension {
		return nil, fmt.Errorf("%w: DuckLake extension revision", errHostedQueryCatalog)
	}
	if _, err := db.ExecContext(ctx, `ATTACH ':memory:' AS `+hostedQueryMetadataCatalog); err != nil {
		return nil, err
	}
	if err := c.copy(ctx, db, head); err != nil {
		return nil, err
	}
	attach := fmt.Sprintf(`ATTACH 'ducklake::memory:' AS lake (METADATA_CATALOG '%s', METADATA_SCHEMA 'main',
 DATA_PATH %s, OVERRIDE_DATA_PATH %t, CREATE_IF_NOT_EXISTS false, AUTOMATIC_MIGRATION false,
 DUCKLAKE_VERSION '1.1', DATA_INLINING_ROW_LIMIT 0, ENCRYPTED %t)`,
		hostedQueryMetadataCatalog, LakeLiteral(c.dataPath), c.dataPath != c.basePath, c.encrypted)
	if _, err := db.ExecContext(ctx, attach); err != nil {
		return nil, err
	}
	return c, nil
}

func (c *hostedQueryCatalog) refresh(ctx context.Context, db *sql.DB, head hostedQueryHead) error {
	if head.scope != c.scope || head.settings != c.settings {
		return errHostedQueryCatalog
	}
	return c.copy(ctx, db, head)
}

func (c *hostedQueryCatalog) copy(ctx context.Context, db *sql.DB, head hostedQueryHead) error {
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
		if err := c.copyTables(ctx, remote, local, localTx, head); err != nil {
			return err
		}
		return remote.Commit(ctx)
	}); err != nil {
		return err
	}
	return localTx.Commit()
}

func (c *hostedQueryCatalog) copyTables(ctx context.Context, remote pgx.Tx, local *sql.Conn, localTx *sql.Tx, head hostedQueryHead) error {
	schema := SharedNativeSchema(c.scope.CatalogID)
	qualified := strings.NewReplacer("meta.", pgx.Identifier{schema}.Sanitize()+".")
	tables := make([]string, len(hostedQueryMetadataTables))
	for i, table := range hostedQueryMetadataTables {
		tables[i] = "ducklake_" + table.name
	}
	var batch pgx.Batch
	batch.Queue(qualified.Replace(`
SELECT s.snapshot_id,s.schema_version,s.next_catalog_id,s.next_file_id,s.snapshot_time,
 (SELECT value FROM meta.ducklake_metadata WHERE scope IS NULL AND key='version'),
 (SELECT value FROM meta.ducklake_metadata WHERE scope IS NULL AND key='data_path'),
 (SELECT value FROM meta.ducklake_metadata WHERE scope IS NULL AND key='encrypted'),
 `+hostedQuerySettingsSQL("meta")+`,
 EXISTS (SELECT 1 FROM meta.ducklake_metadata WHERE key='data_inlining_row_limit' AND value<>'0')
 OR EXISTS (SELECT 1 FROM meta.ducklake_inlined_data_tables)
 OR EXISTS (SELECT 1 FROM information_schema.tables WHERE table_schema=$1
            AND starts_with(table_name,'ducklake_') AND NOT (table_name=ANY($2::text[]))),
 EXISTS (SELECT 1 FROM pc_native_hosted_streams h JOIN pc_native_projects p USING (source_id,project_id)
         WHERE h.source_id=$3 AND h.project_id=$4 AND h.catalog_id=$5 AND h.stream_id=$6
           AND h.state='open' AND h.identity_ready AND p.catalog_id=h.catalog_id AND p.ready=1 AND p.deleted=0)
FROM meta.ducklake_snapshot s ORDER BY s.snapshot_id DESC LIMIT 1`),
		schema, tables, c.scope.Key.SourceID, c.scope.Key.ProjectID, c.scope.CatalogID, c.scope.StreamID)
	for i, table := range hostedQueryMetadataTables {
		batch.Queue(qualified.Replace("SELECT r.* FROM meta." + tables[i] + " r" + table.filter))
	}
	batchCtx, cancel := context.WithCancel(ctx)
	results := remote.SendBatch(batchCtx, &batch)
	defer func() {
		// Stop streaming on rejection before Close drains unread results.
		cancel()
		_ = results.Close()
	}()
	var observed directSnapshot
	var version, path, encryption, settings string
	var unsupported, open bool
	if err := results.QueryRow().Scan(&observed.id, &observed.schemaVersion, &observed.nextCatalogID, &observed.nextFileID, &observed.time,
		&version, &path, &encryption, &settings, &unsupported, &open); err != nil {
		return err
	}
	if unsupported || !open || version != "1.1" || path != c.basePath || encryption != strconv.FormatBool(c.encrypted) || settings != c.settings ||
		observed.id != head.snapshot || observed.schemaVersion != head.witness.schemaVersion || observed.nextCatalogID != head.witness.nextCatalogID ||
		observed.nextFileID != head.witness.nextFileID || !observed.time.Equal(head.witness.time) {
		return errHostedQueryCatalog
	}
	var budget hostedQueryMetadataBudget
	for _, table := range tables {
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
