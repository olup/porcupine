package lake

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/jackc/pgx/v5/pgconn"
)

var (
	errDirectSnapshotConflict = errors.New("direct live writer snapshot changed")
	// ErrDirectLiveUnsupported identifies a catalog outside the direct writer contract.
	ErrDirectLiveUnsupported = errors.New("unsupported direct writer catalog")
)

const (
	directFallbackEncrypted = "encrypted"
	directFallbackVersion   = "catalog_version"
	directFallbackOptions   = "catalog_options"
	directFallbackLayout    = "catalog_layout"
	directFallbackParquet   = "parquet_variant"
	directFallbackFileSize  = "parquet_size"
)

type directUnsupportedError struct{ reason, details string }

func (e directUnsupportedError) Error() string {
	return ErrDirectLiveUnsupported.Error() + ": " + e.details
}
func (e directUnsupportedError) Unwrap() error { return ErrDirectLiveUnsupported }

func directUnsupported(reason, details string) error {
	return directUnsupportedError{reason: reason, details: details}
}

// DirectLiveFallbackReason exposes a bounded metric label for compatibility errors.
func DirectLiveFallbackReason(err error) string {
	var unsupported directUnsupportedError
	if errors.As(err, &unsupported) {
		return unsupported.reason
	}
	if errors.Is(err, ErrDirectLiveUnsupported) {
		return directFallbackLayout
	}
	return ""
}

type directSnapshot struct {
	id, schemaVersion, nextCatalogID, nextFileID int64
	time                                         time.Time
}

type directCatalog struct {
	tx          *sql.Tx
	stats       *DirectLiveCycleStats
	remote      *DuckLakeObjectStore
	meta        string
	dataPath    string
	snapshot    directSnapshot
	tables      map[string]*directTable
	stagedBytes int64
}

type directTable struct {
	id      int64
	name    string
	path    string
	columns []directColumn
	year    directPartition
	month   directPartition
}

type directColumn struct {
	id                 int32
	name               string
	kind               string
	nullable           bool
	begin              int64
	initialDefaultNull bool
}

type directPartition struct {
	id    int64
	index int
	valid bool
}

type directFile struct {
	id             int64
	begin          int64
	schemaSnapshot int64
	table          *directTable
	path           string
	uri            string
	rows           int64
	size           int64
	footer         int64
	groups         int
	deletes        []directFile
	partitions     []string
	stats          []directColumnStats
	data           []byte
}

type directColumnStats struct {
	size, nulls          int64
	min, max             *string
	minNumber, maxNumber uint64
	hasNumber, unknown   bool
}

type directDelete struct {
	target    directFile
	file      directFile
	replaces  []directFile
	wholeFile bool
}

func openDirectCatalog(ctx context.Context, store *DuckLakeStore, scope HostedProjectScope, tx *sql.Tx, stats *DirectLiveCycleStats) (*directCatalog, error) {
	if tx == nil || store == nil || store.SharedCatalog == nil || store.Remote == nil ||
		scope.Key.SourceID != store.Config.SharedSourceID || scope.Key.ProjectID == "" ||
		scope.CatalogID != SharedNativeCatalogID(scope.Key.SourceID, scope.Key.ProjectID) {
		return nil, fmt.Errorf("%w: requires a scoped unencrypted shared catalog", ErrDirectLiveUnsupported)
	}
	if store.Config.Encrypted {
		return nil, directUnsupported(directFallbackEncrypted, "encrypted analytics storage")
	}
	c := &directCatalog{
		tx: tx, stats: stats, remote: store.Remote,
		meta: SharedNativeSchema(scope.CatalogID), dataPath: store.Remote.projectPath(scope.Key.ProjectID),
		tables: make(map[string]*directTable),
	}
	var version, dataPath, encrypted, inlining sql.NullString
	var unsupported bool
	if err := c.queryRow(ctx, c.sql(`
SELECT (SELECT value FROM meta.ducklake_metadata WHERE scope IS NULL AND key='version'),
       (SELECT value FROM meta.ducklake_metadata WHERE scope IS NULL AND key='data_path'),
       (SELECT value FROM meta.ducklake_metadata WHERE scope IS NULL AND key='encrypted'),
       (SELECT value FROM meta.ducklake_metadata WHERE scope IS NULL AND key='data_inlining_row_limit'),
       EXISTS(SELECT 1 FROM meta.ducklake_metadata
              WHERE (key='data_inlining_row_limit' AND value<>'0')
                 OR (key='parquet_compression' AND lower(value)<>'snappy')
                 OR (key='require_commit_message' AND lower(value)<>'false')
                 OR (key='write_deletion_vectors' AND lower(value)<>'false')
                 OR (key='hive_file_pattern' AND lower(value)<>'true')
                 OR key='skip_stats_columns')`)).
		Scan(&version, &dataPath, &encrypted, &inlining, &unsupported); err != nil {
		return nil, err
	}
	if version.String != "1.1" {
		return nil, directUnsupported(directFallbackVersion, "requires DuckLake catalog format 1.1")
	}
	if encrypted.String == "true" {
		return nil, directUnsupported(directFallbackEncrypted, "encrypted DuckLake catalog")
	}
	if dataPath.String != c.dataPath {
		return nil, directUnsupported(directFallbackLayout, "DuckLake data path differs from the scoped project")
	}
	if encrypted.String != "false" || inlining.String != "0" || unsupported {
		return nil, directUnsupported(directFallbackOptions, "DuckLake options differ from the verified writer contract")
	}
	snapshot, err := c.latest(ctx)
	if err != nil {
		return nil, err
	}
	c.snapshot = snapshot
	if err := c.loadTables(ctx); err != nil {
		return nil, err
	}
	if err := c.validateTables(); err != nil {
		return nil, err
	}
	if err := c.loadPartitions(ctx); err != nil {
		return nil, err
	}
	if err := c.queryRow(ctx, c.sql(`
SELECT EXISTS(SELECT 1 FROM meta.ducklake_inlined_data_tables)
    OR EXISTS(SELECT 1 FROM information_schema.tables
              WHERE table_schema=$1 AND starts_with(table_name,'ducklake_inlined_delete_'))`), c.meta).Scan(&unsupported); err != nil {
		return nil, err
	}
	if unsupported {
		return nil, directUnsupported(directFallbackOptions, "requires a catalog without inlined data or deletes")
	}
	var matchingIdentity bool
	if err := c.read(ctx, "catalog_identity", []string{"id"}, func(row directReadRow) error {
		if matchingIdentity || row.Values[0] != scope.CatalogID {
			return ErrProjectWriteFenceStale
		}
		matchingIdentity = true
		return nil
	}); err != nil {
		return nil, err
	}
	if !matchingIdentity {
		return nil, ErrProjectWriteFenceStale
	}
	return c, nil
}

func (c *directCatalog) sql(query string) string {
	return strings.ReplaceAll(query, "meta.", `"`+c.meta+`".`)
}

func (c *directCatalog) queryRow(ctx context.Context, query string, args ...any) *sql.Row {
	if c.stats != nil {
		c.stats.AttemptedPGStatements++
	}
	return c.tx.QueryRowContext(ctx, query, args...)
}

func (c *directCatalog) query(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	if c.stats != nil {
		c.stats.AttemptedPGStatements++
	}
	return c.tx.QueryContext(ctx, query, args...)
}

func (c *directCatalog) exec(ctx context.Context, query string, args ...any) (sql.Result, error) {
	if c.stats != nil {
		c.stats.AttemptedPGStatements++
	}
	return c.tx.ExecContext(ctx, query, args...)
}

func (c *directCatalog) latest(ctx context.Context) (directSnapshot, error) {
	var s directSnapshot
	err := c.queryRow(ctx, c.sql(`
SELECT snapshot_id,schema_version,next_catalog_id,next_file_id,snapshot_time
FROM meta.ducklake_snapshot ORDER BY snapshot_id DESC LIMIT 1`)).Scan(&s.id, &s.schemaVersion, &s.nextCatalogID, &s.nextFileID, &s.time)
	if err == nil && (s.id < 0 || s.schemaVersion < 0 || s.nextCatalogID < 1 || s.nextFileID < 0) {
		err = errors.New("direct live writer encountered an invalid DuckLake snapshot")
	}
	return s, err
}

func (c *directCatalog) loadTables(ctx context.Context) error {
	rows, err := c.query(ctx, c.sql(`
SELECT t.table_id,t.table_name,s.path,s.path_is_relative,t.path,t.path_is_relative,
       col.column_id,col.column_name,col.column_type,col.nulls_allowed,col.parent_column,s.parent_schema_id,
       col.begin_snapshot,col.initial_default IS NULL
FROM meta.ducklake_table t
JOIN meta.ducklake_schema s ON s.schema_id=t.schema_id AND s.begin_snapshot <= $1 AND (s.end_snapshot IS NULL OR s.end_snapshot>$1)
JOIN meta.ducklake_column col ON col.table_id=t.table_id AND col.begin_snapshot <= $1 AND (col.end_snapshot IS NULL OR col.end_snapshot>$1)
WHERE t.begin_snapshot <= $1 AND (t.end_snapshot IS NULL OR t.end_snapshot>$1) AND s.schema_name='main'
  AND t.table_name IN ('heads','current_events','project_write_guard','hosted_write_guard','native_usage_totals',
                       'native_commit_proofs','schema_version','identity_links','identity_profiles','catalog_identity')
ORDER BY t.table_id,col.column_order`), c.snapshot.id)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var tableID int64
		var tableName, schemaPath, tablePath string
		var schemaRelative, tableRelative bool
		var column directColumn
		var parent, parentSchema sql.NullInt64
		if err := rows.Scan(&tableID, &tableName, &schemaPath, &schemaRelative, &tablePath, &tableRelative,
			&column.id, &column.name, &column.kind, &column.nullable, &parent, &parentSchema,
			&column.begin, &column.initialDefaultNull); err != nil {
			return err
		}
		if parent.Valid || parentSchema.Valid {
			return fmt.Errorf("%w: nested field %s.%s", ErrDirectLiveUnsupported, tableName, column.name)
		}
		t := c.tables[tableName]
		if t == nil {
			schemaURI, err := c.objectURI(c.dataPath, schemaPath, schemaRelative)
			if err != nil {
				return err
			}
			tableURI, err := c.objectURI(schemaURI, tablePath, tableRelative)
			if err != nil {
				return err
			}
			t = &directTable{id: tableID, name: tableName, path: tableURI}
			c.tables[tableName] = t
		} else if t.id != tableID {
			return fmt.Errorf("%w: duplicate DuckLake table %s", ErrDirectLiveUnsupported, tableName)
		}
		t.columns = append(t.columns, column)
	}
	return rows.Err()
}

func (c *directCatalog) validateTables() error {
	// stage receives positional rows. Bind the ordinals to the hosted v6
	// schema before using any path, identifier, or field ID from the catalog.
	expected := map[string]string{
		"heads":                "uuid:varchar event_id:int64 revision:uint64 is_deleted:boolean received_at:varchar",
		"current_events":       "id:int64 project_id:varchar uuid:varchar event:varchar distinct_id:varchar properties:varchar timestamp:varchar timestamp_ms:int64 event_time:timestamptz received_at:varchar received_at_ms:int64 revision:uint64 source_id:varchar message_id:varchar event_type:varchar context:varchar is_imported:uint8 identity_snapshot:varchar original_snapshot:varchar",
		"project_write_guard":  "id:int32 generation:uint64 deleted:boolean",
		"hosted_write_guard":   "id:int32 source_id:varchar project_id:varchar catalog_id:varchar stream_id:varchar fence_epoch:int64 fence_nonce:varchar generation:uint64 state:varchar next_effect_seq:uint64 ack_effect_seq:uint64 sealed_effect_seq:uint64 identity_ready:boolean tenant_id:varchar",
		"native_usage_totals":  "day:varchar revision:int64 accepted_live:int64 accepted_import:int64",
		"native_commit_proofs": "proof_version:int32 effect_seq:int64 operation_id:varchar input_fingerprint:varchar proof_fingerprint:varchar kind:varchar evidence_json:varchar",
		"schema_version":       "version:int32",
		"catalog_identity":     "id:varchar",
		"identity_links":       "anonymous_id:varchar identified_id:varchar version:uint64",
		"identity_profiles":    "identified_id:varchar version:uint64 traits:varchar is_identified:boolean",
	}
	paths := make(map[string]bool, len(expected))
	tableIDs := make(map[int64]bool, len(expected))
	for name, spec := range expected {
		columns := strings.Fields(spec)
		actual := c.tables[name]
		if actual == nil || len(actual.columns) != len(columns) {
			return fmt.Errorf("%w: unrecognized DuckLake table %s", ErrDirectLiveUnsupported, name)
		}
		if actual.id < 0 || tableIDs[actual.id] || actual.path == c.dataPath || paths[actual.path] {
			return fmt.Errorf("%w: invalid DuckLake table ID or path for %s", ErrDirectLiveUnsupported, name)
		}
		paths[actual.path], tableIDs[actual.id] = true, true
		ids := make(map[int32]bool, len(columns))
		for i, col := range actual.columns {
			if col.name+":"+col.kind != columns[i] || col.id <= 0 || col.id >= directDeleteSnapshotColumn.id || ids[col.id] {
				return fmt.Errorf("%w: unrecognized DuckLake column %s.%s", ErrDirectLiveUnsupported, name, col.name)
			}
			ids[col.id] = true
		}
	}
	return nil
}

func (c *directCatalog) loadPartitions(ctx context.Context) error {
	if c.tables["current_events"] == nil {
		return fmt.Errorf("%w: DuckLake current_events is unavailable", ErrDirectLiveUnsupported)
	}
	rows, err := c.query(ctx, c.sql(`
SELECT p.table_id,p.partition_id,k.partition_key_index,col.column_name,k.transform
FROM meta.ducklake_partition_info p
JOIN meta.ducklake_partition_column k USING(partition_id,table_id)
JOIN meta.ducklake_column col USING(table_id,column_id)
WHERE p.begin_snapshot <= $1 AND (p.end_snapshot IS NULL OR p.end_snapshot>$1)
  AND col.begin_snapshot <= $1 AND (col.end_snapshot IS NULL OR col.end_snapshot>$1)
ORDER BY p.table_id,k.partition_key_index`), c.snapshot.id)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var tableID int64
		var p directPartition
		var name, transform string
		if err := rows.Scan(&tableID, &p.id, &p.index, &name, &transform); err != nil {
			return err
		}
		events := c.tables["current_events"]
		if tableID != events.id || name != "event_time" {
			return fmt.Errorf("%w: unrecognized partition columns", ErrDirectLiveUnsupported)
		}
		p.valid = true
		switch {
		case transform == "year" && p.index == 0 && !events.year.valid:
			events.year = p
		case transform == "month" && p.index == 1 && !events.month.valid:
			events.month = p
		default:
			return fmt.Errorf("%w: unrecognized current_events partition transform", ErrDirectLiveUnsupported)
		}
	}
	events := c.tables["current_events"]
	if !events.year.valid || !events.month.valid || events.year.id != events.month.id {
		return fmt.Errorf("%w: requires year and month partitions on current_events", ErrDirectLiveUnsupported)
	}
	return rows.Err()
}

func (c *directCatalog) objectURI(base, entry string, relative bool) (string, error) {
	uri := entry
	if relative {
		uri = strings.TrimSuffix(base, "/") + "/" + entry
	}
	remainder := strings.TrimPrefix(uri, c.dataPath)
	trimmed := strings.TrimSuffix(remainder, "/")
	if !strings.HasPrefix(uri, c.dataPath) || strings.ContainsAny(remainder, "\\?#%") ||
		(trimmed != "" && path.Clean(trimmed) != trimmed) || strings.HasPrefix(remainder, "/") ||
		trimmed == ".." || strings.HasPrefix(trimmed, "../") {
		return "", fmt.Errorf("%w: DuckLake file path escapes project scope", ErrDirectLiveUnsupported)
	}
	return uri, nil
}

func (c *directCatalog) commitSnapshot(ctx context.Context, files []directFile, deletes []directDelete) error {
	if len(files)+len(deletes) == 0 {
		return errors.New("direct live writer requires a nonempty snapshot")
	}
	latest, err := c.latest(ctx)
	if err != nil {
		return err
	}
	if latest.id != c.snapshot.id || latest.schemaVersion != c.snapshot.schemaVersion ||
		latest.nextCatalogID != c.snapshot.nextCatalogID || latest.nextFileID != c.snapshot.nextFileID ||
		!latest.time.Equal(c.snapshot.time) {
		return errDirectSnapshotConflict
	}
	fileCount := int64(len(files))
	for _, deletion := range deletes {
		if !deletion.wholeFile {
			fileCount++
		}
	}
	if latest.id == math.MaxInt64 || latest.nextFileID > math.MaxInt64-fileCount {
		return errors.New("direct live writer exhausted DuckLake snapshot or file IDs")
	}
	id := latest.id + 1
	// The native writer also claims the snapshot primary key. A concurrent
	// native transaction or another Go writer must win the same insert.
	_, err = c.exec(ctx, c.sql(`
INSERT INTO meta.ducklake_snapshot(snapshot_id,snapshot_time,schema_version,next_catalog_id,next_file_id)
VALUES($1,clock_timestamp(),$2,$3,$4)`), id, latest.schemaVersion, latest.nextCatalogID, latest.nextFileID+fileCount)
	if err != nil {
		var pg *pgconn.PgError
		if errors.As(err, &pg) && (pg.Code == "40001" || (pg.Code == "23505" && pg.ConstraintName == "ducklake_snapshot_pkey")) {
			return errDirectSnapshotConflict
		}
		return err
	}
	if err := c.writeGlobalStats(ctx, files, deletes); err != nil {
		return err
	}
	inserted, removed := map[int64]bool{}, map[int64]bool{}
	fileID := latest.nextFileID
	for _, f := range files {
		if err := c.registerFile(ctx, id, fileID, f); err != nil {
			return err
		}
		inserted[f.table.id] = true
		fileID++
	}
	for _, d := range deletes {
		if err := c.registerDelete(ctx, id, fileID, d); err != nil {
			return err
		}
		removed[d.target.table.id] = true
		if !d.wholeFile {
			fileID++
		}
	}
	changes := append(directChanges("inserted_into_table:", inserted), directChanges("deleted_from_table:", removed)...)
	if _, err := c.exec(ctx, c.sql(`
INSERT INTO meta.ducklake_snapshot_changes(snapshot_id,changes_made) VALUES($1,$2)`), id, strings.Join(changes, ",")); err != nil {
		return err
	}
	return nil
}

func directChanges(prefix string, tables map[int64]bool) []string {
	ids := make([]int64, 0, len(tables))
	for id := range tables {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	changes := make([]string, len(ids))
	for i, id := range ids {
		changes[i] = prefix + strconv.FormatInt(id, 10)
	}
	return changes
}

func (c *directCatalog) registerFile(ctx context.Context, snapshot, id int64, f directFile) error {
	var partitionID any
	if len(f.partitions) > 0 {
		partitionID = f.table.year.id
	}
	type columnStat struct {
		ID     int32   `json:"id"`
		Size   int64   `json:"size"`
		Values int64   `json:"value_count"`
		Nulls  int64   `json:"null_count"`
		Min    *string `json:"min"`
		Max    *string `json:"max"`
	}
	stats := make([]columnStat, 0, len(f.stats))
	for i, stat := range f.stats {
		stats = append(stats, columnStat{f.table.columns[i].id, stat.size, f.rows - stat.nulls, stat.nulls, stat.min, stat.max})
	}
	jsonStats, err := json.Marshal(stats)
	if err != nil {
		return err
	}
	_, err = c.exec(ctx, c.sql(`
WITH grown AS (
  UPDATE meta.ducklake_table_stats SET record_count=record_count+$5, next_row_id=next_row_id+$5,
        file_size_bytes=file_size_bytes+$6
  WHERE table_id=$2 RETURNING next_row_id-$5 AS start_row
), initialized AS (
  INSERT INTO meta.ducklake_table_stats(table_id,record_count,next_row_id,file_size_bytes)
  SELECT $2,$5,$5,$6 WHERE NOT EXISTS (SELECT 1 FROM grown)
  RETURNING 0::bigint AS start_row
), registered AS (
  INSERT INTO meta.ducklake_data_file(data_file_id,table_id,begin_snapshot,path,path_is_relative,file_format,
    record_count,file_size_bytes,footer_size,row_id_start,partition_id,row_group_count)
  SELECT $1,$2,$3,$4,true,'parquet',$5,$6,$7,start_row,$8,$9
  FROM (SELECT * FROM grown UNION ALL SELECT * FROM initialized) AS row_range
  RETURNING data_file_id,table_id
), partitioned AS (
  INSERT INTO meta.ducklake_file_partition_value(data_file_id,table_id,partition_key_index,partition_value)
  SELECT data_file_id,table_id,ordinality-1,partition.value
  FROM registered CROSS JOIN unnest($10::text[]) WITH ORDINALITY AS partition(value,ordinality)
)
INSERT INTO meta.ducklake_file_column_stats(data_file_id,table_id,column_id,column_size_bytes,value_count,
     null_count,min_value,max_value,min_is_exact,max_is_exact)
SELECT data_file_id,table_id,stat.id,stat.size,stat.value_count,stat.null_count,stat.min,stat.max,
       CASE WHEN stat.min IS NOT NULL THEN true END, CASE WHEN stat.max IS NOT NULL THEN true END
FROM registered CROSS JOIN jsonb_to_recordset($11::jsonb) AS stat(id bigint,size bigint,value_count bigint,null_count bigint,min text,max text)`),
		id, f.table.id, snapshot, f.path, f.rows, f.size, f.footer, partitionID, f.groups, f.partitions, string(jsonStats))
	return err
}

type directGlobalColumnStats struct {
	TableID      int64   `json:"table_id"`
	ColumnID     int32   `json:"column_id"`
	ContainsNull *bool   `json:"contains_null"`
	Min          *string `json:"min_value"`
	Max          *string `json:"max_value"`
	MinExact     *bool   `json:"min_is_exact"`
	MaxExact     *bool   `json:"max_is_exact"`
}

func (c *directCatalog) writeGlobalStats(ctx context.Context, files []directFile, deletes []directDelete) error {
	tables := make(map[int64]*directTable)
	for _, f := range files {
		tables[f.table.id] = f.table
	}
	type removal struct{ rows int64 }
	removed := make(map[int64]removal)
	for _, d := range deletes {
		id := d.target.table.id
		tables[id] = d.target.table
		r := removed[id]
		if d.wholeFile {
			r.rows += d.target.rows
		}
		removed[id] = r
	}
	ids := make([]int64, 0, len(tables))
	for id := range tables {
		ids = append(ids, id)
	}
	rows, err := c.query(ctx, c.sql(`
SELECT t.table_id,t.record_count,s.column_id,s.contains_null,s.min_value,s.max_value,s.min_is_exact,s.max_is_exact
FROM meta.ducklake_table_stats t
LEFT JOIN meta.ducklake_table_column_stats s USING(table_id)
WHERE t.table_id=ANY($1)`), ids)
	if err != nil {
		return err
	}
	defer rows.Close()
	counts := make(map[int64]sql.NullInt64, len(ids))
	columns := make(map[[2]int64]directGlobalColumnStats)
	for rows.Next() {
		var stat directGlobalColumnStats
		var count sql.NullInt64
		var columnID sql.NullInt32
		if err := rows.Scan(&stat.TableID, &count, &columnID, &stat.ContainsNull, &stat.Min, &stat.Max, &stat.MinExact, &stat.MaxExact); err != nil {
			return err
		}
		counts[stat.TableID] = count
		if columnID.Valid {
			stat.ColumnID = columnID.Int32
			key := [2]int64{stat.TableID, int64(stat.ColumnID)}
			if _, duplicate := columns[key]; duplicate {
				return errors.New("duplicate DuckLake table column statistics")
			}
			columns[key] = stat
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	byTable := make(map[int64][]directFile, len(ids))
	for _, f := range files {
		byTable[f.table.id] = append(byTable[f.table.id], f)
	}
	merged := make([]directGlobalColumnStats, 0, len(columns))
	for id, table := range tables {
		count, exists := counts[id]
		retired, hasDeletes := removed[id]
		if count.Valid && count.Int64 < retired.rows || !exists && hasDeletes {
			return errors.New("DuckLake table count is smaller than the retired file rows")
		}
		empty := !exists || count.Valid && count.Int64 == retired.rows
		for i, col := range table.columns {
			stat := columns[[2]int64{id, int64(col.id)}]
			stat.TableID, stat.ColumnID = id, col.id
			if empty || hasDeletes {
				// A deleted value may have supplied either bound. Keep bounds unknown
				// if old files remain because their live values were not recalculated.
				stat = directGlobalColumnStats{TableID: id, ColumnID: col.id}
			}
			if empty {
				stat.ContainsNull = aws.Bool(false)
			}
			adopt := empty
			for _, f := range byTable[id] {
				fileStat := f.stats[i]
				if fileStat.nulls != 0 {
					stat.ContainsNull = aws.Bool(true)
				}
				if fileStat.nulls == f.rows {
					continue
				}
				stat.Min, stat.MinExact = mergeDirectBound(col.kind, stat.Min, stat.MinExact, fileStat.min, adopt, true)
				stat.Max, stat.MaxExact = mergeDirectBound(col.kind, stat.Max, stat.MaxExact, fileStat.max, adopt, false)
				adopt = false
			}
			merged = append(merged, stat)
		}
	}
	encoded, err := json.Marshal(merged)
	if err != nil {
		return err
	}
	_, err = c.exec(ctx, c.sql(`
WITH stats AS (
 SELECT * FROM jsonb_to_recordset($1::jsonb) AS stat(table_id bigint,column_id bigint,contains_null boolean,
   min_value varchar,max_value varchar,min_is_exact boolean,max_is_exact boolean)
), updated AS (
 UPDATE meta.ducklake_table_column_stats s SET contains_null=stats.contains_null, contains_nan=NULL,
   min_value=stats.min_value,max_value=stats.max_value,extra_stats=NULL,
   min_is_exact=stats.min_is_exact,max_is_exact=stats.max_is_exact
 FROM stats WHERE s.table_id=stats.table_id AND s.column_id=stats.column_id RETURNING s.table_id,s.column_id
)
INSERT INTO meta.ducklake_table_column_stats(table_id,column_id,contains_null,min_value,max_value,min_is_exact,max_is_exact)
SELECT table_id,column_id,contains_null,min_value,max_value,min_is_exact,max_is_exact FROM stats
WHERE NOT EXISTS (SELECT 1 FROM updated WHERE updated.table_id=stats.table_id AND updated.column_id=stats.column_id)`), string(encoded))
	return err
}

func mergeDirectBound(kind string, old *string, exact *bool, added *string, adopt, minimum bool) (*string, *bool) {
	if added == nil || old == nil && !adopt {
		return nil, nil
	}
	if adopt {
		return added, aws.Bool(true)
	}
	comparison, ok := compareDirectBounds(kind, *added, *old)
	if !ok {
		return nil, nil
	}
	if minimum && comparison < 0 || !minimum && comparison > 0 {
		return added, aws.Bool(true)
	}
	return old, exact
}

func compareDirectBounds(kind, a, b string) (int, bool) {
	if kind == "varchar" {
		return strings.Compare(a, b), true
	}
	left, leftOK := directNumericBound(kind, a)
	right, rightOK := directNumericBound(kind, b)
	return cmp.Compare(left, right), leftOK && rightOK
}

func directNumericBound(kind, value string) (uint64, bool) {
	switch kind {
	case "int32", "int64":
		n, err := strconv.ParseInt(value, 10, 64)
		return uint64(n) ^ directSignBit, err == nil
	case "uint8", "uint64":
		n, err := strconv.ParseUint(value, 10, 64)
		return n, err == nil
	case "boolean":
		b, err := strconv.ParseBool(value)
		return uint64(boolToUint8(b)), err == nil
	case "timestamptz":
		for _, layout := range []string{"2006-01-02 15:04:05-07", "2006-01-02 15:04:05-07:00"} {
			if t, err := time.Parse(layout, value); err == nil {
				return uint64(t.UnixMicro()) ^ directSignBit, true
			}
		}
	}
	return 0, false
}

func (c *directCatalog) registerDelete(ctx context.Context, snapshot, id int64, d directDelete) error {
	if d.wholeFile {
		if _, err := c.exec(ctx, c.sql(`
UPDATE meta.ducklake_data_file SET end_snapshot=$2 WHERE data_file_id=$1 AND end_snapshot IS NULL`), d.target.id, snapshot); err != nil {
			return err
		}
		if _, err := c.exec(ctx, c.sql(`
UPDATE meta.ducklake_delete_file SET end_snapshot=$2 WHERE data_file_id=$1 AND end_snapshot IS NULL`), d.target.id, snapshot); err != nil {
			return err
		}
		_, err := c.exec(ctx, c.sql(`
UPDATE meta.ducklake_table_stats SET record_count=record_count-$2,file_size_bytes=file_size_bytes-$3 WHERE table_id=$1`),
			d.target.table.id, d.target.rows, d.target.size)
		return err
	}
	var partialMax any
	for _, previous := range d.replaces {
		// The replacement contains the earlier positions and their original
		// snapshots. Retire the object through DuckLake's own cleanup schedule.
		result, err := c.exec(ctx, c.sql(`
WITH retired AS (
 DELETE FROM meta.ducklake_delete_file WHERE delete_file_id=$1 AND table_id=$2 AND data_file_id=$3 AND end_snapshot IS NULL
 RETURNING delete_file_id
)
INSERT INTO meta.ducklake_files_scheduled_for_deletion(data_file_id,path,path_is_relative,schedule_start)
SELECT delete_file_id,$4,false,clock_timestamp() FROM retired`), previous.id, d.target.table.id, d.target.id, previous.uri)
		if err != nil {
			return err
		}
		if affected, err := result.RowsAffected(); err != nil || affected != 1 {
			return errors.Join(errDirectSnapshotConflict, err)
		}
		partialMax = snapshot
	}
	_, err := c.exec(ctx, c.sql(`
INSERT INTO meta.ducklake_delete_file(delete_file_id,table_id,begin_snapshot,data_file_id,path,path_is_relative,
  format,delete_count,file_size_bytes,footer_size,row_group_count,partial_max)
VALUES($1,$2,$3,$4,$5,true,'parquet',$6,$7,$8,$9,$10)`),
		id, d.target.table.id, d.file.begin, d.target.id, d.file.path, d.file.rows, d.file.size, d.file.footer, d.file.groups, partialMax)
	return err
}
