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
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"golang.org/x/sync/semaphore"
)

var (
	errDirectSnapshotConflict = errors.New("direct writer snapshot changed")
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

// DirectLiveFallbackReason returns a bounded label for a DuckDB fallback
// during direct live preparation.
func DirectLiveFallbackReason(err error) string {
	if errors.Is(err, ErrNativeEffectsPending) {
		return "native_catchup"
	}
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
	preparedLiveStats                                   []byte
	bookkeepingChange                                   string
	tx                                                  *sql.Tx
	stats                                               *DirectLiveCycleStats
	remote                                              *DuckLakeObjectStore
	meta                                                string
	dataPath                                            string
	snapshot                                            directSnapshot
	tables                                              map[string]*directTable
	stagedCapacity                                      int64
	importScratch                                       *directImportScratch
	bufferBudget                                        *semaphore.Weighted
	stageLimit                                          int64
	compactionInputBytes                                int64
	compactionFileTarget                                int64
	compactionRowGroupRows                              int
	compactionSortBytes                                 int64
	compactionPersons                                   *directCompactionPersons
	compactionPersonBuckets                             bool
	compactionCheckPressure                             func() bool
	compactionPropertyMinShare                          float64
	compactionPropertyMaxKeys                           int
	compactionLayoutColumns, compactionLayoutPartitions []byte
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
	scratchPath    string
	rowIDStart     sql.NullInt64
	partialMax     sql.NullInt64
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
	return openDirectCatalogWithOptions(ctx, store, scope, tx, stats, directCatalogOptionsSQL)
}

func openDirectCatalogWithOptions(ctx context.Context, store *DuckLakeStore, scope HostedProjectScope, tx *sql.Tx, stats *DirectLiveCycleStats, optionsSQL string) (*directCatalog, error) {
	if tx == nil {
		return nil, fmt.Errorf("%w: requires a scoped unencrypted shared catalog", ErrDirectLiveUnsupported)
	}
	c, err := newDirectCatalog(store, scope, stats)
	if err != nil {
		return nil, err
	}
	c.tx = tx
	var options directCatalogOptions
	if err := c.queryRow(ctx, c.sql(optionsSQL)).Scan(options.fields()...); err != nil {
		return nil, err
	}
	if err := options.validate(c.dataPath); err != nil {
		return nil, err
	}
	var layout directCatalogLayout
	if err := c.queryRow(ctx, c.sql(directCatalogLayoutSQL("$1", "")), c.meta).Scan(layout.fields()...); err != nil {
		return nil, err
	}
	if err := layout.apply(c); err != nil {
		return nil, err
	}
	if optionsSQL == directCompactionCatalogOptionsSQL {
		c.compactionLayoutColumns, c.compactionLayoutPartitions = layout.columns, layout.partitions
	}
	return c, nil
}

func newDirectCatalog(store *DuckLakeStore, scope HostedProjectScope, stats *DirectLiveCycleStats) (*directCatalog, error) {
	if store == nil || store.SharedCatalog == nil || store.Remote == nil ||
		scope.Key.SourceID != store.Config.SharedSourceID || scope.Key.ProjectID == "" ||
		scope.CatalogID != SharedNativeCatalogID(scope.Key.SourceID, scope.Key.ProjectID) {
		return nil, fmt.Errorf("%w: requires a scoped unencrypted shared catalog", ErrDirectLiveUnsupported)
	}
	if store.Config.Encrypted {
		return nil, directUnsupported(directFallbackEncrypted, "encrypted analytics storage")
	}
	return &directCatalog{
		stats: stats, remote: store.Remote,
		bufferBudget: store.directBuffers, stageLimit: store.memoryBudget.FlushBytes() / 2,
		meta: SharedNativeSchema(scope.CatalogID), dataPath: store.Remote.projectPath(scope.Key.ProjectID),
		tables:                     make(map[string]*directTable),
		compactionPropertyMinShare: store.Config.TypedPropertyMinShare,
		compactionPropertyMaxKeys:  store.Config.TypedPropertyMaxColumns,
		compactionPersonBuckets:    store.Config.ExperimentalPersonBuckets,
	}, nil
}

const directCatalogOptionsSQLPrefix = `
SELECT (SELECT value FROM meta.ducklake_metadata WHERE scope IS NULL AND key='version') AS version,
       (SELECT value FROM meta.ducklake_metadata WHERE scope IS NULL AND key='data_path') AS data_path,
       (SELECT value FROM meta.ducklake_metadata WHERE scope IS NULL AND key='encrypted') AS encrypted,
       (SELECT value FROM meta.ducklake_metadata WHERE scope IS NULL AND key='data_inlining_row_limit') AS inlining,
       EXISTS(SELECT 1 FROM meta.ducklake_metadata
              WHERE (key='data_inlining_row_limit' AND value<>'0')
`

const directCatalogOptionsSQLSuffix = `                 OR (key='require_commit_message' AND lower(value)<>'false')
                 OR (key='write_deletion_vectors' AND lower(value)<>'false')
                 OR (key='hive_file_pattern' AND lower(value)<>'true')
                 OR key='skip_stats_columns') AS unsupported`

const directCatalogOptionsSQL = directCatalogOptionsSQLPrefix + `                 OR (key='parquet_compression' AND lower(value)<>'snappy')
` + directCatalogOptionsSQLSuffix

// Compaction defers to the native writer for explicit compression options.
const directCompactionCatalogOptionsSQL = directCatalogOptionsSQLPrefix + `                 OR key IN ('parquet_compression','parquet_compression_level')
` + directCatalogOptionsSQLSuffix

type directCatalogOptions struct {
	version, dataPath, encrypted, inlining sql.NullString
	unsupported                            sql.NullBool
}

func (o *directCatalogOptions) fields() []any {
	return []any{&o.version, &o.dataPath, &o.encrypted, &o.inlining, &o.unsupported}
}

func (o directCatalogOptions) validate(dataPath string) error {
	if o.version.String != "1.1" {
		return directUnsupported(directFallbackVersion, "requires DuckLake catalog format 1.1")
	}
	if o.encrypted.String == "true" {
		return directUnsupported(directFallbackEncrypted, "encrypted DuckLake catalog")
	}
	if o.dataPath.String != dataPath {
		return directUnsupported(directFallbackLayout, "DuckLake data path differs from the scoped project")
	}
	if o.encrypted.String != "false" || o.inlining.String != "0" || o.unsupported.Bool {
		return directUnsupported(directFallbackOptions, "DuckLake options differ from the verified writer contract")
	}
	return nil
}

func (c *directCatalog) sql(query string) string {
	return strings.ReplaceAll(query, "meta.", `"`+c.meta+`".`)
}

// Catalog SQL names a project schema. Use the unnamed extended query protocol
// to avoid a separate prepare round trip for each project and connection.
func directCatalogArgs(args []any) []any {
	return append([]any{pgx.QueryExecModeExec}, args...)
}

func (c *directCatalog) queryRow(ctx context.Context, query string, args ...any) *sql.Row {
	if c.stats != nil {
		c.stats.AttemptedPGStatements++
	}
	return c.tx.QueryRowContext(ctx, query, directCatalogArgs(args)...)
}

func (c *directCatalog) query(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	if c.stats != nil {
		c.stats.AttemptedPGStatements++
	}
	return c.tx.QueryContext(ctx, query, directCatalogArgs(args)...)
}

func (c *directCatalog) exec(ctx context.Context, query string, args ...any) (sql.Result, error) {
	if c.stats != nil {
		c.stats.AttemptedPGStatements++
	}
	return c.tx.ExecContext(ctx, query, directCatalogArgs(args)...)
}

func (c *directCatalog) latest(ctx context.Context) (directSnapshot, error) {
	var s directSnapshot
	err := c.queryRow(ctx, c.sql(`
SELECT snapshot_id,schema_version,next_catalog_id,next_file_id,snapshot_time
FROM meta.ducklake_snapshot ORDER BY snapshot_id DESC LIMIT 1`)).Scan(&s.id, &s.schemaVersion, &s.nextCatalogID, &s.nextFileID, &s.time)
	if err != nil {
		return s, err
	}
	return s, s.validate()
}

func (s directSnapshot) validate() error {
	if s.id < 0 || s.schemaVersion < 0 || s.nextCatalogID < 1 || s.nextFileID < 0 {
		return errors.New("direct writer encountered an invalid DuckLake snapshot")
	}
	return nil
}

type directLayoutColumn struct {
	TableID            int64   `json:"table_id"`
	TableName          string  `json:"table_name"`
	SchemaPath         *string `json:"schema_path"`
	SchemaRelative     *bool   `json:"schema_relative"`
	TablePath          *string `json:"table_path"`
	TableRelative      *bool   `json:"table_relative"`
	ColumnID           int32   `json:"column_id"`
	ColumnName         string  `json:"column_name"`
	ColumnType         string  `json:"column_type"`
	NullsAllowed       *bool   `json:"nulls_allowed"`
	Nested             bool    `json:"nested"`
	BeginSnapshot      *int64  `json:"begin_snapshot"`
	InitialDefaultNull bool    `json:"initial_default_null"`
}

type directLayoutPartition struct {
	TableID   int64  `json:"table_id"`
	ID        int64  `json:"partition_id"`
	Index     *int   `json:"partition_key_index"`
	Column    string `json:"column_name"`
	Transform string `json:"transform"`
}

func directCatalogLayoutSQL(schemaArg, extraFields string) string {
	return directSnapshotHeadSQL + `, layout_columns AS (
 SELECT t.table_id,t.table_name,s.path AS schema_path,s.path_is_relative AS schema_relative,
        t.path AS table_path,t.path_is_relative AS table_relative,col.column_id,col.column_name,col.column_type,
        col.nulls_allowed,col.parent_column IS NOT NULL OR s.parent_schema_id IS NOT NULL AS nested,
        col.begin_snapshot,col.initial_default IS NULL AS initial_default_null,col.column_order
 FROM latest l
 JOIN meta.ducklake_table t ON t.begin_snapshot<=l.snapshot_id AND (t.end_snapshot IS NULL OR t.end_snapshot>l.snapshot_id)
 JOIN meta.ducklake_schema s ON s.schema_id=t.schema_id AND s.begin_snapshot<=l.snapshot_id AND (s.end_snapshot IS NULL OR s.end_snapshot>l.snapshot_id)
 JOIN meta.ducklake_column col ON col.table_id=t.table_id AND col.begin_snapshot<=l.snapshot_id AND (col.end_snapshot IS NULL OR col.end_snapshot>l.snapshot_id)
 WHERE s.schema_name='main'
 AND t.table_name IN ('heads','current_events','project_write_guard','hosted_write_guard','native_usage_totals',
                      'native_commit_proofs','schema_version','identity_links','identity_profiles','import_person_state','import_file_heads','catalog_identity')
), layout_partitions AS (
 SELECT p.table_id,p.partition_id,k.partition_key_index,col.column_name,k.transform
 FROM latest l
 JOIN meta.ducklake_partition_info p ON p.begin_snapshot<=l.snapshot_id AND (p.end_snapshot IS NULL OR p.end_snapshot>l.snapshot_id)
 JOIN meta.ducklake_partition_column k USING(partition_id,table_id)
 JOIN meta.ducklake_column col ON col.table_id=p.table_id AND col.column_id=k.column_id
   AND col.begin_snapshot<=l.snapshot_id AND (col.end_snapshot IS NULL OR col.end_snapshot>l.snapshot_id)
)
SELECT snapshot_id,schema_version,next_catalog_id,next_file_id,snapshot_time,
       (SELECT coalesce(json_agg(c ORDER BY c.table_id,c.column_order),'[]') FROM layout_columns c),
       (SELECT coalesce(json_agg(p ORDER BY p.table_id,p.partition_key_index),'[]') FROM layout_partitions p),
       EXISTS(SELECT 1 FROM meta.ducklake_inlined_data_tables)
         OR EXISTS(SELECT 1 FROM information_schema.tables
                   WHERE table_schema=` + schemaArg + ` AND starts_with(table_name,'ducklake_inlined_delete_'))` +
		extraFields + `
FROM latest`
}

type directCatalogLayout struct {
	id, schemaVersion, nextCatalogID, nextFileID sql.NullInt64
	time                                         sql.NullTime
	columns, partitions                          []byte
	inlined                                      sql.NullBool
}

func (l *directCatalogLayout) fields() []any {
	return []any{&l.id, &l.schemaVersion, &l.nextCatalogID, &l.nextFileID, &l.time, &l.columns, &l.partitions, &l.inlined}
}

func (l directCatalogLayout) apply(c *directCatalog) error {
	if !l.id.Valid {
		return sql.ErrNoRows
	}
	if !l.schemaVersion.Valid || !l.nextCatalogID.Valid || !l.nextFileID.Valid || !l.time.Valid {
		return errors.New("direct writer encountered an incomplete DuckLake snapshot")
	}
	c.snapshot = directSnapshot{id: l.id.Int64, schemaVersion: l.schemaVersion.Int64,
		nextCatalogID: l.nextCatalogID.Int64, nextFileID: l.nextFileID.Int64, time: l.time.Time}
	if err := c.snapshot.validate(); err != nil {
		return err
	}
	if err := c.loadTables(l.columns); err != nil {
		return err
	}
	if err := c.validateTables(); err != nil {
		return err
	}
	if err := c.loadPartitions(l.partitions); err != nil {
		return err
	}
	if l.inlined.Bool {
		return directUnsupported(directFallbackOptions, "requires a catalog without inlined data or deletes")
	}
	return nil
}

func (c *directCatalog) loadTables(raw []byte) error {
	var columns []directLayoutColumn
	if err := json.Unmarshal(raw, &columns); err != nil {
		return err
	}
	for _, col := range columns {
		if col.Nested {
			return fmt.Errorf("%w: nested field %s.%s", ErrDirectLiveUnsupported, col.TableName, col.ColumnName)
		}
		if col.SchemaPath == nil || col.SchemaRelative == nil || col.TablePath == nil || col.TableRelative == nil ||
			col.NullsAllowed == nil || col.BeginSnapshot == nil {
			return fmt.Errorf("%w: incomplete DuckLake column %s.%s", ErrDirectLiveUnsupported, col.TableName, col.ColumnName)
		}
		table := c.tables[col.TableName]
		if table == nil {
			schemaURI, err := c.objectURI(c.dataPath, *col.SchemaPath, *col.SchemaRelative)
			if err != nil {
				return err
			}
			tableURI, err := c.objectURI(schemaURI, *col.TablePath, *col.TableRelative)
			if err != nil {
				return err
			}
			table = &directTable{id: col.TableID, name: col.TableName, path: tableURI}
			c.tables[col.TableName] = table
		} else if table.id != col.TableID {
			return fmt.Errorf("%w: duplicate DuckLake table %s", ErrDirectLiveUnsupported, col.TableName)
		}
		table.columns = append(table.columns, directColumn{
			id: col.ColumnID, name: col.ColumnName, kind: col.ColumnType, nullable: *col.NullsAllowed,
			begin: *col.BeginSnapshot, initialDefaultNull: col.InitialDefaultNull,
		})
	}
	return nil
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
		"import_person_state":  "distinct_id:varchar person_id:varchar person_version:uint64 mapping_version:uint64 profile_version:uint64 deleted:boolean source_id:varchar",
	}
	// Older direct-writer layout fixtures did not include the import cursor.
	// Bind it when present; imports require it separately.
	if c.tables["import_file_heads"] != nil {
		expected["import_file_heads"] = "job_id:varchar file_id:varchar manifest_sha256:varchar source_id:varchar format:varchar effect_seq:int64 checkpoint_json:varchar"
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

func (c *directCatalog) loadPartitions(raw []byte) error {
	var partitions []directLayoutPartition
	if err := json.Unmarshal(raw, &partitions); err != nil {
		return err
	}
	events := c.tables["current_events"]
	for _, part := range partitions {
		if part.TableID != events.id || part.Column != "event_time" || part.Index == nil {
			return fmt.Errorf("%w: unrecognized partition columns", ErrDirectLiveUnsupported)
		}
		p := directPartition{id: part.ID, index: *part.Index, valid: true}
		switch {
		case part.Transform == "year" && p.index == 0 && !events.year.valid:
			events.year = p
		case part.Transform == "month" && p.index == 1 && !events.month.valid:
			events.month = p
		default:
			return fmt.Errorf("%w: unrecognized current_events partition transform", ErrDirectLiveUnsupported)
		}
	}
	if !events.year.valid || !events.month.valid || events.year.id != events.month.id {
		return fmt.Errorf("%w: requires year and month partitions on current_events", ErrDirectLiveUnsupported)
	}
	return nil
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
	fileCount, changes, err := directSnapshotChanges(files, deletes)
	if err != nil {
		return err
	}
	snapshot := c.snapshot
	globalStats, err := c.claimLiveSnapshot(ctx, fileCount, changes, files, deletes)
	if err != nil {
		return err
	}
	if err := c.registerFiles(ctx, snapshot.id+1, snapshot.nextFileID, globalStats, files, deletes); err != nil {
		return err
	}
	return c.registerDeletes(ctx, snapshot.id+1, snapshot.nextFileID+int64(len(files)), deletes)
}

func directSnapshotChanges(files []directFile, deletes []directDelete) (int64, string, error) {
	if len(files)+len(deletes) == 0 {
		return 0, "", errors.New("direct live writer requires a nonempty snapshot")
	}
	fileCount := int64(len(files))
	inserted, removed := map[int64]bool{}, map[int64]bool{}
	for _, f := range files {
		inserted[f.table.id] = true
	}
	for _, d := range deletes {
		removed[d.target.table.id] = true
		if !d.wholeFile {
			fileCount++
		}
	}
	changes := append(directChanges("inserted_into_table:", inserted), directChanges("deleted_from_table:", removed)...)
	return fileCount, strings.Join(changes, ","), nil
}

const directSnapshotHeadSQL = "WITH " + directSnapshotHeadCTE

const directSnapshotHeadCTE = `latest AS (
 SELECT snapshot_id,snapshot_time,schema_version,next_catalog_id,next_file_id
 FROM meta.ducklake_snapshot ORDER BY snapshot_id DESC LIMIT 1
)`

const directSnapshotInsertSQL = `
 INSERT INTO meta.ducklake_snapshot(snapshot_id,snapshot_time,schema_version,next_catalog_id,next_file_id)
 SELECT snapshot_id+1,clock_timestamp(),schema_version,next_catalog_id,$6 FROM latest
 WHERE snapshot_id=$1 AND schema_version=$2 AND next_catalog_id=$3 AND next_file_id=$4 AND snapshot_time=$5
 RETURNING snapshot_id`

func (c *directCatalog) snapshotClaimArgs(fileCount int64, extra []any) ([]any, error) {
	snapshot := c.snapshot
	if snapshot.id == math.MaxInt64 || snapshot.nextFileID > math.MaxInt64-fileCount {
		return nil, errors.New("direct writer exhausted DuckLake snapshot or file IDs")
	}
	return append([]any{snapshot.id, snapshot.schemaVersion, snapshot.nextCatalogID, snapshot.nextFileID,
		snapshot.time, snapshot.nextFileID + fileCount}, extra...), nil
}

func directSnapshotWriteError(err error) error {
	var pg *pgconn.PgError
	if errors.As(err, &pg) && (pg.Code == "40001" || (pg.Code == "23505" && pg.ConstraintName == "ducklake_snapshot_pkey")) {
		return errDirectSnapshotConflict
	}
	return err
}

func (c *directCatalog) claimCompactionSnapshot(ctx context.Context, fileCount int64) (directSnapshot, error) {
	args, err := c.snapshotClaimArgs(fileCount, nil)
	if err != nil {
		return directSnapshot{}, err
	}
	// DuckLake claims the same primary key. This serializes writers that
	// prepared against the same snapshot on a different backend.
	next := c.snapshot
	next.nextFileID += fileCount
	err = c.queryRow(ctx, c.sql(directSnapshotHeadSQL+directSnapshotInsertSQL+",snapshot_time"), args...).Scan(&next.id, &next.time)
	if errors.Is(err, sql.ErrNoRows) {
		return directSnapshot{}, errDirectSnapshotConflict
	}
	return next, directSnapshotWriteError(err)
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

type directFileColumnMetadata struct {
	ID     int32   `json:"column_id"`
	Size   int64   `json:"column_size_bytes"`
	Values int64   `json:"value_count"`
	Nulls  int64   `json:"null_count"`
	Min    *string `json:"min_value"`
	Max    *string `json:"max_value"`
}

type directFileMetadata struct {
	ID         int64                      `json:"data_file_id"`
	TableID    int64                      `json:"table_id"`
	Path       string                     `json:"path"`
	Rows       int64                      `json:"record_count"`
	Size       int64                      `json:"file_size_bytes"`
	Footer     int64                      `json:"footer_size"`
	Groups     int                        `json:"row_group_count"`
	Partition  *int64                     `json:"partition_id"`
	Partitions []string                   `json:"partitions"`
	Stats      []directFileColumnMetadata `json:"column_stats"`
	Begin      *int64                     `json:"begin_snapshot,omitempty"`
	RowIDStart *int64                     `json:"row_id_start,omitempty"`
	PartialMax *int64                     `json:"partial_max,omitempty"`
}

func encodeDirectFiles(firstID int64, files []directFile) ([]byte, error) {
	data := make([]directFileMetadata, 0, len(files))
	for i, f := range files {
		meta := directFileMetadata{
			ID: firstID + int64(i), TableID: f.table.id, Path: f.path, Rows: f.rows, Size: f.size,
			Footer: f.footer, Groups: f.groups, Partitions: f.partitions,
			Stats: make([]directFileColumnMetadata, 0, len(f.stats)),
		}
		if len(f.partitions) > 0 {
			meta.Partition = &f.table.year.id
		}
		if f.rowIDStart.Valid {
			meta.RowIDStart = &f.rowIDStart.Int64
		}
		if f.partialMax.Valid {
			meta.Begin = &f.begin
			meta.PartialMax = &f.partialMax.Int64
		}
		for i, stat := range f.stats {
			meta.Stats = append(meta.Stats, directFileColumnMetadata{f.table.columns[i].id, stat.size, f.rows - stat.nulls, stat.nulls, stat.min, stat.max})
		}
		data = append(data, meta)
	}
	return json.Marshal(data)
}

const directFileMetadataColumns = `data_file_id bigint,table_id bigint,path text,
   record_count bigint,file_size_bytes bigint,footer_size bigint,row_group_count bigint,partition_id bigint,
   partitions text[],column_stats jsonb`

const directFilePartitionCTE = `, partitioned AS (
 INSERT INTO meta.ducklake_file_partition_value(data_file_id,table_id,partition_key_index,partition_value)
 SELECT r.data_file_id,r.table_id,ordinality-1,partition.value
 FROM registered r JOIN files f USING(data_file_id,table_id)
 CROSS JOIN unnest(f.partitions) WITH ORDINALITY AS partition(value,ordinality)
)`

const directWriteFileStatsSQL = `
INSERT INTO meta.ducklake_file_column_stats(data_file_id,table_id,column_id,column_size_bytes,value_count,
     null_count,min_value,max_value,min_is_exact,max_is_exact)
SELECT r.data_file_id,r.table_id,stat.column_id,stat.column_size_bytes,stat.value_count,stat.null_count,
       stat.min_value,stat.max_value,CASE WHEN stat.min_value IS NOT NULL THEN true END,
       CASE WHEN stat.max_value IS NOT NULL THEN true END
FROM registered r JOIN files f USING(data_file_id,table_id)
CROSS JOIN jsonb_to_recordset(f.column_stats) AS stat(column_id bigint,column_size_bytes bigint,
  value_count bigint,null_count bigint,min_value text,max_value text)`

func (c *directCatalog) registerFiles(ctx context.Context, snapshot, firstID int64, globalStats string, files []directFile, deletes []directDelete) error {
	encodedFiles, encodedRetired, err := directFileChanges(firstID, files, deletes)
	if err != nil {
		return err
	}
	_, err = c.exec(ctx, c.sql("WITH "+directRegisterFileCTEs("$1", "$2", "$3", "$4")+directFilePartitionCTE+directWriteFileStatsSQL),
		snapshot, encodedFiles, encodedRetired, globalStats)
	return err
}

func directFileChanges(firstID int64, files []directFile, deletes []directDelete) (string, string, error) {
	type retiredFile struct {
		TableID int64 `json:"table_id"`
		Rows    int64 `json:"record_count"`
		Size    int64 `json:"file_size_bytes"`
	}
	retired := make([]retiredFile, 0, len(deletes))
	for _, d := range deletes {
		if d.wholeFile {
			retired = append(retired, retiredFile{d.target.table.id, d.target.rows, d.target.size})
		}
	}
	encodedFiles, err := encodeDirectFiles(firstID, files)
	if err != nil {
		return "", "", err
	}
	encodedRetired, err := json.Marshal(retired)
	if err != nil {
		return "", "", err
	}
	return string(encodedFiles), string(encodedRetired), nil
}

func directRegisterFileCTEs(snapshot, files, retired, stats string) string {
	// Allocate each table's row IDs in the same order as the staged file IDs.
	return `stats AS (
 SELECT * FROM jsonb_to_recordset(` + stats + `::jsonb) AS stat(table_id bigint,column_id bigint,contains_null boolean,
   min_value varchar,max_value varchar,min_is_exact boolean,max_is_exact boolean)
), updated AS (
 UPDATE meta.ducklake_table_column_stats s SET contains_null=stats.contains_null, contains_nan=NULL,
   min_value=stats.min_value,max_value=stats.max_value,extra_stats=NULL,
   min_is_exact=stats.min_is_exact,max_is_exact=stats.max_is_exact
 FROM stats WHERE s.table_id=stats.table_id AND s.column_id=stats.column_id RETURNING s.table_id,s.column_id
), inserted AS (
 INSERT INTO meta.ducklake_table_column_stats(table_id,column_id,contains_null,min_value,max_value,min_is_exact,max_is_exact)
 SELECT table_id,column_id,contains_null,min_value,max_value,min_is_exact,max_is_exact FROM stats
 WHERE NOT EXISTS (SELECT 1 FROM updated WHERE updated.table_id=stats.table_id AND updated.column_id=stats.column_id)
), files AS (
 SELECT * FROM jsonb_to_recordset(` + files + `::jsonb) AS f(` + directFileMetadataColumns + `)
), deltas AS (
 SELECT table_id,sum(added_rows)::bigint AS added_rows,sum(added_bytes)::bigint AS added_bytes,
   sum(removed_rows)::bigint AS removed_rows,sum(removed_bytes)::bigint AS removed_bytes
 FROM (
   SELECT table_id,record_count AS added_rows,file_size_bytes AS added_bytes,0 AS removed_rows,0 AS removed_bytes FROM files
   UNION ALL
   SELECT table_id,0,0,record_count,file_size_bytes
   FROM jsonb_to_recordset(` + retired + `::jsonb) AS r(table_id bigint,record_count bigint,file_size_bytes bigint)
 ) AS changes GROUP BY table_id
), grown AS (
 UPDATE meta.ducklake_table_stats t SET record_count=t.record_count+d.added_rows-d.removed_rows,
   next_row_id=t.next_row_id+d.added_rows,file_size_bytes=t.file_size_bytes+d.added_bytes-d.removed_bytes
 FROM deltas d WHERE t.table_id=d.table_id RETURNING t.table_id,t.next_row_id-d.added_rows AS start_row
), initialized AS (
 INSERT INTO meta.ducklake_table_stats(table_id,record_count,next_row_id,file_size_bytes)
 SELECT table_id,added_rows,added_rows,added_bytes FROM deltas d
 WHERE NOT EXISTS (SELECT 1 FROM grown WHERE table_id=d.table_id)
 RETURNING table_id,0::bigint AS start_row
), registered AS (
 INSERT INTO meta.ducklake_data_file(data_file_id,table_id,begin_snapshot,path,path_is_relative,file_format,
   record_count,file_size_bytes,footer_size,row_id_start,partition_id,row_group_count)
 SELECT f.data_file_id,f.table_id,` + snapshot + `,f.path,true,'parquet',f.record_count,f.file_size_bytes,f.footer_size,
   start_row+COALESCE(sum(f.record_count) OVER (PARTITION BY f.table_id ORDER BY f.data_file_id
     ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING),0),f.partition_id,f.row_group_count
 FROM files f JOIN (SELECT * FROM grown UNION ALL SELECT * FROM initialized) AS row_range USING(table_id)
 RETURNING data_file_id,table_id
)`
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

func (c *directCatalog) claimLiveSnapshot(ctx context.Context, fileCount int64, changes string, files []directFile, deletes []directDelete) (string, error) {
	ids := make([]int64, 0, len(files)+len(deletes))
	for _, f := range files {
		ids = append(ids, f.table.id)
	}
	for _, d := range deletes {
		ids = append(ids, d.target.table.id)
	}
	args, err := c.snapshotClaimArgs(fileCount, []any{changes, c.bookkeepingChange, ids})
	if err != nil {
		return "", err
	}
	// The snapshot primary key also serializes DuckLake writers. Read the
	// stats used to compute new bounds in the same statement as the claim.
	rows, err := c.query(ctx, c.sql(directSnapshotHeadSQL+`, claimed AS (`+directSnapshotInsertSQL+`
), changed AS (
 INSERT INTO meta.ducklake_snapshot_changes(snapshot_id,changes_made,author,commit_extra_info)
 SELECT snapshot_id,$7,CASE WHEN $8<>'' THEN 'porcupine-bookkeeping-v1' END,nullif($8,'') FROM claimed
 RETURNING snapshot_id
)
SELECT t.table_id,t.record_count,s.column_id,s.contains_null,s.min_value,s.max_value,s.min_is_exact,s.max_is_exact
FROM changed
LEFT JOIN meta.ducklake_table_stats t ON t.table_id=ANY($9::bigint[])
LEFT JOIN meta.ducklake_table_column_stats s USING(table_id)`), args...)
	if err != nil {
		return "", directSnapshotWriteError(err)
	}
	defer rows.Close()
	stats := newDirectGlobalStats()
	claimed := false
	for rows.Next() {
		claimed = true
		var stat directGlobalColumnStats
		var tableID, count sql.NullInt64
		var columnID sql.NullInt32
		if err := rows.Scan(&tableID, &count, &columnID, &stat.ContainsNull, &stat.Min, &stat.Max, &stat.MinExact, &stat.MaxExact); err != nil {
			return "", err
		}
		if err := stats.add(tableID, count, columnID, stat); err != nil {
			return "", err
		}
	}
	if err := rows.Err(); err != nil {
		return "", directSnapshotWriteError(err)
	}
	if !claimed {
		return "", errDirectSnapshotConflict
	}
	return stats.merge(files, deletes)
}

func mergePreparedDirectLiveStats(raw []byte, files []directFile) (string, error) {
	var rows []struct {
		directGlobalColumnStats
		ColumnID    *int32 `json:"column_id"`
		RecordCount *int64 `json:"record_count"`
	}
	if err := json.Unmarshal(raw, &rows); err != nil {
		return "", err
	}
	stats := newDirectGlobalStats()
	for _, row := range rows {
		count := sql.NullInt64{}
		if row.RecordCount != nil {
			count = sql.NullInt64{Int64: *row.RecordCount, Valid: true}
		}
		column := sql.NullInt32{}
		if row.ColumnID != nil {
			column = sql.NullInt32{Int32: *row.ColumnID, Valid: true}
		}
		if err := stats.add(sql.NullInt64{Int64: row.TableID, Valid: true}, count, column, row.directGlobalColumnStats); err != nil {
			return "", err
		}
	}
	return stats.merge(files, nil)
}

type directGlobalStats struct {
	counts  map[int64]sql.NullInt64
	columns map[[2]int64]directGlobalColumnStats
}

func newDirectGlobalStats() directGlobalStats {
	return directGlobalStats{counts: make(map[int64]sql.NullInt64), columns: make(map[[2]int64]directGlobalColumnStats)}
}

func (s directGlobalStats) add(tableID, count sql.NullInt64, columnID sql.NullInt32, stat directGlobalColumnStats) error {
	if !tableID.Valid {
		return nil
	}
	stat.TableID = tableID.Int64
	s.counts[stat.TableID] = count
	if columnID.Valid {
		stat.ColumnID = columnID.Int32
		key := [2]int64{stat.TableID, int64(stat.ColumnID)}
		if _, duplicate := s.columns[key]; duplicate {
			return errors.New("duplicate DuckLake table column statistics")
		}
		s.columns[key] = stat
	}
	return nil
}

func (s directGlobalStats) merge(files []directFile, deletes []directDelete) (string, error) {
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
	byTable := make(map[int64][]directFile, len(tables))
	for _, f := range files {
		byTable[f.table.id] = append(byTable[f.table.id], f)
	}
	merged := make([]directGlobalColumnStats, 0, len(s.columns))
	for id, table := range tables {
		count, exists := s.counts[id]
		retired, hasDeletes := removed[id]
		if count.Valid && count.Int64 < retired.rows || !exists && hasDeletes {
			return "", errors.New("DuckLake table count is smaller than the retired file rows")
		}
		empty := !exists || count.Valid && count.Int64 == retired.rows
		for i, col := range table.columns {
			stat := s.columns[[2]int64{id, int64(col.id)}]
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
	return string(encoded), err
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

func (c *directCatalog) registerDeletes(ctx context.Context, snapshot, firstID int64, deletes []directDelete) error {
	if len(deletes) == 0 {
		return nil
	}
	type deleteMetadata struct {
		ID         int64  `json:"delete_file_id"`
		TableID    int64  `json:"table_id"`
		DataFileID int64  `json:"data_file_id"`
		Begin      int64  `json:"begin_snapshot"`
		Path       string `json:"path"`
		Rows       int64  `json:"delete_count"`
		Size       int64  `json:"file_size_bytes"`
		Footer     int64  `json:"footer_size"`
		Groups     int    `json:"row_group_count"`
		PartialMax *int64 `json:"partial_max"`
	}
	type replacement struct {
		ID         int64  `json:"delete_file_id"`
		TableID    int64  `json:"table_id"`
		DataFileID int64  `json:"data_file_id"`
		URI        string `json:"uri"`
	}
	var whole []int64
	positional := make([]deleteMetadata, 0, len(deletes))
	replacements := make([]replacement, 0, len(deletes))
	for _, d := range deletes {
		if d.wholeFile {
			whole = append(whole, d.target.id)
			continue
		}
		meta := deleteMetadata{
			ID: firstID + int64(len(positional)), TableID: d.target.table.id, DataFileID: d.target.id,
			Begin: d.file.begin, Path: d.file.path, Rows: d.file.rows, Size: d.file.size, Footer: d.file.footer, Groups: d.file.groups,
		}
		if len(d.replaces) > 0 {
			meta.PartialMax = &snapshot
		}
		for _, previous := range d.replaces {
			replacements = append(replacements, replacement{previous.id, d.target.table.id, d.target.id, previous.uri})
		}
		positional = append(positional, meta)
	}
	encodedPositional, err := json.Marshal(positional)
	if err != nil {
		return err
	}
	encodedReplacements, err := json.Marshal(replacements)
	if err != nil {
		return err
	}
	// Each target is either ended or receives a positional file. Replacements
	// retain their original deletion snapshots and use DuckLake's cleanup schedule.
	var ended, scheduled int
	err = c.queryRow(ctx, c.sql(`
WITH ended_data AS (
 UPDATE meta.ducklake_data_file SET end_snapshot=$1 WHERE data_file_id=ANY($2::bigint[]) AND end_snapshot IS NULL
 RETURNING data_file_id
), ended_deletes AS (
 UPDATE meta.ducklake_delete_file SET end_snapshot=$1 WHERE data_file_id=ANY($2::bigint[]) AND end_snapshot IS NULL
), retired AS (
 DELETE FROM meta.ducklake_delete_file d
 USING jsonb_to_recordset($3::jsonb) AS r(delete_file_id bigint,table_id bigint,data_file_id bigint,uri text)
 WHERE d.delete_file_id=r.delete_file_id AND d.table_id=r.table_id AND d.data_file_id=r.data_file_id AND d.end_snapshot IS NULL
 RETURNING d.delete_file_id,r.uri
), scheduled AS (
 INSERT INTO meta.ducklake_files_scheduled_for_deletion(data_file_id,path,path_is_relative,schedule_start)
 SELECT delete_file_id,uri,false,clock_timestamp() FROM retired RETURNING data_file_id
), registered AS (
 INSERT INTO meta.ducklake_delete_file(delete_file_id,table_id,begin_snapshot,data_file_id,path,path_is_relative,
   format,delete_count,file_size_bytes,footer_size,row_group_count,partial_max)
 SELECT delete_file_id,table_id,begin_snapshot,data_file_id,path,true,'parquet',delete_count,file_size_bytes,
   footer_size,row_group_count,partial_max
 FROM jsonb_to_recordset($4::jsonb) AS d(delete_file_id bigint,table_id bigint,begin_snapshot bigint,data_file_id bigint,
   path text,delete_count bigint,file_size_bytes bigint,footer_size bigint,row_group_count bigint,partial_max bigint)
)
SELECT (SELECT count(*) FROM ended_data),(SELECT count(*) FROM scheduled)`),
		snapshot, whole, string(encodedReplacements), string(encodedPositional)).Scan(&ended, &scheduled)
	if err == nil && (ended != len(whole) || scheduled != len(replacements)) {
		return errDirectSnapshotConflict
	}
	return err
}
