package lake

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
)

const (
	queryOwnedProjectLimit = 256
	queryOwnedFileLimit    = 25000
	queryOwnedMemoryLimit  = 64 << 20
	queryOwnedDefaultPoll  = 10 * time.Second
)

var errQueryOwnedMetadata = errors.New("query-owned metadata unavailable")

type queryOwnedManifest struct {
	head              hostedQueryHead
	tables            map[string]queryOwnedTable
	files             map[int64]queryOwnedFile
	bytes             int
	personIndex       map[string]int64
	personUnsafeAfter int64
	personBytes       int
	personOverrides   *personOverrideCache
	personRefresh     bool // missing optional registry after a local file delta
}

type queryOwnedTable struct {
	id      int64
	path    string
	columns []directColumn
}

type queryOwnedObject struct {
	path, key string
	size      int64
}

type queryOwnedFile struct {
	queryOwnedObject
	table            string
	rows             int64
	begin            int64
	minTime, maxTime time.Time
	eventBounds      queryOwnedEventBounds
	deletes          []queryOwnedObject
}

type queryOwnedEventBounds struct {
	min, max string
	exact    bool
}

var queryOwnedTableColumns = map[string]string{
	"current_events":    "id:int64 project_id:varchar uuid:varchar event:varchar distinct_id:varchar properties:varchar timestamp:varchar timestamp_ms:int64 event_time:timestamptz received_at:varchar received_at_ms:int64 revision:uint64 source_id:varchar message_id:varchar event_type:varchar context:varchar is_imported:uint8 identity_snapshot:varchar",
	"identity_links":    "anonymous_id:varchar identified_id:varchar",
	"identity_profiles": "identified_id:varchar traits:varchar",
	"catalog_identity":  "id:varchar",
	"schema_version":    "version:int32",
}

// Quote only canonical catalog IDs. The replica check reads every admitted
// project head in one statement and reloads file metadata only when it changes.
func (s *DuckLakeStore) checkQueryOwnedHeads(ctx context.Context, scopes []HostedProjectScope) ([]hostedQueryHead, error) {
	if len(scopes) == 0 {
		return nil, nil
	}
	queries := make([]string, len(scopes))
	args := []any{pgx.QueryExecModeExec, scopes[0].Key.SourceID}
	for i, scope := range scopes {
		schema := `"` + SharedNativeSchema(scope.CatalogID) + `"`
		queries[i] = fmt.Sprintf(`(SELECT %d AS project_index,snapshot_id,snapshot_time,schema_version,next_catalog_id,next_file_id,%s
FROM %s.ducklake_snapshot
WHERE EXISTS (
 SELECT 1 FROM pc_native_hosted_streams h JOIN pc_native_projects p USING(source_id,project_id,catalog_id)
 WHERE h.source_id=$1 AND h.project_id=$%d AND h.catalog_id=$%d AND h.stream_id=$%d
   AND h.state='open' AND h.identity_ready AND p.ready=1 AND p.deleted=0
)
ORDER BY snapshot_id DESC LIMIT 1)`, i, hostedQuerySettingsSQL(schema), schema, len(args), len(args)+1, len(args)+2)
		args = append(args, scope.Key.ProjectID, scope.CatalogID, scope.StreamID)
	}
	rows, err := s.SharedCatalog.QueryContext(ctx, strings.Join(queries, " UNION ALL "), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var heads []hostedQueryHead
	for rows.Next() {
		var index int
		var head hostedQueryHead
		w := &head.witness
		if err := rows.Scan(&index, &w.id, &w.time, &w.schemaVersion, &w.nextCatalogID, &w.nextFileID, &head.settings); err != nil {
			return nil, err
		}
		if w.validate() != nil || w.time.IsZero() || head.settings == "" {
			continue
		}
		head.scope, head.snapshot = scopes[index], w.id
		w.time = w.time.UTC()
		heads = append(heads, head)
	}
	return heads, rows.Err()
}

func sameQueryOwnedHead(a, b hostedQueryHead) bool {
	return a.scope == b.scope && a.settings == b.settings && sameQueryOwnedSnapshot(a.witness, b.witness)
}

func sameQueryOwnedSnapshot(a, b directSnapshot) bool {
	return a.id == b.id && a.schemaVersion == b.schemaVersion &&
		a.nextCatalogID == b.nextCatalogID && a.nextFileID == b.nextFileID &&
		a.time.Equal(b.time)
}

func (s *DuckLakeStore) loadQueryOwnedManifest(ctx context.Context, head hostedQueryHead, previous *queryOwnedManifest) (*queryOwnedManifest, error) {
	scope := head.scope
	if scope.Key.SourceID != s.Config.SharedSourceID || scope.Key.ProjectID == "" || scope.StreamID == "" ||
		scope.CatalogID != SharedNativeCatalogID(scope.Key.SourceID, scope.Key.ProjectID) {
		return nil, errQueryOwnedIntegrity
	}
	tx, err := s.SharedCatalog.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	c := directCatalog{
		tx: tx, meta: SharedNativeSchema(scope.CatalogID), dataPath: s.Remote.projectPath(scope.Key.ProjectID),
		tables: make(map[string]*directTable),
	}
	if c.dataPath == "" {
		return nil, errQueryOwnedIntegrity
	}
	var settings string
	var dataPath, version, encrypted sql.NullString
	var inlining, deletionVectors, open bool
	err = c.queryRow(ctx, c.sql(`
SELECT `+hostedQuerySettingsSQL("meta")+`,
  (SELECT value FROM meta.ducklake_metadata WHERE scope IS NULL AND key='data_path'),
  (SELECT value FROM meta.ducklake_metadata WHERE scope IS NULL AND key='version'),
  (SELECT value FROM meta.ducklake_metadata WHERE scope IS NULL AND key='encrypted'),
  EXISTS (SELECT 1 FROM meta.ducklake_metadata WHERE key='data_inlining_row_limit' AND value IS DISTINCT FROM '0'),
  EXISTS (SELECT 1 FROM meta.ducklake_metadata WHERE key='write_deletion_vectors' AND lower(value) IS DISTINCT FROM 'false'),
  EXISTS (SELECT 1 FROM pc_native_hosted_streams h JOIN pc_native_projects p USING (source_id,project_id,catalog_id)
       WHERE h.source_id=$1 AND h.project_id=$2 AND h.catalog_id=$3 AND h.stream_id=$4
         AND h.state='open' AND h.identity_ready AND p.ready=1 AND p.deleted=0)`),
		scope.Key.SourceID, scope.Key.ProjectID, scope.CatalogID, scope.StreamID).
		Scan(&settings, &dataPath, &version, &encrypted, &inlining, &deletionVectors, &open)
	if err != nil {
		return nil, err
	}
	if settings != head.settings || !open {
		return nil, errQueryOwnedHeadChanged
	}
	switch {
	case dataPath.String != c.dataPath:
		return nil, fmt.Errorf("%w: catalog data path differs from the project", errQueryOwnedIntegrity)
	case version.String != "1.1":
		return nil, queryOwnedUnsupported("DuckLake catalog format")
	case encrypted.String != fmt.Sprint(s.Config.Encrypted):
		return nil, queryOwnedUnsupported("catalog encryption mode")
	case inlining:
		return nil, queryOwnedUnsupported("data inlining option")
	case deletionVectors:
		return nil, queryOwnedUnsupported("deletion vector option")
	}

	var layout directCatalogLayout
	if err := c.queryRow(ctx, c.sql(directCatalogLayoutSQL("$1", "")), c.meta).Scan(layout.fields()...); err != nil {
		return nil, err
	}
	observed := directSnapshot{id: layout.id.Int64, schemaVersion: layout.schemaVersion.Int64,
		nextCatalogID: layout.nextCatalogID.Int64, nextFileID: layout.nextFileID.Int64, time: layout.time.Time}
	if !sameQueryOwnedSnapshot(head.witness, observed) {
		return nil, errQueryOwnedHeadChanged
	}
	if layout.inlined.Bool {
		return nil, queryOwnedUnsupported("inlined data or deletes")
	}
	if len(layout.columns) > hostedQueryMaxMetadataBytes {
		return nil, errQueryOwnedCapacity
	}
	tables, err := loadQueryOwnedTables(c, layout.columns)
	if err != nil {
		return nil, err
	}
	m := &queryOwnedManifest{head: head, tables: tables, files: make(map[int64]queryOwnedFile), bytes: len(layout.columns)}
	if err := m.loadFiles(ctx, &c, s.Config.Encrypted); err != nil {
		return nil, err
	}
	// Read the append-only dictionary and the split fence in the same
	// repeatable-read transaction as the immutable file manifest.
	for _, file := range m.files {
		if file.table == "current_events" {
			if _, indexed := directCompactionPersonVersion(file.path); indexed {
				var previousIndex map[string]int64
				if previous != nil && previous.head.scope == scope {
					previousIndex = previous.personIndex
				}
				m.personIndex, m.personUnsafeAfter, err = loadPersonIndex(ctx, tx, scope, previousIndex)
				m.personOverrides = &personOverrideCache{}
				if previous != nil && previous.head.scope == scope && previous.personUnsafeAfter == m.personUnsafeAfter && len(previous.personIndex) == len(m.personIndex) && sameOwnedPersonLinks(m, previous) {
					m.personOverrides = previous.personOverrides
				}
				if err != nil {
					return nil, err
				}
				for id := range m.personIndex {
					m.personBytes += len(id) + 48
				}
				break
			}
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	if err := s.validateQueryOwnedMarkers(ctx, m, previous); err != nil {
		return nil, err
	}
	return m, nil
}

func loadQueryOwnedTables(c directCatalog, raw []byte) (map[string]queryOwnedTable, error) {
	var columns []directLayoutColumn
	if err := json.Unmarshal(raw, &columns); err != nil {
		return nil, err
	}
	needed := slices.DeleteFunc(columns, func(col directLayoutColumn) bool {
		_, found := queryOwnedTableColumns[col.TableName]
		return !found
	})
	raw, err := json.Marshal(needed)
	if err != nil {
		return nil, err
	}
	if err := c.loadTables(raw); err != nil {
		if errors.Is(err, ErrDirectLiveUnsupported) {
			return nil, queryOwnedUnsupported("table layout")
		}
		return nil, err
	}
	tables := make(map[string]queryOwnedTable, len(queryOwnedTableColumns))
	ids := make(map[int64]bool)
	for name, spec := range queryOwnedTableColumns {
		table := c.tables[name]
		fields := strings.Fields(spec)
		if queryOwnedMarkerTable(name) && (table == nil || len(table.columns) != len(fields)) {
			return nil, fmt.Errorf("%w: missing or invalid %s table", errQueryOwnedIntegrity, name)
		}
		if table == nil || table.id < 0 || ids[table.id] ||
			table.path == c.dataPath || !strings.HasPrefix(table.path, c.dataPath) {
			return nil, queryOwnedUnsupported("required table layout")
		}
		ids[table.id] = true
		colIDs := make(map[int32]bool)
		required := make([]directColumn, 0, len(fields))
		for _, field := range fields {
			pos := slices.IndexFunc(table.columns, func(col directColumn) bool { return col.name+":"+col.kind == field })
			if pos < 0 {
				if queryOwnedMarkerTable(name) {
					return nil, fmt.Errorf("%w: invalid %s column type", errQueryOwnedIntegrity, name)
				}
				return nil, queryOwnedUnsupported("required column type")
			}
			col := table.columns[pos]
			if col.id <= 0 || col.id >= directDeleteSnapshotColumn.id || colIDs[col.id] || !col.initialDefaultNull {
				return nil, queryOwnedUnsupported("required column layout")
			}
			colIDs[col.id] = true
			required = append(required, col)
		}
		tables[name] = queryOwnedTable{id: table.id, path: table.path, columns: required}
	}
	return tables, nil
}

func (m *queryOwnedManifest) loadFiles(ctx context.Context, c *directCatalog, encrypted bool) error {
	ids := make([]int64, 0, len(m.tables))
	names := make(map[int64]string, len(m.tables))
	for name, table := range m.tables {
		ids = append(ids, table.id)
		names[table.id] = name
	}
	events := m.tables["current_events"]
	timeColumn := events.columns[slices.IndexFunc(events.columns, func(col directColumn) bool { return col.name == "event_time" })]
	eventColumn := events.columns[slices.IndexFunc(events.columns, func(col directColumn) bool { return col.name == "event" })]
	rows, err := c.query(ctx, c.sql(`
SELECT d.table_id,d.data_file_id,d.path,d.path_is_relative,d.record_count,d.file_size_bytes,d.begin_snapshot,
       d.file_format,d.encryption_key,d.mapping_id,d.partial_max,
       CASE WHEN st.min_is_exact THEN st.min_value END,
       CASE WHEN st.max_is_exact THEN st.max_value END,
       CASE WHEN es.min_is_exact THEN es.min_value END,
       CASE WHEN es.max_is_exact THEN es.max_value END,
       df.delete_file_id,df.path,df.path_is_relative,df.file_size_bytes,df.format,df.encryption_key,df.begin_snapshot,df.delete_count,df.partial_max
FROM meta.ducklake_data_file d
LEFT JOIN meta.ducklake_file_column_stats st
   ON st.data_file_id=d.data_file_id AND st.table_id=$3 AND st.table_id=d.table_id AND st.column_id=$4
LEFT JOIN meta.ducklake_file_column_stats es
   ON es.data_file_id=d.data_file_id AND es.table_id=$3 AND es.table_id=d.table_id AND es.column_id=$5
LEFT JOIN meta.ducklake_delete_file df ON df.table_id=d.table_id AND df.data_file_id=d.data_file_id
   AND (df.end_snapshot IS NULL OR df.end_snapshot>$1)
WHERE d.table_id=ANY($2::bigint[]) AND (d.end_snapshot IS NULL OR d.end_snapshot>$1)
ORDER BY d.data_file_id,df.delete_file_id
LIMIT $6`), m.head.snapshot, ids, events.id, timeColumn.id, eventColumn.id, queryOwnedFileLimit+1)
	if err != nil {
		return err
	}
	defer rows.Close()
	paths := make(map[string]bool)
	count := 0
	for rows.Next() {
		var tableID, id, size, rowCount, begin int64
		var filePath string
		var relative bool
		var format, key, minBound, maxBound, minEvent, maxEvent, deletePath, deleteFormat, deleteKey sql.NullString
		var mapping, partial, deleteID, deleteSize, deleteBegin, deleteCount, deletePartial sql.NullInt64
		var deleteRelative sql.NullBool
		if err := rows.Scan(&tableID, &id, &filePath, &relative, &rowCount, &size, &begin, &format, &key, &mapping, &partial,
			&minBound, &maxBound, &minEvent, &maxEvent, &deleteID, &deletePath, &deleteRelative, &deleteSize, &deleteFormat, &deleteKey,
			&deleteBegin, &deleteCount, &deletePartial); err != nil {
			return err
		}
		count++
		name := names[tableID]
		table := m.tables[name]
		switch {
		case count > queryOwnedFileLimit:
			return errQueryOwnedCapacity
		case mapping.Valid:
			return queryOwnedUnsupported("mapped data file")
		case format.String != "parquet":
			return queryOwnedUnsupported("data file format")
		case partial.Valid && partial.Int64 > m.head.snapshot:
			return queryOwnedUnsupported("data file with rows after the pinned snapshot")
		case id < 0 || id >= m.head.witness.nextFileID || rowCount < 1 || begin < 0 || begin > m.head.snapshot ||
			partial.Valid && partial.Int64 < begin:
			return errQueryOwnedMetadata
		}
		f, exists := m.files[id]
		if !exists {
			obj, err := queryOwnedObjectPath(c, table, filePath, relative, size, key, encrypted)
			if err != nil {
				return err
			}
			if paths[obj.path] {
				return errQueryOwnedMetadata
			}
			paths[obj.path] = true
			f = queryOwnedFile{queryOwnedObject: obj, table: name, rows: rowCount, begin: begin}
			f.minTime, f.maxTime = queryOwnedTimeBounds(minBound.String, maxBound.String)
			if minEvent.Valid && maxEvent.Valid {
				f.eventBounds = exactQueryOwnedEventBounds(minEvent.String, maxEvent.String)
			}
			m.bytes += f.metadataBytes()
		} else if f.table != name || !deleteID.Valid {
			return errQueryOwnedMetadata
		}
		if deleteID.Valid {
			if deleteFormat.String != "parquet" {
				return queryOwnedUnsupported("delete file format")
			}
			if deletePartial.Valid && deletePartial.Int64 > m.head.snapshot {
				return queryOwnedUnsupported("delete file with rows after the pinned snapshot")
			}
			if deleteID.Int64 < 0 || deleteID.Int64 >= m.head.witness.nextFileID || !deletePath.Valid || !deleteRelative.Valid || !deleteSize.Valid ||
				!deleteBegin.Valid || deleteBegin.Int64 < 0 || deleteBegin.Int64 > m.head.snapshot ||
				deletePartial.Valid && deletePartial.Int64 < deleteBegin.Int64 ||
				!deleteCount.Valid || deleteCount.Int64 < 1 || deleteCount.Int64 > rowCount {
				return errQueryOwnedMetadata
			}
			obj, err := queryOwnedObjectPath(c, table, deletePath.String, deleteRelative.Bool, deleteSize.Int64, deleteKey, encrypted)
			if err != nil {
				return err
			}
			if paths[obj.path] {
				return errQueryOwnedMetadata
			}
			paths[obj.path] = true
			f.deletes = append(f.deletes, obj)
			m.bytes += queryOwnedObjectBytes(obj)
		}
		if m.bytes > hostedQueryMaxMetadataBytes {
			return errQueryOwnedCapacity
		}
		m.files[id] = f
	}
	return rows.Err()
}

func queryOwnedObjectBytes(obj queryOwnedObject) int { return len(obj.path) + len(obj.key) + 256 }

func (f queryOwnedFile) metadataBytes() int {
	return queryOwnedObjectBytes(f.queryOwnedObject) + len(f.eventBounds.min) + len(f.eventBounds.max)
}

func exactQueryOwnedEventBounds(minimum, maximum string) queryOwnedEventBounds {
	valid := func(s string) bool {
		return len(s) <= 1024 && utf8.ValidString(s) && !strings.ContainsRune(s, 0)
	}
	if !valid(minimum) || !valid(maximum) || minimum > maximum {
		return queryOwnedEventBounds{}
	}
	return queryOwnedEventBounds{min: minimum, max: maximum, exact: true}
}

func (f queryOwnedFile) matchesEvent(event *string) bool {
	bounds := f.eventBounds
	// DuckDB's default VARCHAR comparison and the direct writer's VARCHAR
	// statistics both use binary order (Go compares string bytes).
	return event == nil || !bounds.exact || bounds.min <= *event && *event <= bounds.max
}

func queryOwnedObjectPath(c *directCatalog, table queryOwnedTable, name string, relative bool, size int64, key sql.NullString, encrypted bool) (queryOwnedObject, error) {
	uri, err := c.objectURI(table.path, name, relative)
	suffix, scoped := strings.CutPrefix(uri, c.dataPath)
	if err != nil || !scoped || len(suffix) > 1024 || !safeHostedDeletionSuffix(suffix) || size <= 0 {
		return queryOwnedObject{}, errQueryOwnedMetadata
	}
	if path.Ext(suffix) != ".parquet" {
		return queryOwnedObject{}, queryOwnedUnsupported("file path extension")
	}
	if key.Valid != encrypted {
		return queryOwnedObject{}, queryOwnedUnsupported("file encryption mode")
	}
	if key.Valid {
		if len(key.String) > base64.StdEncoding.EncodedLen(32) {
			return queryOwnedObject{}, queryOwnedUnsupported("file encryption key format")
		}
		decoded, err := base64.StdEncoding.DecodeString(key.String)
		if err != nil || (len(decoded) != 16 && len(decoded) != 24 && len(decoded) != 32) ||
			base64.StdEncoding.EncodeToString(decoded) != key.String {
			return queryOwnedObject{}, queryOwnedUnsupported("file encryption key format")
		}
	}
	return queryOwnedObject{path: suffix, size: size, key: key.String}, nil
}

func queryOwnedTimeBounds(minimum, maximum string) (time.Time, time.Time) {
	lower, lowerOK := directNumericBound("timestamptz", minimum)
	upper, upperOK := directNumericBound("timestamptz", maximum)
	if !lowerOK || !upperOK || upper < lower {
		return time.Time{}, time.Time{}
	}
	return time.UnixMicro(int64(lower ^ directSignBit)), time.UnixMicro(int64(upper ^ directSignBit))
}

func (f queryOwnedFile) overlaps(window *QueryTimeRange) bool {
	if window == nil || f.minTime.IsZero() || f.maxTime.IsZero() {
		return true
	}
	// The catalog stores microseconds. Keep a file whose bounds touch an
	// endpoint microsecond so SQL can apply the full nanosecond predicate.
	return !f.maxTime.Before(window.From.Truncate(time.Microsecond)) && !f.minTime.After(window.To)
}
