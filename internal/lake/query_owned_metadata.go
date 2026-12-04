package lake

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"path"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
)

const (
	queryOwnedProjectLimit = 256
	queryOwnedFileLimit    = 25000
	queryOwnedMemoryLimit  = 64 << 20
	queryOwnedDefaultPoll  = 10 * time.Second
)

var errQueryOwnedMetadata = errors.New("query-owned metadata unavailable")

type queryOwnedMetadata struct {
	mu            sync.Mutex
	refresh       sync.Mutex
	invalidations uint64
	projects      map[string]queryOwnedEntry
	interval      time.Duration
	cancel        context.CancelFunc
	done          chan struct{}
}

type queryOwnedEntry struct {
	manifest *queryOwnedManifest
	checked  time.Time
}

type queryOwnedManifest struct {
	head   hostedQueryHead
	tables map[string]queryOwnedTable
	files  map[int64]queryOwnedFile
	bytes  int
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
	minTime, maxTime time.Time
	deletes          []queryOwnedObject
}

var queryOwnedTableColumns = map[string]string{
	"current_events":    "id:int64 project_id:varchar uuid:varchar event:varchar distinct_id:varchar properties:varchar timestamp:varchar timestamp_ms:int64 event_time:timestamptz received_at:varchar received_at_ms:int64 revision:uint64 source_id:varchar message_id:varchar event_type:varchar context:varchar is_imported:uint8 identity_snapshot:varchar",
	"identity_links":    "anonymous_id:varchar identified_id:varchar",
	"identity_profiles": "identified_id:varchar traits:varchar",
}

func (s *DuckLakeStore) startQueryOwnedMetadata() error {
	interval := s.Config.QueryOwnedPollInterval
	if interval == 0 {
		interval = queryOwnedDefaultPoll
	}
	ctx, cancel := context.WithCancel(context.Background())
	cache := &queryOwnedMetadata{projects: make(map[string]queryOwnedEntry), interval: interval, cancel: cancel, done: make(chan struct{})}
	s.queryOwned = cache
	if err := s.refreshQueryOwnedMetadata(ctx); err != nil {
		cancel()
		close(cache.done)
		return err
	}
	go func() {
		defer close(cache.done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				_ = s.refreshQueryOwnedMetadata(ctx)
			}
		}
	}()
	return nil
}

func (c *queryOwnedMetadata) get(project string) *queryOwnedManifest {
	c.mu.Lock()
	defer c.mu.Unlock()
	entry := c.projects[project]
	if time.Since(entry.checked) > 2*c.interval {
		return nil
	}
	return entry.manifest
}

func (c *queryOwnedMetadata) invalidate(project string) {
	if c != nil {
		c.mu.Lock()
		delete(c.projects, project)
		c.invalidations++
		c.mu.Unlock()
	}
}

func (s *DuckLakeStore) refreshQueryOwnedMetadata(ctx context.Context) error {
	cache := s.queryOwned
	cache.refresh.Lock()
	defer cache.refresh.Unlock()
	registry := s.registry.(*postgresNativeRegistry)
	ctx, cancel := registry.metadataContext(ctx)
	defer cancel()

	cache.mu.Lock()
	before := maps.Clone(cache.projects)
	invalidations := cache.invalidations
	cache.mu.Unlock()
	rows, err := registry.db.QueryContext(ctx, `
SELECT p.project_id,p.catalog_id,h.stream_id
FROM pc_native_projects p
JOIN pc_native_sources n USING(source_id)
JOIN pc_native_hosted_streams h USING(source_id,project_id,catalog_id)
WHERE p.source_id=$1 AND n.fingerprint=$2 AND n.encrypted=$3
  AND p.ready=1 AND p.deleted=0 AND h.state='open' AND h.identity_ready
  AND to_regclass('pc_lake_' || replace(p.catalog_id,'-','') || '.ducklake_snapshot') IS NOT NULL
  AND to_regclass('pc_lake_' || replace(p.catalog_id,'-','') || '.ducklake_metadata') IS NOT NULL
ORDER BY p.project_id LIMIT $4`, pgx.QueryExecModeExec,
		registry.source, registry.fingerprint, s.Config.Encrypted, queryOwnedProjectLimit)
	if err != nil {
		return err
	}
	defer rows.Close()
	var scopes []HostedProjectScope
	for rows.Next() {
		scope := HostedProjectScope{Key: ProjectWriteKey{SourceID: registry.source}}
		if err := rows.Scan(&scope.Key.ProjectID, &scope.CatalogID, &scope.StreamID); err != nil {
			return err
		}
		if scope.Key.ProjectID != "" && scope.StreamID != "" &&
			scope.CatalogID == SharedNativeCatalogID(scope.Key.SourceID, scope.Key.ProjectID) {
			scopes = append(scopes, scope)
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}

	heads, err := s.checkQueryOwnedHeads(ctx, scopes)
	if err != nil {
		return err
	}
	after := make(map[string]queryOwnedEntry, len(heads))
	checked := time.Now()
	budget := queryOwnedMemoryLimit
	for _, head := range heads {
		project := head.scope.Key.ProjectID
		manifest := before[project].manifest
		if manifest == nil || !manifest.matches(head) {
			manifest, err = s.loadQueryOwnedManifest(ctx, head)
			if err != nil {
				continue
			}
		}
		if manifest.bytes > budget {
			continue
		}
		budget -= manifest.bytes
		after[project] = queryOwnedEntry{manifest: manifest, checked: checked}
	}
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if invalidations != cache.invalidations {
		return nil
	}
	for project, observed := range before {
		if cache.projects[project] != observed {
			continue
		}
		if _, ok := after[project]; !ok {
			delete(cache.projects, project)
		}
	}
	used := 0
	for _, entry := range cache.projects {
		used += entry.manifest.bytes
	}
	for _, project := range slices.Sorted(maps.Keys(after)) {
		entry, current := after[project], cache.projects[project]
		if current != before[project] {
			continue
		}
		previous := 0
		if current.manifest != nil {
			previous = current.manifest.bytes
		}
		if used-previous+entry.manifest.bytes <= queryOwnedMemoryLimit && (previous > 0 || len(cache.projects) < queryOwnedProjectLimit) {
			cache.projects[project] = entry
			used += entry.manifest.bytes - previous
		} else {
			delete(cache.projects, project)
			used -= previous
		}
	}
	return nil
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

func (m *queryOwnedManifest) matches(head hostedQueryHead) bool {
	return m.head.scope == head.scope && m.head.settings == head.settings &&
		sameQueryOwnedSnapshot(m.head.witness, head.witness)
}

func sameQueryOwnedSnapshot(a, b directSnapshot) bool {
	return a.id == b.id && a.schemaVersion == b.schemaVersion &&
		a.nextCatalogID == b.nextCatalogID && a.nextFileID == b.nextFileID &&
		a.time.Equal(b.time)
}

func (s *DuckLakeStore) loadQueryOwnedManifest(ctx context.Context, head hostedQueryHead) (*queryOwnedManifest, error) {
	tx, err := s.SharedCatalog.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	scope := head.scope
	c := directCatalog{
		tx: tx, meta: SharedNativeSchema(scope.CatalogID), dataPath: s.Remote.projectPath(scope.Key.ProjectID),
		tables: make(map[string]*directTable),
	}
	if c.dataPath == "" {
		return nil, errQueryOwnedMetadata
	}
	var settings, dataPath, version, encrypted string
	var unsupported, open bool
	err = c.queryRow(ctx, c.sql(`
SELECT `+hostedQuerySettingsSQL("meta")+`,
  (SELECT value FROM meta.ducklake_metadata WHERE scope IS NULL AND key='data_path'),
  (SELECT value FROM meta.ducklake_metadata WHERE scope IS NULL AND key='version'),
  (SELECT value FROM meta.ducklake_metadata WHERE scope IS NULL AND key='encrypted'),
  EXISTS (SELECT 1 FROM meta.ducklake_metadata WHERE key='data_inlining_row_limit' AND value<>'0')
  OR EXISTS (SELECT 1 FROM meta.ducklake_inlined_data_tables)
  OR EXISTS (SELECT 1 FROM information_schema.tables
       WHERE table_schema=$1 AND starts_with(table_name,'ducklake_inlined_delete_')),
  EXISTS (SELECT 1 FROM pc_native_hosted_streams h JOIN pc_native_projects p USING (source_id,project_id,catalog_id)
       WHERE h.source_id=$2 AND h.project_id=$3 AND h.catalog_id=$4 AND h.stream_id=$5
         AND h.state='open' AND h.identity_ready AND p.ready=1 AND p.deleted=0)`),
		c.meta, scope.Key.SourceID, scope.Key.ProjectID, scope.CatalogID, scope.StreamID).
		Scan(&settings, &dataPath, &version, &encrypted, &unsupported, &open)
	if err != nil {
		return nil, err
	}
	if settings != head.settings || dataPath != c.dataPath || version != "1.1" ||
		encrypted != fmt.Sprint(s.Config.Encrypted) || unsupported || !open {
		return nil, errQueryOwnedMetadata
	}

	var layout directCatalogLayout
	if err := c.queryRow(ctx, c.sql(directCatalogLayoutSQL("$1", "")), c.meta).Scan(layout.fields()...); err != nil {
		return nil, err
	}
	observed := directSnapshot{id: layout.id.Int64, schemaVersion: layout.schemaVersion.Int64,
		nextCatalogID: layout.nextCatalogID.Int64, nextFileID: layout.nextFileID.Int64, time: layout.time.Time}
	if !sameQueryOwnedSnapshot(head.witness, observed) || len(layout.columns) > hostedQueryMaxMetadataBytes {
		return nil, errQueryOwnedMetadata
	}
	tables, err := loadQueryOwnedTables(c, layout.columns)
	if err != nil {
		return nil, err
	}
	m := &queryOwnedManifest{head: head, tables: tables, files: make(map[int64]queryOwnedFile), bytes: len(layout.columns)}
	if err := m.loadFiles(ctx, &c, s.Config.Encrypted); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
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
		return nil, err
	}
	tables := make(map[string]queryOwnedTable, len(queryOwnedTableColumns))
	ids := make(map[int64]bool)
	for name, spec := range queryOwnedTableColumns {
		table := c.tables[name]
		fields := strings.Fields(spec)
		if table == nil || table.id < 0 || ids[table.id] ||
			table.path == c.dataPath || !strings.HasPrefix(table.path, c.dataPath) {
			return nil, errQueryOwnedMetadata
		}
		ids[table.id] = true
		colIDs := make(map[int32]bool)
		required := make([]directColumn, 0, len(fields))
		for _, field := range fields {
			pos := slices.IndexFunc(table.columns, func(col directColumn) bool { return col.name+":"+col.kind == field })
			if pos < 0 {
				return nil, errQueryOwnedMetadata
			}
			col := table.columns[pos]
			if col.id <= 0 || col.id >= directDeleteSnapshotColumn.id || colIDs[col.id] || !col.initialDefaultNull {
				return nil, errQueryOwnedMetadata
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
	rows, err := c.query(ctx, c.sql(`
SELECT d.table_id,d.data_file_id,d.path,d.path_is_relative,d.record_count,d.file_size_bytes,d.begin_snapshot,
       d.file_format,d.encryption_key,d.mapping_id,d.partial_max,
       CASE WHEN st.min_is_exact THEN st.min_value END,
       CASE WHEN st.max_is_exact THEN st.max_value END,
       df.delete_file_id,df.path,df.path_is_relative,df.file_size_bytes,df.format,df.encryption_key,df.begin_snapshot,df.delete_count
FROM meta.ducklake_data_file d
LEFT JOIN meta.ducklake_file_column_stats st
   ON st.data_file_id=d.data_file_id AND st.table_id=$3 AND st.table_id=d.table_id AND st.column_id=$4
LEFT JOIN meta.ducklake_delete_file df ON df.table_id=d.table_id AND df.data_file_id=d.data_file_id
   AND (df.end_snapshot IS NULL OR df.end_snapshot>$1)
WHERE d.table_id=ANY($2::bigint[]) AND (d.end_snapshot IS NULL OR d.end_snapshot>$1)
ORDER BY d.data_file_id,df.delete_file_id
LIMIT $5`), m.head.snapshot, ids, events.id, timeColumn.id, queryOwnedFileLimit+1)
	if err != nil {
		return err
	}
	defer rows.Close()
	paths := make(map[string]bool)
	count := 0
	for rows.Next() {
		var tableID, id, size, rowCount, begin int64
		var filePath, format string
		var relative bool
		var key, minBound, maxBound, deletePath, deleteFormat, deleteKey sql.NullString
		var mapping, partial, deleteID, deleteSize, deleteBegin, deleteCount sql.NullInt64
		var deleteRelative sql.NullBool
		if err := rows.Scan(&tableID, &id, &filePath, &relative, &rowCount, &size, &begin, &format, &key, &mapping, &partial,
			&minBound, &maxBound, &deleteID, &deletePath, &deleteRelative, &deleteSize, &deleteFormat, &deleteKey,
			&deleteBegin, &deleteCount); err != nil {
			return err
		}
		count++
		name := names[tableID]
		table := m.tables[name]
		if count > queryOwnedFileLimit || id < 0 || id >= m.head.witness.nextFileID ||
			rowCount < 1 || begin < 0 || begin > m.head.snapshot || format != "parquet" || mapping.Valid ||
			(partial.Valid && (partial.Int64 < begin || partial.Int64 > m.head.snapshot)) {
			return errQueryOwnedMetadata
		}
		f, exists := m.files[id]
		if !exists {
			obj, err := queryOwnedObjectPath(c, table, filePath, relative, size, key, encrypted)
			if err != nil || paths[obj.path] {
				return errQueryOwnedMetadata
			}
			paths[obj.path] = true
			f = queryOwnedFile{queryOwnedObject: obj, table: name, rows: rowCount}
			f.minTime, f.maxTime = queryOwnedTimeBounds(minBound.String, maxBound.String)
			m.bytes += queryOwnedObjectBytes(obj)
		} else if f.table != name || !deleteID.Valid {
			return errQueryOwnedMetadata
		}
		if deleteID.Valid {
			if !deletePath.Valid || !deleteRelative.Valid || !deleteSize.Valid || deleteFormat.String != "parquet" ||
				!deleteBegin.Valid || deleteBegin.Int64 < 0 || deleteBegin.Int64 > m.head.snapshot ||
				!deleteCount.Valid || deleteCount.Int64 < 1 || deleteCount.Int64 > rowCount {
				return errQueryOwnedMetadata
			}
			obj, err := queryOwnedObjectPath(c, table, deletePath.String, deleteRelative.Bool, deleteSize.Int64, deleteKey, encrypted)
			if err != nil || paths[obj.path] {
				return errQueryOwnedMetadata
			}
			paths[obj.path] = true
			f.deletes = append(f.deletes, obj)
			m.bytes += queryOwnedObjectBytes(obj)
		}
		if m.bytes > hostedQueryMaxMetadataBytes {
			return errQueryOwnedMetadata
		}
		m.files[id] = f
	}
	return rows.Err()
}

func queryOwnedObjectBytes(obj queryOwnedObject) int { return len(obj.path) + len(obj.key) + 256 }

func queryOwnedObjectPath(c *directCatalog, table queryOwnedTable, name string, relative bool, size int64, key sql.NullString, encrypted bool) (queryOwnedObject, error) {
	uri, err := c.objectURI(table.path, name, relative)
	suffix, scoped := strings.CutPrefix(uri, c.dataPath)
	if err != nil || !scoped || len(suffix) > 1024 || !safeHostedDeletionSuffix(suffix) ||
		path.Ext(suffix) != ".parquet" || size <= 0 || key.Valid != encrypted {
		return queryOwnedObject{}, errQueryOwnedMetadata
	}
	if key.Valid {
		decoded, err := base64.StdEncoding.DecodeString(key.String)
		if err != nil || (len(decoded) != 16 && len(decoded) != 24 && len(decoded) != 32) {
			return queryOwnedObject{}, errQueryOwnedMetadata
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
