package lake

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/olup/porcupine/internal/nativequery"
	"golang.org/x/sync/errgroup"
)

const (
	queryOwnedEventsTable     = "temp.main._pc_owned_current_events"
	queryOwnedLocalLimit      = 128 << 20
	queryOwnedRangeMinAverage = 4 << 20
)

func (p analyticalProject) bindQueryOwnedViews(ctx context.Context, conn *sql.Conn, window *QueryTimeRange, person, projectViews bool, materialized ...nativequery.MaterializedExpression) (func(), error) {
	return p.bindQueryOwnedViewsForEvent(ctx, conn, window, nil, person, projectViews, materialized...)
}

func (p analyticalProject) bindQueryOwnedViewsForEvent(ctx context.Context, conn *sql.Conn, window *QueryTimeRange, event *string, person, projectViews bool, materialized ...nativequery.MaterializedExpression) (func(), error) {
	return p.bindQueryOwnedViewsSelected(ctx, conn, window, event, person, projectViews, nil, false, materialized...)
}

// A retained export may reuse the range reader but must not eagerly stage
// entire files for a long, potentially narrow SQL scan.
func (p analyticalProject) bindQueryOwnedExportViews(ctx context.Context, conn *sql.Conn, event *string, person bool) (func(), error) {
	return p.bindQueryOwnedViewsWithStorage(ctx, conn, nil, event, person, false, nil, false, true)
}

func (p analyticalProject) bindQueryOwnedViewsSelected(ctx context.Context, conn *sql.Conn, window *QueryTimeRange, event *string, person, projectViews bool, selected map[int64]bool, forceRanges bool, materialized ...nativequery.MaterializedExpression) (func(), error) {
	return p.bindQueryOwnedViewsWithStorage(ctx, conn, window, event, person, projectViews, selected, forceRanges, false, materialized...)
}

func (p analyticalProject) bindQueryOwnedViewsWithStorage(ctx context.Context, conn *sql.Conn, window *QueryTimeRange, event *string, person, projectViews bool, selected map[int64]bool, forceRanges, rangeOnly bool, materialized ...nativequery.MaterializedExpression) (func(), error) {
	s := p.sharedStore
	m := p.manifest
	if m == nil || m.head.scope != p.query.head.scope {
		return nil, errQueryOwnedMetadata
	}
	HostedQueryPhase(ctx, "query_owned_bind", p.engineID)
	tables := []string{"current_events"}
	if person {
		tables = append(tables, "identity_links", "identity_profiles")
	}
	chosen := make(map[string][]queryOwnedFile, len(tables))
	var ids []int64
	if selected != nil && !person {
		ids = slices.Sorted(maps.Keys(selected))
	} else {
		ids = slices.Sorted(maps.Keys(m.files))
	}
	objects := make([]queryOwnedObject, 0, len(ids))
	for _, id := range ids {
		file := m.files[id]
		if !slices.Contains(tables, file.table) || file.table == "current_events" && (!file.overlaps(window) || !file.matchesEvent(event) || selected != nil && !selected[id]) {
			continue
		}
		chosen[file.table] = append(chosen[file.table], file)
		objects = append(objects, file.queryOwnedObject)
		objects = append(objects, file.deletes...)
	}
	useRanges := forceRanges || queryOwnedUseRanges(objects, s.queryParquet.maxBytes)
	if rangeOnly {
		budgetMB := s.Config.MemoryLimitMB
		if s.Config.HostedJobMemoryMB > 0 {
			budgetMB = min(budgetMB, int(s.queryParquet.maxBytes>>20))
		}
		if !queryOwnedExportWithinBudget(objects, budgetMB) {
			HostedQueryPhase(ctx, "export_owned_selection_budget", p.engineID)
			return nil, errQueryOwnedExportBudget
		}
		if !useRanges {
			return nil, errQueryOwnedExportRanges
		}
	}
	var paths map[string]string
	var releaseObjects func()
	if !useRanges {
		cacheFiles := make([]*hostedQueryParquetFile, len(objects))
		group, download := errgroup.WithContext(ctx)
		group.SetLimit(8)
		for i, object := range objects {
			group.Go(func() error {
				file, err := s.queryParquet.pinQueryOwnedFile(download, m.head.scope, object)
				cacheFiles[i] = file
				return err
			})
		}
		if err := group.Wait(); err != nil {
			s.queryParquet.unpinQueryOwnedFiles(cacheFiles)
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			// Other connection snapshots may pin part of the same cache.
			// A range lease does not require reserving all selected objects.
			useRanges = true
		} else {
			paths = make(map[string]string, len(cacheFiles))
			for i, file := range cacheFiles {
				paths[objects[i].path] = file.path
			}
			releaseObjects = func() { s.queryParquet.unpinQueryOwnedFiles(cacheFiles) }
		}
	}
	if useRanges {
		HostedQueryPhase(ctx, "query_owned_range", p.engineID)
		var err error
		paths, releaseObjects, err = s.queryParquet.bindOwnedRanges(ctx, p.query.ownedDataPath, m.head.scope, objects)
		if err != nil {
			return nil, err
		}
	}

	created := make([]string, 0, len(tables)+1)
	cleanup := func() {
		defer releaseObjects()
		for i := len(created) - 1; i >= 0; i-- {
			dropCtx, cancel := context.WithTimeout(context.Background(), time.Second)
			_, err := conn.ExecContext(dropCtx, "DROP VIEW IF EXISTS temp.main."+created[i])
			cancel()
			if err != nil {
				// Closing a poisoned connection also clears its temporary views.
				_ = conn.Raw(func(any) error { return driver.ErrBadConn })
				return
			}
		}
	}
	create := func(name, selectSQL string) error {
		created = append(created, name)
		_, err := conn.ExecContext(ctx, "CREATE TEMP VIEW "+name+" AS "+selectSQL)
		return err
	}
	for _, name := range tables {
		var expressions []nativequery.MaterializedExpression
		if name == "current_events" {
			expressions = materialized
		}
		var residualWindow *QueryTimeRange
		if name == "current_events" && projectViews {
			residualWindow = window
			for _, file := range chosen[name] {
				if file.inside(window) {
					HostedQueryPhase(ctx, "query_owned_residual", p.engineID)
					break
				}
			}
		}
		readSQL := queryOwnedWindowTableSQL(m.tables[name], chosen[name], paths, m.head.snapshot, expressions, residualWindow)
		if name == "current_events" {
			readSQL = "SELECT * FROM (" + readSQL + ") WHERE project_id=" + LakeLiteral(p.projectID)
		}
		if err := create("_pc_owned_"+name, readSQL); err != nil {
			cleanup()
			return nil, errQueryOwnedMetadata
		}
	}
	if projectViews {
		selectSQL, name := duckLakeCoreEventsSelect, "_pc_events_core"
		if person {
			selectSQL, name = duckLakeEventsSelect, "events"
		}
		selectSQL = strings.ReplaceAll(selectSQL, "lake.", "temp.main._pc_owned_")
		if len(materialized) > 0 {
			var names []string
			for i := range materialized {
				names = append(names, "e."+nativequery.MaterializedColumnName(i))
			}
			selectSQL = strings.Replace(selectSQL, "e.received_at_ms FROM", "e.received_at_ms,"+strings.Join(names, ",")+" FROM", 1)
		}
		if err := create(name, selectSQL); err != nil {
			cleanup()
			return nil, errQueryOwnedMetadata
		}
	}
	return cleanup, nil
}

// Long exports can churn the range cache and its resident disk pages even
// when DuckDB itself stays within memory_limit. Bound the compressed object
// selection by the engine budget; a larger selection uses retained DuckLake
// instead. Count each immutable object once, including identity and delete
// files, without assuming how much of any file the arbitrary SQL will read.
func queryOwnedExportWithinBudget(objects []queryOwnedObject, memoryLimitMB int) bool {
	if memoryLimitMB <= 0 {
		memoryLimitMB = DefaultHostedDuckLakeMemoryMB
	}
	remaining := int64(memoryLimitMB) << 20
	sizes := make(map[string]int64, len(objects))
	for _, object := range objects {
		if size, exists := sizes[object.path]; exists {
			if size != object.size {
				return false
			}
			continue
		}
		if object.size <= 0 || object.size > remaining {
			return false
		}
		sizes[object.path] = object.size
		remaining -= object.size
	}
	return true
}

// Small files benefit from one whole-object GET rather than several
// round trips for footers and scattered columns. Prefer range reads for
// selections too large to stage or predominantly larger compacted objects.
func queryOwnedUseRanges(objects []queryOwnedObject, capacity int64) bool {
	var total int64
	for _, object := range objects {
		if object.size > capacity-total || object.size > hostedQueryParquetObjectLimit {
			return true
		}
		total += object.size
	}
	return total > queryOwnedLocalLimit && total/int64(len(objects)) >= queryOwnedRangeMinAverage
}

func queryOwnedTableSQL(table queryOwnedTable, files []queryOwnedFile, paths map[string]string, snapshot int64) string {
	return queryOwnedMaterializedTableSQL(table, files, paths, snapshot, nil)
}

func queryOwnedMaterializedTableSQL(table queryOwnedTable, files []queryOwnedFile, paths map[string]string, snapshot int64, expressions []nativequery.MaterializedExpression) string {
	return queryOwnedWindowTableSQL(table, files, paths, snapshot, expressions, nil)
}

func queryOwnedWindowTableSQL(table queryOwnedTable, files []queryOwnedFile, paths map[string]string, snapshot int64, expressions []nativequery.MaterializedExpression, window *QueryTimeRange) string {
	schema, nulls, names := queryOwnedColumns(table.columns)
	if len(files) == 0 {
		for i, expression := range expressions {
			typ := "VARCHAR"
			if expression.UTCDay {
				typ = "TIMESTAMPTZ"
			}
			nulls += ",NULL::" + typ + " AS " + nativequery.MaterializedColumnName(i)
		}
		return "SELECT " + nulls + " WHERE false"
	}
	// Files without deletes can share a multi-file scan of the same layout.
	// Position deletes must apply to their original file row numbers.
	type scanGroup struct {
		key, schema, projection, layout, predicate string
	}
	groups := make(map[scanGroup][]string)
	var residual string
	if window != nil {
		residual = eventTimeBound(window.From, true) + " AND " + eventTimeBound(window.To, false)
		if day := queryOwnedAlignedDayColumn(window, expressions); day != "" {
			residual = day + " >= make_timestamptz(" + strconv.FormatInt(window.From.UnixMicro(), 10) + ") AND " + day + " < make_timestamptz(" + strconv.FormatInt(window.To.UnixMicro(), 10) + ")"
		}
	}
	var branches []string
	for _, file := range files {
		local := paths[file.path]
		fileSchema, projection, layout := queryOwnedMaterializedProjection(file, schema, names, expressions)
		predicate := residual
		if file.inside(window) {
			predicate = ""
		}
		if len(file.deletes) == 0 {
			group := scanGroup{file.key, fileSchema, projection, layout, predicate}
			groups[group] = append(groups[group], local)
			continue
		}
		data := queryOwnedParquetSQL([]string{local}, fileSchema, file.key, true)
		deleteColumns := append(slices.Clone(directDeleteColumns), directDeleteSnapshotColumn)
		deleteSchema, _, _ := queryOwnedColumns(deleteColumns)
		var deletes []string
		for _, ref := range file.deletes {
			scan := queryOwnedParquetSQL([]string{paths[ref.path]}, deleteSchema, ref.key, false)
			deletes = append(deletes, fmt.Sprintf("SELECT CASE WHEN pos IS NULL OR pos<0 OR pos>=%d THEN error('invalid Parquet position delete') ELSE pos END AS pos FROM %s WHERE _ducklake_internal_snapshot_id IS NULL OR _ducklake_internal_snapshot_id<=%d",
				file.rows, scan, snapshot))
		}
		branches = append(branches, queryOwnedResidualSQL("SELECT "+projection+" FROM "+data+" AS data ANTI JOIN ("+strings.Join(deletes, " UNION ALL ")+") AS deleted ON data.file_row_number=deleted.pos", predicate))
	}
	keys := slices.Collect(maps.Keys(groups))
	slices.SortFunc(keys, func(a, b scanGroup) int {
		if c := strings.Compare(a.key, b.key); c != 0 {
			return c
		}
		if c := strings.Compare(a.layout, b.layout); c != 0 {
			return c
		}
		if c := strings.Compare(a.projection, b.projection); c != 0 {
			return c
		}
		return strings.Compare(a.predicate, b.predicate)
	})
	for _, group := range keys {
		branches = append(branches, queryOwnedResidualSQL("SELECT "+group.projection+" FROM "+queryOwnedParquetSQL(groups[group], group.schema, group.key, false), group.predicate))
	}
	return strings.Join(branches, " UNION ALL ")
}

func queryOwnedResidualSQL(scan, predicate string) string {
	if predicate == "" {
		return scan
	}
	return "SELECT * FROM (" + scan + ") WHERE " + predicate
}

func queryOwnedParquetSQL(paths []string, schema, key string, rowNumber bool) string {
	literals := make([]string, len(paths))
	for i, path := range paths {
		literals[i] = LakeLiteral(path)
	}
	statement := "read_parquet([" + strings.Join(literals, ",") + "], hive_partitioning=false"
	if schema != "" {
		statement += ", schema=" + schema
	}
	if rowNumber {
		statement += ", file_row_number=true"
	}
	if key != "" {
		statement += ", encryption_config={footer_key_value:from_base64(" + LakeLiteral(key) + ")}"
	}
	return statement + ")"
}

func queryOwnedColumns(columns []directColumn) (schema, nulls, names string) {
	var fields, typedNulls, identifiers []string
	for _, col := range columns {
		typ := queryOwnedSQLTypes[col.kind]
		name := `"` + col.name + `"`
		fields = append(fields, strconv.Itoa(int(col.id))+":{name:"+LakeLiteral(col.name)+",type:"+LakeLiteral(typ)+",default_value:NULL}")
		typedNulls = append(typedNulls, "NULL::"+typ+" AS "+name)
		identifiers = append(identifiers, name)
	}
	return "map{" + strings.Join(fields, ",") + "}", strings.Join(typedNulls, ","), strings.Join(identifiers, ",")
}

var queryOwnedSQLTypes = map[string]string{
	"varchar": "VARCHAR", "boolean": "BOOLEAN", "int32": "INTEGER", "int64": "BIGINT",
	"timestamptz": "TIMESTAMPTZ", "uint64": "UBIGINT", "uint8": "UTINYINT",
}

func (p analyticalProject) analyticalSQL(statement string) string {
	if p.manifest != nil {
		return strings.ReplaceAll(statement, "lake.current_events", queryOwnedEventsTable)
	}
	return statement
}

func (p analyticalProject) beginAnalyticalRead(ctx context.Context) (*sql.Tx, func(), error) {
	if p.manifest == nil {
		tx, err := p.DB.BeginTx(ctx, nil)
		return tx, func() {}, err
	}
	conn, err := p.DB.Conn(ctx)
	if err != nil {
		return nil, nil, err
	}
	cleanup, err := p.bindQueryOwnedViews(ctx, conn, nil, false, false)
	if err != nil {
		_ = conn.Close()
		return nil, nil, err
	}
	release := func() {
		cleanup()
		_ = conn.Close()
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		release()
		return nil, nil, err
	}
	return tx, release, nil
}
