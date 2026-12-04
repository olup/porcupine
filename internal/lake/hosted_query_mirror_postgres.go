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
	"github.com/jackc/pgx/v5/stdlib"
)

type hostedQueryMirrorProbe struct {
	head            hostedQueryHead
	shape, basePath string
	err             error
}

func (m *hostedQueryMirror) pollBatch(ctx context.Context, jobs []*hostedQueryMirrorJob) {
	projects := make([]string, len(jobs))
	for i, job := range jobs {
		projects[i] = job.project
	}
	probes, err := m.readHeads(ctx, projects)
	var pg *pgconn.PgError
	if errors.As(err, &pg) && pg.Code == "42P01" {
		// PostgreSQL resolves referenced catalog tables before it checks the
		// scope guard. Isolate a dropped catalog from healthy batch members.
		if len(jobs) > 1 {
			at := len(jobs) / 2
			m.pollBatch(ctx, jobs[:at])
			m.pollBatch(ctx, jobs[at:])
			return
		}
		err = ErrHostedProjectNotReady
	}
	var changed []*hostedQueryMirrorJob
	for i, job := range jobs {
		if err != nil {
			m.finish(ctx, job, nil, job.started, err)
			continue
		}
		probe := probes[i]
		if probe.err != nil {
			m.finish(ctx, job, nil, job.started, probe.err)
			continue
		}
		m.mu.Lock()
		entry := m.entries[job.project]
		matches := false
		if !job.invalidated && entry != nil {
			matches = entry.metadata.head == probe.head
			if !matches && !entry.needsPG {
				head := entry.metadata.head
				for _, delta := range entry.deltas {
					if !canApplyHostedQueryDelta(head, delta) {
						break
					}
					head.snapshot, head.witness = delta.to.id, delta.to
					if head == probe.head {
						matches = true
						break
					}
				}
			}
			if !matches {
				entry.blocked = true
			}
		}
		m.mu.Unlock()
		if matches {
			m.finish(ctx, job, job.previous, job.started, nil)
			continue
		}
		changed = append(changed, job)
	}
	for _, job := range changed {
		metadata, err := m.readProject(ctx, job.project, job.previous)
		m.finish(ctx, job, metadata, job.started, err)
	}
}

// A batch is one statement, so all project heads describe one committed PG
// snapshot and the configured pool carries the same credentials for every poll.
func (m *hostedQueryMirror) readHeads(ctx context.Context, projects []string) ([]hostedQueryMirrorProbe, error) {
	query, args := m.headSQL(projects, false)
	rows, err := m.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	probes := make([]hostedQueryMirrorProbe, len(projects))
	for i := range probes {
		probes[i].err = ErrHostedProjectNotReady
	}
	for rows.Next() {
		i, probe, err := m.scanProbe(rows.Scan, projects, false)
		if err != nil {
			return nil, err
		}
		probes[i] = probe
	}
	return probes, rows.Err()
}

func (m *hostedQueryMirror) headSQL(projects []string, full bool) (string, []any) {
	args := []any{m.source, m.fingerprint, m.encrypted}
	if full {
		tables := make([]string, len(hostedQueryMetadataTables))
		for i, table := range hostedQueryMetadataTables {
			tables[i] = "ducklake_" + table.name
		}
		args = append(args, tables)
	}
	var query strings.Builder
	query.WriteString(`WITH scopes AS (
 SELECT p.project_id,p.catalog_id,p.ready<>0 AS ready,p.deleted<>0 AS deleted,
        h.stream_id,h.state IS NOT DISTINCT FROM 'open' AS open,coalesce(h.identity_ready,false) AS identity_ready
 FROM pc_native_projects p JOIN pc_native_sources n USING(source_id)
 LEFT JOIN pc_native_hosted_streams h USING(source_id,project_id,catalog_id)
 WHERE p.source_id=$1 AND n.fingerprint=$2 AND n.encrypted=$3
)
`)
	for i, project := range projects {
		if i != 0 {
			query.WriteString("\nUNION ALL\n")
		}
		catalog := SharedNativeCatalogID(m.source, project)
		schema := SharedNativeSchema(catalog)
		projectParam := len(args) + 1
		catalogParam := projectParam + 1
		args = append(args, project, catalog)
		fmt.Fprintf(&query, `SELECT %d,p.ready,p.deleted,p.stream_id,p.open,p.identity_ready,
 s.snapshot_id,s.snapshot_time,s.schema_version,s.next_catalog_id,s.next_file_id,%s`, i, hostedQuerySettingsSQL(schema))
		if full {
			fmt.Fprintf(&query, `,m.version,m.path,m.encrypted,shape.signature,shape.unsupported OR coalesce(m.inlining,false)
 OR EXISTS(SELECT 1 FROM %s.ducklake_inlined_data_tables)`, schema)
		}
		fmt.Fprintf(&query, `
FROM scopes p
LEFT JOIN LATERAL (
 SELECT snapshot_id,snapshot_time,schema_version,next_catalog_id,next_file_id
 FROM %s.ducklake_snapshot ORDER BY snapshot_id DESC LIMIT 1
) s ON true`, schema)
		if full {
			schemaParam := len(args) + 1
			args = append(args, schema)
			fmt.Fprintf(&query, `
CROSS JOIN (
 SELECT max(value) FILTER (WHERE scope IS NULL AND key='version') AS version,
        max(value) FILTER (WHERE scope IS NULL AND key='data_path') AS path,
        max(value) FILTER (WHERE scope IS NULL AND key='encrypted') AS encrypted,
        bool_or(key='data_inlining_row_limit' AND value<>'0') AS inlining
 FROM %s.ducklake_metadata
) m
CROSS JOIN (
 SELECT coalesce(md5(string_agg(ROW(r.oid,a.attnum,a.attname,a.atttypid,a.atttypmod)::text,','
                               ORDER BY r.relname,a.attnum)), '') AS signature,
        coalesce(bool_or(NOT (r.relname=ANY($4::text[]))),false) AS unsupported
 FROM pg_catalog.pg_namespace n JOIN pg_catalog.pg_class r ON r.relnamespace=n.oid
 LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid=r.oid AND a.attnum>0 AND NOT a.attisdropped
 WHERE n.nspname=$%d AND r.relkind IN ('r','p','v','f','m') AND starts_with(r.relname,'ducklake_')
) shape`, schema, schemaParam)
		}
		fmt.Fprintf(&query, "\nWHERE p.project_id=$%d AND p.catalog_id=$%d", projectParam, catalogParam)
	}
	return query.String(), args
}

func (m *hostedQueryMirror) scanProbe(scan func(...any) error, projects []string, full bool) (int, hostedQueryMirrorProbe, error) {
	var i int
	var ready, deleted, open, identityReady, unsupported bool
	var stream, version, path, encryption sql.NullString
	var snapshot, schemaVersion, nextCatalogID, nextFileID sql.NullInt64
	var snapshotTime sql.NullTime
	var probe hostedQueryMirrorProbe
	fields := []any{&i, &ready, &deleted, &stream, &open, &identityReady,
		&snapshot, &snapshotTime, &schemaVersion, &nextCatalogID, &nextFileID, &probe.head.settings}
	if full {
		fields = append(fields, &version, &path, &encryption, &probe.shape, &unsupported)
	}
	if err := scan(fields...); err != nil {
		return 0, probe, err
	}
	project := projects[i]
	switch {
	case deleted:
		probe.err = errSharedNativeDeleted
	case !ready || !identityReady || !stream.Valid || stream.String == "" ||
		!snapshot.Valid || !snapshotTime.Valid || !schemaVersion.Valid || !nextCatalogID.Valid || !nextFileID.Valid ||
		snapshot.Int64 < 0 || probe.head.settings == "":
		probe.err = ErrHostedProjectNotReady
	case !open:
		probe.err = ErrProjectWriteSealed
	case full && (unsupported || version.String != "1.1" || path.String != m.basePath(project) || encryption.String != strconv.FormatBool(m.encrypted)):
		probe.err = errHostedQueryCatalog
	default:
		probe.basePath = path.String
		probe.head.scope = HostedProjectScope{
			Key:       ProjectWriteKey{SourceID: m.source, ProjectID: project},
			CatalogID: SharedNativeCatalogID(m.source, project), StreamID: stream.String,
		}
		probe.head.snapshot = snapshot.Int64
		probe.head.witness = directSnapshot{id: snapshot.Int64, time: snapshotTime.Time.UTC(), schemaVersion: schemaVersion.Int64,
			nextCatalogID: nextCatalogID.Int64, nextFileID: nextFileID.Int64}
	}
	return i, probe, nil
}

func (m *hostedQueryMirror) readProject(ctx context.Context, project string, previous *hostedQueryMetadata) (*hostedQueryMetadata, error) {
	conn, err := m.db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	var metadata *hostedQueryMetadata
	err = conn.Raw(func(raw any) error {
		pg, ok := raw.(*stdlib.Conn)
		if !ok {
			return errHostedQueryCatalog
		}
		tx, err := pg.Conn().BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
		if err != nil {
			return err
		}
		defer tx.Rollback(ctx)
		projects := []string{project}
		query, args := m.headSQL(projects, true)
		_, probe, err := m.scanProbe(tx.QueryRow(ctx, query, args...).Scan, projects, true)
		if err != nil {
			return err
		}
		if probe.err != nil {
			return probe.err
		}
		if previous != nil && previous.head == probe.head && previous.shape == probe.shape {
			metadata = previous
			return tx.Commit(ctx)
		}
		metadata, err = m.withBuilder(ctx, func() (*hostedQueryMetadata, error) {
			return m.readCatalog(ctx, tx, probe, previous)
		})
		if err != nil {
			return err
		}
		return tx.Commit(ctx)
	})
	if err != nil {
		if metadata != nil && metadata != previous {
			if previous != nil && metadata.path == previous.path {
				return nil, errors.Join(errHostedQueryMirrorWrite, err)
			}
			metadata.remove()
		}
		var pg *pgconn.PgError
		if errors.Is(err, pgx.ErrNoRows) || errors.As(err, &pg) && pg.Code == "42P01" {
			return nil, ErrHostedProjectNotReady
		}
		return nil, err
	}
	return metadata, nil
}

func (m *hostedQueryMirror) readCatalog(ctx context.Context, remote pgx.Tx, probe hostedQueryMirrorProbe, previous *hostedQueryMetadata) (*hostedQueryMetadata, error) {
	if !canUpdateHostedMirrorInPlace(previous, probe) {
		previous = nil
	}
	metadata, err := m.copyCatalog(ctx, remote, probe, previous)
	if previous != nil && errors.Is(err, errHostedQueryMirrorRebuild) {
		return m.copyCatalog(ctx, remote, probe, nil)
	}
	return metadata, err
}

func (m *hostedQueryMirror) copyCatalog(ctx context.Context, remote pgx.Tx, probe hostedQueryMirrorProbe, previous *hostedQueryMetadata) (*hostedQueryMetadata, error) {
	incremental := previous != nil &&
		previous.head.witness.schemaVersion == probe.head.witness.schemaVersion &&
		previous.head.witness.nextCatalogID == probe.head.witness.nextCatalogID
	metadata := &hostedQueryMetadata{
		head: probe.head, shape: probe.shape, basePath: probe.basePath, relativePaths: true,
	}
	if incremental {
		metadata.relativePaths = previous.relativePaths
	}
	err := m.build(ctx, metadata, previous, func(local *sql.Conn, tx *sql.Tx) error {
		qualified := strings.NewReplacer("meta.", SharedNativeSchema(probe.head.scope.CatalogID)+".")
		tables := hostedQueryMetadataTables
		var batch pgx.Batch
		if incremental {
			tables = hostedQueryMutableMetadata
			idLists, err := hostedQueryMirrorIDs(ctx, tx)
			if err != nil {
				return err
			}
			batch.Queue(qualified.Replace(`SELECT old.id FROM unnest($1::bigint[]) AS old(id)
WHERE NOT EXISTS(SELECT 1 FROM meta.ducklake_data_file d WHERE d.data_file_id=old.id AND `+hostedQueryVisibleFiles+`)`), idLists[0])
			batch.Queue(qualified.Replace(`SELECT old.id FROM unnest($1::bigint[]) AS old(id)
WHERE NOT EXISTS(SELECT 1 FROM meta.ducklake_delete_file r WHERE r.delete_file_id=old.id AND r.end_snapshot IS NULL AND `+hostedQueryFileExists+`)`), idLists[1])
		}
		for _, table := range tables {
			if incremental && hostedQueryDeferredMetadata(table.name) {
				continue
			}
			statement := "SELECT r.* FROM meta.ducklake_" + table.name + " r" + table.filter
			if incremental {
				if column := hostedQueryMirrorDeltaColumn(table.name); column != "" {
					statement += " AND r." + column + ">=$1"
					batch.Queue(qualified.Replace(statement), previous.head.witness.nextFileID)
					continue
				}
			}
			batch.Queue(qualified.Replace(statement))
		}
		batchCtx, cancel := context.WithCancel(ctx)
		results := remote.SendBatch(batchCtx, &batch)
		defer func() {
			cancel()
			_ = results.Close()
		}()
		var retiredData, retiredDeletes []int64
		if incremental {
			var err error
			retiredData, err = readHostedQueryMirrorIDs(results)
			if err != nil {
				return err
			}
			retiredDeletes, err = readHostedQueryMirrorIDs(results)
			if err != nil {
				return err
			}
		}
		var budget hostedQueryMetadataBudget
		for _, table := range tables {
			if incremental && hostedQueryDeferredMetadata(table.name) {
				continue
			}
			rows, err := results.Query()
			if err != nil {
				return err
			}
			appendTo := incremental && hostedQueryMirrorDeltaColumn(table.name) != ""
			err = metadata.copyMirrorTable(ctx, local, tx, "ducklake_"+table.name, rows, appendTo, &budget)
			if err != nil {
				cancel()
			}
			rows.Close()
			if err != nil {
				return fmt.Errorf("copy hosted query metadata %s: %w", table.name, err)
			}
		}
		if err := results.Close(); err != nil {
			return err
		}
		if !incremental {
			if previous != nil && previous.nextFileID > previous.head.witness.nextFileID {
				var blocked bool
				err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM query_metadata.main.ducklake_column_mapping
WHERE mapping_id >= $1 AND mapping_id < $2)`, previous.head.witness.nextFileID, previous.nextFileID).Scan(&blocked)
				if err != nil {
					return err
				}
				if blocked {
					return errHostedQueryMirrorRebuild
				}
			}
			return nil
		}
		changedTables, err := hostedQueryTouchedTables(ctx, tx, previous.head.witness.nextFileID, retiredData, retiredDeletes)
		if err != nil {
			return err
		}
		if err := retireHostedQueryMirrorFiles(ctx, tx, retiredData, retiredDeletes); err != nil {
			return err
		}
		return metadata.copyDeferredMetadata(ctx, remote, local, tx, qualified, previous.nextFileID, changedTables, &budget)
	})
	if err != nil {
		return nil, err
	}
	return metadata, nil
}

func hostedQueryDeferredMetadata(table string) bool {
	switch table {
	case "table_stats", "table_column_stats", "column_mapping", "name_mapping":
		return true
	default:
		return false
	}
}

func hostedQueryTouchedTables(ctx context.Context, tx *sql.Tx, newFileID int64, retiredData, retiredDeletes []int64) ([]int64, error) {
	fileFilter := func(name string, retired []int64) string {
		id := name + "_file_id"
		filter := id + " >= $1"
		if len(retired) != 0 {
			filter += " OR " + id + " IN " + hostedQueryMirrorIDSet(retired)
		}
		return "SELECT table_id FROM query_metadata.main.ducklake_" + name + "_file WHERE " + filter
	}
	return queryHostedQueryMirrorIDs(ctx, tx, fileFilter("data", retiredData)+" UNION "+fileFilter("delete", retiredDeletes), newFileID)
}

func (metadata *hostedQueryMetadata) copyDeferredMetadata(ctx context.Context, remote pgx.Tx, local *sql.Conn, tx *sql.Tx, qualified *strings.Replacer, engineFileID int64, changedTables []int64, budget *hostedQueryMetadataBudget) error {
	mappings, err := queryHostedQueryMirrorIDs(ctx, tx, `SELECT DISTINCT d.mapping_id
FROM query_metadata.main.ducklake_data_file d
LEFT JOIN query_metadata.main.ducklake_column_mapping m USING(mapping_id)
WHERE d.mapping_id IS NOT NULL AND m.mapping_id IS NULL ORDER BY d.mapping_id`)
	if err != nil {
		return err
	}
	// DuckLake also uses the file allocator as a lower bound for mappings.
	// An attachment cannot load a newly referenced mapping below that bound.
	if len(mappings) != 0 && mappings[0] < engineFileID {
		return errHostedQueryMirrorRebuild
	}
	var batch pgx.Batch
	var names []string
	if len(changedTables) > 0 {
		for _, name := range []string{"table_stats", "table_column_stats"} {
			table := "ducklake_" + name
			if _, err := tx.ExecContext(ctx, "DELETE FROM query_metadata.main."+table+" WHERE table_id IN "+hostedQueryMirrorIDSet(changedTables)); err != nil {
				return err
			}
			batch.Queue(qualified.Replace("SELECT r.* FROM meta."+table+" r WHERE r.table_id=ANY($1::bigint[])"), changedTables)
			names = append(names, table)
		}
	}
	if len(mappings) > 0 {
		for _, name := range []string{"column_mapping", "name_mapping"} {
			table := "ducklake_" + name
			batch.Queue(qualified.Replace("SELECT r.* FROM meta."+table+" r WHERE r.mapping_id=ANY($1::bigint[])"), mappings)
			names = append(names, table)
		}
	}
	if len(names) == 0 {
		return nil
	}
	batchCtx, cancel := context.WithCancel(ctx)
	results := remote.SendBatch(batchCtx, &batch)
	defer func() {
		cancel()
		_ = results.Close()
	}()
	for _, table := range names {
		rows, err := results.Query()
		if err != nil {
			return err
		}
		err = metadata.copyMirrorTable(ctx, local, tx, table, rows, true, budget)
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

func queryHostedQueryMirrorIDs(ctx context.Context, tx *sql.Tx, query string, args ...any) ([]int64, error) {
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

func canUpdateHostedMirrorInPlace(previous *hostedQueryMetadata, probe hostedQueryMirrorProbe) bool {
	if previous == nil || previous.shape != probe.shape || previous.basePath != probe.basePath {
		return false
	}
	old, next := previous.head, probe.head
	return old.scope == next.scope && old.settings == next.settings && old.snapshot < next.snapshot &&
		old.witness.schemaVersion <= next.witness.schemaVersion && old.witness.nextCatalogID <= next.witness.nextCatalogID &&
		old.witness.nextFileID <= next.witness.nextFileID && !next.witness.time.Before(old.witness.time)
}

func hostedQueryMirrorDeltaColumn(table string) string {
	switch table {
	case "data_file", "file_column_stats", "file_variant_stats", "file_partition_value":
		return "data_file_id"
	case "delete_file":
		return "delete_file_id"
	default:
		return ""
	}
}

func hostedQueryMirrorIDs(ctx context.Context, tx *sql.Tx) ([2][]int64, error) {
	var result [2][]int64
	for i, table := range []string{"data", "delete"} {
		var err error
		result[i], err = queryHostedQueryMirrorIDs(ctx, tx, "SELECT "+table+"_file_id FROM query_metadata.main.ducklake_"+table+"_file")
		if err != nil {
			return result, err
		}
	}
	return result, nil
}

func readHostedQueryMirrorIDs(results pgx.BatchResults) ([]int64, error) {
	rows, err := results.Query()
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[int64])
}

func (m *hostedQueryMetadata) copyMirrorTable(ctx context.Context, local *sql.Conn, tx *sql.Tx, table string, rows pgx.Rows, appendTo bool, budget *hostedQueryMetadataBudget) error {
	fields := rows.FieldDescriptions()
	columns := make([]string, len(fields))
	pathColumn := slices.IndexFunc(fields, func(f pgconn.FieldDescription) bool { return f.Name == "path_is_relative" })
	fileColumn := slices.IndexFunc(fields, func(f pgconn.FieldDescription) bool { return f.Name == "path" })
	directory := table == "ducklake_schema" || table == "ducklake_table"
	for i, field := range fields {
		typ, ok := hostedQueryMetadataType(field.DataTypeOID)
		if !ok {
			return errHostedQueryCatalog
		}
		columns[i] = pgx.Identifier{field.Name}.Sanitize() + " " + typ
	}
	if !appendTo {
		if _, err := tx.ExecContext(ctx, "CREATE OR REPLACE TABLE query_metadata.main."+table+" ("+strings.Join(columns, ",")+")"); err != nil {
			return err
		}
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
		return errors.Join(m.appendMirrorRows(rows, appender, fileColumn, pathColumn, directory, budget), appender.CloseWithCancel(ctx))
	})
}

func (m *hostedQueryMetadata) appendMirrorRows(rows pgx.Rows, appender *duckdb.Appender, fileColumn, pathColumn int, directory bool, budget *hostedQueryMetadataBudget) error {
	values := make([]driver.Value, len(rows.FieldDescriptions()))
	for rows.Next() {
		if !budget.add(rows.RawValues()) {
			return errHostedQueryCatalog
		}
		row, err := rows.Values()
		if err != nil {
			return err
		}
		// A null schema or table path inherits its parent's path.
		if fileColumn >= 0 && pathColumn >= 0 && (row[fileColumn] != nil || !directory) {
			value, valueOK := row[fileColumn].(string)
			relative, relativeOK := row[pathColumn].(bool)
			if !valueOK || !relativeOK || !validHostedQueryMirrorPath(m.basePath, value, relative, directory) {
				return errHostedQueryCatalog
			}
			m.relativePaths = m.relativePaths && relative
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
