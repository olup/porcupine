package lake

import (
	"context"
	"crypto/rand"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	duckdb "github.com/duckdb/duckdb-go/v2"
)

const hostedQueryMirrorMaxImageBytes = 32 << 20

func (metadata *hostedQueryMetadata) files() [3]string {
	return [3]string{metadata.path, metadata.path + ".wal", metadata.path + ".checkpoint.wal"}
}

func (metadata *hostedQueryMetadata) remove() {
	for _, path := range metadata.files() {
		_ = os.Remove(path)
	}
}

var errHostedQueryMirrorWrite = errors.New("hosted query metadata update could not be published")
var errHostedQueryMirrorRebuild = errors.New("hosted query metadata requires a new attachment")

func (m *hostedQueryMirror) build(ctx context.Context, metadata, previous *hostedQueryMetadata, mutate func(*sql.Conn, *sql.Tx) error) (err error) {
	var db *sql.DB
	if previous == nil {
		metadata.path = filepath.Join(m.dir, metadata.head.scope.CatalogID+"-"+rand.Text()+".duckdb")
		metadata.key = m.key
		metadata.nextFileID = metadata.head.witness.nextFileID
		defer func() {
			if err != nil {
				metadata.remove()
			}
		}()
	} else {
		if err := m.waitForReaders(ctx, previous); err != nil {
			return err
		}
		previous.access.Lock()
		defer previous.access.Unlock()
		if previous.nextFileID == math.MaxInt64 {
			return errHostedQueryMirrorRebuild
		}
		metadata.path, metadata.key = previous.path, previous.key
		// DuckLake caches table statistics by the file allocator. Advancing
		// the local watermark also invalidates stats after an allocator-free
		// retirement. Keep the authoritative allocator in the Go witness.
		metadata.nextFileID = max(previous.nextFileID+1, metadata.head.witness.nextFileID)
		db = previous.db
	}
	if db == nil {
		const dsn = "?threads=1&async_threads=0&memory_limit=64MiB"
		if metadata.key != "" {
			db, err = openDuckDB(ctx, dsn, "httpfs")
		} else {
			db, err = sql.Open("duckdb", dsn)
		}
		if err != nil {
			return err
		}
		defer db.Close()
		db.SetMaxOpenConns(1)
		if metadata.key != "" {
			if _, err := db.ExecContext(ctx, "LOAD httpfs"); err != nil {
				return errHostedQueryCatalog
			}
		}
		if err := attachHostedQueryMetadata(ctx, db, metadata, previous == nil); err != nil {
			return err
		}
	}
	local, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer local.Close()
	tx, err := local.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		if rollbackErr := tx.Rollback(); rollbackErr != nil && !errors.Is(rollbackErr, sql.ErrTxDone) {
			err = errors.Join(errHostedQueryMirrorWrite, err, rollbackErr)
		}
	}()
	if err := mutate(local, tx); err != nil {
		return err
	}
	if previous != nil && previous.relativePaths != metadata.relativePaths {
		return errHostedQueryMirrorRebuild
	}
	if previous != nil {
		if _, err := tx.ExecContext(ctx, "UPDATE query_metadata.main.ducklake_snapshot SET next_file_id=$1", metadata.nextFileID); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return errors.Join(errHostedQueryMirrorWrite, err)
	}
	err = m.measure(ctx, local, metadata)
	if err != nil {
		return errors.Join(errHostedQueryMirrorWrite, err)
	}
	return nil
}

func attachHostedQueryMetadata(ctx context.Context, db *sql.DB, metadata *hostedQueryMetadata, create bool) error {
	attach := "ATTACH " + LakeLiteral(metadata.path) + " AS " + hostedQueryMetadataCatalog
	var options []string
	if create {
		options = append(options, "BLOCK_SIZE 16384")
	}
	if metadata.key != "" {
		options = append(options, "ENCRYPTION_KEY "+LakeLiteral(metadata.key))
	}
	if len(options) != 0 {
		attach += " (" + strings.Join(options, ", ") + ")"
	}
	if _, err := db.ExecContext(ctx, attach); err != nil {
		return errHostedQueryCatalog
	}
	return nil
}

func (m *hostedQueryMirror) measure(ctx context.Context, local *sql.Conn, metadata *hostedQueryMetadata) error {
	if _, err := local.ExecContext(ctx, "CHECKPOINT "+hostedQueryMetadataCatalog); err != nil {
		return err
	}
	metadata.sizes, _ = hostedQueryParquetSizes(ctx, local, metadata.head.snapshot)
	files := metadata.files()
	for _, path := range files[1:] {
		if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
			return errHostedQueryCatalog
		}
	}
	if err := os.Chmod(metadata.path, 0600); err != nil {
		return err
	}
	info, err := os.Stat(metadata.path)
	if err != nil {
		return err
	}
	metadata.bytes = info.Size()
	for name := range metadata.sizes {
		metadata.bytes += int64(len(name) + 32)
	}
	if metadata.bytes <= 0 || metadata.bytes > min(m.maxBytes, hostedQueryMirrorMaxImageBytes) {
		return errHostedQueryCatalog
	}
	return nil
}

func validHostedQueryMirrorPath(basePath, value string, relative, directory bool) bool {
	if !relative {
		var ok bool
		value, ok = strings.CutPrefix(value, strings.TrimSuffix(basePath, "/")+"/")
		if !ok {
			return false
		}
	}
	if directory {
		value = strings.TrimSuffix(value, "/")
		if value == "" {
			return true
		}
	}
	return safeHostedDeletionSuffix(value)
}

func hostedQueryMirrorIDSet(ids []int64) string {
	var list strings.Builder
	for i, id := range ids {
		if i != 0 {
			list.WriteByte(',')
		}
		list.WriteString(strconv.FormatInt(id, 10))
	}
	return "(" + list.String() + ")"
}

func retireHostedQueryMirrorFiles(ctx context.Context, tx *sql.Tx, data, deletes []int64) error {
	if len(data) > 0 {
		ids := hostedQueryMirrorIDSet(data)
		for _, table := range []string{"delete_file", "file_column_stats", "file_variant_stats", "file_partition_value", "data_file"} {
			if _, err := tx.ExecContext(ctx, "DELETE FROM query_metadata.main.ducklake_"+table+" WHERE data_file_id IN "+ids); err != nil {
				return err
			}
		}
		for _, table := range []string{"column_mapping", "name_mapping"} {
			_, err := tx.ExecContext(ctx, "DELETE FROM query_metadata.main.ducklake_"+table+" m WHERE NOT EXISTS ("+
				"SELECT 1 FROM query_metadata.main.ducklake_data_file d WHERE d.mapping_id=m.mapping_id)")
			if err != nil {
				return err
			}
		}
	}
	if len(deletes) > 0 {
		_, err := tx.ExecContext(ctx, "DELETE FROM query_metadata.main.ducklake_delete_file WHERE delete_file_id IN "+hostedQueryMirrorIDSet(deletes))
		return err
	}
	return nil
}

func (m *hostedQueryMirror) applyDeltas(ctx context.Context, previous *hostedQueryMetadata, deltas []hostedQueryDelta) (*hostedQueryMetadata, error) {
	if previous == nil {
		return nil, errHostedQueryMirrorStale
	}
	head := previous.head
	var applied []hostedQueryDelta
	for _, delta := range deltas {
		if hostedQueryHeadCoversDelta(head, delta) {
			continue
		}
		if !canApplyHostedQueryDelta(head, delta) {
			return nil, errHostedQueryMirrorStale
		}
		head.snapshot = delta.to.id
		head.witness = delta.to
		head.witness.time = head.witness.time.UTC()
		applied = append(applied, delta)
	}
	if len(applied) == 0 {
		return previous, nil
	}
	metadata := &hostedQueryMetadata{head: head, shape: previous.shape, basePath: previous.basePath, relativePaths: previous.relativePaths}
	err := m.build(ctx, metadata, previous, func(local *sql.Conn, tx *sql.Tx) error {
		for _, delta := range applied {
			if err := applyHostedQueryMirrorDelta(ctx, local, tx, delta); err != nil {
				return err
			}
		}
		if _, err := tx.ExecContext(ctx, "DELETE FROM query_metadata.main.ducklake_snapshot"); err != nil {
			return err
		}
		snapshot := head.witness
		_, err := tx.ExecContext(ctx, `INSERT INTO query_metadata.main.ducklake_snapshot
(snapshot_id,snapshot_time,schema_version,next_catalog_id,next_file_id) VALUES($1,$2,$3,$4,$5)`,
			snapshot.id, snapshot.time, snapshot.schemaVersion, snapshot.nextCatalogID, snapshot.nextFileID)
		return err
	})
	if err != nil {
		return nil, err
	}
	return metadata, nil
}

func hostedQueryHeadCoversDelta(head hostedQueryHead, delta hostedQueryDelta) bool {
	return head.scope == delta.scope &&
		(sameHostedQueryMirrorSnapshot(head.witness, delta.to) ||
			head.snapshot > delta.to.id && !head.witness.time.Before(delta.to.time))
}

func canApplyHostedQueryDelta(head hostedQueryHead, delta hostedQueryDelta) bool {
	return head.scope == delta.scope && sameHostedQueryMirrorSnapshot(head.witness, delta.from) &&
		delta.to.id == delta.from.id+1 && delta.to.schemaVersion == delta.from.schemaVersion &&
		delta.to.nextCatalogID == delta.from.nextCatalogID && delta.to.nextFileID >= delta.from.nextFileID &&
		!delta.to.time.Before(delta.from.time)
}

func sameHostedQueryMirrorSnapshot(a, b directSnapshot) bool {
	return a.id == b.id && a.schemaVersion == b.schemaVersion &&
		a.nextCatalogID == b.nextCatalogID && a.nextFileID == b.nextFileID && a.time.Equal(b.time)
}

type hostedQueryMirrorTableChange struct {
	addedRows, addedBytes, removedRows, removedBytes int64
	nextRowID                                        int64
	exists                                           bool
}

type hostedQueryMirrorAppend struct {
	table   string
	columns []string
	rows    [][]driver.Value
}

func (a *hostedQueryMirrorAppend) write(ctx context.Context, local *sql.Conn) error {
	if len(a.rows) == 0 {
		return nil
	}
	return local.Raw(func(raw any) error {
		conn, ok := raw.(driver.Conn)
		if !ok {
			return errHostedQueryCatalog
		}
		appender, err := duckdb.NewAppenderWithColumns(conn, hostedQueryMetadataCatalog, "main", "ducklake_"+a.table, a.columns)
		if err != nil {
			return err
		}
		for _, row := range a.rows {
			if err := appender.AppendRow(row...); err != nil {
				return errors.Join(err, appender.CloseWithCancel(ctx))
			}
		}
		return appender.CloseWithCancel(ctx)
	})
}

func applyHostedQueryMirrorDelta(ctx context.Context, local *sql.Conn, tx *sql.Tx, delta hostedQueryDelta) error {
	var files []directFileMetadata
	var stats []directGlobalColumnStats
	var deletes []directDeleteMetadata
	if delta.files != "" {
		if err := json.Unmarshal([]byte(delta.files), &files); err != nil {
			return err
		}
	}
	if delta.columnStats != "" {
		if err := json.Unmarshal([]byte(delta.columnStats), &stats); err != nil {
			return err
		}
	}
	if delta.deleteFiles != "" {
		if err := json.Unmarshal([]byte(delta.deleteFiles), &deletes); err != nil {
			return err
		}
	}
	changes := make(map[int64]*hostedQueryMirrorTableChange)
	for _, f := range files {
		changes[f.TableID] = &hostedQueryMirrorTableChange{}
	}
	if len(delta.retiredDataIDs) > 0 {
		rows, err := tx.QueryContext(ctx, `SELECT table_id,count(*),sum(record_count)::BIGINT,sum(file_size_bytes)::BIGINT
FROM query_metadata.main.ducklake_data_file WHERE data_file_id IN `+hostedQueryMirrorIDSet(delta.retiredDataIDs)+" GROUP BY table_id")
		if err != nil {
			return err
		}
		var retired int
		for rows.Next() {
			var table int64
			var count int
			change := &hostedQueryMirrorTableChange{}
			if err := rows.Scan(&table, &count, &change.removedRows, &change.removedBytes); err != nil {
				_ = rows.Close()
				return err
			}
			changes[table] = change
			retired += count
		}
		if err := rows.Err(); err != nil {
			return err
		}
		if retired != len(delta.retiredDataIDs) {
			return errHostedQueryMirrorStale
		}
	}
	if err := retireHostedQueryMirrorFiles(ctx, tx, delta.retiredDataIDs, delta.retiredDeleteIDs); err != nil {
		return err
	}
	if !delta.compaction {
		for table, change := range changes {
			err := tx.QueryRowContext(ctx, "SELECT next_row_id FROM query_metadata.main.ducklake_table_stats WHERE table_id=$1", table).Scan(&change.nextRowID)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			change.exists = err == nil
		}
	}
	if err := appendHostedQueryMirrorFiles(ctx, local, delta, files, deletes, changes); err != nil {
		return err
	}
	for table, change := range changes {
		if err := updateHostedQueryMirrorTableStats(ctx, tx, delta.compaction, table, change); err != nil {
			return err
		}
	}
	return applyHostedQueryMirrorColumnStats(ctx, local, tx, stats)
}

func appendHostedQueryMirrorFiles(ctx context.Context, local *sql.Conn, delta hostedQueryDelta, files []directFileMetadata, deletes []directDeleteMetadata, changes map[int64]*hostedQueryMirrorTableChange) error {
	data := hostedQueryMirrorAppend{table: "data_file", columns: []string{
		"data_file_id", "table_id", "begin_snapshot", "path", "path_is_relative", "file_format", "record_count",
		"file_size_bytes", "footer_size", "row_id_start", "partition_id", "row_group_count", "partial_max",
	}}
	columns := hostedQueryMirrorAppend{table: "file_column_stats", columns: []string{
		"data_file_id", "table_id", "column_id", "column_size_bytes", "value_count", "null_count", "min_value", "max_value",
		"min_is_exact", "max_is_exact",
	}}
	partitions := hostedQueryMirrorAppend{table: "file_partition_value", columns: []string{
		"data_file_id", "table_id", "partition_key_index", "partition_value",
	}}
	for _, file := range files {
		if !validHostedQueryMirrorPath("", file.Path, true, false) {
			return errHostedQueryCatalog
		}
		change := changes[file.TableID]
		begin := delta.to.id
		var rowID driver.Value
		if delta.compaction {
			if file.Begin == nil {
				return errHostedQueryMirrorStale
			}
			begin, rowID = *file.Begin, hostedQueryMirrorValue(file.RowIDStart)
		} else {
			rowID = change.nextRowID + change.addedRows
		}
		change.addedRows += file.Rows
		change.addedBytes += file.Size
		data.rows = append(data.rows, []driver.Value{file.ID, file.TableID, begin, file.Path, true, "parquet", file.Rows,
			file.Size, file.Footer, rowID, hostedQueryMirrorValue(file.Partition), int64(file.Groups), hostedQueryMirrorValue(file.PartialMax)})
		for _, stat := range file.Stats {
			columns.rows = append(columns.rows, []driver.Value{file.ID, file.TableID, int64(stat.ID), stat.Size, stat.Values, stat.Nulls,
				hostedQueryMirrorValue(stat.Min), hostedQueryMirrorValue(stat.Max), hostedQueryMirrorExact(stat.Min), hostedQueryMirrorExact(stat.Max)})
		}
		for i, partition := range file.Partitions {
			partitions.rows = append(partitions.rows, []driver.Value{file.ID, file.TableID, int64(i), partition})
		}
	}
	positions := hostedQueryMirrorAppend{table: "delete_file", columns: []string{
		"delete_file_id", "table_id", "begin_snapshot", "data_file_id", "path", "path_is_relative", "format", "delete_count",
		"file_size_bytes", "footer_size", "row_group_count", "partial_max",
	}}
	for _, file := range deletes {
		if !validHostedQueryMirrorPath("", file.Path, true, false) {
			return errHostedQueryCatalog
		}
		positions.rows = append(positions.rows, []driver.Value{file.ID, file.TableID, file.Begin, file.DataFileID, file.Path, true,
			"parquet", file.Rows, file.Size, file.Footer, int64(file.Groups), hostedQueryMirrorValue(file.PartialMax)})
	}
	for _, rows := range []*hostedQueryMirrorAppend{&data, &columns, &partitions, &positions} {
		if err := rows.write(ctx, local); err != nil {
			return err
		}
	}
	return nil
}

func updateHostedQueryMirrorTableStats(ctx context.Context, tx *sql.Tx, compaction bool, table int64, change *hostedQueryMirrorTableChange) error {
	if compaction {
		_, err := tx.ExecContext(ctx, `UPDATE query_metadata.main.ducklake_table_stats SET file_size_bytes=(
 SELECT coalesce(sum(file_size_bytes),0) FROM query_metadata.main.ducklake_data_file WHERE table_id=$1
) WHERE table_id=$1`, table)
		return err
	}
	if change.exists {
		_, err := tx.ExecContext(ctx, `UPDATE query_metadata.main.ducklake_table_stats
SET record_count=record_count+$2,next_row_id=next_row_id+$3,file_size_bytes=file_size_bytes+$4 WHERE table_id=$1`,
			table, change.addedRows-change.removedRows, change.addedRows, change.addedBytes-change.removedBytes)
		return err
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO query_metadata.main.ducklake_table_stats
(table_id,record_count,next_row_id,file_size_bytes) VALUES($1,$2,$2,$3)`, table, change.addedRows, change.addedBytes)
	return err
}

func applyHostedQueryMirrorColumnStats(ctx context.Context, local *sql.Conn, tx *sql.Tx, stats []directGlobalColumnStats) error {
	columns := hostedQueryMirrorAppend{table: "table_column_stats", columns: []string{
		"table_id", "column_id", "contains_null", "min_value", "max_value", "min_is_exact", "max_is_exact",
	}}
	for _, stat := range stats {
		_, err := tx.ExecContext(ctx, "DELETE FROM query_metadata.main.ducklake_table_column_stats WHERE table_id=$1 AND column_id=$2", stat.TableID, int64(stat.ColumnID))
		if err != nil {
			return err
		}
		columns.rows = append(columns.rows, []driver.Value{stat.TableID, int64(stat.ColumnID),
			hostedQueryMirrorValue(stat.ContainsNull), hostedQueryMirrorValue(stat.Min), hostedQueryMirrorValue(stat.Max),
			hostedQueryMirrorValue(stat.MinExact), hostedQueryMirrorValue(stat.MaxExact)})
	}
	return columns.write(ctx, local)
}

func hostedQueryMirrorValue[T string | int64 | bool](value *T) driver.Value {
	if value == nil {
		return nil
	}
	return *value
}

func hostedQueryMirrorExact(value *string) driver.Value {
	if value == nil {
		return nil
	}
	return true
}
