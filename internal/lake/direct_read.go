package lake

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
)

func (c *directCatalog) read(ctx context.Context, table string, selectColumns []string, visit func(directReadRow) error) error {
	return c.readRows(ctx, table, selectColumns, nil, visit)
}

func (c *directCatalog) readMatching(ctx context.Context, table, column string, matches map[string]bool, visit func(directReadRow) error) error {
	if len(matches) == 0 {
		return nil
	}
	keys := make([]string, 0, len(matches))
	for key := range matches {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return c.readRows(ctx, table, []string{column}, keys, func(row directReadRow) error {
		value, ok := row.Values[0].(string)
		if !ok {
			return errors.New("direct live writer lookup key is not a string")
		}
		if _, found := matches[value]; !found {
			return nil
		}
		return visit(row)
	})
}

func (c *directCatalog) readRows(ctx context.Context, name string, selectColumns []string, keys []string, visit func(directReadRow) error) error {
	return c.readFilteredRows(ctx, name, selectColumns, directReadFilter{keys: keys, after: -1}, visit)
}

func (c *directCatalog) readRowsSince(ctx context.Context, name string, selectColumns []string, keys []string, after int64, visit func(directReadRow) error) error {
	return c.readFilteredRows(ctx, name, selectColumns, directReadFilter{keys: keys, after: after}, visit)
}

func (c *directCatalog) readInt64Matching(ctx context.Context, name string, selectColumns []string, key int64, visit func(directReadRow) error) error {
	return c.readFilteredRows(ctx, name, selectColumns, directReadFilter{integer: &key, after: -1}, func(row directReadRow) error {
		if row.Values[0] == key {
			return visit(row)
		}
		return nil
	})
}

type directReadFilter struct {
	keys    []string
	integer *int64
	after   int64
}

func (c *directCatalog) readFilteredRows(ctx context.Context, name string, selectColumns []string, filter directReadFilter, visit func(directReadRow) error) error {
	table := c.tables[name]
	if table == nil || len(selectColumns) == 0 {
		return fmt.Errorf("direct live writer cannot read table %q", name)
	}
	cols := make([]directColumn, len(selectColumns))
	for i, name := range selectColumns {
		at := slices.IndexFunc(table.columns, func(col directColumn) bool { return col.name == name })
		if at == -1 {
			return fmt.Errorf("direct live writer cannot read column %s.%s", table.name, name)
		}
		cols[i] = table.columns[at]
	}
	var statCol any
	if len(filter.keys) > 0 || filter.integer != nil {
		statCol = cols[0].id
	}
	files, err := c.visibleFiles(ctx, table, statCol, filter)
	if err != nil {
		return err
	}
	for _, f := range files {
		deleted, _, err := c.deletedPositions(ctx, f)
		if err != nil {
			return err
		}
		fields, visitRow := cols, visit
		if f.partialMax.Valid && f.begin <= filter.after {
			fields = append(slices.Clone(cols), directDeleteSnapshotColumn)
			visitRow = func(row directReadRow) error {
				snapshot, ok := row.Values[len(cols)].(int64)
				if !ok || snapshot < f.begin || snapshot > f.partialMax.Int64 {
					return directUnsupported(directFallbackParquet, "partial data file contains an invalid row snapshot")
				}
				if snapshot <= filter.after {
					return nil
				}
				row.Values = row.Values[:len(cols)]
				return visit(row)
			}
		}
		if err := c.scanParquet(ctx, f, fields, deleted, visitRow); err != nil {
			return fmt.Errorf("scan DuckLake %s file %d: %w", table.name, f.id, err)
		}
	}
	return nil
}

func (c *directCatalog) visibleFiles(ctx context.Context, table *directTable, statCol any, filter directReadFilter) ([]directFile, error) {
	rows, err := c.query(ctx, c.sql(`
SELECT d.data_file_id,d.path,d.path_is_relative,d.record_count,d.file_size_bytes,d.begin_snapshot,
       d.file_format,d.encryption_key,d.mapping_id,d.partial_max,s.min_value,s.max_value,
       coalesce(s.min_is_exact,false),coalesce(s.max_is_exact,false),
       df.delete_file_id,df.path,df.path_is_relative,df.delete_count,df.file_size_bytes,df.format,df.encryption_key,df.begin_snapshot
FROM meta.ducklake_data_file d
LEFT JOIN meta.ducklake_file_column_stats s ON s.data_file_id=d.data_file_id AND s.table_id=d.table_id AND s.column_id=$3::bigint
LEFT JOIN meta.ducklake_delete_file df ON df.table_id=d.table_id AND df.data_file_id=d.data_file_id
  AND df.begin_snapshot<=$2 AND (df.end_snapshot IS NULL OR df.end_snapshot>$2)
WHERE d.table_id=$1 AND d.begin_snapshot<=$2 AND (d.end_snapshot IS NULL OR d.end_snapshot>$2)
  AND (d.begin_snapshot>$4 OR d.partial_max>$4)
ORDER BY d.data_file_id,df.delete_file_id`), table.id, c.snapshot.id, statCol, filter.after)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var files []directFile
	for rows.Next() {
		f := directFile{table: table}
		var relative, minExact, maxExact bool
		var format string
		var key, minBound, maxBound sql.NullString
		var mapping, partial sql.NullInt64
		var deleteID, deleteCount, deleteSize, deleteBegin sql.NullInt64
		var deletePath, deleteFormat, deleteKey sql.NullString
		var deleteRelative sql.NullBool
		if err := rows.Scan(&f.id, &f.path, &relative, &f.rows, &f.size, &f.begin, &format, &key, &mapping, &partial,
			&minBound, &maxBound, &minExact, &maxExact, &deleteID, &deletePath, &deleteRelative, &deleteCount, &deleteSize,
			&deleteFormat, &deleteKey, &deleteBegin); err != nil {
			return nil, err
		}
		if format != "parquet" || key.Valid || mapping.Valid {
			return nil, directUnsupported(directFallbackParquet, fmt.Sprintf("%s data file %d has an unsupported format, key or mapping", table.name, f.id))
		}
		// Native compaction can retain row-version IDs in one Parquet file.
		// Every row is visible once the pinned snapshot reaches that maximum.
		if partial.Valid && partial.Int64 > c.snapshot.id {
			return nil, directUnsupported(directFallbackParquet, fmt.Sprintf("%s data file %d contains rows beyond the pinned snapshot", table.name, f.id))
		}
		f.schemaSnapshot = f.begin
		f.partialMax = partial
		if partial.Valid {
			f.schemaSnapshot = max(f.begin, partial.Int64)
		}
		if minBound.Valid && maxBound.Valid && minExact && maxExact && filter.excludes(minBound.String, maxBound.String) {
			continue
		}
		if len(files) == 0 || files[len(files)-1].id != f.id {
			f.uri, err = c.objectURI(table.path, f.path, relative)
			if err != nil {
				return nil, err
			}
			files = append(files, f)
		}
		if deleteID.Valid {
			if deleteFormat.String != "parquet" || deleteKey.Valid ||
				!deletePath.Valid || !deleteRelative.Valid || !deleteSize.Valid || !deleteCount.Valid || !deleteBegin.Valid {
				return nil, directUnsupported(directFallbackParquet, fmt.Sprintf("delete file %d has an unsupported format or key", deleteID.Int64))
			}
			uri, err := c.objectURI(table.path, deletePath.String, deleteRelative.Bool)
			if err != nil {
				return nil, err
			}
			i := len(files) - 1
			files[i].deletes = append(files[i].deletes, directFile{
				id: deleteID.Int64, table: table, uri: uri, rows: deleteCount.Int64, size: deleteSize.Int64, begin: deleteBegin.Int64,
			})
		}
	}
	return files, rows.Err()
}

func (f directReadFilter) excludes(minimum, maximum string) bool {
	if f.integer != nil {
		min, minErr := strconv.ParseInt(minimum, 10, 64)
		max, maxErr := strconv.ParseInt(maximum, 10, 64)
		return minErr == nil && maxErr == nil && min <= max && (*f.integer < min || *f.integer > max)
	}
	if len(f.keys) == 0 || minimum > maximum {
		return false
	}
	index, _ := slices.BinarySearch(f.keys, minimum)
	return index == len(f.keys) || f.keys[index] > maximum
}

// DuckLake uses the same IDs for its file and ordinal virtual columns.
var directDeleteColumns = []directColumn{
	{id: 2147483646, name: "file_path", kind: "varchar"},
	{id: 2147483645, name: "pos", kind: "int64"},
}

var directDeleteSnapshotColumn = directColumn{
	id: 2147483539, name: "_ducklake_internal_snapshot_id", kind: "int64", nullable: true,
}

func (c *directCatalog) deletedPositions(ctx context.Context, target directFile) (map[int64]int64, []directFile, error) {
	if len(target.deletes) == 0 {
		return nil, nil, nil
	}
	deleted := map[int64]int64{}
	fields := append(slices.Clone(directDeleteColumns), directDeleteSnapshotColumn)
	for _, f := range target.deletes {
		err := c.scanParquet(ctx, f, fields, nil, func(row directReadRow) error {
			filePath, pathOK := row.Values[0].(string)
			pos, posOK := row.Values[1].(int64)
			if !pathOK || filePath != target.uri || !posOK || pos < 0 || pos >= target.rows {
				return errors.New("direct live writer encountered an invalid delete position")
			}
			snapshot := f.begin
			if stored, ok := row.Values[2].(int64); ok {
				snapshot = stored
			}
			if snapshot < f.begin || snapshot > c.snapshot.id {
				return fmt.Errorf("%w: delete position has an unsupported snapshot", ErrDirectLiveUnsupported)
			}
			if earlier, found := deleted[pos]; !found || snapshot < earlier {
				deleted[pos] = snapshot
			}
			return nil
		})
		if err != nil {
			return nil, nil, err
		}
	}
	return deleted, target.deletes, nil
}

func (c *directCatalog) stageDeletes(ctx context.Context, target directFile, positions []int64) (directDelete, error) {
	if target.table == nil || target.uri == "" || len(positions) == 0 || c.snapshot.id == math.MaxInt64 {
		return directDelete{}, errors.New("direct live writer requires a committed file and delete positions")
	}
	deleted, refs, err := c.deletedPositions(ctx, target)
	if err != nil {
		return directDelete{}, err
	}
	if deleted == nil {
		deleted = make(map[int64]int64, len(positions))
	}
	nextSnapshot := c.snapshot.id + 1
	for _, pos := range positions {
		if _, found := deleted[pos]; pos < 0 || pos >= target.rows || found {
			return directDelete{}, errors.New("direct live writer cannot delete a missing Parquet row")
		}
		deleted[pos] = nextSnapshot
	}
	d := directDelete{target: target, replaces: refs}
	if int64(len(deleted)) == target.rows {
		d.wholeFile = true
		return d, nil
	}
	ordered := make([]int64, 0, len(deleted))
	for pos := range deleted {
		ordered = append(ordered, pos)
	}
	slices.Sort(ordered)
	rows := make([][]any, len(ordered))
	columns := directDeleteColumns
	if len(refs) != 0 {
		columns = append(slices.Clone(columns), directDeleteSnapshotColumn)
		columns[len(columns)-1].nullable = false
	}
	begin := nextSnapshot
	for i, pos := range ordered {
		rows[i] = []any{target.uri, pos}
		if len(refs) != 0 {
			begin = min(begin, deleted[pos])
			rows[i] = append(rows[i], deleted[pos])
		}
	}
	d.file, err = c.stageParquet(ctx, target.table, columns, rows, nil, true)
	d.file.begin = begin
	return d, err
}
