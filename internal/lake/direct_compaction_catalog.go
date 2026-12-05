package lake

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"strconv"
	"strings"
)

type directCompactionInput struct {
	directFile
	pathRelative bool
	partitionID  sql.NullInt64
	rowIDStart   sql.NullInt64
	partialMax   sql.NullInt64
}

type directCompactionReplacement struct {
	inputs []directCompactionInput
	output directFile
}

type directCompactionInstall struct {
	catalog    *directCatalog
	outputs    []directFile
	objectKeys []string
	tables     map[int64]bool
	retired    map[int64]string
}

type directCompactionInputRow struct {
	ID           int64           `json:"id"`
	TableID      int64           `json:"table_id"`
	Path         string          `json:"path"`
	PathRelative bool            `json:"path_relative"`
	Rows         int64           `json:"rows"`
	Size         int64           `json:"size"`
	Footer       int64           `json:"footer"`
	Groups       int             `json:"groups"`
	Begin        int64           `json:"begin"`
	RowIDStart   *int64          `json:"row_id_start"`
	PartialMax   *int64          `json:"partial_max"`
	PartitionID  *int64          `json:"partition_id"`
	Format       string          `json:"format"`
	Encryption   *string         `json:"encryption"`
	Mapping      *int64          `json:"mapping"`
	Order        *int64          `json:"file_order"`
	Partition    json.RawMessage `json:"partition"`
	HasDeletes   bool            `json:"has_deletes"`
	Sorted       bool            `json:"sorted"`
}

// Compaction needs matching scope, layout and file metadata. Read them
// together so preparation uses one statement and never holds a transaction
// while waiting for object storage.
func (s *DuckLakeStore) readDirectCompactionCatalog(ctx context.Context, q hostedBookkeepingQuery, key ProjectWriteKey, units []hostedCompactionUnit) (*directCatalog, hostedStreamState, [][]directCompactionInput, error) {
	catalogID := SharedNativeCatalogID(key.SourceID, key.ProjectID)
	c, err := newDirectCatalog(s, HostedProjectScope{Key: key, CatalogID: catalogID}, nil)
	if err != nil {
		return nil, hostedStreamState{}, nil, err
	}
	var fileIDs []int64
	for _, unit := range units {
		if len(unit.fileIDs) < 2 {
			return nil, hostedStreamState{}, nil, directUnsupported(directFallbackLayout, "unrecognized DuckLake compaction unit")
		}
		fileIDs = append(fileIDs, unit.fileIDs...)
	}
	var row hostedStreamRow
	var options directCatalogOptions
	var layout directCatalogLayout
	var raw []byte
	fields := append(row.fields(), options.fields()...)
	fields = append(fields, layout.fields()...)
	fields = append(fields, &raw)
	query := `SELECT ` + hostedStreamColumns + `,o.*,l.* ` + hostedStreamTables + `
LEFT JOIN LATERAL (` + directCatalogOptionsSQL + `
 WHERE p.ready=1 AND p.deleted=0 AND p.catalog_id=$4 AND h.catalog_id=$4
) o ON true
LEFT JOIN LATERAL (` + directCatalogLayoutSQL("$3", directCompactionInputRowsSQL) + `
 WHERE o.version='1.1' AND o.data_path=$5 AND o.encrypted='false' AND o.inlining='0' AND NOT o.unsupported
) l ON true
WHERE p.source_id=$1 AND p.project_id=$2`
	err = q.QueryRowContext(ctx, c.sql(query),
		directCatalogArgs([]any{key.SourceID, key.ProjectID, c.meta, catalogID, c.dataPath, fileIDs})...).Scan(fields...)
	if err != nil {
		return nil, hostedStreamState{}, nil, hostedCompactionInventoryError(err)
	}
	stream, err := row.state(key)
	if err != nil {
		return nil, stream, nil, err
	}
	if _, err := stream.openScope(false); err != nil {
		return nil, stream, nil, err
	}
	if err := options.validate(c.dataPath); err != nil {
		return nil, stream, nil, err
	}
	if err := layout.apply(c); err != nil {
		return nil, stream, nil, err
	}
	inputs, err := c.decodeCompactionInputs(raw, units)
	return c, stream, inputs, err
}

const directCompactionInputRowsSQL = `,
 (SELECT coalesce(json_agg(f ORDER BY f.id),'[]') FROM (
  SELECT d.data_file_id AS id,d.table_id,d.path,d.path_is_relative AS path_relative,
   d.record_count AS rows,d.file_size_bytes AS size,d.footer_size AS footer,d.row_group_count AS groups,
   d.begin_snapshot AS begin,d.row_id_start,d.partial_max,d.partition_id,d.file_format AS format,
   d.encryption_key AS encryption,d.mapping_id AS mapping,d.file_order,
   coalesce(p.partition_values,'[]'::jsonb) AS partition,
   EXISTS (SELECT 1 FROM meta.ducklake_delete_file df WHERE df.data_file_id=d.data_file_id) AS has_deletes,
   EXISTS (SELECT 1 FROM meta.ducklake_sort_info s WHERE s.table_id=d.table_id
           AND s.begin_snapshot<=latest.snapshot_id AND (s.end_snapshot IS NULL OR s.end_snapshot>latest.snapshot_id)) AS sorted
  FROM meta.ducklake_data_file d
  LEFT JOIN LATERAL (
   SELECT jsonb_agg(jsonb_build_object('index',partition_key_index,'value',partition_value)
                    ORDER BY partition_key_index) AS partition_values
   FROM meta.ducklake_file_partition_value
   WHERE table_id=d.table_id AND data_file_id=d.data_file_id
  ) p ON true
  WHERE d.data_file_id=ANY($6::bigint[]) AND d.begin_snapshot<=latest.snapshot_id AND d.end_snapshot IS NULL
 ) f)`

func (c *directCatalog) decodeCompactionInputs(raw []byte, units []hostedCompactionUnit) ([][]directCompactionInput, error) {
	var rows []directCompactionInputRow
	if err := json.Unmarshal(raw, &rows); err != nil {
		return nil, err
	}
	rowByID := make(map[int64]directCompactionInputRow, len(rows))
	for _, row := range rows {
		if _, duplicate := rowByID[row.ID]; duplicate {
			return nil, errDirectSnapshotConflict
		}
		rowByID[row.ID] = row
	}
	all := make([][]directCompactionInput, len(units))
	for i, unit := range units {
		table := c.tables[unit.table]
		if table == nil {
			return nil, directUnsupported(directFallbackLayout, "unrecognized DuckLake compaction table")
		}
		ids := slices.Clone(unit.fileIDs)
		slices.Sort(ids)
		inputs := make([]directCompactionInput, 0, len(ids))
		var size int64
		for _, id := range ids {
			row, ok := rowByID[id]
			if !ok || row.TableID != table.id || row.HasDeletes {
				return nil, errDirectSnapshotConflict
			}
			delete(rowByID, id)
			f, err := c.compactionInput(table, row)
			if err != nil {
				return nil, err
			}
			if f.size > math.MaxInt64-size || len(inputs) > 0 && !slices.Equal(f.partitions, inputs[0].partitions) {
				return nil, directUnsupported(directFallbackLayout, "compaction inputs exceed the unit size or span partitions")
			}
			size += f.size
			inputs = append(inputs, f)
		}
		if unit.bytes > 0 && size != unit.bytes {
			return nil, errDirectSnapshotConflict
		}
		all[i] = inputs
	}
	return all, nil
}

func (c *directCatalog) compactionInput(table *directTable, row directCompactionInputRow) (directCompactionInput, error) {
	f := directCompactionInput{
		directFile: directFile{table: table, id: row.ID, path: row.Path, rows: row.Rows, size: row.Size,
			footer: row.Footer, groups: row.Groups, begin: row.Begin, schemaSnapshot: row.Begin},
		pathRelative: row.PathRelative,
	}
	if row.RowIDStart != nil {
		f.rowIDStart = sql.NullInt64{Int64: *row.RowIDStart, Valid: true}
	}
	if row.PartialMax != nil {
		f.partialMax = sql.NullInt64{Int64: *row.PartialMax, Valid: true}
		f.schemaSnapshot = *row.PartialMax
	}
	if row.PartitionID != nil {
		f.partitionID = sql.NullInt64{Int64: *row.PartitionID, Valid: true}
	}
	if row.Sorted || row.Format != "parquet" || row.Encryption != nil || row.Mapping != nil || row.Order != nil ||
		f.id < 0 || f.begin < 0 || f.rows <= 0 || f.size <= 0 ||
		(f.rowIDStart.Valid && (f.rowIDStart.Int64 < 0 || f.rowIDStart.Int64 > math.MaxInt64-f.rows+1)) ||
		f.schemaSnapshot < f.begin || f.schemaSnapshot > c.snapshot.id {
		return f, directUnsupported(directFallbackParquet, "unrecognized DuckLake compaction input metadata")
	}
	for _, col := range table.columns {
		if col.begin > f.schemaSnapshot {
			return f, directUnsupported(directFallbackLayout, "DuckLake compaction input predates its current column layout")
		}
	}
	var err error
	f.uri, err = c.objectURI(table.path, f.path, f.pathRelative)
	if err != nil {
		return f, err
	}
	err = f.loadPartition(row.Partition)
	return f, err
}

func (f *directCompactionInput) loadPartition(raw []byte) error {
	var values []struct {
		Index int     `json:"index"`
		Value *string `json:"value"`
	}
	if err := json.Unmarshal(raw, &values); err != nil {
		return err
	}
	table := f.table
	if table.year.valid && f.partitionID.Valid && f.partitionID.Int64 == table.year.id && len(values) == 2 &&
		values[0].Index == table.year.index && values[1].Index == table.month.index && values[0].Value != nil && values[1].Value != nil {
		year, yearErr := strconv.Atoi(*values[0].Value)
		month, monthErr := strconv.Atoi(*values[1].Value)
		if yearErr == nil && monthErr == nil && strconv.Itoa(year) == *values[0].Value &&
			strconv.Itoa(month) == *values[1].Value && month >= 1 && month <= 12 {
			f.partitions = []string{*values[0].Value, *values[1].Value}
			return nil
		}
	}
	if !table.year.valid && !f.partitionID.Valid && len(values) == 0 {
		return nil
	}
	return directUnsupported(directFallbackLayout, "unrecognized DuckLake compaction partition")
}

func (f directCompactionInput) matches(other directCompactionInput) bool {
	return f.id == other.id && f.table.id == other.table.id && f.table.name == other.table.name &&
		f.uri == other.uri && f.path == other.path && f.pathRelative == other.pathRelative &&
		f.rows == other.rows && f.size == other.size && f.footer == other.footer && f.groups == other.groups &&
		f.begin == other.begin && f.schemaSnapshot == other.schemaSnapshot && f.rowIDStart == other.rowIDStart &&
		f.partialMax == other.partialMax && f.partitionID == other.partitionID && slices.Equal(f.partitions, other.partitions)
}

func (s *DuckLakeStore) validateDirectCompactionInstall(c, prepared *directCatalog, scope HostedProjectScope, units []directCompactionReplacement,
	inputs [][]directCompactionInput) (directCompactionInstall, error) {
	if prepared.meta != SharedNativeSchema(scope.CatalogID) || len(units) == 0 {
		return directCompactionInstall{}, ErrProjectWriteFenceStale
	}
	if c.snapshot.id < prepared.snapshot.id || c.snapshot.schemaVersion != prepared.snapshot.schemaVersion {
		return directCompactionInstall{}, errDirectSnapshotConflict
	}
	outputs := make([]directFile, 0, len(units))
	objectKeys := make([]string, 0, len(units))
	tables := make(map[int64]bool)
	retired := make(map[int64]string)
	for unitIndex, unit := range units {
		f := unit.output
		current := inputs[unitIndex]
		if len(unit.inputs) < 2 || len(current) != len(unit.inputs) || f.table == nil || c.tables[f.table.name] == nil ||
			f.table.id != c.tables[f.table.name].id || f.rows <= 0 || f.size <= 0 || f.footer <= 0 || f.groups <= 0 ||
			len(f.stats) != len(f.table.columns) || f.rowIDStart.Valid || !f.partialMax.Valid {
			return directCompactionInstall{}, errors.New("invalid direct compaction output")
		}
		var count int64
		begin, end := int64(math.MaxInt64), int64(0)
		for i, input := range current {
			if !input.matches(unit.inputs[i]) {
				return directCompactionInstall{}, errDirectSnapshotConflict
			}
			if _, duplicate := retired[input.id]; duplicate || input.rows > math.MaxInt64-count || input.uri == f.uri {
				return directCompactionInstall{}, errors.New("invalid direct compaction input set")
			}
			retired[input.id] = strings.TrimPrefix(input.uri, c.dataPath)
			count += input.rows
			begin, end = min(begin, input.begin), max(end, input.schemaSnapshot)
		}
		if count != f.rows || begin != f.begin || end != f.partialMax.Int64 || !slices.Equal(f.partitions, current[0].partitions) {
			return directCompactionInstall{}, errors.New("direct compaction output does not match its inputs")
		}
		uri, err := c.objectURI(c.tables[f.table.name].path, f.path, true)
		if err != nil || uri != f.uri || f.path == "" {
			return directCompactionInstall{}, errors.New("invalid direct compaction output path")
		}
		key, err := s.directUploadKey(scope, uri)
		if err != nil {
			return directCompactionInstall{}, err
		}
		tables[f.table.id] = true
		outputs, objectKeys = append(outputs, f), append(objectKeys, key)
	}
	return directCompactionInstall{catalog: c, outputs: outputs, objectKeys: objectKeys, tables: tables, retired: retired}, nil
}

func (s *DuckLakeStore) writeDirectCompaction(ctx context.Context, install directCompactionInstall, stream hostedStreamState, fence ProjectWriteFence, attemptID string) error {
	c := install.catalog
	if err := c.replaceCompactionFiles(ctx, install); err != nil {
		return err
	}
	if err := c.recordCompactionSnapshot(ctx, stream, fence, install.tables); err != nil {
		return err
	}
	return s.finishDirectCompactionUploads(ctx, c.tx, stream.Scope, fence, attemptID, install.objectKeys)
}

func (c *directCatalog) recordCompactionSnapshot(ctx context.Context, stream hostedStreamState, fence ProjectWriteFence, tables map[int64]bool) error {
	if stream.Epoch < fence.Epoch {
		// Advancing maintenance ownership must preserve acknowledgement of
		// pending effects. The checkpointed live envelope would move Ack.
		result, err := c.exec(ctx, `UPDATE pc_native_hosted_streams h
SET fence_epoch=$5,fence_nonce=$6,generation=h.generation+1
WHERE `+readyHostedStream+` AND h.state='open' AND h.generation=$7 AND h.fence_epoch<$5`,
			fence.Key.SourceID, fence.Key.ProjectID, stream.Scope.CatalogID, fence.StreamID,
			fence.Epoch, fence.AcquisitionID, stream.Generation)
		if err := directUploadRowCount(result, err, 1); err != nil {
			return err
		}
		stream.Epoch, stream.Nonce, stream.Generation = fence.Epoch, fence.AcquisitionID, stream.Generation+1
	}
	change, err := encodeHostedBookkeepingChange(fence, stream, nil, false)
	if err != nil {
		return err
	}
	_, err = c.exec(ctx, c.sql(`
WITH advanced_uuid_index AS (
 UPDATE pc_native_direct_live_positions SET snapshot_id=$1
 WHERE source_id=$4 AND project_id=$5 AND stream_id=$6 AND snapshot_id=$1-1
)
INSERT INTO meta.ducklake_snapshot_changes(snapshot_id,changes_made,author,commit_extra_info)
VALUES($1,$2,'porcupine-bookkeeping-v1',$3)`), c.snapshot.id+1, strings.Join(directChanges("merge_adjacent:", tables), ","), change,
		fence.Key.SourceID, fence.Key.ProjectID, fence.StreamID)
	return err
}

func (c *directCatalog) replaceCompactionFiles(ctx context.Context, install directCompactionInstall) error {
	type input struct {
		ID   int64  `json:"id"`
		Path string `json:"path"`
	}
	files := make([]input, 0, len(install.retired))
	for id, path := range install.retired {
		files = append(files, input{id, path})
	}
	retired, err := json.Marshal(files)
	if err != nil {
		return err
	}
	outputs, err := encodeDirectFiles(c.snapshot.nextFileID, install.outputs)
	if err != nil {
		return err
	}
	args, err := c.snapshotClaimArgs(int64(len(install.outputs)), []any{string(retired), string(outputs)})
	if err != nil {
		return err
	}
	// Claim the same head as DuckLake, then register replacements covering
	// the original snapshots. Size totals see the pre-write inventory in this
	// statement, so explicitly remove retired files and add replacements.
	var claimed, scheduled, registered, updated int
	err = c.queryRow(ctx, c.sql(directSnapshotHeadSQL+`, claimed AS (`+directSnapshotInsertSQL+`
), retired AS (
 DELETE FROM meta.ducklake_data_file d USING jsonb_to_recordset($7::jsonb) AS f(id bigint,path text)
 WHERE d.data_file_id=f.id AND d.end_snapshot IS NULL AND EXISTS (SELECT 1 FROM claimed)
 AND NOT EXISTS (SELECT 1 FROM meta.ducklake_delete_file df WHERE df.data_file_id=d.data_file_id)
 RETURNING d.data_file_id,f.path
), old_columns AS (
 DELETE FROM meta.ducklake_file_column_stats WHERE data_file_id IN (SELECT data_file_id FROM retired)
), old_partitions AS (
 DELETE FROM meta.ducklake_file_partition_value WHERE data_file_id IN (SELECT data_file_id FROM retired)
), old_variants AS (
 DELETE FROM meta.ducklake_file_variant_stats WHERE data_file_id IN (SELECT data_file_id FROM retired)
), scheduled AS (
 INSERT INTO meta.ducklake_files_scheduled_for_deletion(data_file_id,path,path_is_relative,schedule_start)
 SELECT data_file_id,path,true,statement_timestamp() FROM retired
 RETURNING data_file_id
), files AS (
 SELECT * FROM jsonb_to_recordset($8::jsonb) AS f(`+directFileMetadataColumns+`,begin_snapshot bigint,row_id_start bigint,partial_max bigint)
), registered AS (
 INSERT INTO meta.ducklake_data_file(data_file_id,table_id,begin_snapshot,path,path_is_relative,file_format,
   record_count,file_size_bytes,footer_size,row_id_start,partition_id,row_group_count,partial_max)
 SELECT data_file_id,table_id,begin_snapshot,path,true,'parquet',record_count,file_size_bytes,footer_size,
   row_id_start,partition_id,row_group_count,partial_max FROM files WHERE EXISTS (SELECT 1 FROM claimed)
 RETURNING data_file_id,table_id
)`+directFilePartitionCTE+`, file_stats AS (`+directWriteFileStatsSQL+`
), replacements AS (
 SELECT f.table_id, sum(f.file_size_bytes) AS bytes
 FROM files f JOIN registered USING(data_file_id,table_id)
 GROUP BY f.table_id
), updated AS (
 UPDATE meta.ducklake_table_stats t SET file_size_bytes=r.bytes + (
  SELECT coalesce(sum(d.file_size_bytes),0) FROM meta.ducklake_data_file d
  WHERE d.table_id=t.table_id AND d.end_snapshot IS NULL
    AND d.data_file_id NOT IN (SELECT data_file_id FROM retired)
 ) FROM replacements r WHERE t.table_id=r.table_id
 RETURNING t.table_id
)
SELECT (SELECT count(*) FROM claimed),(SELECT count(*) FROM scheduled),
       (SELECT count(*) FROM registered),(SELECT count(*) FROM updated)`), args...).Scan(&claimed, &scheduled, &registered, &updated)
	if err != nil {
		return directSnapshotWriteError(err)
	}
	if claimed != 1 || scheduled != len(files) {
		return errDirectSnapshotConflict
	}
	if registered != len(install.outputs) || updated != len(install.tables) {
		return errors.New("direct compaction could not register replacements and their statistics")
	}
	return nil
}

func (s *DuckLakeStore) finishDirectCompactionUploads(ctx context.Context, tx *sql.Tx, scope HostedProjectScope, fence ProjectWriteFence, attempt string, keys []string) error {
	if _, err := s.directUploadRegistry(scope, fence); err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, `DELETE FROM pc_native_direct_uploads
WHERE `+directUploadAttemptFilter+` AND state='uploaded' AND object_key=ANY($8::text[])`,
		scope.Key.SourceID, scope.Key.ProjectID, scope.CatalogID, scope.StreamID, fence.Epoch, fence.AcquisitionID, attempt, keys)
	return directUploadRowCount(result, err, len(keys))
}
