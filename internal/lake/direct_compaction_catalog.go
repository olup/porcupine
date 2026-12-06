package lake

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"
)

// The native writer also uses merge_adjacent and the bookkeeping author.
// Only our direct file merge writes this retained commit message. Unmarked
// (including older direct) compactions are not delta-rebase candidates.
const directCompactionCommitMessage = "porcupine-direct-merge-adjacent-v1"

type directCompactionInput struct {
	directFile
	pathRelative bool
	partitionID  sql.NullInt64
	rowIDStart   sql.NullInt64
	partialMax   sql.NullInt64
}

type directCompactionReplacement struct {
	tier    int
	inputs  []directCompactionInput
	outputs []directFile
}

type directCompactionInstall struct {
	catalog    *directCatalog
	outputs    []directFile
	objectKeys []string
	tables     map[int64]bool
	retired    map[int64]string
}

func (c *directCatalog) loadCompactionInputs(ctx context.Context, unit hostedCompactionUnit) (_ []directCompactionInput, err error) {
	table := c.tables[unit.table]
	if table == nil || len(unit.fileIDs) == 0 || (unit.table != "current_events" && len(unit.fileIDs) < 2) {
		return nil, directUnsupported(directFallbackLayout, "unrecognized DuckLake compaction unit")
	}
	rows, err := c.query(ctx, c.sql(directCompactionInputsSQL), c.snapshot.id, table.id, unit.fileIDs)
	if err != nil {
		return nil, err
	}
	defer func() {
		if closeErr := rows.Close(); closeErr != nil {
			err = closeErr
		}
	}()
	return c.decodeCompactionInputs(unit, func(fields []any) (bool, error) {
		if !rows.Next() {
			return false, rows.Err()
		}
		return true, rows.Scan(fields...)
	})
}

const directCompactionInputsSQL = `
SELECT d.data_file_id,d.path,d.path_is_relative,d.record_count,d.file_size_bytes,d.footer_size,d.row_group_count,
       d.begin_snapshot,d.row_id_start,d.partial_max,d.partition_id,d.file_format,d.encryption_key,d.mapping_id,d.file_order,
       coalesce(p.partition_values,'[]'::jsonb)::text,
       EXISTS (SELECT 1 FROM meta.ducklake_delete_file df WHERE df.data_file_id=d.data_file_id),
       EXISTS (SELECT 1 FROM meta.ducklake_sort_info s WHERE s.table_id=d.table_id
               AND s.begin_snapshot<=$1 AND (s.end_snapshot IS NULL OR s.end_snapshot>$1))
FROM meta.ducklake_data_file d
LEFT JOIN LATERAL (
 SELECT jsonb_agg(jsonb_build_object('index',partition_key_index,'value',partition_value)
                 ORDER BY partition_key_index) AS partition_values
 FROM meta.ducklake_file_partition_value
 WHERE table_id=d.table_id AND data_file_id=d.data_file_id
) p ON true
WHERE d.table_id=$2 AND d.data_file_id=ANY($3::bigint[]) AND d.begin_snapshot<=$1 AND d.end_snapshot IS NULL
ORDER BY d.data_file_id`

func (c *directCatalog) decodeCompactionInputs(unit hostedCompactionUnit, next func([]any) (bool, error)) ([]directCompactionInput, error) {
	table := c.tables[unit.table]
	if table == nil || len(unit.fileIDs) == 0 || (unit.table != "current_events" && len(unit.fileIDs) < 2) {
		return nil, directUnsupported(directFallbackLayout, "unrecognized DuckLake compaction unit")
	}
	inputs := make([]directCompactionInput, 0, len(unit.fileIDs))
	var size int64
	for {
		f := directCompactionInput{directFile: directFile{table: table}}
		var footer, groups, mapping, fileOrder sql.NullInt64
		var format, rawPartition string
		var key sql.NullString
		var hasDeletes, sorted bool
		ok, err := next([]any{&f.id, &f.path, &f.pathRelative, &f.rows, &f.size, &footer, &groups, &f.begin,
			&f.rowIDStart, &f.partialMax, &f.partitionID, &format, &key, &mapping, &fileOrder, &rawPartition, &hasDeletes, &sorted})
		if err != nil {
			return nil, err
		}
		if !ok {
			break
		}
		if hasDeletes {
			return nil, errDirectSnapshotConflict
		}
		if sorted || format != "parquet" || key.Valid || mapping.Valid || fileOrder.Valid ||
			f.id < 0 || f.begin < 0 || f.rows <= 0 || f.size <= 0 || f.size > math.MaxInt64-size ||
			(f.rowIDStart.Valid && (f.rowIDStart.Int64 < 0 || f.rowIDStart.Int64 > math.MaxInt64-f.rows+1)) ||
			(f.partialMax.Valid && (f.partialMax.Int64 < f.begin || f.partialMax.Int64 > c.snapshot.id)) {
			return nil, directUnsupported(directFallbackParquet, "unrecognized DuckLake compaction input metadata")
		}
		f.footer, f.groups = footer.Int64, int(groups.Int64)
		f.schemaSnapshot = f.begin
		if f.partialMax.Valid {
			f.schemaSnapshot = f.partialMax.Int64
		}
		for _, col := range table.columns {
			if col.begin > f.schemaSnapshot {
				return nil, directUnsupported(directFallbackLayout, "DuckLake compaction input predates its current column layout")
			}
		}
		f.uri, err = c.objectURI(table.path, f.path, f.pathRelative)
		if err != nil {
			return nil, err
		}
		if err := f.loadPartition(rawPartition); err != nil {
			return nil, err
		}
		if len(inputs) > 0 && !slices.Equal(f.partitions, inputs[0].partitions) {
			return nil, directUnsupported(directFallbackLayout, "DuckLake compaction inputs span partitions")
		}
		size += f.size
		inputs = append(inputs, f)
	}
	if len(inputs) != len(unit.fileIDs) || unit.bytes > 0 && size != unit.bytes {
		return nil, errDirectSnapshotConflict
	}
	return inputs, nil
}

func (f *directCompactionInput) loadPartition(raw string) error {
	var values []struct {
		Index int     `json:"index"`
		Value *string `json:"value"`
	}
	if err := json.Unmarshal([]byte(raw), &values); err != nil {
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

func (s *DuckLakeStore) validateDirectCompactionInstall(ctx context.Context, tx *sql.Tx, prepared *directCatalog, scope HostedProjectScope, units []directCompactionReplacement) (directCompactionInstall, error) {
	if prepared.meta != SharedNativeSchema(scope.CatalogID) || len(units) == 0 {
		return directCompactionInstall{}, ErrProjectWriteFenceStale
	}
	catalog := *prepared
	c := &catalog
	c.tx = tx
	latest, err := c.latest(ctx)
	if err != nil {
		return directCompactionInstall{}, err
	}
	if latest.id < c.snapshot.id || latest.schemaVersion != c.snapshot.schemaVersion {
		return directCompactionInstall{}, errDirectSnapshotConflict
	}
	if latest.id > c.snapshot.id {
		// An unrelated append can advance the catalog during the object reads.
		// Validate the current contract and recheck all selected files below.
		c, err = openDirectCatalogWithOptions(ctx, s, scope, tx, c.stats, directCompactionCatalogOptionsSQL)
		if err != nil {
			return directCompactionInstall{}, err
		}
		if c.snapshot.schemaVersion != prepared.snapshot.schemaVersion {
			return directCompactionInstall{}, errDirectSnapshotConflict
		}
	}
	outputs := make([]directFile, 0, len(units))
	objectKeys := make([]string, 0, len(units))
	tables := make(map[int64]bool)
	retired := make(map[int64]string)
	outputURIs := make(map[string]bool)
	inputURIs := make(map[string]bool)
	for _, unit := range units {
		if len(unit.inputs) == 0 || len(unit.outputs) == 0 {
			return directCompactionInstall{}, errors.New("empty direct compaction replacement")
		}
		table := unit.inputs[0].table
		if table == nil || c.tables[table.name] == nil || table.id != c.tables[table.name].id {
			return directCompactionInstall{}, errors.New("invalid direct compaction table")
		}
		plan := hostedCompactionUnit{table: table.name, fileIDs: make([]int64, 0, len(unit.inputs))}
		for _, input := range unit.inputs {
			plan.fileIDs = append(plan.fileIDs, input.id)
		}
		current, err := c.loadCompactionInputs(ctx, plan)
		if err != nil {
			return directCompactionInstall{}, err
		}
		var count int64
		begin, end := int64(math.MaxInt64), int64(0)
		for i, input := range current {
			if !input.matches(unit.inputs[i]) {
				return directCompactionInstall{}, errDirectSnapshotConflict
			}
			if _, duplicate := retired[input.id]; duplicate || input.rows > math.MaxInt64-count || outputURIs[input.uri] {
				return directCompactionInstall{}, errors.New("invalid direct compaction input set")
			}
			retired[input.id] = strings.TrimPrefix(input.uri, c.dataPath)
			inputURIs[input.uri] = true
			count += input.rows
			begin, end = min(begin, input.begin), max(end, input.schemaSnapshot)
		}
		var written int64
		for _, f := range unit.outputs {
			if f.table != table || f.rows <= 0 || f.size <= 0 || f.footer <= 0 || f.groups <= 0 ||
				len(f.stats) != len(table.columns) || f.rowIDStart.Valid || !f.partialMax.Valid ||
				f.rows > count-written || begin != f.begin || end != f.partialMax.Int64 ||
				!slices.Equal(f.partitions, current[0].partitions) || !validDirectCompactionPeriod(f, unit.tier) || !prepared.validPersonOutput(f, unit.tier) {
				return directCompactionInstall{}, errors.New("direct compaction output does not match its inputs")
			}
			written += f.rows
			uri, err := c.objectURI(c.tables[table.name].path, f.path, true)
			if err != nil || uri != f.uri || f.path == "" || inputURIs[uri] || outputURIs[uri] {
				return directCompactionInstall{}, errors.New("invalid direct compaction output path")
			}
			key, err := s.directUploadKey(scope, uri)
			if err != nil {
				return directCompactionInstall{}, err
			}
			outputURIs[uri] = true
			tables[table.id] = true
			outputs, objectKeys = append(outputs, f), append(objectKeys, key)
		}
		if written != count {
			return directCompactionInstall{}, errors.New("direct compaction output row count does not match its inputs")
		}
	}
	return directCompactionInstall{catalog: c, outputs: outputs, objectKeys: objectKeys, tables: tables, retired: retired}, nil
}

// Only the event writer assigns time periods. Check its exact time bounds
// again before registering any output, independently of the planner.
func validDirectCompactionPeriod(f directFile, tier int) bool {
	if f.table.name != "current_events" {
		return true
	}
	if tier < 1 || tier > 4 || directCompactionPeriodTier(f.path) != tier {
		return false
	}
	index := slices.IndexFunc(f.table.columns, func(col directColumn) bool { return col.name == "event_time" })
	if index < 0 || index >= len(f.stats) {
		return false
	}
	stat := f.stats[index]
	if stat.nulls != 0 || !stat.hasNumber || stat.minNumber > stat.maxNumber {
		return false
	}
	minTime := time.UnixMicro(int64(stat.minNumber ^ directSignBit)).UTC()
	maxTime := time.UnixMicro(int64(stat.maxNumber ^ directSignBit)).UTC()
	return directCompactionPeriod(minTime, tier).Equal(directCompactionPeriod(maxTime, tier)) &&
		len(f.partitions) == 2 && f.partitions[0] == strconv.Itoa(minTime.Year()) && f.partitions[1] == strconv.Itoa(int(minTime.Month()))
}

func (s *DuckLakeStore) writeDirectCompaction(ctx context.Context, install directCompactionInstall, stream hostedStreamState, fence ProjectWriteFence, upload *directGroupUpload) (queryOwnedDelta, error) {
	if upload.prepared {
		if !slices.Equal(upload.intent.Keys, install.objectKeys) {
			return queryOwnedDelta{}, ErrProjectWriteFenceStale
		}
		if err := claimPreparedImportUpload(ctx, install.catalog.tx, stream.Scope, preparedImportUpload{
			attempt: upload.intent.AttemptID, keys: install.objectKeys,
		}); err != nil {
			if errors.Is(err, ErrImportPreparationStale) {
				return queryOwnedDelta{}, errDirectSnapshotConflict
			}
			return queryOwnedDelta{}, err
		}
	}
	delta, err := writeDirectCompactionMetadata(ctx, install, stream, fence)
	if err != nil {
		return queryOwnedDelta{}, err
	}
	if !upload.prepared {
		if err := s.finishDirectCompactionUploads(ctx, install.catalog.tx, stream.Scope, fence, upload.intent.AttemptID, install.objectKeys); err != nil {
			return queryOwnedDelta{}, err
		}
	}
	return delta, nil
}

func writeDirectCompactionMetadata(ctx context.Context, install directCompactionInstall, stream hostedStreamState, fence ProjectWriteFence) (queryOwnedDelta, error) {
	c := install.catalog
	// Recheck the head after reading the inputs. Another writer must claim
	// that same head before changing any of the validated metadata.
	next, err := c.claimCompactionSnapshot(ctx, int64(len(install.outputs)))
	if err != nil {
		return queryOwnedDelta{}, err
	}
	if err := c.recordCompactionSnapshot(ctx, stream, fence, install.tables); err != nil {
		return queryOwnedDelta{}, err
	}
	if err := c.retireCompactionInputs(ctx, install.retired); err != nil {
		return queryOwnedDelta{}, err
	}
	if err := c.registerCompactionOutputs(ctx, install.outputs); err != nil {
		return queryOwnedDelta{}, err
	}
	return queryOwnedDelta{scope: stream.Scope, before: c.snapshot, after: next, writes: install.outputs, retired: install.retired}, nil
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
	_, err = c.exec(ctx, c.sql(hostedCompactionSnapshotChangeSQL), c.snapshot.id+1, strings.Join(directChanges("merge_adjacent:", tables), ","), change)
	return err
}

const directCompactionRetireSQL = `
WITH retired AS (
 DELETE FROM meta.ducklake_data_file d USING jsonb_to_recordset($1::jsonb) AS f(id bigint,path text)
 WHERE d.data_file_id=f.id AND d.end_snapshot IS NULL
 AND NOT EXISTS (SELECT 1 FROM meta.ducklake_delete_file df WHERE df.data_file_id=d.data_file_id)
 RETURNING d.data_file_id,f.path
), columns AS (
 DELETE FROM meta.ducklake_file_column_stats WHERE data_file_id IN (SELECT data_file_id FROM retired)
), partitions AS (
 DELETE FROM meta.ducklake_file_partition_value WHERE data_file_id IN (SELECT data_file_id FROM retired)
), variants AS (
 DELETE FROM meta.ducklake_file_variant_stats WHERE data_file_id IN (SELECT data_file_id FROM retired)
)
INSERT INTO meta.ducklake_files_scheduled_for_deletion(data_file_id,path,path_is_relative,schedule_start)
SELECT data_file_id,path,true,statement_timestamp() FROM retired`

func (c *directCatalog) retireCompactionInputs(ctx context.Context, paths map[int64]string) error {
	type input struct {
		ID   int64  `json:"id"`
		Path string `json:"path"`
	}
	files := make([]input, 0, len(paths))
	for id, path := range paths {
		files = append(files, input{id, path})
	}
	encoded, err := json.Marshal(files)
	if err != nil {
		return err
	}
	// Like native merge_adjacent, the replacement covers the input files'
	// original snapshots. Old objects remain available through cleanup grace
	// for readers that already opened a transaction on the old layout.
	result, err := c.exec(ctx, c.sql(directCompactionRetireSQL), string(encoded))
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err == nil && n != int64(len(files)) {
		return errDirectSnapshotConflict
	}
	return err
}

const directCompactionRegisterSQL = `
WITH files AS (
 SELECT * FROM jsonb_to_recordset($1::jsonb) AS f(` + directFileMetadataColumns + `,begin_snapshot bigint,row_id_start bigint,partial_max bigint)
), registered AS (
 INSERT INTO meta.ducklake_data_file(data_file_id,table_id,begin_snapshot,path,path_is_relative,file_format,
   record_count,file_size_bytes,footer_size,row_id_start,partition_id,row_group_count,partial_max)
 SELECT data_file_id,table_id,begin_snapshot,path,true,'parquet',record_count,file_size_bytes,footer_size,
   row_id_start,partition_id,row_group_count,partial_max FROM files
 RETURNING data_file_id,table_id
)` + directFilePartitionCTE + directWriteFileStatsSQL

const directCompactionTableStatsSQL = `
UPDATE meta.ducklake_table_stats t SET file_size_bytes=(
 SELECT coalesce(sum(d.file_size_bytes),0) FROM meta.ducklake_data_file d
 WHERE d.table_id=t.table_id AND d.end_snapshot IS NULL
) WHERE t.table_id=ANY($1::bigint[])`

func (c *directCatalog) registerCompactionOutputs(ctx context.Context, outputs []directFile) error {
	data, err := encodeDirectFiles(c.snapshot.nextFileID, outputs)
	if err != nil {
		return err
	}
	_, err = c.exec(ctx, c.sql(directCompactionRegisterSQL), string(data))
	if err != nil {
		return err
	}
	tables := make(map[int64]bool, len(outputs))
	for _, f := range outputs {
		tables[f.table.id] = true
	}
	ids := make([]int64, 0, len(tables))
	for id := range tables {
		ids = append(ids, id)
	}
	result, err := c.exec(ctx, c.sql(directCompactionTableStatsSQL), ids)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err == nil && n != int64(len(tables)) {
		return fmt.Errorf("direct compaction expected %d DuckLake table statistics rows, updated %d", len(tables), n)
	}
	return err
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
