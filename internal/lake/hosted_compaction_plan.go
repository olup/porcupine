package lake

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

const (
	hostedCompactionGroupProjects = 16
	hostedCompactionGroupBytes    = 64 << 20
	hostedCompactionGroupFiles    = 256
	hostedCompactionUnitBytes     = 32 << 20
	hostedCompactionInputBytes    = hostedCompactionUnitBytes / 2
	hostedCompactionTierOneFiles  = 16
	hostedCompactionTierOneAge    = 10 * time.Minute
	hostedCompactionTierTwoFiles  = 7
	hostedCompactionEventsRows    = 100_000
	hostedCompactionHeadsRows     = 300_000
	hostedCompactionSweep         = 24 * time.Hour
	hostedCompactionSweepAge      = time.Hour
	hostedCompactionPrefetchTime  = 250 * time.Millisecond
)

type hostedCompactionPlan struct {
	key   ProjectWriteKey
	units []hostedCompactionUnit
}

type hostedCompactionUnit struct {
	table   string
	tier    int
	fileIDs []int64
	bytes   int64
}

type hostedCompactionRawSchedule struct {
	pair      time.Time
	singleton time.Time
}

type hostedCompactionInventory struct {
	unit         hostedCompactionUnit
	raw          hostedCompactionRawSchedule
	fileIDs      []byte
	pair, single sql.NullTime
	native       sql.NullBool
}

func (i *hostedCompactionInventory) fields() []any {
	return []any{&i.unit.table, &i.unit.tier, &i.fileIDs, &i.unit.bytes, &i.pair, &i.single}
}

func (i *hostedCompactionInventory) decode() error {
	if i.pair.Valid {
		i.raw.pair = i.pair.Time.Add(hostedCompactionTierOneAge)
	}
	if i.single.Valid {
		i.raw.singleton = i.single.Time.Add(hostedCompactionTierOneAge)
	}
	if len(i.fileIDs) > 0 {
		return json.Unmarshal(i.fileIDs, &i.unit.fileIDs)
	}
	return nil
}

func hostedCompactionPlanArgs(at time.Time, sweep any) []any {
	return []any{
		hostedCompactionInputBytes, hostedCompactionUnitBytes, hostedCompactionEventsRows, hostedCompactionHeadsRows,
		hostedCompactionTierOneFiles, at.Add(-hostedCompactionTierOneAge), hostedCompactionTierTwoFiles,
		sweep, at.Add(-hostedCompactionSweepAge),
	}
}

// The planner reads catalog metadata only. It orders the groups by their
// oldest input, so a busy month cannot keep an older eligible group waiting.
// Tier-2 outputs are final. Native compaction outputs can join tier 2 when
// DuckLake identifies them by their partial snapshot metadata.
func (r *postgresNativeRegistry) planHostedCompaction(ctx context.Context, catalogID string, at time.Time, sweep bool) (unit hostedCompactionUnit, raw hostedCompactionRawSchedule, err error) {
	ctx, cancel := r.metadataContext(ctx)
	defer cancel()
	schema := `"` + SharedNativeSchema(catalogID) + `"`
	var inventory hostedCompactionInventory
	err = r.db.QueryRowContext(ctx, strings.ReplaceAll(hostedCompactionPlanSQL, "meta.", schema+"."),
		directCatalogArgs(hostedCompactionPlanArgs(at, sweep))...).Scan(inventory.fields()...)
	if err != nil {
		return unit, raw, hostedCompactionInventoryError(err)
	}
	err = inventory.decode()
	return inventory.unit, inventory.raw, err
}

// Read the plans and check for due native work in one snapshot. Keep the
// individual path for unexpected layouts so one member cannot stop the group.
func (r *postgresNativeRegistry) prefetchHostedCompaction(ctx context.Context, claims []hostedGroupedCompactionClaim, at time.Time) map[int]hostedCompactionInventory {
	queries := make([]string, 0, len(claims))
	sweeps := make([]bool, len(claims))
	thresholds := make([]bool, len(claims))
	for i, claim := range claims {
		if claim.nativePending || claim.catalogID != SharedNativeCatalogID(r.source, claim.ProjectID) {
			continue
		}
		sweeps[i] = !claim.sweep.After(at)
		thresholds[i] = claim.threshold
		ordinal := strconv.Itoa(i + 1)
		sweep := "($8::boolean[])[" + ordinal + "]"
		threshold := "($10::boolean[])[" + ordinal + "]"
		schema := `"` + SharedNativeSchema(claim.catalogID) + `".`
		query := strings.NewReplacer("meta.", schema, "$8", sweep).Replace(hostedCompactionPlanSQL)
		native := strings.NewReplacer("meta.", schema, "$1", "false", "$2", "$11").Replace(hostedCompactionNeedsNativeSQL)
		queries = append(queries, "SELECT "+strconv.Itoa(i)+",plan.*, CASE WHEN plan.file_ids IS NULL AND ("+sweep+" OR "+threshold+") THEN ("+native+") END FROM ("+query+") plan")
	}
	if len(queries) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, hostedCompactionPrefetchTime)
	defer cancel()
	args := append(hostedCompactionPlanArgs(at, sweeps), thresholds, hostedMergeFileSize)
	rows, err := r.db.QueryContext(ctx, strings.Join(queries, " UNION ALL "), directCatalogArgs(args)...)
	if err != nil {
		return nil
	}
	defer rows.Close()
	inventories := make(map[int]hostedCompactionInventory, len(queries))
	for rows.Next() {
		var ordinal int
		var inventory hostedCompactionInventory
		fields := append([]any{&ordinal}, inventory.fields()...)
		if err := rows.Scan(append(fields, &inventory.native)...); err != nil || inventory.decode() != nil {
			return nil
		}
		inventories[ordinal] = inventory
	}
	if rows.Err() != nil || len(inventories) != len(queries) {
		return nil
	}
	return inventories
}

// Engine work is reserved for catalog features outside the Go writer contract.
// Check it when no direct unit is ready on a threshold or daily sweep.
func (r *postgresNativeRegistry) hostedCompactionNeedsNative(ctx context.Context, catalogID string, encrypted bool) (bool, error) {
	ctx, cancel := r.metadataContext(ctx)
	defer cancel()
	schema := `"` + SharedNativeSchema(catalogID) + `"`
	var needed bool
	err := r.db.QueryRowContext(ctx, strings.ReplaceAll(hostedCompactionNeedsNativeSQL, "meta.", schema+"."), directCatalogArgs([]any{encrypted, hostedMergeFileSize})...).Scan(&needed)
	return needed, hostedCompactionInventoryError(err)
}

const hostedCompactionNeedsNativeSQL = `
WITH tables AS (
 SELECT table_id,table_name FROM meta.ducklake_table
 WHERE end_snapshot IS NULL AND table_name NOT IN(
   'project_write_guard','hosted_write_guard','native_usage_totals','native_commit_proofs')
), unsupported_catalog AS (
 SELECT $1 OR EXISTS(SELECT 1 FROM meta.ducklake_metadata
  WHERE (scope IS NULL AND key='version' AND value<>'1.1')
    OR (key='encrypted' AND value='true')
    OR (key='data_inlining_row_limit' AND value<>'0')
    OR (key='parquet_compression' AND lower(value)<>'snappy')
    OR (key='require_commit_message' AND lower(value)<>'false')
    OR (key='write_deletion_vectors' AND lower(value)<>'false')
    OR (key='hive_file_pattern' AND lower(value)<>'true')
    OR key='skip_stats_columns') AS unsupported
)
SELECT EXISTS(SELECT 1 FROM meta.ducklake_delete_file x JOIN tables USING(table_id) WHERE x.end_snapshot IS NULL)
 OR EXISTS(
  SELECT d.table_id FROM meta.ducklake_data_file d JOIN tables USING(table_id)
  CROSS JOIN unsupported_catalog
  WHERE d.end_snapshot IS NULL AND d.file_size_bytes<$2
  GROUP BY d.table_id
  HAVING count(*)>=2 AND bool_or(unsupported
   OR tables.table_name NOT IN('current_events','heads')
   OR d.file_format<>'parquet' OR d.encryption_key IS NOT NULL OR d.mapping_id IS NOT NULL
   OR (tables.table_name='heads' AND d.partition_id IS NOT NULL)
   OR (tables.table_name='current_events' AND NOT EXISTS(
     SELECT 1 FROM meta.ducklake_partition_info i
     WHERE i.table_id=d.table_id AND i.partition_id=d.partition_id AND i.end_snapshot IS NULL))
   OR EXISTS(SELECT 1 FROM meta.ducklake_delete_file x WHERE x.table_id=d.table_id AND x.data_file_id=d.data_file_id))
 )`

func hostedCompactionInventoryError(err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && (pgErr.Code == "42P01" || pgErr.Code == "42703") {
		return directUnsupported(directFallbackLayout, "unrecognized DuckLake compaction inventory")
	}
	return err
}

const hostedCompactionPlanSQL = `
WITH active AS MATERIALIZED (
 SELECT t.table_name,d.table_id,d.data_file_id,d.begin_snapshot,d.file_size_bytes,d.record_count,d.partition_id,
   CASE WHEN right(d.path,18)='-compact-1.parquet' OR d.partial_max IS NOT NULL THEN 2 ELSE 1 END AS tier,
   CASE WHEN t.table_name='current_events' THEN $3::bigint ELSE $4::bigint END AS max_rows
 FROM meta.ducklake_table t
 JOIN meta.ducklake_data_file d USING(table_id)
 WHERE t.end_snapshot IS NULL AND t.table_name IN ('current_events','heads')
   AND d.end_snapshot IS NULL AND d.file_size_bytes BETWEEN 1 AND $1
   AND d.record_count BETWEEN 1 AND
     (CASE WHEN t.table_name='current_events' THEN $3::bigint ELSE $4::bigint END)/2
   AND d.file_format='parquet' AND d.encryption_key IS NULL AND d.mapping_id IS NULL
   AND right(d.path,18)<>'-compact-2.parquet'
   AND NOT EXISTS(SELECT 1 FROM meta.ducklake_delete_file x WHERE x.table_id=d.table_id AND x.data_file_id=d.data_file_id)
), partitions AS (
 SELECT v.table_id,v.data_file_id,array_agg(v.partition_value ORDER BY v.partition_key_index) AS parts,
        array_agg(v.partition_key_index ORDER BY v.partition_key_index) AS indexes
 FROM meta.ducklake_file_partition_value v
 JOIN active a USING(table_id,data_file_id)
 WHERE a.table_name='current_events'
 GROUP BY v.table_id,v.data_file_id
), inputs AS (
 SELECT d.*,p.parts,s.snapshot_time,
   d.tier=2 AND $8 AND (s.snapshot_time IS NULL OR s.snapshot_time <= $9) AS old_tier_two
 FROM active d
 LEFT JOIN partitions p USING(table_id,data_file_id)
 LEFT JOIN meta.ducklake_snapshot s ON (d.tier=1 OR $8) AND s.snapshot_id=d.begin_snapshot
 WHERE (d.table_name='heads' AND d.partition_id IS NULL) OR
   (d.table_name='current_events' AND p.indexes=ARRAY[0,1]::bigint[]
    AND p.parts[1] ~ '^[0-9]{1,4}$' AND p.parts[2] ~ '^([1-9]|1[012])$'
    AND EXISTS(SELECT 1 FROM meta.ducklake_partition_info i
      WHERE i.table_id=d.table_id AND i.partition_id=d.partition_id AND i.end_snapshot IS NULL))
), ordered AS (
 SELECT inputs.*,CASE WHEN tier=1 THEN $5::bigint ELSE $7::bigint END AS max_files,
   row_number() OVER files AS rank,
   sum(file_size_bytes) OVER files AS bytes_so_far,
   sum(record_count) OVER files AS rows_so_far
 FROM inputs
 WINDOW files AS (PARTITION BY table_name,partition_id,parts,tier ORDER BY begin_snapshot,data_file_id)
), groups AS (
 SELECT table_name,tier,min(begin_snapshot) AS oldest,
   array_agg(data_file_id ORDER BY rank) FILTER (WHERE fits) AS files,
   sum(file_size_bytes) FILTER (WHERE fits)::bigint AS bytes,
   array_agg(data_file_id ORDER BY rank) FILTER (WHERE fits AND old_tier_two) AS aged_files,
   sum(file_size_bytes) FILTER (WHERE fits AND old_tier_two)::bigint AS aged_bytes,
   min(coalesce(snapshot_time,$6)) FILTER (WHERE fits AND tier=1) AS raw_oldest,
   count(*) FILTER (WHERE fits)>= max(max_files) OR bool_or(NOT fits)
     OR sum(file_size_bytes) FILTER (WHERE fits)>= $2
     OR sum(record_count) FILTER (WHERE fits)>= max(max_rows) AS threshold
 FROM (
   SELECT *,rank <= max_files AND bytes_so_far <= $2 AND rows_so_far <= max_rows AS fits
   FROM ordered
   WHERE rank <= max_files+1
 ) bounded GROUP BY table_name,partition_id,parts,tier
), ready AS (
 SELECT table_name,tier,to_json(CASE WHEN tier=1 OR threshold THEN files ELSE aged_files END) AS file_ids,
   CASE WHEN tier=1 OR threshold THEN bytes ELSE aged_bytes END AS bytes
 FROM groups
 WHERE cardinality(files)>=2 AND (threshold OR raw_oldest<=$6 OR cardinality(aged_files)>=2)
 ORDER BY oldest, table_name, tier, files[1] LIMIT 1
), waiting AS (
 SELECT min(raw_oldest) FILTER (WHERE cardinality(files)>=2 AND raw_oldest>$6) AS pair_time,
   min(raw_oldest) FILTER (WHERE cardinality(files)=1) AS singleton_time
 FROM groups
)
SELECT coalesce(table_name,''),coalesce(tier,0),file_ids,coalesce(bytes,0),pair_time,singleton_time
FROM waiting LEFT JOIN ready ON true`
