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
	hostedCompactionSweepFiles    = 32
	hostedCompactionSweepBytes    = 8 << 20
	hostedCompactionSweepEvents   = 48_000
	hostedCompactionSweepHeads    = 120_000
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
	units        []hostedCompactionUnit
	raw          hostedCompactionRawSchedule
	ready        []byte
	pair, single sql.NullTime
	native       sql.NullBool
}

func (i *hostedCompactionInventory) fields() []any {
	return []any{&i.ready, &i.pair, &i.single}
}

func (i *hostedCompactionInventory) decode() error {
	if i.pair.Valid {
		i.raw.pair = i.pair.Time.Add(hostedCompactionTierOneAge)
	}
	if i.single.Valid {
		i.raw.singleton = i.single.Time.Add(hostedCompactionTierOneAge)
	}
	if len(i.ready) == 0 {
		return nil
	}
	var rows []struct {
		Table   string  `json:"table_name"`
		Tier    int     `json:"tier"`
		FileIDs []int64 `json:"files"`
		Bytes   int64   `json:"bytes"`
	}
	if err := json.Unmarshal(i.ready, &rows); err != nil {
		return err
	}
	for _, row := range rows {
		i.units = append(i.units, hostedCompactionUnit{table: row.Table, tier: row.Tier, fileIDs: row.FileIDs, bytes: row.Bytes})
	}
	return nil
}

func hostedCompactionPlanArgs(at time.Time, sweep any) []any {
	return []any{
		hostedCompactionInputBytes, hostedCompactionUnitBytes, hostedCompactionEventsRows, hostedCompactionHeadsRows,
		hostedCompactionTierOneFiles, at.Add(-hostedCompactionTierOneAge), hostedCompactionTierTwoFiles,
		sweep, at.Add(-hostedCompactionSweepAge), hostedCompactionSweepFiles, hostedCompactionSweepBytes,
		hostedCompactionSweepEvents, hostedCompactionSweepHeads,
	}
}

// The planner reads catalog metadata only. It orders the groups by their
// oldest input, so a busy month cannot keep an older eligible group waiting.
// The daily sweep can combine old files across tiers. Normal live work keeps
// tier-2 outputs out of the input set.
func (r *postgresNativeRegistry) planHostedCompaction(ctx context.Context, catalogID string, at time.Time, sweep bool) ([]hostedCompactionUnit, hostedCompactionRawSchedule, error) {
	ctx, cancel := r.metadataContext(ctx)
	defer cancel()
	schema := `"` + SharedNativeSchema(catalogID) + `"`
	var inventory hostedCompactionInventory
	err := r.db.QueryRowContext(ctx, strings.ReplaceAll(hostedCompactionPlanSQL, "meta.", schema+"."),
		directCatalogArgs(hostedCompactionPlanArgs(at, sweep))...).Scan(inventory.fields()...)
	if err != nil {
		return nil, hostedCompactionRawSchedule{}, hostedCompactionInventoryError(err)
	}
	err = inventory.decode()
	return inventory.units, inventory.raw, err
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
		threshold := "($14::boolean[])[" + ordinal + "]"
		schema := `"` + SharedNativeSchema(claim.catalogID) + `".`
		query := strings.NewReplacer("meta.", schema, "$8", sweep).Replace(hostedCompactionPlanSQL)
		native := strings.NewReplacer("meta.", schema, "$1", "false", "$2", "$15").Replace(hostedCompactionNeedsNativeSQL)
		queries = append(queries, "SELECT "+strconv.Itoa(i)+",plan.*, CASE WHEN plan.units IS NULL AND ("+sweep+" OR "+threshold+") THEN ("+native+") END FROM ("+query+") plan")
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
 SELECT t.table_name,d.table_id,d.data_file_id,d.begin_snapshot,d.partial_max,d.file_size_bytes,d.record_count,d.partition_id,
   right(d.path,18)='-compact-2.parquet' AS final,
   CASE WHEN right(d.path,18)='-compact-1.parquet' OR d.partial_max IS NOT NULL THEN 2 ELSE 1 END AS tier,
   CASE WHEN t.table_name='current_events' THEN $3::bigint ELSE $4::bigint END AS live_rows,
   CASE WHEN t.table_name='current_events' THEN $12::bigint ELSE $13::bigint END AS sweep_rows
 FROM meta.ducklake_table t
 JOIN meta.ducklake_data_file d USING(table_id)
 WHERE t.end_snapshot IS NULL AND t.table_name IN ('current_events','heads')
   AND d.end_snapshot IS NULL AND d.file_size_bytes BETWEEN 1 AND $1
   AND d.record_count BETWEEN 1 AND
     (CASE WHEN t.table_name='current_events' THEN $3::bigint ELSE $4::bigint END)/2
   AND d.file_format='parquet' AND d.encryption_key IS NULL AND d.mapping_id IS NULL
   AND ($8 OR right(d.path,18)<>'-compact-2.parquet')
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
   $8 AND (s.snapshot_time IS NULL OR s.snapshot_time <= $9) AS old
 FROM active d
 LEFT JOIN partitions p USING(table_id,data_file_id)
 LEFT JOIN meta.ducklake_snapshot s ON (d.tier=1 OR $8) AND s.snapshot_id=coalesce(d.partial_max,d.begin_snapshot)
 WHERE (d.table_name='heads' AND d.partition_id IS NULL) OR
   (d.table_name='current_events' AND p.indexes=ARRAY[0,1]::bigint[]
    AND p.parts[1] ~ '^[0-9]{1,4}$' AND p.parts[2] ~ '^([1-9]|1[012])$'
    AND EXISTS(SELECT 1 FROM meta.ducklake_partition_info i
      WHERE i.table_id=d.table_id AND i.partition_id=d.partition_id AND i.end_snapshot IS NULL))
), ordered AS (
 SELECT inputs.*,limits.*,
   row_number() OVER files AS rank,
   sum(file_size_bytes) OVER files AS bytes_so_far,
   sum(record_count) OVER files AS rows_so_far
 FROM inputs
 CROSS JOIN LATERAL (VALUES
   (tier,CASE WHEN tier=1 THEN $5::bigint ELSE $7::bigint END,$2::bigint,live_rows,NOT final),
   (3,$10::bigint,$11::bigint,sweep_rows,old AND file_size_bytes<=$11/2 AND record_count<=sweep_rows/2)
 ) AS limits(group_tier,max_files,max_bytes,max_rows,eligible)
 WHERE eligible
 WINDOW files AS (PARTITION BY table_name,partition_id,parts,group_tier ORDER BY begin_snapshot,data_file_id)
), groups AS (
 SELECT table_name,group_tier,min(begin_snapshot) AS oldest,
   array_agg(data_file_id ORDER BY rank) FILTER (WHERE fits) AS files,
   sum(file_size_bytes) FILTER (WHERE fits)::bigint AS bytes,
   min(coalesce(snapshot_time,$6)) FILTER (WHERE fits AND group_tier=1) AS raw_oldest,
   count(*) FILTER (WHERE fits)>= max(max_files) OR bool_or(NOT fits)
     OR sum(file_size_bytes) FILTER (WHERE fits)>= max(max_bytes)
     OR sum(record_count) FILTER (WHERE fits)>= max(max_rows) AS threshold
 FROM (
   SELECT *,rank <= max_files AND bytes_so_far <= max_bytes AND rows_so_far <= max_rows AS fits
   FROM ordered
   WHERE rank <= max_files+1
 ) bounded GROUP BY table_name,partition_id,parts,group_tier
), ready AS (
 SELECT DISTINCT ON (table_name) table_name,least(group_tier,2) AS tier,files,bytes,group_tier,oldest
 FROM groups
 WHERE cardinality(files)>=2 AND (group_tier=3 OR threshold OR raw_oldest<=$6)
 ORDER BY table_name,group_tier=3 DESC,oldest,group_tier,files[1]
), waiting AS (
 SELECT min(raw_oldest) FILTER (WHERE cardinality(files)>=2 AND raw_oldest>$6) AS pair_time,
   min(raw_oldest) FILTER (WHERE cardinality(files)=1) AS singleton_time
 FROM groups
)
SELECT (SELECT json_agg(ready ORDER BY group_tier=3 DESC,oldest,table_name,group_tier,files[1]) FROM ready) AS units,
       pair_time,singleton_time
FROM waiting`
