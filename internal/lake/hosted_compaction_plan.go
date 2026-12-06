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
	hostedCompactionEventAge      = 15 * time.Minute
	hostedCompactionTierTwoFiles  = 7
	hostedCompactionSmallBytes    = 8 << 20
	hostedCompactionEventsRows    = 100_000
	hostedCompactionHeadsRows     = 300_000
	hostedCompactionSweep         = 24 * time.Hour
	hostedCompactionSweepAge      = time.Hour
	hostedCompactionPrefetchTime  = 250 * time.Millisecond
	hostedCompactionSweepFiles    = 32
	hostedCompactionSweepBytes    = 8 << 20
	hostedCompactionSweepHeads    = 120_000

	// Stream closed periods independently of the live writer's memory limits.
	directClosedCompactionInputBytes = 256 << 20
	directClosedCompactionMaxRows    = 4_000_000
	directClosedCompactionMaxFiles   = 128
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
		i.raw.pair = i.pair.Time
	}
	if i.single.Valid {
		i.raw.singleton = i.single.Time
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
		sweep, at.Add(-hostedCompactionSweepAge), hostedCompactionSweepFiles, hostedCompactionSweepBytes,
		at.Add(-hostedCompactionEventAge), hostedCompactionSweepHeads, at, hostedCompactionSmallBytes,
	}
}

// The planner reads catalog metadata only. Event files advance through UTC
// periods; heads retain the original size-based merge policy.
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
		threshold := "($16::boolean[])[" + ordinal + "]"
		schema := `"` + SharedNativeSchema(claim.catalogID) + `".`
		query := strings.NewReplacer("meta.", schema, "$8", sweep).Replace(hostedCompactionPlanSQL)
		native := strings.NewReplacer("meta.", schema, "$1", "false", "$2", "$17").Replace(hostedCompactionNeedsNativeSQL)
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
    OR key IN ('parquet_compression','parquet_compression_level')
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

// Newest pending inputs are selected first. The output's partial_max marks
// the planning frontier: older remaining files are backlog rather than late
// arrivals. Closed periods can also consolidate undersized current-tier
// files in pairs or larger groups. Require an old-format input for such an
// upgrade so even a rewrite that expands to multiple new files makes progress.
// Fold each metadata stream by file ID in one aggregate rather than joining
// several underestimated catalog relations: PostgreSQL can otherwise choose
// a nested loop that scans per-file partition and column statistics repeatedly.
var hostedCompactionPlanSQL = strings.ReplaceAll(`
WITH `+hostedCompactionHeadsInventorySQL+`, inputs AS (
 SELECT d.*,s.snapshot_time,
   $8 AND (s.snapshot_time IS NULL OR s.snapshot_time <= $9) AS old
 FROM active d
 LEFT JOIN meta.ducklake_snapshot s ON (d.tier=1 OR $8) AND s.snapshot_id=coalesce(d.partial_max,d.begin_snapshot)
 WHERE d.partition_id IS NULL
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
 WINDOW files AS (PARTITION BY table_name,partition_id,group_tier ORDER BY begin_snapshot,data_file_id)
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
 ) bounded GROUP BY table_name,partition_id,group_tier
), heads_ready AS (
 SELECT table_name,least(group_tier,2) AS tier,to_json(files) AS file_ids,bytes,oldest
 FROM groups
 WHERE cardinality(files)>=2 AND (group_tier=3 OR threshold OR raw_oldest<=$6)
 ORDER BY group_tier=3 DESC,oldest,table_name,group_tier,files[1] LIMIT 1
), heads_waiting AS (
 SELECT min(raw_oldest) FILTER (WHERE cardinality(files)>=2 AND raw_oldest>$6) + ($14::timestamptz-$6::timestamptz) AS pair_time,
   min(raw_oldest) FILTER (WHERE cardinality(files)=1) + ($14::timestamptz-$6::timestamptz) AS singleton_time
 FROM groups
), `+hostedCompactionEventInventorySQL+`, event_ranked AS (
 SELECT *,CASE WHEN target=1 THEN $5::bigint ELSE $closed_files::bigint END AS max_files,
   count(*) FILTER (WHERE level=target) OVER period AS final_count,
   max(input_snapshot) FILTER (WHERE level=target) OVER period AS final_snapshot,
   count(*) FILTER (WHERE bounded AND level<target) OVER period AS pending_count,
   sum(file_size_bytes) FILTER (WHERE bounded AND level<target) OVER period AS pending_bytes,
   min(input_snapshot) FILTER (WHERE bounded AND level<target) OVER period AS oldest_pending_snapshot,
   bool_or(level>0 OR legacy) FILTER (WHERE bounded AND level<target) OVER period AS pending_promotion,
   count(*) FILTER (WHERE level=target AND NOT streamed AND file_size_bytes<=max_bytes/2 AND record_count<=max_rows/2) OVER period AS old_small_count,
   sum(file_size_bytes) OVER period AS period_bytes
 FROM event_bounded
 WINDOW period AS (PARTITION BY partition_id,month_start,target,period_start)
), event_eligible AS (
 SELECT *,final_count=0 OR pending_count>=$7 OR pending_bytes>=$15
       OR pending_promotion OR oldest_pending_snapshot<=final_snapshot AS pending_ready
 FROM event_ranked
), event_ordered AS (
 SELECT *,
   row_number() OVER candidates AS rank,
   sum(file_size_bytes) OVER candidates AS bytes_so_far,
   sum(record_count) OVER candidates AS rows_so_far
 FROM event_eligible
 WHERE bounded AND (
   target=1
   OR (level<target AND pending_ready)
   OR (level=target AND period_start IS NOT NULL AND file_size_bytes<=max_bytes/2 AND record_count<=max_rows/2
       AND (NOT streamed OR old_small_count=1 OR pending_ready))
 )
 WINDOW candidates AS (PARTITION BY partition_id,month_start,target,period_start
   ORDER BY level<target DESC,CASE WHEN level=target THEN streamed END,input_snapshot DESC,data_file_id)
), event_units AS (
 SELECT target,period_start,min(begin_snapshot) AS oldest,max(final_count) AS finals,
   max(pending_count) AS pending,max(pending_bytes) AS pending_bytes,max(period_bytes) AS period_bytes,
   array_agg(data_file_id ORDER BY rank) FILTER (WHERE fits) AS files,
   sum(file_size_bytes) FILTER (WHERE fits)::bigint AS bytes,
   count(*) FILTER (WHERE fits AND level<target) AS selected_pending,
   count(*) FILTER (WHERE fits AND level=target AND NOT streamed) AS selected_unstreamed,
   count(*) FILTER (WHERE fits AND level<target AND (level>0 OR legacy OR input_snapshot<=final_snapshot)) AS selected_legacy,
   min(written_at) FILTER (WHERE level<target) AS raw_oldest,
   bool_or(NOT fits) AS exceeded
 FROM (
   SELECT *,rank<=max_files AND bytes_so_far<=max_bytes AND rows_so_far<=max_rows AS fits
   FROM event_ordered WHERE rank<=max_files+1
 ) bounded_groups
 GROUP BY partition_id,month_start,target,period_start
), event_ready AS (
 SELECT 'current_events' AS table_name,target AS tier,to_json(files) AS file_ids,bytes,oldest
 FROM event_units
 WHERE
   (
    (target=1 AND selected_pending>0 AND (
      (finals=0 AND pending>=2 AND (cardinality(files)>=$5 OR exceeded OR raw_oldest<=$12))
      OR (finals>0 AND (selected_legacy>0 OR pending>=$7 OR pending_bytes>=$15))))
    OR (target>=2 AND (target=4 OR period_bytes>=$15)
      AND (selected_pending>0 OR (selected_unstreamed>0 AND cardinality(files)>=2))))
 ORDER BY oldest,tier,files[1] LIMIT 1
), event_waiting AS (
 SELECT least(min(
    CASE WHEN target=1 AND finals=0 AND pending>=2 AND raw_oldest>$12
      THEN raw_oldest+($14::timestamptz-$12::timestamptz) END),
    (SELECT min(promotion_due) FROM event_groups WHERE promotion_due>$14)) AS pair_time,
   min(raw_oldest+($14::timestamptz-$12::timestamptz)) FILTER
     (WHERE target=1 AND finals=0 AND pending=1) AS singleton_time
 FROM event_units
), ready AS (
 SELECT * FROM (SELECT * FROM event_ready UNION ALL SELECT * FROM heads_ready) candidates
 ORDER BY oldest,table_name LIMIT 1
), waiting AS (
 SELECT least(h.pair_time,e.pair_time) AS pair_time,least(h.singleton_time,e.singleton_time) AS singleton_time
 FROM heads_waiting h CROSS JOIN event_waiting e
)
SELECT coalesce(table_name,''),coalesce(tier,0),file_ids,coalesce(bytes,0),pair_time,singleton_time
FROM waiting LEFT JOIN ready ON true`, "$closed_files", strconv.Itoa(directClosedCompactionMaxFiles))

// Share the input eligibility and period target inventory with hosted file sampling.
const hostedCompactionHeadsInventorySQL = `active AS MATERIALIZED (
 SELECT t.table_name,d.table_id,d.data_file_id,d.begin_snapshot,d.partial_max,d.file_size_bytes,d.record_count,d.partition_id,
   right(d.path,18)='-compact-2.parquet' AS final,
   CASE WHEN right(d.path,18)='-compact-1.parquet' OR d.partial_max IS NOT NULL THEN 2 ELSE 1 END AS tier,
   $4::bigint AS live_rows,$13::bigint AS sweep_rows
 FROM meta.ducklake_table t
 JOIN meta.ducklake_data_file d USING(table_id)
 WHERE t.end_snapshot IS NULL AND t.table_name='heads'
   AND d.end_snapshot IS NULL AND d.file_size_bytes BETWEEN 1 AND $1
   AND d.record_count BETWEEN 1 AND $4::bigint/2
   AND d.file_format='parquet' AND d.encryption_key IS NULL AND d.mapping_id IS NULL
   AND ($8 OR right(d.path,18)<>'-compact-2.parquet')
   AND NOT EXISTS(SELECT 1 FROM meta.ducklake_delete_file x WHERE x.table_id=d.table_id AND x.data_file_id=d.data_file_id)
)`

var hostedCompactionEventInventorySQL = strings.NewReplacer(
	"$closed_bytes", strconv.Itoa(directClosedCompactionInputBytes),
	"$closed_rows", strconv.Itoa(directClosedCompactionMaxRows),
).Replace(hostedCompactionEventInventoryTemplate)

const hostedCompactionEventInventoryTemplate = `event_tables AS MATERIALIZED (
 SELECT table_id FROM meta.ducklake_table
 WHERE end_snapshot IS NULL AND table_name='current_events'
), event_active AS MATERIALIZED (
 SELECT d.table_id,d.data_file_id,d.begin_snapshot,d.partition_id,d.file_size_bytes,d.record_count,d.path,d.partial_max,
        coalesce(s.snapshot_time,$12::timestamptz) AS written_at
 FROM event_tables t
 JOIN meta.ducklake_data_file d USING(table_id)
 LEFT JOIN meta.ducklake_snapshot s ON s.snapshot_id=coalesce(d.partial_max,d.begin_snapshot)
 WHERE d.end_snapshot IS NULL AND d.file_size_bytes>0 AND d.record_count>0
   AND d.file_format='parquet' AND d.encryption_key IS NULL AND d.mapping_id IS NULL
   AND NOT EXISTS(SELECT 1 FROM meta.ducklake_delete_file x WHERE x.table_id=d.table_id AND x.data_file_id=d.data_file_id)
   AND EXISTS(SELECT 1 FROM meta.ducklake_partition_info i
     WHERE i.table_id=d.table_id AND i.partition_id=d.partition_id AND i.end_snapshot IS NULL)
), event_time_columns AS MATERIALIZED (
 SELECT col.table_id,col.column_id FROM meta.ducklake_column col
 JOIN event_tables t USING(table_id)
 WHERE col.column_name='event_time' AND col.end_snapshot IS NULL
), event_metadata AS MATERIALIZED (
 SELECT table_id,data_file_id,max(begin_snapshot) AS begin_snapshot,max(partition_id) AS partition_id,
   max(file_size_bytes) AS file_size_bytes,max(record_count) AS record_count,max(path) AS path,
   max(partial_max) AS partial_max,max(written_at) AS written_at,
   max(partition_value) FILTER (WHERE partition_key_index=0) AS year_part,
   max(partition_value) FILTER (WHERE partition_key_index=1) AS month_part,
   CASE WHEN count(*) FILTER (WHERE kind=2)=1 THEN max(min_bound) END AS min_bound,
   CASE WHEN count(*) FILTER (WHERE kind=2)=1 THEN max(max_bound) END AS max_bound
 FROM (
   SELECT d.table_id,d.data_file_id,0 AS kind,d.begin_snapshot,d.partition_id,d.file_size_bytes,d.record_count,
     d.path,d.partial_max,d.written_at,NULL::bigint AS partition_key_index,NULL::text AS partition_value,
     NULL::text AS min_bound,NULL::text AS max_bound
   FROM event_active d
   UNION ALL
   SELECT v.table_id,v.data_file_id,1,NULL,NULL,NULL,NULL,NULL,NULL,NULL,v.partition_key_index,v.partition_value,NULL,NULL
   FROM meta.ducklake_file_partition_value v JOIN event_tables t USING(table_id)
   UNION ALL
   SELECT st.table_id,st.data_file_id,2,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,
     CASE WHEN st.min_is_exact THEN st.min_value END,CASE WHEN st.max_is_exact THEN st.max_value END
   FROM meta.ducklake_file_column_stats st JOIN event_time_columns c USING(table_id,column_id)
 ) sources
 GROUP BY table_id,data_file_id
 HAVING count(*) FILTER (WHERE kind=0)=1
    AND count(*) FILTER (WHERE kind=1)=2
    AND count(*) FILTER (WHERE kind=1 AND partition_key_index=0)=1
    AND count(*) FILTER (WHERE kind=1 AND partition_key_index=1)=1
), event_inventory AS MATERIALIZED (
 SELECT data_file_id,begin_snapshot,partition_id,file_size_bytes,record_count,
   coalesce(partial_max,begin_snapshot) AS input_snapshot,
   path ~ '-compact-[12]\.parquet$' AS legacy,
   path ~ '(^|/)ducklake-([0-9a-f-]{36}-)?[0-9a-f-]{36}-closed-v1(-person(-bucket)?(-full)?-v1-[0-9]+)?(-props-v1-[A-Za-z0-9_.-]+)?-period-[234]\.parquet$' AS streamed,
   path ~ '(^|/)ducklake-([0-9a-f-]{36}-)?[0-9a-f-]{36}-closed-small-v1(-person(-bucket)?(-full)?-v1-[0-9]+)?(-props-v1-[A-Za-z0-9_.-]+)?-period-[234]\.parquet$' AS small_streamed,
   coalesce(substring(path FROM '-period-([1-4])\.parquet$')::integer,0) AS level,
   make_date(year_part::integer,month_part::integer,1)::timestamp AS month_start,
   CASE WHEN min_bound ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2} ' THEN
     min_bound::timestamptz AT TIME ZONE 'UTC' END AS min_time,
   CASE WHEN max_bound ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2} ' THEN
     max_bound::timestamptz AT TIME ZONE 'UTC' END AS max_time,
   written_at
 FROM event_metadata
 WHERE CASE WHEN year_part ~ '^[0-9]{1,4}$' THEN year_part::integer END BETWEEN 1 AND 9999
   AND month_part ~ '^([1-9]|1[012])$'
), event_bounds AS (
 SELECT *,month_start+interval '1 month' AS month_end,
   CASE WHEN min_time>=month_start AND max_time<month_start+interval '1 month' AND min_time<=max_time
     THEN min_time ELSE month_start END AS lower_time,
   CASE WHEN min_time>=month_start AND max_time<month_start+interval '1 month' AND min_time<=max_time
     THEN max_time ELSE month_start+interval '1 month'-interval '1 microsecond' END AS upper_time
 FROM event_inventory
), event_periods AS (
 SELECT *,least(date_trunc('week',upper_time)+interval '1 week',month_end) AS week_end,
   date_trunc('day',upper_time)+interval '26 hours' AS day_close,
   $14::timestamptz AT TIME ZONE 'UTC' AS now_utc
 FROM event_bounds
), event_targets AS (
 SELECT *,greatest(level,CASE WHEN month_end<=now_utc THEN 4
   WHEN week_end<=now_utc THEN 3 WHEN day_close<=now_utc THEN 2 ELSE 1 END) AS target
 FROM event_periods
), event_groups AS (
 SELECT *,
   CASE target
     WHEN 4 THEN month_start
     WHEN 3 THEN CASE WHEN date_trunc('week',lower_time)=date_trunc('week',upper_time)
                   THEN greatest(date_trunc('week',lower_time),month_start) END
     WHEN 2 THEN CASE WHEN date_trunc('day',lower_time)=date_trunc('day',upper_time)
                   THEN date_trunc('day',lower_time) END
     ELSE CASE WHEN date_trunc('hour',lower_time)=date_trunc('hour',upper_time)
                   THEN date_trunc('hour',lower_time) END
   END AS period_start,
   (CASE target WHEN 3 THEN month_end WHEN 2 THEN week_end WHEN 1 THEN least(day_close,week_end,month_end) END)
      AT TIME ZONE 'UTC' AS promotion_due,
   CASE WHEN target=1 THEN $2::bigint ELSE $closed_bytes::bigint END AS max_bytes,
   CASE WHEN target=1 THEN $3::bigint ELSE $closed_rows::bigint END AS max_rows
 FROM event_targets
), event_bounded AS (
 SELECT *,file_size_bytes<=max_bytes AND record_count<=max_rows AS bounded
 FROM event_groups
)`
