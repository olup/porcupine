package lake

import (
	"strconv"
	"strings"
)

// Queue the precise heads group (the sweep is group 3 but writes tier 2).
// Event tiers already identify the period progression.
var hostedCompactionJobPlanSQL = strings.Replace(hostedCompactionPlanSQL,
	"least(group_tier,2) AS tier", "group_tier AS tier", 1)

func hostedCompactionClaimLimits(inputBytes int64) (bytes, eventsRows, headsRows int64) {
	// Reserve half the decoder workspace for variable-width values.
	return inputBytes,
		min(hostedCompactionEventsRows, inputBytes/(2*21*directParquetCellBytes)),
		min(hostedCompactionHeadsRows, inputBytes/(2*7*directParquetCellBytes))
}

// Reuse the period and eligibility inventory from the scheduler. Match every
// queued anchor before applying the runner's narrower memory limits. The
// matching group can grow as new files arrive; different periods cannot join
// it. An absent group is stale, whereas a matching group with no fitting
// prefix reports a runner budget failure.
//
// For L1, a smaller prefix accounts for compressed JSON expansion. Closed
// periods use their scratch-backed streaming bounds and scheduler
// ordering, including eligible legacy final-tier files. A runner with a
// smaller memory workspace only upgrades such inputs when there is actual
// pending or pre-streaming work, not when all have its small-layout marker.
type closedCompactionClaimLimits struct {
	bytes, rows, files int64
}

func (s *DuckLakeStore) closedCompactionClaimLimits() closedCompactionClaimLimits {
	return closedCompactionLimitsFor(s.memoryBudget.EngineBytes(), s.Config.Hosted)
}

func closedCompactionLimitsFor(engineBytes int64, hosted bool) closedCompactionClaimLimits {
	if !hosted || engineBytes >= 1<<30 {
		return closedCompactionClaimLimits{directClosedCompactionInputBytes, directClosedCompactionMaxRows, directClosedCompactionMaxFiles}
	}
	if closedCompactionSortBytes(engineBytes) == 0 {
		return closedCompactionClaimLimits{}
	}
	// The minimum sort fits, but the remaining Go and native allocations
	// also matter. Use modest immutable-file prefixes on smaller workers.
	bytes := engineBytes / 16
	return closedCompactionClaimLimits{bytes, engineBytes / 2048, min(32, bytes>>20)}
}

func (l closedCompactionClaimLimits) sql() string {
	return strings.NewReplacer(
		"$runner_closed_bytes", strconv.FormatInt(l.bytes, 10),
		"$runner_closed_rows", strconv.FormatInt(l.rows, 10),
		"$runner_closed_files", strconv.FormatInt(l.files, 10),
		"$runner_upgrade_small", strconv.FormatBool(l.bytes == directClosedCompactionInputBytes),
	).Replace(hostedCompactionClaimPlanTemplate)
}

var hostedCompactionClaimPlanSQL = (closedCompactionClaimLimits{
	directClosedCompactionInputBytes, directClosedCompactionMaxRows, directClosedCompactionMaxFiles,
}).sql()

var hostedCompactionClaimPlanTemplate = strings.NewReplacer(
	"), ready AS (", "),"+hostedCompactionClaimSelectionSQL+", ready AS (",
	"SELECT * FROM (SELECT * FROM event_ready UNION ALL SELECT * FROM heads_ready) candidates\n ORDER BY oldest,table_name LIMIT 1",
	`SELECT * FROM claim_ready`).Replace(hostedCompactionPlanSQL)

const hostedCompactionClaimSelectionSQL = `
claim_candidates AS (
 SELECT 'heads'::text AS table_name,group_tier AS tier,partition_id,NULL::timestamp AS period_start,NULL::timestamp AS month_start,
   begin_snapshot,data_file_id,file_size_bytes,record_count,
   least(max_bytes,$18::bigint) AS budget,least(max_rows,$20::bigint) AS row_budget,max_files,0::bigint AS preferred_budget,
   true AS pending,begin_snapshot AS order_snapshot
 FROM ordered
 WHERE $21::text='heads' AND group_tier=$17
 UNION ALL
 SELECT 'current_events',target,partition_id,period_start,month_start,
   begin_snapshot,data_file_id,file_size_bytes,record_count,
   least(max_bytes,$18::bigint),least(max_rows,$19::bigint),max_files,least(max_bytes,$18::bigint/4),
   level<target,-input_snapshot
 FROM event_ranked
 WHERE $21::text='current_events' AND target=$17 AND target=1 AND bounded
 UNION ALL
 SELECT 'current_events',target,partition_id,period_start,month_start,
   begin_snapshot,data_file_id,file_size_bytes,record_count,
   least(max_bytes,$runner_closed_bytes::bigint),least(max_rows,$runner_closed_rows::bigint),least(max_files,$runner_closed_files::bigint),0::bigint,
   level<target OR (NOT streamed AND (NOT small_streamed OR $runner_upgrade_small::boolean)),rank
 FROM event_ordered
 WHERE $21::text='current_events' AND target=$17 AND target>=2
), claim_groups AS (
 SELECT *,
   count(*) FILTER (WHERE data_file_id=ANY($16::bigint[])) OVER period AS anchors
 FROM claim_candidates
 WINDOW period AS (PARTITION BY table_name,tier,partition_id,month_start,period_start)
), claim_eligible AS (
 SELECT *,
   file_size_bytes<=CASE WHEN table_name='heads' THEN budget/2 ELSE budget END AND record_count<=CASE WHEN table_name='heads' THEN row_budget/2 ELSE row_budget END AS fits_runner,
   table_name='current_events' AND file_size_bytes<=preferred_budget AND record_count<=row_budget AS fits_preferred
 FROM claim_groups WHERE anchors=cardinality($16::bigint[])
), claim_ranked AS (
 SELECT *,
   count(*) FILTER (WHERE fits_runner) OVER files AS rank,
   sum(file_size_bytes) FILTER (WHERE fits_runner) OVER files AS bytes_so_far,
   sum(record_count) FILTER (WHERE fits_runner) OVER files AS rows_so_far,
   count(*) FILTER (WHERE fits_preferred) OVER files AS preferred_rank,
   sum(file_size_bytes) FILTER (WHERE fits_preferred) OVER files AS preferred_bytes_so_far,
   sum(record_count) FILTER (WHERE fits_preferred) OVER files AS preferred_rows_so_far
 FROM claim_eligible
 WINDOW files AS (PARTITION BY table_name,tier,partition_id,month_start,period_start
   ORDER BY pending DESC,order_snapshot,data_file_id)
), claim_fit AS (
 SELECT *,
   fits_runner AND rank<=max_files AND bytes_so_far<=budget AND rows_so_far<=row_budget AS fits,
   fits_preferred AND preferred_rank<=max_files AND preferred_bytes_so_far<=preferred_budget AND preferred_rows_so_far<=row_budget AS preferred_fits
 FROM claim_ranked
), claim_prefixes AS (
 SELECT table_name,tier,min(begin_snapshot) AS oldest,
   array_agg(data_file_id ORDER BY rank) FILTER (WHERE fits) AS files,
   sum(file_size_bytes) FILTER (WHERE fits)::bigint AS bytes,
   bool_or(pending) FILTER (WHERE fits) AS has_pending,
   array_agg(data_file_id ORDER BY preferred_rank) FILTER (WHERE preferred_fits) AS preferred_files,
   sum(file_size_bytes) FILTER (WHERE preferred_fits)::bigint AS preferred_bytes,
   bool_or(pending) FILTER (WHERE preferred_fits) AS preferred_pending
 FROM claim_fit
 GROUP BY table_name,tier,partition_id,month_start,period_start
), claim_ready AS (
 SELECT table_name,CASE WHEN table_name='heads' THEN least(tier,2) ELSE tier END AS tier,
   to_json(CASE WHEN preferred_pending AND (cardinality(preferred_files)>=2 OR
        (cardinality($16::bigint[])=1 AND cardinality(preferred_files)=1)) THEN preferred_files
      WHEN has_pending AND (cardinality(files)>=2 OR
        (table_name='current_events' AND (tier>=2 OR cardinality($16::bigint[])=1))) THEN files END) AS file_ids,
   CASE WHEN preferred_pending AND (cardinality(preferred_files)>=2 OR
        (cardinality($16::bigint[])=1 AND cardinality(preferred_files)=1)) THEN preferred_bytes
      ELSE bytes END AS bytes,oldest
 FROM claim_prefixes
 LIMIT 1
)`
