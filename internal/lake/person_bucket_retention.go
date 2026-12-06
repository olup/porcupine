package lake

import (
	"fmt"
	"strings"
	"time"
)

// Summarize raw aliases into sparse blocks of 64 periods before joining
// identity links. OR is idempotent across repeat events and aliases, including
// the same person's identified ID. Blocks are absolute, not relative to the
// query window, so sparse and pre-epoch activity needs no special window bound.
func personBucketRetentionSQL(template personBucketTemplate, bucket, buckets int, window *QueryTimeRange) (string, bool) {
	unit, event := "day", "$event"
	period := "CAST(event_time AS DATE)"
	epoch, daysPerPeriod := "1970-01-01", 1
	switch template.name {
	case "retention":
	case "heavy-retention", "heavy-retention-profile":
		unit = "week"
		period = "CAST(date_trunc('week',event_time) AS DATE)"
		epoch, daysPerPeriod = "1970-01-05", 7 // Monday, as in DuckDB's date_trunc.
		if template.name == "heavy-retention-profile" {
			event = "'page_viewed'"
		}
	default:
		return "", false
	}
	var rawPredicate, personPredicate string
	if buckets > 1 {
		// An alias may hash to the requested bucket itself or be mapped into
		// it by a link. Only the resolved ID determines final membership.
		rawPredicate = fmt.Sprintf(` AND (hash(distinct_id) %% %[1]d = %[2]d
 OR distinct_id IN (SELECT anonymous_id FROM person_links WHERE hash(identified_id) %% %[1]d = %[2]d))`, buckets, bucket)
		personPredicate = fmt.Sprintf(" AND hash(person_id) %% %d = %d", buckets, bucket)
	}
	if origin, width := retentionMaskWindow(window, daysPerPeriod); width > 0 {
		return personBucketBoundedRetentionSQL(unit, origin, period, event, rawPredicate, personPredicate, daysPerPeriod, width), true
	}
	return fmt.Sprintf(`WITH retention_periods AS (
 SELECT distinct_id,date_diff('%[1]s',DATE '%[2]s',%[3]s) AS period
 FROM raw_events WHERE event=%[4]s%[5]s
), retention_slots AS (
 SELECT distinct_id,period,((period %% 64 + 64) %% 64) AS slot
 FROM retention_periods
), retention_alias_blocks AS (
 SELECT distinct_id,(period-slot)//64 AS block,min(period) AS first_period,
        bit_or(1::UBIGINT << CAST(coalesce(slot,0) AS UBIGINT)) AS presence
 FROM retention_slots GROUP BY distinct_id,block
), retention_resolved AS (
 SELECT coalesce(l.identified_id,a.distinct_id) AS person_id,a.block,a.first_period,a.presence
 FROM retention_alias_blocks a LEFT JOIN person_links l ON l.anonymous_id=a.distinct_id
), retention_person_blocks AS MATERIALIZED (
 SELECT person_id,block,min(first_period) AS first_period,bit_or(presence) AS presence
 FROM retention_resolved WHERE nullif(person_id,'') IS NOT NULL%[6]s
 GROUP BY person_id,block
), retention_cohorts AS (
 SELECT person_id,min(first_period) AS cohort FROM retention_person_blocks GROUP BY person_id
), retention_matrix AS (
 SELECT c.cohort,p.block,[%[7]s] AS counts
 FROM retention_person_blocks p JOIN retention_cohorts c ON c.person_id=p.person_id
 GROUP BY c.cohort,p.block
), retention_cells AS (
 SELECT cohort,block,unnest(counts) AS people,generate_subscripts(counts,1)-1 AS slot
 FROM retention_matrix
)
SELECT DATE '%[2]s' + CAST(cohort*%[8]d AS INTEGER) AS cohort_%[1]s,
       block*64+slot-cohort AS %[1]s_number,
       CAST(people AS BIGINT) AS people
FROM retention_cells WHERE people>0 ORDER BY cohort_%[1]s,%[1]s_number`,
		unit, epoch, period, event, rawPredicate, personPredicate, personBucketRetentionCounters(64), daysPerPeriod), true
}

// The raw CTE already enforces the half-open UTC window. A bounded window can
// use one mask per person, avoiding block materialization and a cohort join.
// Include both boundary periods when the upper endpoint is inside a period.
func retentionMaskWindow(window *QueryTimeRange, daysPerPeriod int) (string, int) {
	if window == nil || !window.From.Before(window.To) {
		return "", 0
	}
	from := window.From.UTC()
	origin := time.Date(from.Year(), from.Month(), from.Day(), 0, 0, 0, 0, time.UTC)
	if daysPerPeriod == 7 {
		origin = origin.AddDate(0, 0, -((int(origin.Weekday()) + 6) % 7))
	}
	// DuckDB uses BC notation for nonpositive years. Keep the sparse
	// fixed-epoch path for windows whose anchor is outside ISO years.
	if origin.Year() < 1 || origin.Year() > 9999 {
		return "", 0
	}
	for width := 1; width <= 64; width++ {
		if !window.To.After(origin.AddDate(0, 0, width*daysPerPeriod)) {
			return origin.Format("2006-01-02"), width
		}
	}
	return "", 0
}

func personBucketBoundedRetentionSQL(unit, origin, period, event, rawPredicate, personPredicate string, daysPerPeriod, width int) string {
	return fmt.Sprintf(`WITH retention_periods AS (
 SELECT distinct_id,date_diff('%[1]s',DATE '%[2]s',%[3]s) AS period
 FROM raw_events WHERE event=%[4]s%[5]s
), retention_alias_masks AS (
 SELECT distinct_id,bit_or(1::UBIGINT << CAST(period AS UBIGINT)) AS presence
 FROM retention_periods GROUP BY distinct_id
), retention_resolved AS (
 SELECT coalesce(l.identified_id,a.distinct_id) AS person_id,a.presence
 FROM retention_alias_masks a LEFT JOIN person_links l ON l.anonymous_id=a.distinct_id
), retention_people AS (
 SELECT person_id,bit_or(presence) AS presence
 FROM retention_resolved WHERE nullif(person_id,'') IS NOT NULL%[6]s
 GROUP BY person_id
), retention_matrix AS (
 SELECT CAST(bit_count((~presence) & (presence-1)) AS BIGINT) AS cohort,[%[7]s] AS counts
 FROM retention_people GROUP BY cohort
), retention_cells AS (
 SELECT cohort,unnest(counts) AS people,generate_subscripts(counts,1)-1 AS slot
 FROM retention_matrix
)
SELECT DATE '%[2]s' + CAST(cohort*%[8]d AS INTEGER) AS cohort_%[1]s,
       slot-cohort AS %[1]s_number,
       CAST(people AS BIGINT) AS people
FROM retention_cells WHERE people>0 ORDER BY cohort_%[1]s,%[1]s_number`,
		unit, origin, period, event, rawPredicate, personPredicate, personBucketRetentionCounters(width), daysPerPeriod)
}

// Fixed-size counters per observed cohort/block avoid exploding a dense or
// high-cardinality mask into person-by-period rows before aggregation.
func personBucketRetentionCounters(width int) string {
	counters := make([]string, width)
	for i := range counters {
		counters[i] = fmt.Sprintf("sum((presence >> %d) & 1)", i)
	}
	return strings.Join(counters, ",")
}
