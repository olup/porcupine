package lake

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math/bits"
	"time"

	duckdb "github.com/duckdb/duckdb-go/v2"
)

const maxPersonBuckets = 128

// The manifest's physical row counts conservatively include deleted events and
// rows in overlapping files outside the requested range.
func personBucketCount(manifest *queryOwnedManifest, window *QueryTimeRange, memoryMB int) int {
	// A measured 9.4M-row distinct query uses about 542 MiB. Leave room
	// for joins, aggregate state, and the engine's other allocations.
	rowsPerBucket := int64(max(memoryMB, 1)) * 16000
	var rows int64
	for _, file := range manifest.files {
		if file.table == "current_events" && file.overlaps(window) {
			// Saturate the estimate before adding more catalog rows.
			rows += min(file.rows, rowsPerBucket*maxPersonBuckets-rows)
			if rows >= rowsPerBucket*maxPersonBuckets {
				return maxPersonBuckets
			}
		}
	}
	return max(1, int((rows+rowsPerBucket-1)/rowsPerBucket))
}

// The daily-volume recipe also has explicit SQL bounds. Use them only for
// planning (the original SQL still controls filtering). Unparseable casts leave
// the request's existing estimate unchanged.
func personBucketWindow(template personBucketTemplate, window *QueryTimeRange, params map[string]string) *QueryTimeRange {
	if template.name != "daily-volume" {
		return window
	}
	from, fromErr := time.Parse(time.RFC3339Nano, params["start"])
	to, toErr := time.Parse(time.RFC3339Nano, params["end"])
	if fromErr != nil || toErr != nil || !from.Before(to) {
		return window
	}
	// DuckDB casts to microsecond precision. Widen rather than risk
	// underestimating at an endpoint.
	from, to = from.Truncate(time.Microsecond), to.Truncate(time.Microsecond).Add(time.Microsecond)
	if window != nil {
		if window.From.After(from) {
			from = window.From
		}
		if window.To.Before(to) {
			to = window.To
		}
	}
	return &QueryTimeRange{From: from, To: to}
}

func personBucketCTE(source string, window *QueryTimeRange, bucket, buckets int) string {
	predicate := fmt.Sprintf("COALESCE(hash(person_id),0) %% %d = %d", buckets, bucket)
	if window != nil {
		predicate += " AND " + eventTimeBound(window.From, true) + " AND " + eventTimeBound(window.To, false)
	}
	return "WITH events AS NOT MATERIALIZED (SELECT * FROM " + source + " WHERE " + predicate + ") "
}

// These views have already been bound to the project's immutable snapshot,
// including position deletes. Only the recognized, duplicate-insensitive
// templates may bypass the public projection's profile join.
func personBucketRawCTE(window *QueryTimeRange) string {
	predicate := "identity_snapshot=''"
	if window != nil {
		predicate += " AND " + eventTimeBound(window.From, true) + " AND " + eventTimeBound(window.To, false)
	}
	return "WITH raw_events AS NOT MATERIALIZED (SELECT distinct_id,event,event_time,timestamp FROM " + queryOwnedEventsTable + " WHERE " + predicate + "), " +
		"person_links AS NOT MATERIALIZED (SELECT anonymous_id,identified_id FROM temp.main._pc_owned_identity_links) "
}

func personResolvedBucketPredicate(bucket, buckets int) string {
	if buckets == 1 {
		return "true"
	}
	return fmt.Sprintf("COALESCE(hash(COALESCE(l.identified_id,e.distinct_id)),0) %% %d = %d", buckets, bucket)
}

func personBucketDistinctSQL(bucket, buckets int) string {
	filter := "distinct_id IS NOT NULL"
	if buckets > 1 {
		// A raw ID can resolve into a different bucket. Include links into
		// this bucket before the raw DISTINCT, then check exact membership
		// after resolution. This also bounds the expensive raw grouping
		// when an out-of-memory retry subdivides a bucket.
		filter += fmt.Sprintf(" AND (hash(distinct_id) %% %d = %d OR distinct_id IN (SELECT anonymous_id FROM person_links WHERE hash(identified_id) %% %d = %d))", buckets, bucket, buckets, bucket)
	}
	return "SELECT count(DISTINCT nullif(COALESCE(l.identified_id,e.distinct_id),'')) AS people " +
		"FROM (SELECT DISTINCT distinct_id FROM raw_events WHERE " + filter + ") e " +
		"LEFT JOIN person_links l ON l.anonymous_id=e.distinct_id WHERE " + personResolvedBucketPredicate(bucket, buckets)
}

func personBucketQuery(source, canonical string, window *QueryTimeRange, template personBucketTemplate, bucket, buckets int) (prefix, statement string) {
	if template.name == "heavy-distinct" {
		return personBucketRawCTE(window), personBucketDistinctSQL(bucket, buckets)
	}
	if statement, ok := personBucketRetentionSQL(template, bucket, buckets, window); ok {
		return personBucketRawCTE(window), statement
	}
	if statement, ok := personBucketFunnelSQL(template); ok {
		events := ", events AS NOT MATERIALIZED (SELECT COALESCE(l.identified_id,e.distinct_id) AS person_id,e.event,e.event_time FROM raw_events e " +
			"LEFT JOIN person_links l ON l.anonymous_id=e.distinct_id WHERE " + personResolvedBucketPredicate(bucket, buckets) + ") "
		return personBucketRawCTE(window) + events, statement
	}
	return personBucketCTE(source, window, bucket, buckets), canonical
}

// Each partial reads the same immutable events and identity views on the same
// connection. Bucket membership is based on the resolved ID, not distinct_id.
func executePersonBuckets(ctx context.Context, conn *sql.Conn, engineID uint64, source, canonical string, args []any, columns []AnalyticsResultColumn, types []duckdb.TypeInfo, limits QueryExecutionLimits, template personBucketTemplate, buckets int, indexed ...*queryOwnedPersonPlan) (AnalyticsResult, error) {
	merger := newPersonBucketMerger(template, limits)
	if len(indexed) > 0 && indexed[0] != nil {
		// Contiguous physical ranges require power-of-two subdivisions.
		buckets = 1 << bits.Len(uint(buckets-1))
	}
	for bucket := range buckets {
		err := runPersonBucket(ctx, bucket, buckets, func(bucket, buckets int) error {
			prefix, statement := personBucketQuery(source, canonical, limits.TimeRange, template, bucket, buckets)
			if len(indexed) > 0 && indexed[0] != nil {
				prefix, statement = indexed[0].query(indexed[0].project, canonical, limits.TimeRange, template, bucket, buckets)
			}
			partial, err := executeAnalyticsRows(ctx, conn, engineID, prefix, statement, args, columns, types, limits, limits.MaxRows, false)
			if err != nil {
				return err
			}
			return merger.Add(partial)
		})
		if err != nil {
			return AnalyticsResult{}, DuckLakeQueryError(ctx, err)
		}
	}
	return merger.Result()
}

func runPersonBucket(ctx context.Context, bucket, buckets int, run func(bucket, buckets int) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	err := run(bucket, buckets)
	var native *duckdb.Error
	if err == nil || buckets > maxPersonBuckets/2 || !errors.As(err, &native) || native.Type != duckdb.ErrorTypeOutOfMemory {
		return err
	}
	// A remainder class modulo N is the disjoint union of the
	// same remainder and that remainder + N modulo 2N.
	if err := runPersonBucket(ctx, bucket, 2*buckets, run); err != nil {
		return err
	}
	return runPersonBucket(ctx, bucket+buckets, 2*buckets, run)
}
