package lake

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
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

// Each partial reads the same immutable events and identity views on the same
// connection. Bucket membership is based on the resolved ID, not distinct_id.
func executePersonBuckets(ctx context.Context, conn *sql.Conn, engineID uint64, source, canonical string, args []any, columns []AnalyticsResultColumn, types []duckdb.TypeInfo, limits QueryExecutionLimits, template personBucketTemplate, buckets int) (AnalyticsResult, error) {
	merger := newPersonBucketMerger(template, limits)
	for bucket := range buckets {
		err := runPersonBucket(ctx, bucket, buckets, func(bucket, buckets int) error {
			partial, err := executeAnalyticsRows(ctx, conn, engineID, personBucketCTE(source, limits.TimeRange, bucket, buckets), canonical, args, columns, types, limits, limits.MaxRows, false)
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
