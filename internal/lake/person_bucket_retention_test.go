package lake

import (
	"database/sql"
	"fmt"
	"reflect"
	"testing"
	"time"
)

func TestPersonBucketRetentionSparseMasks(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, err := sql.Open("duckdb", "?threads=1&async_threads=0")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	exec := func(statement string, args ...any) {
		t.Helper()
		if _, err := conn.ExecContext(ctx, statement, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`SET TimeZone='UTC';
CREATE TABLE raw_events(distinct_id VARCHAR,event VARCHAR,event_time TIMESTAMPTZ);
CREATE TABLE person_links(anonymous_id VARCHAR,identified_id VARCHAR);
INSERT INTO person_links VALUES ('alias-one','merged'),('alias-two','merged'),('alias-three','merged'),
 ('empty-target',''),('null-target',NULL),('','linked-empty')`)
	add := func(id any, event string, at any) {
		t.Helper()
		exec("INSERT INTO raw_events VALUES (?,?,?)", id, event, at)
	}
	for _, template := range personBucketTemplates {
		if _, ok := personBucketRetentionSQL(template, 0, 1, nil); !ok {
			continue
		}
		t.Run(template.name, func(t *testing.T) {
			exec("DELETE FROM raw_events")
			epoch := time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC)
			daysPerPeriod := 1
			if template.name != "retention" {
				epoch = epoch.AddDate(0, 0, 4)
				daysPerPeriod = 7
			}
			activity := func(id any, periods ...int) {
				for _, period := range periods {
					// An interior time in the period, not a boundary.
					add(id, "page_viewed", epoch.AddDate(0, 0, period*daysPerPeriod).Add(time.Hour))
				}
			}
			activity("alias-one", -65, -64, -1, 0, 63, 64, 127, 128)
			activity("alias-two", -65, -64, 0, 63, 64, 128, 450)
			activity("alias-three", -129, -1, 127)
			activity("merged", 0, 0, 128, 400)
			activity("copy-one", -129, -1, 127)
			activity("copy-two", -129, -1, 127)
			activity("late", 63, 64, 127, 128)
			activity("gap", -64, 12000)
			activity("empty-target", 1, 64)
			activity("null-target", 1, 64)
			activity("", -1, 0)
			activity(nil, 1)
			add("alias-one", "page_viewed", nil)
			add("alias-two", "page_viewed", nil)
			add("only-null", "page_viewed", nil)
			add("only-null", "page_viewed", nil)
			add("ignored", "other", epoch)
			add("merged", "other", epoch.AddDate(0, 0, -1000))

			var args []any
			if template.name != "heavy-retention-profile" {
				args = []any{sql.Named("event", "page_viewed")}
			}
			limits := DefaultQueryExecutionLimits()
			run := func(t *testing.T, prefix, body string) AnalyticsResult {
				t.Helper()
				columns, types, err := duckLakeResultColumns(ctx, conn, prefix, body, args)
				if err != nil {
					t.Fatal(err)
				}
				result, err := executeAnalyticsRows(ctx, conn, 0, prefix, body, args, columns, types, limits, limits.MaxRows, false)
				if err != nil {
					t.Fatal(err)
				}
				return result
			}
			projection := `SELECT coalesce(l.identified_id,e.distinct_id) AS person_id,e.event,e.event_time
FROM raw_events e LEFT JOIN person_links l ON e.distinct_id=l.anonymous_id`
			cases := []struct {
				name   string
				window *QueryTimeRange
				width  int
			}{
				{name: "all-time"},
				{name: "bounded-pre-epoch", window: &QueryTimeRange{
					From: epoch.AddDate(0, 0, -64*daysPerPeriod).Add(time.Minute),
					To:   epoch,
				}, width: 64},
				{name: "bounded", window: &QueryTimeRange{
					From: epoch.Add(time.Minute),
					To:   epoch.AddDate(0, 0, 52*daysPerPeriod).Add(time.Minute),
				}, width: 53},
				{name: "too-wide", window: &QueryTimeRange{
					From: epoch,
					To:   epoch.AddDate(0, 0, 64*daysPerPeriod).Add(time.Minute),
				}},
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					prefix := "WITH raw_events AS (SELECT * FROM main.raw_events"
					if tc.window != nil {
						prefix += " WHERE event_time >= make_timestamptz(" + fmt.Sprint(tc.window.From.UnixMicro()) + ") AND event_time < make_timestamptz(" + fmt.Sprint(tc.window.To.UnixMicro()) + ")"
					}
					prefix += ") "
					if _, width := retentionMaskWindow(tc.window, daysPerPeriod); width != tc.width {
						t.Fatalf("window width: want %d, got %d", tc.width, width)
					}
					want := run(t, prefix+", events AS ("+projection+") ", template.sql)
					if tc.window == nil && want.Rows < 15 {
						t.Fatalf("fixture insufficient: %d rows", want.Rows)
					}
					for _, buckets := range []int{1, 4} {
						merger := newPersonBucketMerger(template, limits)
						for bucket := range buckets {
							body, ok := personBucketRetentionSQL(template, bucket, buckets, tc.window)
							if !ok {
								t.Fatal("missing rewrite")
							}
							got := run(t, prefix, body)
							baseline := run(t, prefix+fmt.Sprintf(", events AS (%s WHERE hash(coalesce(l.identified_id,e.distinct_id)) %% %d = %d) ", projection, buckets, bucket), template.sql)
							if !reflect.DeepEqual(baseline.Meta, got.Meta) || !reflect.DeepEqual(baseline.Data, got.Data) {
								t.Fatalf("bucket %d/%d mismatch: want %+v, got %+v", bucket, buckets, baseline, got)
							}
							if err := merger.Add(got); err != nil {
								t.Fatal(err)
							}
						}
						got, err := merger.Result()
						if err != nil {
							t.Fatal(err)
						}
						if !reflect.DeepEqual(want.Meta, got.Meta) || !reflect.DeepEqual(want.Data, got.Data) {
							t.Fatalf("merged %d buckets mismatch: want %+v, got %+v", buckets, want, got)
						}
					}
				})
			}
		})
	}
}
