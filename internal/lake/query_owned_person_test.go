package lake

import (
	"database/sql"
	"reflect"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/nativequery"
)

func TestPersonOverrideDictionary(t *testing.T) {
	t.Parallel()
	indices := map[string]int64{"a": 1, "b": 2, "c": 3, "target": 4, "": 5, "absent-target": 6}
	links := map[string]string{"a": "target", "b": "c", "c": "target", "absent-target": "unknown"}
	got := personOverrideIndices(indices, links)
	want := []int64{4, 3, 0, 4, -1, 0}
	if !reflect.DeepEqual(want, got) {
		t.Fatalf("want %v got %v", want, got)
	}
}

func TestPersonIndexSQLVariable(t *testing.T) {
	t.Parallel()
	db, err := sql.Open("duckdb", "?threads=1")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	conn, err := db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(t.Context(), "SET VARIABLE "+queryOwnedPersonOverride+" = ?::BIGINT[]", []int64{5, 9}); err != nil {
		t.Fatal(err)
	}
	var got int64
	if err := conn.QueryRowContext(t.Context(), "SELECT list_extract(getvariable('"+queryOwnedPersonOverride+"'),2)").Scan(&got); err != nil || got != 9 {
		t.Fatalf("lookup: %v %v", got, err)
	}
}

// Use the same template fixtures as the existing bucket harness. One merged
// person crosses physical index ranges; a legacy actor shares its new index,
// and an unknown actor must not collide with integer keys or empty IDs.
func TestIndexedPersonTemplateParity(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, err := sql.Open("duckdb", "?threads=1")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec("SET TimeZone='UTC'; CREATE SCHEMA lake; " + duckLakeSchema + duckLakeEventsView)
	if err := registerPersonFunnel(ctx, db); err != nil {
		t.Fatal(err)
	}
	registry, err := registerPersonRegistryLookup(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	exec(`INSERT INTO lake.identity_links VALUES ('alias','merged',1),('new-alias','merged',1);
	CREATE TEMP VIEW _pc_owned_identity_links AS SELECT * FROM lake.identity_links;
	ALTER TABLE lake.current_events ADD COLUMN person_idx BIGINT;`)
	at := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	add := func(actor, event string, offset time.Duration, idx any) {
		t.Helper()
		when := at.Add(offset)
		exec(`INSERT INTO lake.current_events (project_id,distinct_id,event,event_time,timestamp,identity_snapshot,person_idx)
		 VALUES ('selected',?,?,make_timestamptz(?),?,'',?)`, actor, event, when.UnixMicro(), when.Format(time.RFC3339Nano), idx)
	}
	add("alias", "page_viewed", 0, int64(2))
	add("merged", "signup", time.Minute, int64(16385))
	add("merged", "signup_started", time.Minute, int64(16385))
	add("merged", "checkout_started", 2*time.Minute, int64(16385))
	add("merged", "purchase", 3*time.Minute, int64(16385))
	add("merged", "checkout_completed", 3*time.Minute, int64(16385))
	add("merged", "page_viewed", 24*time.Hour, int64(16385))
	add("other", "page_viewed", 0, int64(32769))
	add("other", "signup", time.Minute, int64(32769))
	add("", "page_viewed", 0, int64(5))
	add("unknown", "page_viewed", 0, nil)
	add("new-alias", "page_viewed", time.Minute, nil)
	add("unknown", "page_viewed", 24*time.Hour, nil)
	add("unknown", "signup", time.Minute, nil)
	plan := &queryOwnedPersonPlan{
		indexed: "SELECT * FROM lake.current_events WHERE person_idx IS NOT NULL",
		legacy:  "SELECT * FROM lake.current_events WHERE person_idx IS NULL",
		project: "selected", maxIndex: 32769,
		changes: []personOverride{{old: 2, final: 16385}, {old: 5, final: -1}},
	}
	var cleanup func()
	plan.token, cleanup = registry.pin(map[string]int64{"alias": 2, "merged": 16385, "other": 32769, "": 5})
	defer cleanup()
	limits := DefaultQueryExecutionLimits()
	limits.TimeRange = &QueryTimeRange{From: at, To: at.AddDate(0, 0, 3)}
	for _, fixture := range personBucketParityCases(t) {
		template, ok := identifyPersonBucketTemplate(fixture.statement)
		if !ok {
			t.Fatal(fixture.name)
		}
		t.Run(fixture.name, func(t *testing.T) {
			canonical, args, _, err := nativequery.PrepareQuery(ctx, db, fixture.statement, fixture.params)
			if err != nil {
				t.Fatal(err)
			}
			conn, err := db.Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			prefix := eventQueryCTE("events", limits.TimeRange)
			columns, types, err := duckLakeResultColumns(ctx, conn, prefix, canonical, args)
			if err != nil {
				t.Fatal(err)
			}
			want, err := executeAnalyticsRows(ctx, conn, 0, prefix, canonical, args, columns, types, limits, limits.MaxRows, false)
			if err != nil {
				t.Fatal(err)
			}
			for _, buckets := range []int{1, 2, 4} {
				got, err := executePersonBuckets(ctx, conn, 0, "main.events", canonical, args, columns, types, limits, template, buckets, plan)
				if err != nil || !reflect.DeepEqual(want.Data, got.Data) {
					t.Fatalf("mixed plan %d buckets: got %+v, want %+v (%v)", buckets, got, want, err)
				}
			}
		})
	}
	// Complete path uses integer person keys without a fallback UDF.
	exec("DELETE FROM lake.current_events WHERE person_idx IS NULL")
	plan.legacy, plan.token = "", 0
	for _, fixture := range personBucketParityCases(t) {
		template, _ := identifyPersonBucketTemplate(fixture.statement)
		t.Run("complete/"+fixture.name, func(t *testing.T) {
			canonical, args, _, err := nativequery.PrepareQuery(ctx, db, fixture.statement, fixture.params)
			if err != nil {
				t.Fatal(err)
			}
			conn, err := db.Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			prefix := eventQueryCTE("events", limits.TimeRange)
			columns, types, err := duckLakeResultColumns(ctx, conn, prefix, canonical, args)
			if err != nil {
				t.Fatal(err)
			}
			want, err := executeAnalyticsRows(ctx, conn, 0, prefix, canonical, args, columns, types, limits, limits.MaxRows, false)
			if err != nil {
				t.Fatal(err)
			}
			for _, buckets := range []int{1, 2, 4} {
				got, err := executePersonBuckets(ctx, conn, 0, "main.events", canonical, args, columns, types, limits, template, buckets, plan)
				if err != nil || !reflect.DeepEqual(want.Data, got.Data) {
					t.Fatalf("complete plan %d buckets: got %+v, want %+v (%v)", buckets, got, want, err)
				}
			}
		})
	}
}
