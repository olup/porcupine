package lake

import (
	"database/sql"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/nativequery"
)

func TestPersonBucketScopedIdentityParity(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, err := sql.Open("duckdb", "?threads=1&async_threads=0")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	exec := func(statement string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, statement, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec("SET TimeZone='UTC'; CREATE SCHEMA lake; " + duckLakeSchema)
	if err := registerPersonFunnel(ctx, db); err != nil {
		t.Fatal(err)
	}
	exec(`INSERT INTO lake.identity_links VALUES
		('alias-one','merged',1), ('alias-two','merged',1), ('alias-two','merged',1),
		('','empty-raw',1), ('loses-person','',1), ('fallback-raw',NULL,1),
		('multiple','multi-one',1), ('multiple','multi-two',1),
		('unlinked-scoped','merged',1);
		INSERT INTO lake.identity_profiles VALUES ('merged',1,'{}'), ('merged',2,'{}')`)
	var crossesBucket bool
	if err := db.QueryRowContext(ctx, `SELECT bool_or(hash(anonymous_id)%4<>hash(identified_id)%4)
		FROM lake.identity_links WHERE anonymous_id IN ('alias-one','alias-two')`).Scan(&crossesBucket); err != nil || !crossesBucket {
		t.Fatalf("fixture must resolve an ID across buckets: %v %v", crossesBucket, err)
	}
	window := QueryTimeRange{
		From: time.Date(2026, 11, 1, 0, 0, 0, 123, time.UTC),
		To:   time.Date(2026, 11, 3, 0, 0, 0, 456, time.UTC),
	}
	add := func(project, uuid string, distinct any, at time.Time, snapshot any, events ...string) {
		t.Helper()
		for _, event := range events {
			exec(`INSERT INTO lake.current_events (project_id,uuid,distinct_id,event,event_time,timestamp,identity_snapshot)
				VALUES (?,?,?,?,make_timestamptz(?),?,?)`, project, uuid, distinct, event, at.UnixMicro(), at.Format(time.RFC3339Nano), snapshot)
		}
	}
	visible := func(distinct any, at time.Time, events ...string) {
		t.Helper()
		add("selected", "", distinct, at, "", events...)
	}
	visible("alias-one", window.From, "page_viewed", "page_viewed")
	visible("alias-two", window.From.Add(time.Minute), "signup", "signup_started", "checkout_started")
	visible("merged", window.From.Add(2*time.Minute), "purchase", "checkout_completed")
	visible("alias-two", window.From.Add(24*time.Hour), "page_viewed")
	visible("", window.From, "page_viewed", "signup", "purchase")
	visible(nil, window.From, "page_viewed")
	visible("loses-person", window.From, "page_viewed")
	visible("fallback-raw", window.From, "page_viewed")
	visible("multiple", window.From, "page_viewed")
	visible("unlinked-scoped", window.From, "page_viewed")
	visible("last-nanosecond", window.To.Add(-time.Nanosecond), "page_viewed")
	visible("below-range", window.From.Add(-time.Nanosecond), "page_viewed")
	visible("above-range", window.To, "page_viewed")
	add("other", "", "foreign-project", window.From, "", "page_viewed")
	add("selected", "deleted", "deleted-person", window.From, "", "page_viewed")
	add("selected", "", "hidden-snapshot", window.From, "{}", "page_viewed")
	add("selected", "", "null-snapshot", window.From, nil, "page_viewed")

	// Simulate the snapshot views bound by the owned reader, including
	// project scope and already-applied position deletes. Also exclude a
	// deleted link so the optimized plan must read the scoped links view.
	exec(`CREATE TEMP VIEW _pc_owned_current_events AS
		SELECT * FROM lake.current_events WHERE project_id='selected' AND uuid<>'deleted';
		CREATE TEMP VIEW _pc_owned_identity_links AS
		SELECT * FROM lake.identity_links WHERE anonymous_id<>'unlinked-scoped';
		CREATE TEMP VIEW _pc_owned_identity_profiles AS SELECT * FROM lake.identity_profiles`)
	exec("CREATE TEMP VIEW events AS " + strings.ReplaceAll(duckLakeEventsSelect, "lake.", "temp.main._pc_owned_"))

	limits := DefaultQueryExecutionLimits()
	limits.TimeRange = &window
	for _, tc := range personBucketParityCases(t) {
		canonical, args, _, err := nativequery.PrepareQuery(ctx, db, tc.statement, tc.params)
		if err != nil {
			t.Fatal(err)
		}
		t.Run(tc.name, func(t *testing.T) {
			template, ok := identifyPersonBucketTemplate(tc.statement)
			if !ok {
				t.Fatal("fixture template not recognized")
			}
			conn, err := db.Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			source := "temp.main.events"
			prefix := strings.ReplaceAll(eventQueryCTE("events", &window), "FROM main.", "FROM temp.main.")
			columns, types, err := duckLakeResultColumns(ctx, conn, prefix, canonical, args)
			if err != nil {
				t.Fatal(err)
			}
			want, err := executeAnalyticsRows(ctx, conn, 0, prefix, canonical, args, columns, types, limits, limits.MaxRows, false)
			if err != nil {
				t.Fatal(err)
			}
			if tc.name == "heavy-distinct" && string(want.Data[0]["people"]) != `"7"` {
				t.Fatalf("unexpected fixture distinct count: %s", want.Data)
			}
			for _, buckets := range []int{1, 2, 4} {
				got, err := executePersonBuckets(ctx, conn, 0, source, canonical, args, columns, types, limits, template, buckets)
				if err != nil || got.Rows != want.Rows || !reflect.DeepEqual(want.Meta, got.Meta) || !reflect.DeepEqual(want.Data, got.Data) {
					t.Fatalf("%d buckets: baseline %+v, optimized %+v (%v)", buckets, want, got, err)
				}
			}
		})
	}
}
