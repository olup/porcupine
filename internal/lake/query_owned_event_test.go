package lake

import (
	"database/sql"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/nativequery"
)

func TestQueryOwnedEventEqualityHint(t *testing.T) {
	t.Parallel()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	// Exercise the actual serialized AST, not strings that approximate it.
	value := func(s string) *string { return &s }
	for _, tc := range []struct {
		query  string
		params map[string]string
		want   *string
	}{
		{"SELECT count(*) FROM events WHERE event='purchase'", nil, value("purchase")},
		{"SELECT count(*) FROM EVENTS WHERE \"Event\"='雪''s'", nil, value("雪's")},
		{"SELECT * FROM events WHERE event=''", nil, value("")},
		{"SELECT count(*) FROM events WHERE event=$event", map[string]string{"event": "purchase"}, value("purchase")},
		{"SELECT count(*) FROM events WHERE event=$event", map[string]string{"event": ""}, value("")},
		{"SELECT count(*) FROM events WHERE id>1 AND (event='purchase' AND id<10)", nil, value("purchase")},
		{"SELECT count(*) FROM events WHERE event='purchase' AND (id>1 OR id<10)", nil, value("purchase")},
		{"SELECT count(*) FROM events WHERE event='purchase' OR id>1", nil, nil},
		{"SELECT count(*) FROM events WHERE id>1 AND (event='purchase' OR id<10)", nil, nil},
		{"SELECT count(*) FROM events WHERE NOT(event='purchase')", nil, nil},
		{"SELECT count(*) FROM events WHERE event IN ('purchase')", nil, nil},
		{"SELECT count(*) FROM events WHERE event=1", nil, nil},
		{"SELECT count(*) FROM events WHERE event=CAST('1' AS VARCHAR)", nil, nil},
		{"SELECT count(*) FROM events WHERE lower(event)='purchase'", nil, nil},
		{"SELECT count(*) FROM events WHERE event IS NOT DISTINCT FROM 'purchase'", nil, nil},
		{"SELECT count(*) FROM events WHERE 'purchase'=event", nil, nil},
		{"SELECT count(*) FROM events WHERE events.event='purchase'", nil, nil},
		{"SELECT count(*) FROM events e WHERE event='purchase'", nil, nil},
		{"SELECT count(*) FROM events AS e(event) WHERE event='purchase'", nil, nil},
		{"SELECT id AS event FROM events WHERE event='purchase'", nil, nil},
		{"SELECT count(*) FROM events WHERE event=$event AND id=CAST($event AS BIGINT)", map[string]string{"event": "1"}, nil},
		{"SELECT count(*) FROM events WHERE event=$event", map[string]string{"event": "invalid\x00value"}, nil},
		{"WITH sibling AS (SELECT 1) SELECT count(*) FROM events WHERE event='purchase'", nil, nil},
		{"SELECT count(*) FROM (SELECT * FROM events WHERE event='purchase') e", nil, nil},
		{"SELECT (SELECT 1) FROM events WHERE event='purchase'", nil, nil},
		{"SELECT count(*) FROM events WHERE event='purchase' AND id IN (SELECT id FROM events)", nil, nil},
		{"SELECT count(*) FROM events e JOIN events f ON e.id=f.id WHERE e.event='purchase'", nil, nil},
		{"SELECT event FROM events WHERE event='purchase' UNION ALL SELECT event FROM events", nil, nil},
	} {
		t.Run(tc.query, func(t *testing.T) {
			_, _, stmt, err := nativequery.PrepareQuery(t.Context(), db, tc.query, tc.params)
			if err != nil {
				t.Fatal(err)
			}
			if got := stmt.RequiredEvent(); !reflect.DeepEqual(got, tc.want) {
				var ast string
				_ = db.QueryRowContext(t.Context(), "SELECT CAST(json_serialize_sql(?) AS VARCHAR)", tc.query).Scan(&ast)
				unpack := func(v *string) any {
					if v == nil {
						return nil
					}
					return *v
				}
				t.Fatalf("hint = %v, want %v (AST %s)", unpack(got), unpack(tc.want), ast)
			}
		})
	}
}

func TestQueryOwnedEventBoundsFailOpen(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, min, max, event string
		want                  bool
	}{
		{"lower", "A", "Z", "A", true},
		{"upper", "A", "Z", "Z", true},
		{"within", "A", "Z", "G", true},
		{"case-sensitive", "A", "Z", "a", false},
		{"unicode", "é", "雪", "中", true},
		{"unicode before", "é", "雪", "z", false},
		{"empty exact bounds", "", "", "purchase", false},
		{"empty exact match", "", "", "", true},
		{"reversed", "z", "a", "purchase", true},
		{"invalid text", "a\xff", "z", "0", true},
		{"NUL", "\x00", "z", "0", true},
		{"oversize", strings.Repeat("a", 1025), "z", "0", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := queryOwnedFile{eventBounds: exactQueryOwnedEventBounds(tc.min, tc.max)}
			if got := f.matchesEvent(&tc.event); got != tc.want {
				t.Fatalf("matchesEvent = %v, want %v", got, tc.want)
			}
			if !f.matchesEvent(nil) {
				t.Fatal("missing predicate rejected file")
			}
		})
	}
	f := queryOwnedFile{}
	event := "anything"
	if !f.matchesEvent(&event) {
		t.Fatal("missing bounds rejected file")
	}
}

func TestDuckLakeS3SharedPostgresQueryOwnedEventPruning(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx, writer, _, config := sharedNativeStores(t)
	anchor := time.Date(2026, 11, 8, 12, 0, 0, 0, time.UTC)
	projects := []string{"event-pruning-selected", "event-pruning-sibling"}
	for i, project := range projects {
		newCompactionTestProject(t, writer, config.SharedSourceID, project)
		for j, name := range []string{"01", "1", "purchase"} {
			const expression = "['page_viewed','signup','checkout_started','purchase'][offset_id % 4 + 1]"
			seed := strings.Replace(queryOwnedRound7Seed, expression, LakeLiteral(name), 1)
			writeQueryOwnedRound7(t, ctx, writer, project, seed, (i*3+j)*120, 120, 7, anchor, project)
		}
	}
	baseline := openQueryOwnedRound7Reader(t, config, false)
	owned := openQueryOwnedRound7Reader(t, config, true)
	for _, project := range projects {
		m, err := owned.store.awaitQueryOwnedManifest(ctx, project)
		if err != nil {
			t.Fatal(err)
		}
		if m == nil {
			t.Fatal("manifest missing")
		}
		event := "1"
		kept, pruned := 0, 0
		for _, f := range m.files {
			if f.table != "current_events" {
				continue
			}
			if f.matchesEvent(&event) {
				kept++
			} else {
				pruned++
			}
		}
		if kept == 0 || pruned == 0 {
			t.Fatalf("event-homogeneous files did not yield useful exact catalog bounds: kept %d, pruned %d", kept, pruned)
		}
		for i, q := range []struct {
			sql    string
			params map[string]string
			count  string
		}{
			{"SELECT project_id,count(*) AS n FROM events WHERE event=$name GROUP BY project_id", map[string]string{"name": "1"}, "120"},
			{"SELECT project_id,count(*) AS n FROM events WHERE event='01' GROUP BY project_id", nil, "120"},
			{"SELECT project_id,count(*) AS n FROM events WHERE event='purchase' GROUP BY project_id", nil, "120"},
			{"SELECT project_id,count(*) AS n FROM events WHERE event='01' OR event='1' GROUP BY project_id", nil, "240"},
			{"SELECT project_id,count(*) AS n FROM events WHERE event='1' AND id>0 GROUP BY project_id", nil, "120"},
		} {
			limits := DefaultQueryExecutionLimits()
			limits.TimeRange = &QueryTimeRange{From: anchor.Add(-7 * 24 * time.Hour), To: anchor}
			want, err := baseline.Query(ctx, project, q.sql, q.params, limits)
			if err != nil {
				t.Fatal(err)
			}
			var trace queryOwnedRound7Trace
			got, err := owned.Query(WithHostedQueryTrace(ctx, trace.mark), project, q.sql, q.params, limits)
			if err != nil || !trace.has("query_owned_metadata_hit") || !reflect.DeepEqual(want.Data, got.Data) ||
				!reflect.DeepEqual(want.Meta, got.Meta) || len(got.Data) != 1 ||
				string(got.Data[0]["project_id"]) != strconv.Quote(project) || string(got.Data[0]["n"]) != strconv.Quote(q.count) {
				t.Fatalf("%s %s: got %+v, baseline %+v, error %v, phases %v", project, q.sql, got, want, err, trace.phases)
			}
			if i == 0 {
				// No earlier query has touched these event data objects. The
				// small fixture uses whole-object staging; omitted files must
				// not be in the reader's cache at all.
				cache := owned.store.queryParquet
				func() {
					cache.mu.Lock()
					defer cache.mu.Unlock()
					for _, f := range m.files {
						if f.table != "current_events" {
							continue
						}
						scope := m.head.scope
						key := hostedQueryParquetKey{
							catalogID: scope.CatalogID,
							object:    cache.remote.ProjectPrefix(project) + f.path,
							stream:    scope.StreamID,
						}
						if cached := cache.files[key] != nil; cached != f.matchesEvent(&event) {
							t.Errorf("file %q: cached %v, expected %v", f.path, cached, f.matchesEvent(&event))
						}
					}
				}()
			}
		}
	}
}

func TestQueryOwnedAlignedDayBound(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, err := sql.Open("duckdb", "?threads=1")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.ExecContext(ctx, "SET TimeZone='UTC'"); err != nil {
		t.Fatal(err)
	}
	// Include exact endpoints, the last microsecond of the selected day,
	// pre-epoch dates, and a legacy row whose day comes from date_trunc.
	_, err = db.ExecContext(ctx, `CREATE VIEW sample AS
		SELECT id, event_time, day AS _pc_typed_1 FROM (VALUES
			(1,TIMESTAMPTZ '1969-12-30 23:59:59.999999+00',TIMESTAMPTZ '1969-12-30 00:00:00+00'),
			(2,TIMESTAMPTZ '1969-12-31 00:00:00+00',TIMESTAMPTZ '1969-12-31 00:00:00+00'),
			(3,TIMESTAMPTZ '1969-12-31 23:59:59.999999+00',TIMESTAMPTZ '1969-12-31 00:00:00+00'),
			(4,TIMESTAMPTZ '1970-01-01 00:00:00+00',TIMESTAMPTZ '1970-01-01 00:00:00+00')
		) t(id,event_time,day)
		UNION ALL SELECT 5, t, date_trunc('day',t) FROM (SELECT TIMESTAMPTZ '1969-12-31 12:00:00+00' t)`)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Date(1969, 12, 31, 0, 0, 0, 0, time.UTC)
	end := start.Add(24 * time.Hour)
	expressions := []nativequery.MaterializedExpression{{Property: "plan"}, {UTCDay: true}}
	window := &QueryTimeRange{From: start, To: end}
	if column := queryOwnedAlignedDayColumn(window, expressions); column != "_pc_typed_1" {
		t.Fatalf("got day projection %q", column)
	}
	collect := func(prefix string) string {
		t.Helper()
		var ids string
		if err := db.QueryRowContext(ctx, prefix+"SELECT string_agg(id::VARCHAR, ',' ORDER BY id) FROM events").Scan(&ids); err != nil {
			t.Fatal(err)
		}
		return ids
	}
	want := collect(eventQueryCTE("sample", window))
	got := collect(eventQueryCTEForColumn("sample", window, queryOwnedAlignedDayColumn(window, expressions)))
	if want != "2,3,5" || got != want {
		t.Fatalf("canonical %q, materialized %q", want, got)
	}
	for _, tc := range []struct {
		window      *QueryTimeRange
		expressions []nativequery.MaterializedExpression
	}{
		{nil, expressions},
		{window, expressions[:1]},
		{&QueryTimeRange{From: start.Add(time.Nanosecond), To: end}, expressions},
		{&QueryTimeRange{From: start, To: end.Add(-time.Nanosecond)}, expressions},
		{&QueryTimeRange{From: start.Add(time.Hour), To: end}, expressions},
	} {
		if column := queryOwnedAlignedDayColumn(tc.window, tc.expressions); column != "" {
			t.Errorf("non-equivalent range selected day projection %q", column)
		}
	}
}
