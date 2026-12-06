package lake

import (
	"context"
	"database/sql"
	"encoding/json"
	"maps"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/nativequery"
)

const personBucketFixtureFunnelSQL = `WITH event_starts AS (
 SELECT person_id,event,event_time,
 min(event_time) FILTER (WHERE event=$start_event) OVER (PARTITION BY person_id) AS start_time
 FROM events WHERE event IN ($start_event,$middle_event,$end_event) AND nullif(person_id,'') IS NOT NULL
), people AS (
 SELECT person_id, min(event_time) FILTER (WHERE event=$middle_event) AS signup_time,
 max(event_time) FILTER (WHERE event=$end_event) AS checkout_time
 FROM event_starts WHERE event_time BETWEEN start_time AND start_time+INTERVAL '1 day'
 GROUP BY person_id
)
SELECT count(*) AS entered,count(signup_time) AS signed_up,
 count(*) FILTER (WHERE checkout_time>=signup_time) AS converted FROM people`

const personBucketFixtureRetentionSQL = `WITH activity AS (
 SELECT DISTINCT person_id,CAST(date_trunc('week',event_time) AS DATE) AS activity_week
 FROM events WHERE event=$event AND nullif(person_id,'') IS NOT NULL
), cohorts AS (
 SELECT person_id,min(activity_week) AS first_week FROM activity GROUP BY person_id
)
SELECT c.first_week AS cohort_week,date_diff('week',c.first_week,a.activity_week) AS week_number,
 count(DISTINCT a.person_id) AS people
FROM activity a JOIN cohorts c ON a.person_id=c.person_id
GROUP BY c.first_week,week_number ORDER BY cohort_week,week_number`

type personBucketParityCase struct {
	name, statement string
	params          map[string]string
}

func personBucketParityCases(t *testing.T) []personBucketParityCase {
	t.Helper()
	read := func(path string) string {
		t.Helper()
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	recipes := read("../../docs/reference/duckdb-recipes.md")
	recipe := func(name string) string {
		t.Helper()
		_, after, ok := strings.Cut(recipes, "-- recipe: "+name+"\n")
		_, after, hasParams := strings.Cut(after, "\n")
		statement, _, hasEnd := strings.Cut(after, "\n```")
		if !ok || !hasParams || !hasEnd {
			t.Fatalf("recipe %q missing or incomplete", name)
		}
		return statement
	}
	three := map[string]string{"start_event": "page_viewed", "middle_event": "signup", "end_event": "purchase"}
	four := maps.Clone(three)
	four["checkout_event"] = "checkout_started"
	heavy := map[string]string{"start_event": "page_viewed", "middle_event": "signup_started", "end_event": "checkout_completed"}
	activity := map[string]string{"event": "page_viewed"}
	literalFunnel := strings.NewReplacer(
		"$start_event", "'page_viewed'",
		"$middle_event", "'signup_started'",
		"$end_event", "'checkout_completed'",
	).Replace(personBucketFixtureFunnelSQL)
	literalRetention := strings.ReplaceAll(personBucketFixtureRetentionSQL, "$event", "'page_viewed'")
	return []personBucketParityCase{
		{"daily-volume", recipe("daily-volume"), map[string]string{"event": "page_viewed", "start": "2026-11-01T00:00:00Z", "end": "2026-11-04T00:00:00Z"}},
		{"retention", recipe("retention"), activity},
		{"ordered-funnel", recipe("ordered-funnel"), three},
		{"round7-funnel-three-original", read("testdata/round7-funnel-three-original.sql"), three},
		{"round7-funnel-four-original", read("testdata/round7-funnel-four-original.sql"), four},
		{"round7-funnel-four", read("testdata/round7-funnel-four.sql"), four},
		// Exact SQL from the heavy-query workload and its literal native profile.
		{"heavy-funnel", personBucketFixtureFunnelSQL, heavy},
		{"heavy-retention", personBucketFixtureRetentionSQL, activity},
		{"heavy-distinct", "SELECT count(DISTINCT nullif(person_id,'')) AS people FROM events", nil},
		{"heavy-funnel-profile", literalFunnel, nil},
		{"heavy-retention-profile", literalRetention, nil},
	}
}

// Use the production event projection, including its resolved person_id and
// hidden identity events, with a tiny in-memory DuckDB instead of a hosted DB.
func personBucketParityFixture(t *testing.T) (*sql.DB, QueryTimeRange) {
	t.Helper()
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
	exec("SET TimeZone='UTC'; CREATE SCHEMA lake; " + duckLakeSchema + duckLakeEventsView)
	if err := registerPersonFunnel(ctx, db); err != nil {
		t.Fatal(err)
	}
	// The optimized executor consumes these private views on the owned path.
	// As with the actual owned binding, the raw events and links are scoped
	// to the selected project's immutable snapshot.
	exec(`CREATE TEMP VIEW _pc_owned_current_events AS SELECT * FROM lake.current_events;
CREATE TEMP VIEW _pc_owned_identity_links AS SELECT * FROM lake.identity_links`)
	// Give one person three distinct IDs in different input buckets, plus a
	// real identified profile. Bucketing the original ID would split the funnel.
	exec(`INSERT INTO lake.identity_links VALUES ('alias-one','merged',1), ('alias-two','merged',1), ('alias-three','merged',1);
INSERT INTO lake.identity_profiles VALUES ('merged',1,'{}')`)
	var inputBuckets int
	if err := db.QueryRowContext(ctx, "SELECT count(DISTINCT hash(anonymous_id)%4) FROM lake.identity_links").Scan(&inputBuckets); err != nil || inputBuckets < 2 {
		t.Fatalf("aliases must exercise distinct input buckets: %d %v", inputBuckets, err)
	}
	window := QueryTimeRange{
		From: time.Date(2026, 11, 1, 0, 0, 0, 123, time.UTC),
		To:   time.Date(2026, 11, 3, 0, 0, 0, 456, time.UTC),
	}
	const (
		page     = "page_viewed"
		signup   = "signup"
		checkout = "checkout_started"
		purchase = "purchase"
		minute   = time.Minute
		day      = 24 * time.Hour
	)
	add := func(person any, offset time.Duration, names ...string) {
		t.Helper()
		at := window.From.Add(offset)
		for _, name := range names {
			events := []string{name}
			switch name {
			case signup:
				events = append(events, "signup_started")
			case purchase:
				events = append(events, "checkout_completed")
			}
			for _, event := range events {
				exec(`INSERT INTO lake.current_events (distinct_id,event,event_time,timestamp,identity_snapshot)
VALUES (?,?,make_timestamptz(?),?,'')`, person, event, at.UnixMicro(), at.Format(time.RFC3339Nano))
			}
		}
	}
	add("alias-one", 0, page, page)
	add("alias-two", 0, signup, checkout, signup)
	add("alias-three", 0, purchase, purchase)
	add("merged", minute, page)
	add("alias-two", day, page)
	add("alias-three", 8*day, page)
	add("deadline", minute, page)
	add("deadline", 11*minute, signup, checkout, purchase)
	add("late", minute, page, signup, checkout)
	add("late", 11*minute+time.Microsecond, purchase)
	add("one-day", minute, page)
	add("one-day", day+minute, signup, checkout, purchase)
	add("beyond-day", minute, page, signup, checkout)
	add("beyond-day", day+minute+time.Microsecond, purchase)
	add("before-signup", 0, page, purchase, checkout)
	add("before-signup", minute, signup, purchase)
	add("before-checkout", 0, page, signup, purchase)
	add("before-checkout", minute, checkout)
	add("no-start", 0, signup, checkout, purchase)
	add("no-restart", 0, page)
	add("no-restart", 2*day-time.Hour, page, signup, checkout, purchase)
	// The lower endpoint and upper endpoint each have events within the same
	// microsecond that differ only in the full-precision timestamp.
	add("below-range", -time.Nanosecond, page, signup, checkout, purchase)
	add("lower", 0, page, signup, checkout, purchase)
	add("earlier-start", -time.Nanosecond, page)
	add("earlier-start", time.Hour, page, signup, checkout, purchase)
	add("upper", window.To.Sub(window.From)-time.Nanosecond, page, signup, checkout, purchase)
	add("above-range", window.To.Sub(window.From), page, signup, checkout, purchase)
	add("earlier-cohort", -3*day, page)
	add("earlier-cohort", 2*day-time.Hour, page)
	add("later-cohort", day+time.Hour, page)
	add("later-cohort", 8*day, page)
	add("", 0, page, signup, checkout, purchase)
	add(nil, 0, page, signup, checkout, purchase)
	exec(`INSERT INTO lake.current_events (distinct_id,event,event_time,timestamp,identity_snapshot)
VALUES ('hidden','page_viewed',make_timestamptz(?),?,'{}')`, window.From.UnixMicro(), window.From.Format(time.RFC3339Nano))
	// Two ordered groups in disjoint buckets, to exercise the *merged*
	// result limits rather than per-bucket limits.
	var second string
	if err := db.QueryRowContext(ctx, `SELECT 'limit-'||i FROM range(100) t(i)
WHERE hash('limit-'||i)%4<>hash('limit-first')%4 LIMIT 1`).Scan(&second); err != nil {
		t.Fatal(err)
	}
	add("limit-first", 0, "limits-event")
	add(second, day, "limits-event")
	exec("CREATE TEMP VIEW events AS " + duckLakeEventsSelect)
	return db, window
}

func runPersonBucketParity(t *testing.T, db *sql.DB, tc personBucketParityCase, limits QueryExecutionLimits) (AnalyticsResult, error, AnalyticsResult, error) {
	t.Helper()
	ctx := t.Context()
	// Baseline is the actual single-query path.
	lease := attachedProjectLease(func(context.Context, string) (*ProjectLake, func(), error) {
		return &ProjectLake{DB: db}, func() {}, nil
	})
	want, wantErr := queryProject(ctx, lease, "fixture", tc.statement, tc.params, limits)
	canonical, args, checked, err := nativequery.PrepareQuery(ctx, db, tc.statement, tc.params)
	if err != nil || !checked.UsesEvents() || !checked.NeedsPerson() {
		t.Fatalf("%s: validation: %v", tc.name, err)
	}
	template, ok := identifyPersonBucketTemplate(tc.statement)
	if !ok || template.name != tc.name {
		t.Fatalf("%s: template not recognized: %+v %v", tc.name, template, ok)
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	columns, types, err := duckLakeResultColumns(ctx, conn, eventQueryCTE("events", limits.TimeRange), canonical, args)
	if err != nil {
		t.Fatal(err)
	}
	got, gotErr := executePersonBuckets(ctx, conn, 0, "temp.main.events", canonical, args, columns, types, limits, template, 4)
	return want, wantErr, got, gotErr
}

func TestPersonBucketTemplateParity(t *testing.T) {
	t.Parallel()
	db, window := personBucketParityFixture(t)
	cases := personBucketParityCases(t)
	if len(cases) != len(personBucketTemplates) {
		t.Fatalf("parity fixtures %d don't cover all %d templates", len(cases), len(personBucketTemplates))
	}
	empty := QueryTimeRange{From: window.To.AddDate(0, 1, 0), To: window.To.AddDate(0, 2, 0)}
	for _, tc := range cases {
		for _, w := range []*QueryTimeRange{nil, &window, &empty} {
			limits := DefaultQueryExecutionLimits()
			limits.TimeRange = w
			want, wantErr, got, gotErr := runPersonBucketParity(t, db, tc, limits)
			if wantErr != nil || gotErr != nil {
				t.Fatalf("%s/%v: baseline %v; bucketed %v", tc.name, w, wantErr, gotErr)
			}
			if got.Rows != want.Rows || !reflect.DeepEqual(got.Meta, want.Meta) || !reflect.DeepEqual(got.Data, want.Data) {
				t.Fatalf("%s/%v: baseline %+v; bucketed %+v", tc.name, w, want, got)
			}
			if tc.name == "round7-funnel-four-original" && w == &window {
				expected := map[string]json.RawMessage{
					"entered": json.RawMessage(`"13"`), "signed_up": json.RawMessage(`"9"`),
					"checked_out": json.RawMessage(`"8"`), "converted": json.RawMessage(`"5"`),
				}
				if !reflect.DeepEqual(got.Data, []map[string]json.RawMessage{expected}) {
					t.Fatalf("fixture funnel edge counts: got %s", got.Data)
				}
			}
		}
		if tc.params["start_event"] != "" {
			// SQL parameters may intentionally map several stages to the same event.
			tc.params = maps.Clone(tc.params)
			for name := range tc.params {
				tc.params[name] = "page_viewed"
			}
			limits := DefaultQueryExecutionLimits()
			limits.TimeRange = &window
			want, wantErr, got, gotErr := runPersonBucketParity(t, db, tc, limits)
			if wantErr != nil || gotErr != nil || got.Rows != want.Rows || !reflect.DeepEqual(got.Meta, want.Meta) || !reflect.DeepEqual(got.Data, want.Data) {
				t.Fatalf("%s/reused event: baseline %+v/%v; bucketed %+v/%v", tc.name, want, wantErr, got, gotErr)
			}
		}
	}
}

func TestPersonBucketMergedResultLimits(t *testing.T) {
	t.Parallel()
	db, window := personBucketParityFixture(t)
	daily := personBucketParityCases(t)[0]
	daily.params["event"] = "limits-event"
	limits := DefaultQueryExecutionLimits()
	limits.TimeRange = &window
	want, wantErr, got, gotErr := runPersonBucketParity(t, db, daily, limits)
	if wantErr != nil || gotErr != nil || got.Rows != 2 || !reflect.DeepEqual(got.Data, want.Data) {
		t.Fatalf("fixture requires two disjoint ordered groups: baseline %+v/%v; bucketed %+v/%v", want, wantErr, got, gotErr)
	}
	encoded, err := json.Marshal(got.Data)
	const ordered = `[{"day":"2026-11-01","people":"1","total":"1"},{"day":"2026-11-02","people":"1","total":"1"}]`
	if err != nil || string(encoded) != ordered {
		t.Fatalf("merged groups must preserve ordered date JSON and integer strings: %s / %v", encoded, err)
	}
	metadata, _ := json.Marshal(want.Meta)
	row, _ := json.Marshal(want.Data[0])
	for _, limit := range []struct {
		name        string
		rows, bytes int
	}{
		{"rows", 1, limits.MaxResultBytes},
		{"bytes", limits.MaxRows, len(metadata) + 256 + len(row) + 1},
	} {
		limited := limits
		limited.MaxRows, limited.MaxResultBytes = limit.rows, limit.bytes
		_, wantErr, _, gotErr := runPersonBucketParity(t, db, daily, limited)
		if queryStatus(wantErr) != 429 || !reflect.DeepEqual(wantErr, gotErr) {
			t.Fatalf("%s: baseline %v; bucketed %v", limit.name, wantErr, gotErr)
		}
	}
}
