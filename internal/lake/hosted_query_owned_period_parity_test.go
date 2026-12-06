package lake

import (
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestDuckLakeS3SharedPostgresQueryOwnedPeriodParity(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx := t.Context()
	writer, _, config := openSharedNativeStores(t, sharedPostgresDSN(t), nativeS3Fixture(t))
	projects := []string{"period-typed", "period-raw"}
	at := func(text string) time.Time {
		t.Helper()
		value, err := time.Parse(time.RFC3339Nano, text)
		if err != nil {
			t.Fatal(err)
		}
		return value
	}
	// Month/day boundaries, a year-range boundary *inside* each of the
	// first and last raw files, and fully contained compacted and raw files.
	seedTimes := []time.Time{
		at("2024-12-31T12:00:00Z"),
		at("2025-01-01T00:00:00.000001Z"), at("2025-01-15T12:00:00Z"), at("2025-01-31T23:59:59.999997Z"),
		at("2025-02-01T00:00:00.000001Z"), at("2025-02-15T12:00:00Z"), at("2025-02-28T23:59:59.999997Z"),
		at("2025-12-31T12:00:00Z"),
	}
	const batchSize = 4
	expected := map[string]map[int]time.Time{}
	appendBatch := func(project string, base int, anchor time.Time) {
		t.Helper()
		writeQueryOwnedRound7(t, ctx, writer, project, queryOwnedPeriodSeed, base, anchor, project)
		for i := range batchSize {
			expected[project][base+i] = anchor.Add(time.Duration(i-1) * time.Microsecond)
		}
	}
	coordinator := directLiveTestCoordinator(t, writer.SharedCatalog)
	var selectedScope HostedProjectScope
	for _, project := range projects {
		scope := newCompactionTestProject(t, writer, config.SharedSourceID, project)
		expected[project] = make(map[int]time.Time)
		for i, anchor := range seedTimes {
			appendBatch(project, 1+batchSize*i, anchor)
		}
		writeQueryOwnedRound7(t, ctx, writer, project, `INSERT INTO lake.identity_links VALUES ('actor',?,1)`, project+"-person")
		writeQueryOwnedRound7(t, ctx, writer, project, `INSERT INTO lake.identity_profiles (identified_id,version,traits,is_identified) VALUES (?,1,?,true)`,
			project+"-person", `{"fixture":"`+project+`"}`)
		if project == projects[0] {
			selectedScope = scope
			for _, month := range []string{"1", "2"} {
				plan := compactionTestPlan(t, writer, scope, "current_events", month)
				assertCompactionTestSuccess(t, writer.compactHostedGroup(ctx, coordinator, nil, []hostedCompactionPlan{plan})[0], 3)
			}
		} else {
			// Different project totals make accidental cross-project selection
			// visible even for an aggregate that exposes no project_id.
			appendBatch(project, 1+batchSize*len(seedTimes), seedTimes[2])
		}
	}

	baseline := openQueryOwnedRound7Reader(t, config, false)
	owned := openQueryOwnedRound7Reader(t, config, true)
	for _, project := range projects {
		if _, err := owned.store.awaitQueryOwnedManifest(ctx, project); err != nil {
			t.Fatal(err)
		}
	}

	long := &QueryTimeRange{From: seedTimes[0], To: seedTimes[7]}
	short := &QueryTimeRange{From: at("2025-01-29T00:00:00Z"), To: at("2025-02-05T00:00:00Z")}
	month := &QueryTimeRange{From: seedTimes[2], To: seedTimes[2].Add(30 * 24 * time.Hour)}
	windows := []struct {
		name string
		span *QueryTimeRange
	}{
		{"7-day", short},
		{"30-day", month},
		{"365-day", long},
		{"all-time", nil},
	}
	count := queryOwnedRound7Query{name: "count", statement: `SELECT count(*) AS n FROM events`}
	compare := func(project string, q queryOwnedRound7Query, window *QueryTimeRange) (AnalyticsResult, queryOwnedRound7Trace, int) {
		t.Helper()
		limits := DefaultQueryExecutionLimits()
		limits.Timeout = 15 * time.Second
		limits.TimeRange = window
		params := q.params
		if q.name == "trends" || q.name == "daily-volume" {
			from, to := seedTimes[0].Add(-time.Hour), seedTimes[7].Add(time.Hour)
			if window != nil {
				from, to = window.From, window.To
			}
			params = map[string]string{"event": "page_viewed", "start": from.Format(time.RFC3339Nano), "end": to.Format(time.RFC3339Nano)}
		}
		want, err := baseline.Query(ctx, project, q.statement, params, limits)
		if err != nil {
			t.Fatalf("baseline %s/%s: %v", project, q.name, err)
		}
		var trace queryOwnedRound7Trace
		units := 0
		got, err := owned.Query(WithHostedQueryTrace(ctx, func(phase string, id uint64) {
			trace.mark(phase, id)
			if phase == "query_owned_partition" {
				units++
			}
		}), project, q.statement, params, limits)
		if err != nil || !trace.has("query_owned_metadata_hit") || trace.has("query_owned_metadata_fallback") {
			t.Fatalf("owned %s/%s: %v, phases %v", project, q.name, err, trace.phases)
		}
		if q.unorderedTies {
			for _, result := range []*AnalyticsResult{&want, &got} {
				slices.SortFunc(result.Data, func(a, b map[string]json.RawMessage) int {
					aJSON, _ := json.Marshal(a)
					bJSON, _ := json.Marshal(b)
					return strings.Compare(string(aJSON), string(bJSON))
				})
			}
		}
		if got.Rows != want.Rows || !reflect.DeepEqual(got.Meta, want.Meta) || !reflect.DeepEqual(got.Data, want.Data) {
			t.Fatalf("%s/%s (range %+v): %s\nDuckLake metadata: %v\nowned metadata: %v", project, q.name, window,
				queryOwnedRound7Difference(want, got), want.Meta, got.Meta)
		}
		return got, trace, units
	}
	wantRows := func(project string, window *QueryTimeRange) int {
		n := 0
		for _, occurred := range expected[project] {
			if window == nil || (!occurred.Before(window.From) && occurred.Before(window.To)) {
				n++
			}
		}
		return n
	}
	assertCount := func(project string, window *QueryTimeRange) (queryOwnedRound7Trace, int) {
		t.Helper()
		got, trace, units := compare(project, count, window)
		if len(got.Data) != 1 || string(got.Data[0]["n"]) != strconv.Quote(strconv.Itoa(wantRows(project, window))) {
			t.Fatalf("%s range %+v: incorrect count %v, expected %d", project, window, got.Data, wantRows(project, window))
		}
		return trace, units
	}
	// Warm both readers before a late commit in a closed month. A deletion
	// from a compacted file exercises positional deletes alongside the newly
	// appended raw file and the still-compacted files of the same month.
	for _, project := range projects {
		assertCount(project, long)
	}
	selected := projects[0]
	appendBatch(selected, 1+batchSize*len(seedTimes), seedTimes[2])
	const deletedID = 6 // A row from the compacted January output.
	writeQueryOwnedRound7(t, ctx, writer, selected, `DELETE FROM lake.current_events WHERE id=?`, deletedID)
	delete(expected[selected], deletedID)
	snapshot := compactionTestSnapshot(t, writer, selectedScope)
	if err := owned.store.refreshQueryOwnedMetadata(ctx); err != nil {
		t.Fatal(err)
	}
	// A notification can replace the refresh's entry or hydration job before
	// refresh returns. Inspect only the publication that includes the delete.
	var m *queryOwnedManifest
	waitQueryOwnedReconciliation(t, fmt.Sprintf("manifest for %s snapshot %d", selected, snapshot), func() bool {
		m = owned.store.queryOwned.get(selected)
		return m != nil && m.head.snapshot == snapshot
	})
	var typed, raw, deletes int
	for _, file := range m.files {
		if file.table != "current_events" {
			continue
		}
		tier, keys := directCompactionFilename(file.path)
		if tier == 4 && slices.Contains(keys, "plan") {
			typed++
		} else if tier == 0 {
			raw++
		}
		deletes += len(file.deletes)
	}
	if typed < 2 || raw < 3 || deletes == 0 {
		t.Fatalf("expected mixed typed, raw late/boundary, and deleted files, got %d/%d/%d", typed, raw, deletes)
	}

	for _, project := range projects {
		// One month with rows exactly at both month boundaries; neither
		// rounding nor partition grouping may widen the half-open interval.
		assertCount(project, &QueryTimeRange{From: at("2025-01-01T00:00:00Z"), To: at("2025-02-01T00:00:00Z")})
		// Fractional request endpoints need the same microsecond rounding as
		// the canonical DuckLake predicate even on the partition path.
		assertCount(project, &QueryTimeRange{From: long.From.Add(time.Nanosecond), To: long.To.Add(time.Nanosecond)})
	}

	// Exercise all documented product recipes without maintaining copies of
	// their SQL, and the benchmark workload (including both funnel shapes).
	queries := append(queryOwnedRound7Workload(t), queryOwnedPeriodRecipes(t)...)
	queries = append(queries,
		queryOwnedRound7Query{name: "reference trend", statement: `SELECT date_trunc('day',event_time) AS day,
  json_extract_string(properties,'$.plan') AS plan,count(*) AS views
FROM events WHERE event='page_viewed' GROUP BY 1,2 ORDER BY 1,2`},
		queryOwnedRound7Query{name: "country breakdown", statement: `SELECT json_extract_string(properties,'$.country') AS country,
  count(*) AS views FROM events WHERE event='page_viewed' GROUP BY 1 ORDER BY 1`},
		queryOwnedRound7Query{name: "grouped event counts", statement: `SELECT event,count(*) AS n FROM events GROUP BY 1 ORDER BY 1`},
		queryOwnedRound7Query{name: "grouped aggregates", statement: `SELECT event,count(*) AS n,sum(id) AS total,min(id) AS first,max(id) AS last
FROM events GROUP BY event ORDER BY event`},
		queryOwnedRound7Query{name: "nullable dimension", statement: `SELECT json_extract_string(properties,'$.plan') AS plan,count(*) AS n
FROM events GROUP BY plan ORDER BY plan`},
		queryOwnedRound7Query{name: "empty partials", statement: `SELECT count(*) AS n,sum(id) AS total,min(id) AS first,max(id) AS last
FROM events WHERE id=2`},
		queryOwnedRound7Query{name: "distinct fallback", statement: `SELECT count(DISTINCT person_id) AS n FROM events`},
		queryOwnedRound7Query{name: "join fallback", statement: `SELECT count(*) AS n FROM events a JOIN events b ON a.person_id=b.person_id`},
		queryOwnedRound7Query{name: "empty groups", statement: `SELECT event,count(*) AS n FROM events WHERE event='absent' GROUP BY event ORDER BY event`},
		queryOwnedRound7Query{name: "empty aggregate", statement: `SELECT count(*) AS n,sum(id) AS total,min(id) AS first,max(id) AS last FROM events WHERE event='absent'`},
	)
	contract := readLakeSQLContract(t)
	if len(contract.Tables) == 0 {
		t.Fatal("public SQL contract has no tables")
	}
	for _, project := range projects {
		for _, window := range windows {
			t.Logf("checking %s/%s", project, window.name)
			countTrace, countUnits := assertCount(project, window.span)
			for _, table := range contract.Tables {
				q := queryOwnedRound7Query{
					name: "public relation " + table.Name, statement: `SELECT * FROM "` + strings.ReplaceAll(table.Name, `"`, `""`) + `"`,
					unorderedTies: true,
				}
				got, _, _ := compare(project, q, window.span)
				assertSQLContractColumns(t, q.name, got.Meta, table.Columns)
				if got.Rows != uint64(wantRows(project, window.span)) {
					t.Fatalf("public relation returned %d rows, want %d", got.Rows, wantRows(project, window.span))
				}
				for _, row := range got.Data {
					if string(row["project_id"]) != strconv.Quote(project) {
						t.Fatalf("returned sibling project: %v", row)
					}
					if string(row["distinct_id"]) == `"actor"` && string(row["person_id"]) != strconv.Quote(project+"-person") {
						t.Fatalf("resolved identity from the wrong project or period: %v", row)
					}
				}
			}
			for _, q := range queries {
				_, trace, units := compare(project, q, window.span)
				if (q.name == "distinct fallback" || q.name == "join fallback") && units != 0 {
					t.Fatalf("non-mergeable %s unexpectedly split into units: %v", q.name, trace.phases)
				}
				if window.span == nil || window.span == long {
					switch q.name {
					case "reference trend", "country breakdown", "grouped event counts", "grouped aggregates", "nullable dimension", "empty partials":
						if units < 2 {
							t.Fatalf("mergeable %s unexpectedly used %d units: %v", q.name, units, trace.phases)
						}
					}
				}
			}
			if window.span == nil || window.span == long {
				if countUnits < 2 {
					t.Fatalf("expected bounded long-window execution, got %d units, phases %v", countUnits, countTrace.phases)
				}
			} else if countUnits != 0 {
				t.Fatalf("short window unexpectedly split into %d units: %v", countUnits, countTrace.phases)
			}
			if window.span == long && !countTrace.has("query_owned_residual") {
				t.Fatalf("expected residual predicate optimization for fully contained files: %v", countTrace.phases)
			}
		}
	}
}

// Generate a small real DuckLake data file per insert. Every file has the
// same public schema; compaction alone introduces typed property/day columns.
const queryOwnedPeriodSeed = `INSERT INTO lake.current_events (
 id,project_id,uuid,event,distinct_id,properties,timestamp,timestamp_ms,event_time,received_at,received_at_ms,
 revision,source_id,message_id,event_type,context,is_imported,identity_snapshot,original_snapshot)
WITH fixture AS (
 SELECT ?::BIGINT+i AS id,i,?::TIMESTAMPTZ+(i-1)*INTERVAL '1 microsecond' AS occurred,?::VARCHAR AS project
 FROM range(4) t(i)
)
SELECT id,project,project || '-' || id,
 ['page_viewed','signup','checkout_started','purchase'][i+1],
 CASE WHEN (id-1)//4%2=0 THEN 'actor' ELSE 'second' END,
 to_json(struct_pack(plan := ['free','team',NULL,'pro'][i+1],country := ['FR','US','FR','DE'][i+1],
    language := ['fr','en','fr','de'][i+1],duration_ms := CASE WHEN i=3 THEN 20 ELSE NULL END))::VARCHAR,
 occurred::VARCHAR,epoch_ms(occurred),occurred,occurred::VARCHAR,epoch_ms(occurred),0,'producer','msg-' || id,'track',
 to_json(struct_pack(session_id := project || '-' || ((id-1)//4)))::VARCHAR,0,'',''
FROM fixture ORDER BY id`

func queryOwnedPeriodRecipes(t *testing.T) []queryOwnedRound7Query {
	t.Helper()
	content, err := os.ReadFile("../../docs/reference/duckdb-recipes.md")
	if err != nil {
		t.Fatal(err)
	}
	blocks := regexp.MustCompile("(?s)"+"\x60\x60\x60sql\\n(.*?)\\n\x60\x60\x60").FindAllStringSubmatch(string(content), -1)
	if len(blocks) == 0 {
		t.Fatal("no documented SQL recipes")
	}
	queries := make([]queryOwnedRound7Query, 0, len(blocks))
	for _, block := range blocks {
		lines := strings.SplitN(block[1], "\n", 3)
		if len(lines) != 3 || !strings.HasPrefix(lines[0], "-- recipe: ") || !strings.HasPrefix(lines[1], "-- parameters: ") {
			t.Fatal("missing documented SQL recipe metadata")
		}
		q := queryOwnedRound7Query{name: strings.TrimPrefix(lines[0], "-- recipe: "), statement: lines[2]}
		if err := json.Unmarshal([]byte(strings.TrimPrefix(lines[1], "-- parameters: ")), &q.params); err != nil {
			t.Fatalf("recipe %s parameters: %v", q.name, err)
		}
		queries = append(queries, q)
	}
	return queries
}
