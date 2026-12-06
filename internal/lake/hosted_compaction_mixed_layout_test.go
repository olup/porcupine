package lake

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

// Exercise the persisted output of closed-period compaction, rather than
// constructing Parquet that merely resembles the writer's output. The two
// closed months deliberately select different typed properties. The late file
// lands in one of those months after compaction and must still supply JSON.
func TestDuckLakeS3SharedPostgresClosedCompactionMixedLayoutParity(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx := t.Context()
	writer, native, config := openSharedNativeStores(t, sharedPostgresDSN(t), nativeS3Fixture(t))
	coordinator := directLiveTestCoordinator(t, writer.SharedCatalog)
	selected := newCompactionTestProject(t, writer, config.SharedSourceID, "closed-mixed-selected")
	sibling := newCompactionTestProject(t, writer, config.SharedSourceID, "closed-mixed-sibling")
	from := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	to := from.AddDate(0, 2, 0)
	const rowsPerBatch = 24
	seed := func(scope HostedProjectScope, batch, month int, key string) {
		t.Helper()
		project := scope.Key.ProjectID
		occurred := time.Date(2026, time.Month(month), 3+batch%3, 0, 0, 0, 123456000, time.UTC)
		writeQueryOwnedRound7(t, ctx, writer, project, `INSERT INTO lake.current_events (
 id,project_id,uuid,event,distinct_id,properties,timestamp,timestamp_ms,event_time,received_at,received_at_ms,
 revision,source_id,message_id,event_type,context,is_imported,identity_snapshot,original_snapshot)
WITH fixture AS (
 SELECT ?::BIGINT+i AS id, i, ?::VARCHAR AS project, ?::VARCHAR AS prop_key,
        ?::TIMESTAMPTZ + i * INTERVAL 1 MICROSECOND AS occurred,
        TIMESTAMPTZ '2026-03-01 12:13:14.987654+00' AS received
 FROM range(24) t(i)
)
SELECT id,project,'shared-uuid-' || id,
 CASE WHEN i=23 THEN '$identify' ELSE ['page_viewed','signup','checkout_started','purchase'][i % 4 + 1] END,
 CASE WHEN i=23 THEN '' ELSE 'actor-' || (i // 4) END,
 CASE WHEN i=23 THEN '{}' ELSE json_object('language','en',prop_key,
   CASE i % 4 WHEN 0 THEN '"free"'::JSON WHEN 1 THEN 'null'::JSON
     WHEN 2 THEN '1234567890123456789'::JSON ELSE '{"nested":true}'::JSON END)::VARCHAR END,
 strftime(occurred,'%Y-%m-%dT%H:%M:%S.%f') || '789Z',epoch_ms(occurred),occurred,
 '2026-03-01T12:13:14.987654321Z',epoch_ms(received),
 CASE WHEN i=0 THEN 7 ELSE 0 END,'native','message-雪-' || id,
 CASE WHEN i=23 THEN 'identify' ELSE 'track' END,
 json_object('project',project,'custom',json_object('sequence',id))::VARCHAR,(i % 2)::UTINYINT,
 CASE WHEN i=23 THEN '{"version":"13","identified_id":"person","traits":{"name":"雪"},"links":[{"anonymous_id":"actor-0","identified_id":"person","version":"9"}]}' ELSE '' END,
 CASE WHEN i=0 THEN '{"event":"old","distinct_id":"old-actor","properties":{"old":9007199254740993},"timestamp":"2026-01-01T00:00:00.123456789Z"}' ELSE '' END
FROM fixture ORDER BY id`, batch*rowsPerBatch+1, project, key, occurred)
	}
	for _, scope := range []HostedProjectScope{selected, sibling} {
		for batch := range 3 {
			seed(scope, batch, 1, "plan")
		}
		writeQueryOwnedRound7(t, ctx, writer, scope.Key.ProjectID, `INSERT INTO lake.identity_links VALUES ('actor-0','person',9)`)
		writeQueryOwnedRound7(t, ctx, writer, scope.Key.ProjectID, `INSERT INTO lake.identity_profiles (identified_id, version, traits, is_identified) VALUES ('person',13,?,true)`, `{"project":"`+scope.Key.ProjectID+`"}`)
	}
	for batch := 3; batch < 6; batch++ {
		seed(selected, batch, 2, "country")
	}
	privateRows := func(scope HostedProjectScope) []string {
		t.Helper()
		return compactionTestQuery(t, native, scope, `SELECT to_json(e)::VARCHAR FROM (SELECT rowid,* FROM lake.current_events) e ORDER BY id`)
	}
	before := privateRows(selected)
	peerBefore := privateRows(sibling)
	if len(before) != 6*rowsPerBatch || len(peerBefore) != 3*rowsPerBatch {
		t.Fatal("fixture did not create expected private rows")
	}
	// Capture a pre-compaction snapshot and compare it with both native and
	// owned public reads after compaction; native must retain the private rows.
	pinned, err := native.CaptureExportSnapshot(ctx, selected.Key.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	const allEvents = `SELECT * FROM events ORDER BY id`
	export := func(scope HostedProjectScope, snapshot ExportSnapshot) ([][]json.RawMessage, []AnalyticsResultColumn) {
		t.Helper()
		var data [][]json.RawMessage
		var columns []AnalyticsResultColumn
		result, err := native.ExportAtSnapshot(ctx, scope.Key.ProjectID, allEvents, nil, snapshot, 16<<10, ExportStreamCallbacks{
			Columns: func(c []AnalyticsResultColumn) error { columns = slices.Clone(c); return nil },
			Row: func(row []json.RawMessage) error {
				copyRow := make([]json.RawMessage, len(row))
				for i, cell := range row {
					copyRow[i] = bytes.Clone(cell)
				}
				data = append(data, copyRow)
				return nil
			},
		})
		if err != nil || result.Rows == 0 {
			t.Fatalf("export snapshot %v: %v (%+v)", snapshot, err, result)
		}
		return data, columns
	}
	oldExport, oldMeta := export(selected, pinned)
	if _, err := native.ExportAtSnapshot(ctx, sibling.Key.ProjectID, allEvents, nil, pinned, 16<<10, ExportStreamCallbacks{Columns: func([]AnalyticsResultColumn) error { return nil }, Row: func([]json.RawMessage) error { return nil }}); !errors.Is(err, ErrExportSnapshotUnavailable) {
		t.Fatalf("cross-project export accepted another catalog snapshot: %v", err)
	}
	for _, month := range []string{"1", "2"} {
		plan := compactionTestPlan(t, writer, selected, "current_events", month)
		assertCompactionTestSuccess(t, writer.compactHostedGroup(ctx, coordinator, nil, []hostedCompactionPlan{plan})[0], 3)
	}
	if got := privateRows(selected); !slices.Equal(before, got) {
		t.Fatal("closed compaction changed physical row values, private snapshots or durable row IDs")
	}
	if got := privateRows(sibling); !slices.Equal(peerBefore, got) {
		t.Fatal("closed compaction changed sibling rows")
	}
	compacted, err := native.CaptureExportSnapshot(ctx, selected.Key.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	for _, snapshot := range []ExportSnapshot{compacted, pinned} {
		got, meta := export(selected, snapshot)
		if !reflect.DeepEqual(got, oldExport) || !reflect.DeepEqual(meta, oldMeta) {
			t.Fatalf("export values or schema changed at snapshot %+v", snapshot)
		}
	}

	seed(selected, 6, 1, "plan") // late occurrence in the closed January period
	writeQueryOwnedRound7(t, ctx, writer, selected.Key.ProjectID, `DELETE FROM lake.current_events WHERE id=1`)
	lateRows := privateRows(selected)
	if len(lateRows) != 7*rowsPerBatch-1 || !slices.Equal(before[1:], lateRows[:len(before)-1]) {
		t.Fatal("late append or position delete changed retained private rows")
	}

	// Open fresh read processes after all writes to verify mixed layout
	// discovery from committed metadata, without a prior reader manifest.
	baseline := openQueryOwnedRound7Reader(t, config, false)
	owned := openQueryOwnedRound7Reader(t, config, true)
	for _, scope := range []HostedProjectScope{selected, sibling} {
		if _, err := owned.store.awaitQueryOwnedManifest(ctx, scope.Key.ProjectID); err != nil {
			t.Fatal(err)
		}
	}
	manifest := owned.store.queryOwned.get(selected.Key.ProjectID)
	if manifest == nil {
		t.Fatal("missing mixed-layout manifest")
	}
	var typedPlan, typedCountry, jsonOnly, positionDelete bool
	for _, f := range manifest.files {
		if f.table != "current_events" {
			continue
		}
		keys := directTypedProperties(f.path)
		positionDelete = positionDelete || len(f.deletes) > 0
		typedPlan = typedPlan || (slices.Contains(keys, "plan") && !slices.Contains(keys, "country"))
		typedCountry = typedCountry || (slices.Contains(keys, "country") && !slices.Contains(keys, "plan"))
		jsonOnly = jsonOnly || directCompactionPeriodTier(f.path) == 0
	}
	if !typedPlan || !typedCountry || !jsonOnly || !positionDelete {
		t.Fatalf("expected plan, country, and uncompacted layouts with position delete (got %v, %v, %v, delete=%v)", typedPlan, typedCountry, jsonOnly, positionDelete)
	}

	limits := DefaultQueryExecutionLimits()
	limits.Timeout = 15 * time.Second
	limits.TimeRange = &QueryTimeRange{From: from, To: to}
	compare := func(project string, q queryOwnedRound7Query, limits QueryExecutionLimits) (AnalyticsResult, queryOwnedRound7Trace) {
		t.Helper()
		want, err := baseline.Query(ctx, project, q.statement, q.params, limits)
		if err != nil {
			t.Fatalf("native %s/%s: %v", project, q.name, err)
		}
		var trace queryOwnedRound7Trace
		got, err := owned.Query(WithHostedQueryTrace(ctx, trace.mark), project, q.statement, q.params, limits)
		if err != nil || !trace.has("native_execute") || trace.has("query_owned_metadata_hit") != (limits.EventSelection == nil) {
			t.Fatalf("owned %s/%s: %v, phases %v", project, q.name, err, trace.phases)
		}
		if q.unorderedTies {
			for _, result := range []*AnalyticsResult{&want, &got} {
				slices.SortFunc(result.Data, func(a, b map[string]json.RawMessage) int {
					aJSON, _ := json.Marshal(a)
					bJSON, _ := json.Marshal(b)
					return bytes.Compare(aJSON, bJSON)
				})
			}
		}
		if got.Rows != want.Rows || !reflect.DeepEqual(got.Meta, want.Meta) || !reflect.DeepEqual(got.Data, want.Data) {
			t.Fatalf("%s/%s: %s", project, q.name, queryOwnedRound7Difference(want, got))
		}
		return got, trace
	}
	contract := readLakeSQLContract(t)
	if len(contract.Tables) == 0 {
		t.Fatal("empty public SQL contract")
	}
	for i, scope := range []HostedProjectScope{selected, sibling} {
		project := scope.Key.ProjectID
		for _, table := range contract.Tables {
			q := queryOwnedRound7Query{name: table.Name, statement: `SELECT * FROM "` + strings.ReplaceAll(table.Name, `"`, `""`) + `"`, unorderedTies: true}
			got, _ := compare(project, q, limits)
			assertSQLContractColumns(t, table.Name, got.Meta, table.Columns)
			want := []int{7*(rowsPerBatch-1) - 1, 3 * (rowsPerBatch - 1)}[i]
			if got.Rows != uint64(want) {
				t.Fatalf("project %s public rows=%d, want %d", project, got.Rows, want)
			}
			for _, row := range got.Data {
				if string(row["project_id"]) != fmt.Sprintf("%q", project) {
					t.Fatalf("unexpected project row %v", row)
				}
			}
		}
		for _, q := range queryOwnedRound7Workload(t) {
			if q.name == "trends" {
				q.params = map[string]string{"event": "page_viewed", "start": from.Format(time.RFC3339Nano), "end": to.Format(time.RFC3339Nano)}
			}
			compare(project, q, limits)
		}
		q := queryOwnedRound7Query{name: "mixed typed reference", statement: `SELECT date_trunc('day',event_time) AS day,json_extract_string(properties,'$.plan') AS plan,json_extract_string(properties,'$.country') AS country,count(*) AS n FROM events WHERE event='page_viewed' GROUP BY day,plan,country ORDER BY day,plan,country`}
		_, trace := compare(project, q, limits)
		if trace.has("query_owned_materialized") != (i == 0) {
			t.Fatalf("unexpected materialized expression routing for %s: %v", project, trace.phases)
		}
		detail, _ := compare(project, queryOwnedRound7Query{name: "property/context detail", statement: `SELECT id,properties->>'plan' AS plan,properties->>'country' AS country,json_extract_string(context,'$.project') AS cp,json_extract_string(person_properties,'$.project') AS pp,person_id FROM events ORDER BY id`}, limits)
		var resolved bool
		for _, row := range detail.Data {
			if string(row["cp"]) != fmt.Sprintf("%q", project) {
				t.Fatalf("unexpected context project %v", row)
			}
			if string(row["person_id"]) == `"person"` {
				resolved = true
				if string(row["pp"]) != fmt.Sprintf("%q", project) {
					t.Fatalf("unexpected profile project %v", row)
				}
			}
		}
		if !resolved {
			t.Fatalf("no resolved identity for %s", project)
		}
		for _, query := range []string{`SELECT identity_snapshot FROM events`, `SELECT original_snapshot FROM events`, `SELECT * FROM lake.current_events`} {
			if _, err := owned.Query(ctx, project, query, nil, limits); err == nil {
				t.Fatalf("private relation or field exposed: %s", query)
			}
		}
		input := EventCatalogInput{ID: project, Event: "page_viewed"}
		wantCatalog, err := baseline.Catalog(ctx, input)
		if err != nil {
			t.Fatal(err)
		}
		trace = queryOwnedRound7Trace{}
		gotCatalog, err := owned.Catalog(WithHostedQueryTrace(ctx, trace.mark), input)
		if err != nil || !trace.has("query_owned_metadata_hit") || len(wantCatalog.Events) != 1 || !reflect.DeepEqual(wantCatalog, gotCatalog) {
			t.Fatalf("catalog parity for %s: %v, got %+v, want %+v", project, err, gotCatalog, wantCatalog)
		}
		options := EventProfileOptions{event: "page_viewed", sampleLimit: 10, exampleLimit: 3, propertyLimit: 10, propertyKind: "all", includeValues: true}
		wantProfile, err := baseline.Profile(ctx, project, options, to)
		if err != nil {
			t.Fatal(err)
		}
		trace = queryOwnedRound7Trace{}
		gotProfile, err := owned.Profile(WithHostedQueryTrace(ctx, trace.mark), project, options, to)
		if err != nil || !trace.has("query_owned_metadata_hit") || len(gotProfile.Rows) == 0 || !reflect.DeepEqual(wantProfile, gotProfile) {
			t.Fatalf("profile parity for %s: %v", project, err)
		}
		wantRecent, err := baseline.ListEvents(ctx, project, 10, 64<<10)
		if err != nil {
			t.Fatal(err)
		}
		trace = queryOwnedRound7Trace{}
		gotRecent, err := owned.ListEvents(WithHostedQueryTrace(ctx, trace.mark), project, 10, 64<<10)
		if err != nil || !trace.has("query_owned_metadata_hit") || len(gotRecent) != 10 || !reflect.DeepEqual(wantRecent, gotRecent) {
			t.Fatalf("recent events parity for %s: %v", project, err)
		}
		selection := limits
		selection.EventSelection = &EventSelectionLimits{MaxMatches: 1000}
		matches, _ := compare(project, queryOwnedRound7Query{name: "mutation selection", statement: `event='page_viewed' AND json_extract_string(properties,'$.plan')='free'`, unorderedTies: true}, selection)
		if matches.Rows == 0 {
			t.Fatalf("empty mutation selection for %s", project)
		}
	}
	if got := privateRows(selected); !slices.Equal(lateRows, got) {
		t.Fatal("fresh readers changed compacted private rows")
	}
	if got, _ := export(selected, pinned); !reflect.DeepEqual(got, oldExport) {
		t.Fatal("late append and delete changed pinned pre-compaction export")
	}
}
