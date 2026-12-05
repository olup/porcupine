package lake

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/event"
	"golang.org/x/sync/errgroup"
)

func TestDuckLakeS3SharedPostgresQueryOwnedRound7(t *testing.T) {
	t.Parallel()
	skipInShort(t)

	ctx := t.Context()
	writer, _, config := openSharedNativeStores(t, sharedPostgresDSN(t), nativeS3Fixture(t))
	projects := []string{"round7-selected", "round7-sibling"}
	anchor := time.Date(2026, 11, 8, 12, 0, 0, 0, time.UTC)
	const seedBatch = 120
	for i, project := range projects {
		newCompactionTestProject(t, writer, config.SharedSourceID, project)
		actors := 7 - i*3
		for batch := range 3 - i {
			writeQueryOwnedRound7(t, ctx, writer, project, queryOwnedRound7Seed, batch*seedBatch, seedBatch, actors, anchor, project)
		}
		writeQueryOwnedRound7(t, ctx, writer, project, `INSERT INTO lake.identity_links VALUES ('round12-seed-user-0',?,1)`, project+"-person")
		writeQueryOwnedRound7(t, ctx, writer, project, `INSERT INTO lake.identity_profiles (identified_id,version,traits,is_identified) VALUES (?,1,?,true)`, project+"-person", `{"fixture":"`+project+`"}`)
	}
	baseline, owned := openQueryOwnedRound7Reader(t, config, false), openQueryOwnedRound7Reader(t, config, true)
	for _, project := range projects {
		if _, err := owned.store.awaitQueryOwnedManifest(ctx, project); err != nil {
			t.Fatalf("hydrate seed project %s: %v", project, err)
		}
	}
	refresh := func() {
		t.Helper()
		if err := owned.store.refreshQueryOwnedMetadata(ctx); err != nil {
			t.Fatal("refresh query-owned metadata", err)
		}
	}
	pgCount := queryOwnedServerStatementCounter(t, ctx, writer.SharedCatalog)
	if pgCount != nil {
		before := pgCount()
		refresh()
		t.Logf("unchanged two-project manifest refresh made %d PostgreSQL top-level statements", pgCount()-before)
	} else {
		refresh()
	}
	queries := queryOwnedRound7Workload(t)

	run := func(r *HostedReader, project string, q queryOwnedRound7Query, window time.Duration, sample bool) (AnalyticsResult, queryOwnedRound7Trace) {
		t.Helper()
		limits := DefaultQueryExecutionLimits()
		limits.Timeout = 15 * time.Second
		limits.TimeRange = &QueryTimeRange{From: anchor.Add(-window), To: anchor}
		params := q.params
		if q.name == "trends" {
			params = map[string]string{
				"event": "page_viewed",
				"start": limits.TimeRange.From.Format(time.RFC3339Nano),
				"end":   limits.TimeRange.To.Format(time.RFC3339Nano),
			}
		}
		var trace queryOwnedRound7Trace
		traced := WithHostedQueryTrace(ctx, trace.mark)
		var before int64
		if sample {
			before = pgCount()
		}
		start := time.Now()
		result, err := r.Query(traced, project, q.statement, params, limits)
		trace.wall = time.Since(start)
		if sample {
			trace.statements = pgCount() - before
		}
		if err != nil || trace.phases["native_execute"] == 0 {
			t.Fatalf("%s with window %s on %s: %v, phases %v", q.name, window, project, err, trace.phases)
		}
		if r == owned && !trace.has("query_owned_metadata_hit") {
			t.Fatalf("%s did not use query-owned metadata: %v", q.name, trace.phases)
		}
		if trace.has("catalog_cache_fallback") {
			t.Fatalf("%s fell back to PostgreSQL-backed DuckLake: %v", q.name, trace.phases)
		}
		if q.unorderedTies {
			slices.SortFunc(result.Data, func(a, b map[string]json.RawMessage) int {
				aJSON, _ := json.Marshal(a)
				bJSON, _ := json.Marshal(b)
				return bytes.Compare(aJSON, bJSON)
			})
		}
		return result, trace
	}
	compare := func(stage, project string, q queryOwnedRound7Query, window time.Duration, sample bool) (AnalyticsResult, queryOwnedRound7Trace, queryOwnedRound7Trace) {
		t.Helper()
		want, baselineTrace := run(baseline, project, q, window, sample)
		got, ownedTrace := run(owned, project, q, window, sample)
		if got.Rows != want.Rows || !reflect.DeepEqual(got.Meta, want.Meta) || !reflect.DeepEqual(got.Data, want.Data) {
			t.Fatalf("%s/%s/%s differs from current DuckLake\nfirst difference: %s\nDuckLake meta: %v\nquery-owned meta: %v",
				stage, project, q.name, queryOwnedRound7Difference(want, got), want.Meta, got.Meta)
		}
		return got, baselineTrace, ownedTrace
	}

	week := 7 * 24 * time.Hour
	contract := readLakeSQLContract(t)
	if len(contract.Tables) == 0 {
		t.Fatal("public SQL contract has no tables")
	}
	checkPublicRelations := func(stage, project string) {
		t.Helper()
		for _, table := range contract.Tables {
			q := queryOwnedRound7Query{
				name:          "public relation " + table.Name,
				statement:     `SELECT * FROM "` + strings.ReplaceAll(table.Name, `"`, `""`) + `"`,
				unorderedTies: true,
			}
			got, _, _ := compare(stage, project, q, week, false)
			assertSQLContractColumns(t, q.name, got.Meta, table.Columns)
		}
	}
	for _, q := range queries {
		for _, reader := range []*HostedReader{baseline, owned} {
			if !reader.RecycleEngine(ctx, projects[0]) {
				t.Fatal("recycle idle query engine")
			}
		}
		_, nativeCold, ownedCold := compare("seed", projects[0], q, week, pgCount != nil)
		_, nativeWarm, ownedWarm := compare("seed", projects[0], q, week, pgCount != nil)
		if nativeCold.engineSetup() <= 0 || ownedCold.engineSetup() <= 0 ||
			nativeWarm.has("engine_open") || ownedWarm.has("engine_open") ||
			nativeCold.phases["native_execute"] != nativeWarm.phases["native_execute"] ||
			ownedCold.phases["native_execute"] != ownedWarm.phases["native_execute"] {
			t.Fatalf("%s expected engine creation for cold queries and reuse for warm queries", q.name)
		}
		t.Logf("%s cold and warm: DuckLake wall %v / %v engine setup %v / %v, owned wall %v / %v engine setup %v / %v view bind %v / %v",
			q.name, nativeCold.wall, nativeWarm.wall, nativeCold.engineSetup(), nativeWarm.engineSetup(),
			ownedCold.wall, ownedWarm.wall, ownedCold.engineSetup(), ownedWarm.engineSetup(), ownedCold.viewBind(), ownedWarm.viewBind())
		if pgCount != nil {
			t.Logf("%s PostgreSQL top-level statements cold and warm: DuckLake %d / %d, owned %d / %d",
				q.name, nativeCold.statements, nativeWarm.statements, ownedCold.statements, ownedWarm.statements)
			if nativeCold.statements <= nativeWarm.statements || nativeWarm.statements != 1 || ownedCold.statements != 0 || ownedWarm.statements != 0 {
				t.Errorf("%s unexpected cold/warm PostgreSQL statement deltas", q.name)
			}
		}
	}
	for _, project := range projects {
		checkPublicRelations("seed", project)
		for _, window := range []time.Duration{time.Hour, 24 * time.Hour, week} {
			for _, q := range queries {
				compare("seed", project, q, window, false)
			}
		}
	}

	checkProjects := func(stage string, counts []int) {
		t.Helper()
		q := queryOwnedRound7Query{
			name: "scope and identity",
			statement: `SELECT project_id,count(*) AS total,
 count_if(person_id=$person AND json_extract_string(person_properties,'$.fixture')=$project) AS resolved
FROM events GROUP BY project_id`,
		}
		for i, project := range projects {
			q.params = map[string]string{"project": project, "person": project + "-person"}
			got, _, _ := compare(stage, project, q, week, false)
			if counts[i] == 0 && len(got.Data) == 0 {
				continue
			}
			if len(got.Data) != 1 || string(got.Data[0]["project_id"]) != fmt.Sprintf("%q", project) ||
				string(got.Data[0]["total"]) != fmt.Sprintf("\"%d\"", counts[i]) || string(got.Data[0]["resolved"]) == `"0"` {
				t.Fatalf("%s expected %d rows with project %s and resolved identities, got %v", stage, counts[i], project, got.Data)
			}
		}
	}

	expected := []int{3 * seedBatch, 2 * seedBatch}
	checkProjects("seed", expected)
	selected := projects[0]
	checkStage := func(stage string) {
		t.Helper()
		refresh()
		checkProjects(stage, expected)
		for _, project := range projects {
			checkPublicRelations(stage, project)
			for _, q := range queries {
				compare(stage, project, q, week, false)
			}
		}
	}
	writeQueryOwnedRound7(t, ctx, writer, selected, `DELETE FROM lake.current_events WHERE id=2`)
	expected[0]--
	schema := SharedNativeSchema(SharedNativeCatalogID(config.SharedSourceID, selected))
	var deletes int
	if err := writer.SharedCatalog.QueryRowContext(ctx, `SELECT count(*) FROM `+schema+`.ducklake_delete_file WHERE end_snapshot IS NULL`).Scan(&deletes); err != nil || deletes == 0 {
		t.Fatalf("seed deletion did not write an active position-delete file: count=%d, error=%v", deletes, err)
	}
	checkStage("position delete")

	writeQueryOwnedRound7(t, ctx, writer, selected, `CALL ducklake_rewrite_data_files('lake','current_events',delete_threshold=>0)`)
	writeQueryOwnedRound7(t, ctx, writer, selected, `CALL ducklake_merge_adjacent_files('lake','current_events',max_compacted_files=>10)`)
	if err := writer.SharedCatalog.QueryRowContext(ctx, `SELECT count(*) FROM `+schema+`.ducklake_delete_file WHERE end_snapshot IS NULL`).Scan(&deletes); err != nil || deletes != 0 {
		t.Fatalf("compaction did not retire the position-delete file: count=%d, error=%v", deletes, err)
	}
	checkStage("compaction")

	// Leave files written with different physical schemas under the current
	// DuckLake reader's supported logical schema.
	schemaVersion := func() int64 {
		t.Helper()
		var value int64
		if err := writer.SharedCatalog.QueryRowContext(ctx, `SELECT schema_version FROM `+schema+`.ducklake_snapshot ORDER BY snapshot_id DESC LIMIT 1`).Scan(&value); err != nil {
			t.Fatal(err)
		}
		return value
	}
	beforeSchema := schemaVersion()
	writeQueryOwnedRound7(t, ctx, writer, selected, `ALTER TABLE lake.current_events ADD COLUMN bench_unused VARCHAR DEFAULT 'seed-v1'`)
	if after := schemaVersion(); after <= beforeSchema {
		t.Fatalf("schema version did not advance: %d to %d", beforeSchema, after)
	}
	writeQueryOwnedRound7(t, ctx, writer, selected, queryOwnedRound7Seed, 3*seedBatch, seedBatch, 7, anchor, selected)
	writeQueryOwnedRound7(t, ctx, writer, selected, `ALTER TABLE lake.current_events DROP COLUMN bench_unused`)
	expected[0] += seedBatch
	checkStage("schema change and append")

	writeQueryOwnedRound7(t, ctx, writer, selected, `DELETE FROM lake.current_events`)
	expected[0] = 0
	checkStage("whole-file retirement")
}

func TestDuckLakeS3SharedPostgresQueryOwnedColdPanelBurst(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx, writer, _, config := sharedNativeStores(t)
	reader := openQueryOwnedRound7Reader(t, config, true)
	if err := reader.store.refreshQueryOwnedMetadata(ctx); err != nil {
		t.Fatal(err)
	}
	const project = "cold-panels"
	newCompactionTestProject(t, writer, config.SharedSourceID, project)
	anchor := time.Date(2026, 11, 8, 12, 0, 0, 0, time.UTC)
	writeQueryOwnedRound7(t, ctx, writer, project, queryOwnedRound7Seed, 0, 120, 7, anchor, project)
	if reader.store.queryOwned.get(project) != nil {
		t.Fatal("cold project already has a manifest")
	}

	var panels errgroup.Group
	start := make(chan struct{})
	for panel := range 8 {
		panels.Go(func() error {
			<-start
			var trace queryOwnedRound7Trace
			result, err := reader.Query(WithHostedQueryTrace(ctx, trace.mark), project, `SELECT count(*) AS total FROM events`, nil, DefaultQueryExecutionLimits())
			if err != nil || len(result.Data) != 1 || string(result.Data[0]["total"]) != `"120"` || !trace.has("query_owned_metadata_hit") {
				return fmt.Errorf("panel %d returned %v, error %v, phases %v", panel, result.Data, err, trace.phases)
			}
			return nil
		})
	}
	close(start)
	if err := panels.Wait(); err != nil {
		t.Fatal(err)
	}
}

func TestDuckLakeS3SharedPostgresQueryOwnedEncryptedDelete(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx := t.Context()
	dsn, fixture := sharedPostgresDSN(t), nativeS3Fixture(t)
	config := DuckLakeConfig{
		Directory: t.TempDir(), PostgresURL: dsn, S3: &fixture.storage, Encrypted: true,
		SharedSourceID: event.NewID(), MemoryLimitMB: 128, Threads: 1, MaxOpenProjects: 1, DisableCleanup: true,
	}
	writer, err := NewDuckLake(config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := writer.Close(); err != nil {
			t.Error(err)
		}
	})
	const project = "encrypted"
	scope := newCompactionTestProject(t, writer, config.SharedSourceID, project)
	anchor := time.Date(2026, 11, 8, 12, 0, 0, 0, time.UTC)
	writeQueryOwnedRound7(t, ctx, writer, project, queryOwnedRound7Seed, 0, 120, 7, anchor, project)
	writeQueryOwnedRound7(t, ctx, writer, project, `DELETE FROM lake.current_events WHERE id=2`)
	schema := SharedNativeSchema(scope.CatalogID)
	var deletes int
	if err := writer.SharedCatalog.QueryRowContext(ctx, `SELECT count(*) FROM `+schema+`.ducklake_delete_file
WHERE end_snapshot IS NULL AND encryption_key IS NOT NULL`).Scan(&deletes); err != nil || deletes == 0 {
		t.Fatalf("encrypted delete file count = %d, error %v", deletes, err)
	}
	baseline, owned := openQueryOwnedRound7Reader(t, config, false), openQueryOwnedRound7Reader(t, config, true)
	const statement = `SELECT count(*) AS total,count_if(uuid='encrypted-1') AS deleted FROM events`
	var trace queryOwnedRound7Trace
	want, err := baseline.Query(ctx, project, statement, nil, DefaultQueryExecutionLimits())
	if err != nil || len(want.Data) != 1 || string(want.Data[0]["total"]) != `"119"` || string(want.Data[0]["deleted"]) != `"0"` {
		t.Fatalf("encrypted DuckLake baseline returned %v, error %v", want.Data, err)
	}
	got, err := owned.Query(WithHostedQueryTrace(ctx, trace.mark), project, statement, nil, DefaultQueryExecutionLimits())
	if err != nil || !trace.has("query_owned_metadata_hit") || !reflect.DeepEqual(got.Meta, want.Meta) || !reflect.DeepEqual(got.Data, want.Data) {
		t.Fatalf("encrypted query-owned result %v differs from DuckLake %v, error %v, phases %v", got.Data, want.Data, err, trace.phases)
	}
}

func TestDuckLakeS3SharedPostgresQueryOwnedDirectCompaction(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx, writer, _, config := sharedNativeStores(t)
	selected := newCompactionTestProject(t, writer, config.SharedSourceID, "direct-selected")
	sibling := newCompactionTestProject(t, writer, config.SharedSourceID, "direct-sibling")
	coordinator := directLiveTestCoordinator(t, writer.SharedCatalog)
	checkpoint := appendCompactionTestEvents(t, writer, coordinator, selected, NativeEffectCheckpoint{}, 0, 1)
	checkpoint = appendCompactionTestEvents(t, writer, coordinator, selected, checkpoint, 1, 1)
	appendCompactionTestEvents(t, writer, coordinator, selected, checkpoint, 2, 1)
	appendCompactionTestEvents(t, writer, coordinator, sibling, NativeEffectCheckpoint{}, 3, 1)

	reader := openQueryOwnedRound7Reader(t, config, true)
	store := reader.store
	limits := DefaultQueryExecutionLimits()
	assertRead := func(project string, want ...string) {
		t.Helper()
		result, err := reader.Query(ctx, project, `SELECT project_id,uuid FROM events ORDER BY id`, nil, limits)
		if err != nil || len(result.Data) != len(want) {
			t.Fatalf("read %s returned %v, error %v", project, result.Data, err)
		}
		for i, row := range result.Data {
			if string(row["uuid"]) != fmt.Sprintf("%q", want[i]) || string(row["project_id"]) != fmt.Sprintf("%q", project) {
				t.Fatalf("read %s row %d = %v, want %s", project, i, row, want[i])
			}
		}
	}
	project := selected.Key.ProjectID
	want := []string{"batch-0-first", "batch-0-second", "batch-1-first", "batch-1-second", "batch-2-first", "batch-2-second"}
	assertRead(project, want...)
	assertRead(sibling.Key.ProjectID, "batch-3-first", "batch-3-second")
	before := store.queryOwned.get(project)
	peer := store.queryOwned.get(sibling.Key.ProjectID)
	if before == nil || peer == nil {
		t.Fatal("selected and sibling reads did not hydrate their manifests")
	}
	plan := compactionTestPlan(t, store, selected, "current_events", "1")
	assertCompactionTestSuccess(t, store.compactHostedGroup(ctx, coordinator, nil, []hostedCompactionPlan{plan})[0], 3)
	after := store.queryOwned.get(project)
	if after == nil || after.head.snapshot != before.head.snapshot+1 || after.head.snapshot != compactionTestSnapshot(t, store, selected) {
		t.Fatal("direct compaction did not publish its manifest before a poll")
	}
	for _, file := range plan.units[0].fileIDs {
		if _, ok := after.files[file]; ok {
			t.Fatalf("compaction retained retired file %d in its manifest", file)
		}
		if _, ok := before.files[file]; !ok {
			t.Fatalf("compaction changed the previous manifest for file %d", file)
		}
	}
	assertRead(project, want...)

	owner := acquireFenceSession(t, coordinator, selected.Key)
	fence := owner.Fence(selected.StreamID)
	if err := store.AdvanceWriteFence(ctx, fence); err != nil {
		t.Fatal(err)
	}
	if _, err := store.SealHostedProject(ctx, fence); err != nil {
		t.Fatal(err)
	}
	var trace queryOwnedRound7Trace
	_, err := reader.Query(WithHostedQueryTrace(ctx, trace.mark), project, `SELECT uuid FROM events`, nil, limits)
	if queryStatus(err) != 503 || trace.has("native_execute") || store.queryOwned.get(project) != nil {
		t.Fatalf("sealed project retained query access: %v, phases %v", err, trace.phases)
	}
	if store.queryOwned.get(sibling.Key.ProjectID) != peer {
		t.Fatal("selected project commit or seal changed the sibling manifest")
	}
	assertRead(sibling.Key.ProjectID, "batch-3-first", "batch-3-second")
}

func openQueryOwnedRound7Reader(t *testing.T, config DuckLakeConfig, owned bool) *HostedReader {
	t.Helper()
	config.Directory = t.TempDir()
	config.Hosted = true
	config.QueryParquetCacheMB = 8
	config.QueryOwnedMetadata = &owned
	config.QueryOwnedPollInterval = time.Hour
	store, err := NewDuckLake(config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	})
	reader, err := NewHostedReader(store)
	if err != nil {
		t.Fatal(err)
	}
	return reader
}

// Keep the event vocabulary, age distribution, step cadence, and property
// mix from the benchmark seed. Fewer actors and capture windows give each
// project conversions and observed repeat activity with only a few files.
const queryOwnedRound7Seed = `INSERT INTO lake.current_events (
 id,project_id,uuid,event,distinct_id,properties,timestamp,timestamp_ms,event_time,received_at,received_at_ms,
 revision,source_id,message_id,event_type,context,is_imported,identity_snapshot,original_snapshot)
WITH fixture AS (
 SELECT ?::BIGINT+i AS offset_id, i / ?::DOUBLE AS progress, ?::BIGINT AS actors,
        ?::TIMESTAMPTZ AS anchor, ?::VARCHAR AS project
 FROM range(120) t(i)
), journey AS (
 SELECT *,offset_id // 4 AS journey_id,
        anchor - to_milliseconds(CAST(1000 * (CASE WHEN progress < 0.20 THEN 518400 - progress / 0.20 * 432000
           WHEN progress < 0.55 THEN 86400 - (progress - 0.20) / 0.35 * 82920
           ELSE 3480 - (progress - 0.55) / 0.45 * 3360 END) AS BIGINT)) AS occurred
 FROM fixture
)
SELECT offset_id+1,project,project || '-' || offset_id,
 ['page_viewed','signup','checkout_started','purchase'][offset_id % 4 + 1],
 'round12-seed-user-' || (journey_id % actors),
 to_json(struct_pack(run_id := 'round12-seed', run_phase := 'seed',
    language := ['en','fr','es'][journey_id % 3 + 1], page := ['/','/signup','/pricing'][journey_id % 3 + 1],
    plan := ['free','team','pro'][journey_id % 3 + 1], "$session_id" := 'round12-seed-session-' || journey_id))::VARCHAR,
 occurred::VARCHAR,epoch_ms(occurred),occurred,anchor::VARCHAR,epoch_ms(anchor),0,'','','track','',0,'',''
FROM journey
ORDER BY offset_id`

func writeQueryOwnedRound7(t *testing.T, ctx context.Context, writer *DuckLakeStore, project, statement string, args ...any) {
	t.Helper()
	p, release, err := writer.LeaseProject(ctx, project)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if _, err := p.DB.ExecContext(ctx, statement, args...); err != nil {
		t.Fatal(err)
	}
}

type queryOwnedRound7Query struct {
	name          string
	statement     string
	params        map[string]string
	unorderedTies bool
}

func queryOwnedRound7Workload(t *testing.T) []queryOwnedRound7Query {
	t.Helper()
	read := func(path string) string {
		t.Helper()
		statement, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return string(statement)
	}
	// The driver uses the three- and four-step original Round 7 statements.
	funnel := map[string]string{"start_event": "page_viewed", "middle_event": "signup", "end_event": "purchase"}
	checkout := map[string]string{"start_event": "page_viewed", "middle_event": "signup", "checkout_event": "checkout_started", "end_event": "purchase"}
	return []queryOwnedRound7Query{
		{name: "trends", statement: `SELECT CAST(event_time AS DATE) AS day,
 count(*) AS total,count(DISTINCT nullif(person_id,'')) AS people
FROM events WHERE event=$event AND event_time>=CAST($start AS TIMESTAMPTZ) AND event_time<CAST($end AS TIMESTAMPTZ)
GROUP BY day ORDER BY day`},
		{name: "funnel three steps", statement: read("testdata/round7-funnel-three-original.sql"), params: funnel},
		{name: "funnel four steps", statement: read("testdata/round7-funnel-four-original.sql"), params: checkout},
		{name: "retention", params: map[string]string{"event": "page_viewed"}, statement: `WITH activity AS (
 SELECT DISTINCT person_id,CAST(event_time AS DATE) AS day FROM events
 WHERE event=$event AND nullif(person_id,'') IS NOT NULL
), cohorts AS (
 SELECT person_id,min(day) AS first_day FROM activity GROUP BY person_id
)
SELECT c.first_day AS cohort_day,date_diff('day',c.first_day,a.day) AS day_number,
 count(DISTINCT a.person_id) AS people
FROM activity a JOIN cohorts c ON a.person_id=c.person_id
GROUP BY c.first_day,day_number ORDER BY cohort_day,day_number`},
		{name: "SQL event counts", unorderedTies: true, statement: `SELECT event, count(*) AS total FROM events GROUP BY event ORDER BY total DESC LIMIT 100`},
		{name: "SQL property counts", unorderedTies: true, statement: `SELECT json_extract_string(properties,'$.language') AS language, count(*) AS total
FROM events GROUP BY language ORDER BY total DESC LIMIT 100`},
		{name: "SQL event detail", statement: `SELECT uuid,event,event_time,person_id,json_extract_string(properties,'$.language') AS language
FROM events ORDER BY event_time DESC,uuid DESC LIMIT 1000`},
	}
}

func queryOwnedRound7Difference(want, got AnalyticsResult) string {
	if want.Rows != got.Rows {
		return fmt.Sprintf("row count DuckLake=%d query-owned=%d", want.Rows, got.Rows)
	}
	if len(want.Data) != len(got.Data) {
		return fmt.Sprintf("data length DuckLake=%d query-owned=%d", len(want.Data), len(got.Data))
	}
	for i, row := range want.Data {
		if !reflect.DeepEqual(row, got.Data[i]) {
			wantJSON, _ := json.Marshal(row)
			gotJSON, _ := json.Marshal(got.Data[i])
			return fmt.Sprintf("row %d DuckLake=%s query-owned=%s", i, wantJSON, gotJSON)
		}
	}
	return "metadata"
}

type queryOwnedRound7Trace struct {
	phases     map[string]uint64
	times      map[string]time.Time
	wall       time.Duration
	statements int64
}

func (r *queryOwnedRound7Trace) mark(phase string, id uint64) {
	if r.phases == nil {
		r.phases = make(map[string]uint64)
		r.times = make(map[string]time.Time)
	}
	r.phases[phase] = id
	r.times[phase] = time.Now()
}

func (r queryOwnedRound7Trace) has(phase string) bool {
	_, ok := r.phases[phase]
	return ok
}

func (r queryOwnedRound7Trace) engineSetup() time.Duration {
	start, opened := r.times["engine_open"]
	if !opened {
		return 0
	}
	if finish, published := r.times["engine_publish"]; published {
		return finish.Sub(start)
	}
	return r.times["prepare_sql"].Sub(start)
}

func (r queryOwnedRound7Trace) viewBind() time.Duration {
	return r.times["bind_result_columns"].Sub(r.times["query_owned_bind"])
}

// Use server-side counters when the disposable PostgreSQL fixture preloads
// pg_stat_statements. Counters include DuckDB's libpq traffic and exclude the
// observer statement. Other test databases do not contribute to the sample.
func queryOwnedServerStatementCounter(t *testing.T, ctx context.Context, db *sql.DB) func() int64 {
	t.Helper()
	var preload string
	if err := db.QueryRowContext(ctx, "SHOW shared_preload_libraries").Scan(&preload); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(preload, "pg_stat_statements") {
		t.Log("PostgreSQL statement sampling requires pg_stat_statements in shared_preload_libraries")
		return nil
	}
	if _, err := db.ExecContext(ctx, "CREATE EXTENSION pg_stat_statements"); err != nil {
		t.Fatal(err)
	}
	return func() int64 {
		t.Helper()
		var statements int64
		err := db.QueryRowContext(ctx, `SELECT coalesce(sum(calls),0)::bigint FROM pg_stat_statements
WHERE dbid=(SELECT oid FROM pg_database WHERE datname=current_database())
 AND toplevel AND query NOT LIKE '%FROM pg_stat_statements%'`).Scan(&statements)
		if err != nil {
			t.Fatal(err)
		}
		return statements
	}
}
