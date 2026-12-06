package lake

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	duckdb "github.com/duckdb/duckdb-go/v2"
	"github.com/olup/porcupine/internal/event"
	"github.com/olup/porcupine/internal/nativequery"
)

func TestQueryOwnedPartialFingerprint(t *testing.T) {
	t.Parallel()
	source := event.NewID()
	jan := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	feb, mar, apr := jan.AddDate(0, 1, 0), jan.AddDate(0, 2, 0), jan.AddDate(0, 3, 0)
	file := func(name string, start time.Time) queryOwnedFile {
		return queryOwnedFile{queryOwnedObject: queryOwnedObject{path: name, size: 100}, table: "current_events", rows: 1, minTime: start, maxTime: start.Add(time.Hour), timeNonNull: true}
	}
	scope := HostedProjectScope{Key: ProjectWriteKey{SourceID: source, ProjectID: "a"}, CatalogID: SharedNativeCatalogID(source, "a"), StreamID: event.NewID()}
	m := &queryOwnedManifest{head: hostedQueryHead{scope: scope, snapshot: 100, witness: directSnapshot{time: mar.Add(time.Hour), schemaVersion: 6}},
		tables: map[string]queryOwnedTable{"current_events": {id: 1, columns: []directColumn{{id: 1, name: "id", kind: "int64"}}}},
		files:  map[int64]queryOwnedFile{1: file("jan1", jan), 2: file("jan2", jan.Add(48*time.Hour)), 3: file("feb", feb), 4: file("mar", mar)}}
	s := &DuckLakeStore{Remote: &DuckLakeObjectStore{sourceID: source, Namespace: "fixture/" + source + "/"}}
	p := analyticalProject{ProjectLake: &ProjectLake{sharedStore: s, projectID: "a", query: &hostedQueryEngine{head: m.head}}, manifest: m}
	limits := DefaultQueryExecutionLimits()
	limits.PartialCacheScope = "authorized"
	limits.TimeRange = &QueryTimeRange{From: jan, To: apr}
	get := func(id int64) string {
		return p.queryOwnedPartialFingerprint("SELECT count(*) FROM events WHERE event=$event", []any{sql.Named("event", "page")}, limits).key(map[int64]bool{id: true})
	}
	a, b := get(1), get(3)
	if a == "" || b == "" || a == b || get(4) != "" {
		t.Fatal("closed/open scope mismatch")
	}
	m.files[4] = file("mar-new", mar)
	m.head.snapshot++
	if get(1) != a || get(3) != b {
		t.Fatal("open-period append invalidated immutable month")
	}
	m.files[5] = file("jan-late", jan.AddDate(0, 0, 20))
	afterAppend := get(1)
	if afterAppend == a || get(3) != b {
		t.Fatal("late file did not isolate month invalidation")
	}
	f := m.files[2]
	f.deletes = []queryOwnedObject{{path: "jan-delete", size: 10}}
	m.files[2] = f
	afterDelete := get(1)
	if afterDelete == afterAppend || get(3) != b {
		t.Fatal("position delete did not isolate month invalidation")
	}
	f.deletes[0].path = "new-delete"
	m.files[2] = f
	if get(1) == afterDelete {
		t.Fatal("changed delete did not invalidate month")
	}
	limits.PartialCacheScope = "separate"
	if get(3) == b {
		t.Fatal("scope crossed cache key")
	}
	limits.PartialCacheScope = ""
	if get(1) != "" {
		t.Fatal("missing scope should fail closed")
	}
	limits.PartialCacheScope = "authorized"
	limits.TimeRange = &QueryTimeRange{From: jan.Add(time.Nanosecond), To: apr}
	if get(1) != "" || get(3) != b {
		t.Fatal("partial boundary reused or interior missed")
	}
	limits.TimeRange = nil
	if get(3) != b {
		t.Fatal("all-time query did not reuse fully covered month")
	}
	m.head.witness.schemaVersion++
	if get(3) == b {
		t.Fatal("schema change reused partial")
	}
	m.head.witness.schemaVersion--
	projB := HostedProjectScope{Key: ProjectWriteKey{SourceID: source, ProjectID: "b"}, CatalogID: SharedNativeCatalogID(source, "b"), StreamID: event.NewID()}
	m.head.scope, p.query.head.scope, p.projectID = projB, projB, "b"
	if get(3) == b || !strings.HasPrefix(get(3), s.Remote.ProjectPrefix("b")) {
		t.Fatal("cross-project key")
	}
	s.Config.Encrypted = true
	if get(3) != "" {
		t.Fatal("encrypted Parquet produced plaintext cache key")
	}
}

func TestQueryOwnedPartialEnvelopeExactness(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, err := sql.Open("duckdb", "?threads=1")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, "CREATE TEMP TABLE events(event VARCHAR,id BIGINT)"); err != nil {
		t.Fatal(err)
	}
	canonical := "SELECT event,count(*) AS n,sum(id) AS total FROM events GROUP BY 1 ORDER BY 1"
	statement, err := nativequery.Inspect(ctx, db, canonical)
	if err != nil {
		t.Fatal(err)
	}
	plan, ok := statement.PartitionPlan()
	if !ok {
		t.Fatal("missing partition plan")
	}
	columns, types, err := duckLakeResultColumns(ctx, conn, "", canonical, nil)
	if err != nil {
		t.Fatal(err)
	}
	m := newQueryOwnedMerge(plan, columns, types)
	if m == nil {
		t.Fatal("unsupported test merger")
	}
	// JSON escaping must not split a single key on a mixed hit/miss.
	first := []json.RawMessage{json.RawMessage(`"<tag>&☃"`), json.RawMessage(`2`), json.RawMessage(`9223372036854775808`)}
	rows := &queryOwnedPartialRows{}
	rows.append(first)
	body := encodeQueryOwnedPartial("a", m, rows)
	got, ok := decodeQueryOwnedPartial("a", body, m, 100)
	if !ok || !reflect.DeepEqual(got, [][]json.RawMessage{first}) {
		t.Fatalf("raw partial did not round trip: %s", body)
	}
	if err := mergeQueryOwnedPartialRows(m, got, 100); err != nil {
		t.Fatal(err)
	}
	if err := m.add([]json.RawMessage{first[0], json.RawMessage(`1`), json.RawMessage(`2`)}, 100); err != nil {
		t.Fatal(err)
	}
	if len(m.groups) != 1 {
		t.Fatal("mixed cache hit/miss split group")
	}
	for _, row := range m.groups {
		if string(row[1]) != "3" || string(row[2]) != "9223372036854775810" {
			t.Fatalf("inexact merged sums: %s", row)
		}
	}
	if _, ok := decodeQueryOwnedPartial("b", body, m, 100); ok {
		t.Fatal("cross-key envelope accepted")
	}
	if _, ok := decodeQueryOwnedPartial("a", body[:len(body)-1], m, 100); ok {
		t.Fatal("truncated envelope accepted")
	}
	if _, ok := decodeQueryOwnedPartial("a", body, m, 0); ok {
		t.Fatal("row limit bypass")
	}
	corrupt := &queryOwnedPartialRows{}
	corrupt.append([]json.RawMessage{first[0], json.RawMessage(`-1`), json.RawMessage(`3`)})
	if _, ok := decodeQueryOwnedPartial("a", encodeQueryOwnedPartial("a", m, corrupt), m, 100); ok {
		t.Fatal("negative aggregate count accepted")
	}
	oversized := &queryOwnedPartialRows{}
	oversized.append([]json.RawMessage{json.RawMessage(`"` + strings.Repeat("x", queryOwnedPartialMaxBytes) + `"`)})
	if encodeQueryOwnedPartial("a", m, oversized) != nil {
		t.Fatal("oversized partial encoded")
	}
}

func TestQueryOwnedPartialRemoteReadBudget(t *testing.T) {
	t.Parallel()
	typ, err := duckdb.NewTypeInfo(duckdb.TYPE_BIGINT)
	if err != nil {
		t.Fatal(err)
	}
	merger := newQueryOwnedMerge(nativequery.PartitionPlan{Columns: []nativequery.PartitionAggregate{nativequery.PartitionCount}},
		[]AnalyticsResultColumn{{Name: "n", Type: "BIGINT"}}, []duckdb.TypeInfo{typ})
	captured := &queryOwnedPartialRows{}
	captured.append([]json.RawMessage{json.RawMessage(`42`)})
	const key = "partial.json"
	body := encodeQueryOwnedPartial(key, merger, captured)
	var misses atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/missing.json") {
			misses.Add(1)
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`<Error><Code>NoSuchKey</Code></Error>`))
			return
		}
		// Typical S3 proxy delay that exceeded the previous cache budget.
		select {
		case <-r.Context().Done():
			return
		case <-time.After(350 * time.Millisecond):
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(body)
		}
	}))
	defer server.Close()
	client := s3.New(s3.Options{Region: "fixture", BaseEndpoint: aws.String(server.URL), UsePathStyle: true,
		Credentials: aws.NewCredentialsCache(credentials.NewStaticCredentialsProvider("fixture", "fixture", ""))})
	p := analyticalProject{ProjectLake: &ProjectLake{sharedStore: &DuckLakeStore{Remote: &DuckLakeObjectStore{
		client: client, Config: DuckLakeS3Config{Bucket: "fixture"}}}}}
	rows, hit := p.readQueryOwnedPartial(t.Context(), key, merger, 100)
	if !hit || len(rows) != 1 || string(rows[0][0]) != "42" {
		t.Fatalf("delayed S3 cache response missed: %v", rows)
	}
	if _, hit := p.readQueryOwnedPartial(t.Context(), "missing.json", merger, 100); hit || misses.Load() != 1 {
		t.Fatalf("ordinary S3 404 was retried or accepted: attempts=%d", misses.Load())
	}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if _, hit := p.readQueryOwnedPartial(ctx, key, merger, 100); hit {
		t.Fatal("cache bypassed caller query deadline")
	}
}

// CI's shared Postgres/S3 fixture proves cross-worker reuse, scope isolation,
// exact recomputation after late writes/deletes, and version-aware expiry.
func TestDuckLakeS3SharedPostgresClosedMonthPartialCache(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx := t.Context()
	fixture := nativeS3Fixture(t)
	writer, _, config := openSharedNativeStores(t, sharedPostgresDSN(t), fixture)
	a, b := "partial-selected", "partial-sibling"
	sa := newCompactionTestProject(t, writer, config.SharedSourceID, a)
	sb := newCompactionTestProject(t, writer, config.SharedSourceID, b)
	jan := time.Date(2025, 1, 15, 0, 0, 0, 0, time.UTC)
	feb, mar := jan.AddDate(0, 1, 0), jan.AddDate(0, 2, 0)
	for i, at := range []time.Time{jan, feb, mar} {
		writeQueryOwnedRound7(t, ctx, writer, a, queryOwnedPeriodSeed, 1+i*4, at, a)
		writeQueryOwnedRound7(t, ctx, writer, b, queryOwnedPeriodSeed, 1+i*4, at, b)
	}
	// Three separate raw January files let the test warm the cache,
	// then compact precisely that closed month into a typed file.
	writeQueryOwnedRound7(t, ctx, writer, a, queryOwnedPeriodSeed, 17, jan.AddDate(0, 0, 2), a)
	writeQueryOwnedRound7(t, ctx, writer, a, queryOwnedPeriodSeed, 21, jan.AddDate(0, 0, 4), a)
	writeQueryOwnedRound7(t, ctx, writer, b, queryOwnedPeriodSeed, 13, feb, b)
	first := openQueryOwnedRound7Reader(t, config, true)
	second := openQueryOwnedRound7Reader(t, config, true)
	baseline := openQueryOwnedRound7Reader(t, config, false)
	for _, r := range []*HostedReader{first, second} {
		for _, project := range []string{a, b} {
			if _, err := r.store.awaitQueryOwnedManifest(ctx, project); err != nil {
				t.Fatal(err)
			}
		}
	}
	limits := DefaultQueryExecutionLimits()
	limits.Timeout = 15 * time.Second
	limits.PartialCacheScope = "scope-a"
	query := "SELECT event,count(*) AS n,sum(id) AS total,min(id) AS lo,max(id) AS hi FROM events GROUP BY 1 ORDER BY 1"
	var parameters map[string]string
	run := func(r *HostedReader, project string, wantHit, wantFill bool) queryOwnedRound7Trace {
		t.Helper()
		want, err := baseline.Query(ctx, project, query, parameters, limits)
		if err != nil {
			t.Fatal(err)
		}
		var trace queryOwnedRound7Trace
		got, err := r.Query(WithHostedQueryTrace(ctx, trace.mark), project, query, parameters, limits)
		if err != nil || !reflect.DeepEqual(got.Meta, want.Meta) || !reflect.DeepEqual(got.Data, want.Data) {
			t.Fatalf("result diverged: %v, want %v, err=%v, trace=%v", got.Data, want.Data, err, trace.phases)
		}
		if trace.has("query_owned_partial_hit") != wantHit || trace.has("query_owned_partial_fill") != wantFill {
			t.Fatalf("cache hit/fill mismatch: %v", trace.phases)
		}
		if wantHit && !wantFill && trace.has("native_execute") {
			t.Fatalf("fully warm query scanned: %v", trace.phases)
		}
		return trace
	}
	run(first, a, false, true)
	run(second, a, true, false)
	grouped := query
	query = "SELECT count(*) AS n,sum(id) AS total,min(id) AS lo,max(id) AS hi FROM events"
	run(first, a, false, true)
	run(second, a, true, false)
	// Trend-shaped results preserve TIMESTAMPTZ day keys and JSON
	// property strings (including NULL) through both parameter scopes.
	query = `SELECT date_trunc('day',event_time) AS day,json_extract_string(properties,'$.plan') AS plan,
count(*) AS views FROM events WHERE event=$event GROUP BY 1,2 ORDER BY 1,2`
	parameters = map[string]string{"event": "page_viewed"}
	run(first, a, false, true)
	run(second, a, true, false)
	parameters["event"] = "checkout_started"
	run(first, a, false, true)
	run(second, a, true, false)
	parameters["event"] = "page_viewed"
	coordinator := directLiveTestCoordinator(t, writer.SharedCatalog)
	plan := compactionTestPlan(t, writer, sa, "current_events", "1")
	assertCompactionTestSuccess(t, writer.compactHostedGroup(ctx, coordinator, nil, []hostedCompactionPlan{plan})[0], 3)
	if err := second.store.refreshQueryOwnedMetadata(ctx); err != nil {
		t.Fatal(err)
	}
	// Only January's immutable partial is invalidated by compaction.
	// February and March still hit, even on a reader using the mixed
	// typed/raw materialized execution path.
	trace := run(second, a, true, true)
	if !trace.has("query_owned_materialized") {
		t.Fatalf("mixed typed/raw trend did not use materialized columns: %v", trace.phases)
	}
	run(second, a, true, false)
	parameters["event"] = "checkout_started"
	run(second, a, true, true)
	run(second, a, true, false)
	query = grouped
	parameters = nil
	run(second, a, true, true) // Compaction also invalidates previously cached aggregates.
	run(second, b, false, true)
	limits.PartialCacheScope = "scope-b"
	run(second, a, false, true)
	limits.PartialCacheScope = "scope-a"
	// Restore the original scope, then mutate one closed month. The two
	// unaffected months remain reusable on another worker.
	writeQueryOwnedRound7(t, ctx, writer, a, queryOwnedPeriodSeed, 13, jan.Add(time.Hour), a)
	writeQueryOwnedRound7(t, ctx, writer, a, "DELETE FROM lake.current_events WHERE id=2")
	if err := second.store.refreshQueryOwnedMetadata(ctx); err != nil {
		t.Fatal(err)
	}
	run(second, a, true, true)
	run(first, b, true, false)
	// Cache bytes are derived, and expiration does not need the history
	// retention floor or a project writer session. Sweep exact versions.
	bPrefix, err := writer.Remote.hostedStreamObjectPrefix(sb, queryOwnedPartialNamespace)
	if err != nil {
		t.Fatal(err)
	}
	aPrefix, err := writer.Remote.hostedStreamObjectPrefix(sa, queryOwnedPartialNamespace)
	if err != nil {
		t.Fatal(err)
	}
	if len(fixture.keys(t, aPrefix)) == 0 || len(fixture.keys(t, bPrefix)) == 0 {
		t.Fatal("cache artifacts absent")
	}
	n, _, err := writer.sweepExpiredQueryOwnedPartials(ctx, sa, time.Now().AddDate(0, 0, 3))
	if err != nil || n == 0 || len(fixture.keys(t, aPrefix)) != 0 || len(fixture.keys(t, bPrefix)) == 0 {
		t.Fatalf("expired sweep crossed projects or retained objects: %d, %v", n, err)
	}
	run(second, a, false, true)
	session := acquireFenceSession(t, coordinator, sa.Key)
	defer session.Release()
	fence := session.Fence(sa.StreamID)
	if err := writer.AdvanceWriteFence(ctx, fence); err != nil {
		t.Fatal(err)
	}
	seal, err := writer.SealHostedProject(ctx, fence)
	if err != nil {
		t.Fatal(err)
	}
	if err := writer.AcknowledgeNativeEffects(ctx, fence, sa, seal.FinalSequence); err != nil {
		t.Fatal(err)
	}
	inventory, err := writer.InventorySealedHostedProject(ctx, seal)
	if err != nil || len(inventory.PartialCaches) == 0 {
		t.Fatalf("sealed cache inventory: %v, %v", inventory.PartialCaches, err)
	}
	for _, ref := range inventory.PartialCaches {
		if !strings.HasPrefix(ref.Key, aPrefix) {
			t.Fatal("sealed inventory crossed projects")
		}
		if err := writer.DeleteHostedProjectObject(ctx, sa, ref.Key, ref.VersionID); err != nil {
			t.Fatal(err)
		}
	}
	left, err := writer.HostedPartialCacheArtifacts(ctx, sa)
	if err != nil || len(left) != 0 || len(fixture.keys(t, bPrefix)) == 0 {
		t.Fatalf("sealed cache cleanup: %v, %v", left, err)
	}
	for _, key := range inventory.ParquetKeys {
		versions, err := writer.HostedProjectObjectVersions(ctx, sa, key)
		if err != nil {
			t.Fatal(err)
		}
		for _, version := range versions {
			if err := writer.DeleteHostedProjectObject(ctx, sa, key, version); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := writer.DropSealedHostedProject(ctx, seal); err != nil {
		t.Fatal(err)
	}
	// A request accepted by the provider but interrupted on the client can
	// finish after the final inventory, even for today's cache generation.
	fixture.put(t, inventory.PartialCaches[0].Key, "late disconnected PUT")
	if _, err := second.store.SweepExpiredQueryOwnedPartialsDue(ctx, "", time.Now()); err != nil {
		t.Fatal(err)
	}
	if len(fixture.keys(t, aPrefix)) != 0 || len(fixture.keys(t, bPrefix)) == 0 {
		t.Fatal("tombstone cleanup failed to remove late PUT or touched the sibling project")
	}
}
