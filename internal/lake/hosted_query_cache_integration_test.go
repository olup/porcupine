package lake

import (
	"context"
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

func TestDuckLakeS3SharedPostgresHostedQueryCache(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx, writer, otherWriter, config := sharedNativeStores(t)
	t.Run("catalog sizes for data and delete Parquet", testHostedQueryParquetCatalogSizes)
	coordinator := directLiveTestCoordinator(t, writer.SharedCatalog)
	selected := newCompactionTestProject(t, writer, config.SharedSourceID, "query-cache-selected")
	sibling := newCompactionTestProject(t, writer, config.SharedSourceID, "query-cache-sibling")
	checkpoint := appendCompactionTestEvents(t, writer, coordinator, selected, NativeEffectCheckpoint{}, 0, 1)
	checkpoint = appendCompactionTestEvents(t, writer, coordinator, selected, checkpoint, 1, 1)
	siblingCheckpoint := appendCompactionTestEvents(t, writer, coordinator, sibling, NativeEffectCheckpoint{}, 9, 1)

	config.Directory = t.TempDir()
	config.Hosted = true
	config.MaxOpenProjects = 1
	config.QueryParquetCacheMB = 8
	store, err := NewDuckLake(config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	})
	if store.queryParquet == nil {
		t.Fatal("hosted reader did not start its Parquet cache")
	}
	var objectGets, objectHeads atomic.Int64
	s3Options := store.Remote.client.Options()
	upstream := s3Options.HTTPClient
	s3Options.HTTPClient = hostedQueryCacheHTTPClient(func(request *http.Request) (*http.Response, error) {
		if strings.HasSuffix(request.URL.Path, ".parquet") {
			switch request.Method {
			case http.MethodGet:
				objectGets.Add(1)
			case http.MethodHead:
				objectHeads.Add(1)
			}
		}
		return upstream.Do(request)
	})
	store.Remote.client = s3.New(s3Options)
	trace := traceHostedQueryPostgres(t, store)
	reader, err := NewHostedReader(store)
	if err != nil {
		t.Fatal(err)
	}
	const statement = `SELECT project_id, uuid FROM events ORDER BY id`
	limits := DefaultQueryExecutionLimits()
	limits.Timeout = 15 * time.Second
	read := func(ctx context.Context, project string, want ...string) map[string]uint64 {
		t.Helper()
		phases := make(map[string]uint64)
		traced := WithHostedQueryTrace(ctx, func(phase string, engineID uint64) { phases[phase] = engineID })
		result, err := reader.Query(traced, project, statement, nil, limits)
		if err != nil || len(result.Data) != len(want) || phases["native_execute"] == 0 {
			t.Fatalf("query %q returned %+v, %v with phases %v", project, result, err, phases)
		}
		if _, ok := phases["catalog_cache_fallback"]; ok {
			t.Fatalf("query %q fell back to the authoritative engine: %v", project, phases)
		}
		for i, row := range result.Data {
			var projectID, uuid string
			if err := json.Unmarshal(row["project_id"], &projectID); err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(row["uuid"], &uuid); err != nil {
				t.Fatal(err)
			}
			if projectID != project || uuid != want[i] {
				t.Fatalf("query %q row %d = (%q, %q), want (%q, %q)", project, i, projectID, uuid, project, want[i])
			}
		}
		return phases
	}

	project := selected.Key.ProjectID
	want := []string{"batch-0-first", "batch-0-second", "batch-1-first", "batch-1-second"}
	first := read(ctx, project, want...)
	engineID := first["engine_publish"]
	if engineID == 0 || first["native_execute"] != engineID {
		t.Fatalf("initial query did not publish and use a cached engine: %v", first)
	}
	initialGets := objectGets.Load()
	if initialGets == 0 {
		t.Fatal("initial query did not populate the worker's Parquet cache")
	}
	if statements := trace.take(); !slices.ContainsFunc(statements, func(statement string) bool {
		return strings.Contains(statement, "ducklake_snapshot")
	}) {
		t.Fatalf("initial mirror load did not read the catalog head: %q", statements)
	}
	if phases := read(ctx, project, want...); phases["catalog_cache_hit"] != engineID || phases["native_execute"] != engineID {
		t.Fatalf("identical query did not reuse engine %d: %v", engineID, phases)
	}
	if statements := trace.take(); len(statements) != 0 {
		t.Fatalf("warm query ran PostgreSQL statements: %q", statements)
	}

	evict := func(project string) {
		t.Helper()
		if err := store.Mu.Lock(ctx); err != nil {
			t.Fatal(err)
		}
		defer store.Mu.Unlock()
		key := hostedQueryEngineKey(project)
		metadata := store.Projects[key].query.metadata
		if err := store.closeIdleProjectLocked(key); err != nil {
			t.Fatal(err)
		}
		if !store.queryMirror.isCurrent(project, metadata) {
			t.Fatal("engine eviction discarded the current catalog")
		}
	}
	siblingProject := sibling.Key.ProjectID
	siblingEngine := read(ctx, siblingProject, "batch-9-first", "batch-9-second")["engine_publish"]
	if siblingEngine == 0 || siblingEngine == engineID {
		t.Fatalf("projects did not get separate engines: selected=%d sibling=%d", engineID, siblingEngine)
	}
	if err := store.Mu.Lock(ctx); err != nil {
		t.Fatal(err)
	}
	selectedResident := store.Projects[hostedQueryEngineKey(project)] != nil
	store.Mu.Unlock()
	if selectedResident {
		t.Fatal("opening the sibling did not evict the selected engine")
	}
	initialGets = objectGets.Load()
	trace.take()
	reopened := read(ctx, project, want...)
	engineID = reopened["engine_publish"]
	if got := objectGets.Load(); engineID == 0 || engineID == first["engine_publish"] || got != initialGets {
		t.Fatalf("warm and reopened queries made %d additional Parquet GETs, expected a new cached engine: %v", got-initialGets, reopened)
	}
	if statements := trace.take(); reopened["engine_attach"] != engineID || len(statements) != 0 {
		t.Fatalf("reopened engine did not attach the local catalog: phases %v, PostgreSQL statements %q", reopened, statements)
	}
	appendCompactionTestEvents(t, otherWriter, coordinator, sibling, siblingCheckpoint, 10, 1)
	siblingEvents := []string{"batch-9-first", "batch-9-second", "batch-10-first", "batch-10-second"}
	trace.take()
	siblingEngine = read(ctx, siblingProject, "batch-9-first", "batch-9-second")["engine_publish"]
	if statements := trace.take(); len(statements) != 0 {
		t.Fatalf("ordinary query checked for a new PostgreSQL head: %q", statements)
	}
	fresh := WithFreshHostedCatalog(ctx)
	if phases := read(fresh, siblingProject, siblingEvents...); phases["engine_attach"] != 0 || phases["native_execute"] != siblingEngine {
		t.Fatalf("peer append did not refresh engine %d in place: %v", siblingEngine, phases)
	}
	siblingMetadata, unpinSibling, err := store.queryMirror.get(ctx, siblingProject, false)
	if err != nil {
		t.Fatal(err)
	}
	unpinSibling()

	leased, release, err := reader.leaseInteractive(ctx, project)
	if err != nil {
		t.Fatal(err)
	}
	older := leased.query.metadata.head.snapshot
	appendCompactionTestEvents(t, store, coordinator, selected, checkpoint, 2, 1)
	want = append(want, "batch-2-first", "batch-2-second")
	var stillAttached int64
	err = leased.DB.QueryRowContext(ctx, `SELECT max(snapshot_id) FROM query_metadata.main.ducklake_snapshot`).Scan(&stillAttached)
	release()
	if err != nil || stillAttached != older {
		t.Fatalf("local append changed the leased catalog before demand: snapshot %d, want %d, error %v", stillAttached, older, err)
	}
	trace.take()
	if phases := read(ctx, project, want...); phases["engine_attach"] != 0 || phases["native_execute"] != engineID {
		t.Fatalf("local append did not refresh engine %d in place: %v", engineID, phases)
	}
	if statements := trace.take(); len(statements) != 0 {
		t.Fatalf("query after local append ran PostgreSQL statements: %q", statements)
	}
	leased, release, err = reader.leaseInteractive(ctx, project)
	if err != nil {
		t.Fatal(err)
	}
	leasedID, leasedSnapshot := leased.engineID, leased.query.metadata.head.snapshot
	var threads, asyncThreads, readAheadDepth int
	var writableMirror, readOnlyLake, postgresAttached bool
	settingsErr := leased.DB.QueryRowContext(ctx, `SELECT current_setting('threads'),current_setting('async_threads'),current_setting('read_ahead_depth'),
 EXISTS(SELECT 1 FROM duckdb_databases() WHERE database_name=? AND type='duckdb' AND NOT readonly),
 EXISTS(SELECT 1 FROM duckdb_databases() WHERE database_name='lake' AND readonly),
 EXISTS(SELECT 1 FROM duckdb_databases() WHERE type LIKE 'postgres%')`, hostedQueryMetadataCatalog).
		Scan(&threads, &asyncThreads, &readAheadDepth, &writableMirror, &readOnlyLake, &postgresAttached)
	release()
	if leasedID != engineID || leasedSnapshot != older+1 {
		t.Fatalf("lease after append used engine %d at snapshot %d, want engine %d at snapshot %d", leasedID, leasedSnapshot, engineID, older+1)
	}
	if settingsErr != nil || threads != store.Config.Threads || asyncThreads != 1 || readAheadDepth != -1 {
		t.Fatalf("cached query engine settings = (%d, %d, %d), want (%d, 1, -1), error %v", threads, asyncThreads, readAheadDepth, store.Config.Threads, settingsErr)
	}
	if !writableMirror || !readOnlyLake || postgresAttached {
		t.Fatalf("query engine attachments: writable local mirror=%t, read-only DuckLake=%t, PostgreSQL=%t", writableMirror, readOnlyLake, postgresAttached)
	}
	if result, err := reader.Query(ctx, project, `SELECT * FROM query_metadata.main.ducklake_data_file`, nil, limits); err == nil || len(result.Data) != 0 {
		t.Fatalf("interactive SQL reached internal metadata: %+v, %v", result, err)
	}
	preCompact := compactionTestSnapshot(t, writer, selected)
	beforeRewrite := objectGets.Load()
	plan := compactionTestPlan(t, writer, selected, "current_events", "1")
	assertCompactionTestSuccess(t, writer.compactHostedGroup(ctx, coordinator, nil, []hostedCompactionPlan{plan})[0], 3)
	if got := compactionTestSnapshot(t, writer, selected); got != preCompact+1 {
		t.Fatalf("compaction snapshot = %d, want %d", got, preCompact+1)
	}
	store.queryMirror.poll(ctx)
	trace.take()
	if phases := read(ctx, project, want...); phases["engine_attach"] != 0 || phases["native_execute"] != engineID {
		t.Fatalf("compaction did not refresh engine %d in place: %v", engineID, phases)
	}
	if statements := trace.take(); len(statements) != 0 {
		t.Fatalf("query after background refresh ran PostgreSQL statements: %q", statements)
	}
	if objectGets.Load() <= beforeRewrite {
		t.Fatal("query did not fetch the replacement Parquet after compaction")
	}
	if heads := objectHeads.Load(); heads != 0 {
		t.Fatalf("cached engines issued %d S3 HEAD requests for catalog Parquet files", heads)
	}

	readCount := func(want string) {
		t.Helper()
		result, err := reader.Query(ctx, project, `SELECT count(*) AS event_count FROM events`, nil, limits)
		if err != nil || len(result.Data) != 1 || string(result.Data[0]["event_count"]) != `"`+want+`"` {
			t.Fatalf("event count = %+v, %v, want %s", result, err, want)
		}
	}
	readCount("6")
	owner := acquireFenceSession(t, coordinator, selected.Key)
	maintenanceSQL := func(statement string) {
		t.Helper()
		if err := writer.runHostedMaintenance(ctx, owner, func(ctx context.Context, fence ProjectWriteFence, _ HostedProjectScope, open func() (*ProjectLake, error)) error {
			p, err := open()
			if err != nil {
				return err
			}
			return p.hostedMaintenanceStatement(ctx, owner, fence, statement, false, &DuckLakeMaintenanceStats{})
		}); err != nil {
			t.Fatalf("apply fixture catalog change: %v", err)
		}
	}
	maintenanceSQL(`DELETE FROM lake.current_events WHERE uuid='batch-0-first'`)
	var deleteFiles int
	if err := writer.SharedCatalog.QueryRowContext(ctx, compactionTestSQL(selected, `SELECT count(*)
FROM meta.ducklake_delete_file d JOIN meta.ducklake_table t USING (table_id)
WHERE t.table_name='current_events' AND d.end_snapshot IS NULL`)).Scan(&deleteFiles); err != nil || deleteFiles != 1 {
		t.Fatalf("positional delete files = %d, want 1, error %v", deleteFiles, err)
	}
	if phases := read(fresh, project, want[1:]...); phases["engine_attach"] != 0 || phases["native_execute"] != engineID {
		t.Fatalf("positional delete did not refresh engine %d in place: %v", engineID, phases)
	}
	readCount("5")
	snapshot := func() (id, nextFile, schemaVersion, activeFiles int64) {
		t.Helper()
		err := writer.SharedCatalog.QueryRowContext(ctx, compactionTestSQL(selected, `SELECT snapshot_id,next_file_id,schema_version,
 (SELECT count(*) FROM meta.ducklake_data_file d JOIN meta.ducklake_table t USING(table_id)
  WHERE t.table_name='current_events' AND d.end_snapshot IS NULL)
FROM meta.ducklake_snapshot ORDER BY snapshot_id DESC LIMIT 1`)).Scan(&id, &nextFile, &schemaVersion, &activeFiles)
		if err != nil {
			t.Fatal(err)
		}
		return id, nextFile, schemaVersion, activeFiles
	}
	beforeDelete, nextFile, schemaVersion, files := snapshot()
	if files != 1 {
		t.Fatalf("compaction left %d active event files, want one", files)
	}
	// Retire the compacted file as a unit, without writing the additional
	// tombstones produced by the event mutation API.
	maintenanceSQL(`DELETE FROM lake.current_events`)
	if id, file, version, active := snapshot(); id != beforeDelete+1 || file != nextFile || version != schemaVersion || active != 0 {
		t.Fatalf("after retirement got snapshot %d, next file ID %d, schema version %d and %d active files, want %d, %d, %d and 0", id, file, version, active, beforeDelete+1, nextFile, schemaVersion)
	}
	if phases := read(fresh, project); phases["engine_attach"] != 0 || phases["native_execute"] != engineID {
		t.Fatalf("file retirement did not refresh engine %d in place: %v", engineID, phases)
	}
	readCount("0")
	maintenanceSQL(`CREATE TABLE lake.main.mirror_schema_fixture (id BIGINT)`)
	if _, _, version, _ := snapshot(); version != schemaVersion+1 {
		t.Fatalf("schema version = %d, want %d", version, schemaVersion+1)
	}
	if phases := read(fresh, project); phases["engine_attach"] != 0 || phases["native_execute"] != engineID {
		t.Fatalf("schema change did not refresh engine %d in place: %v", engineID, phases)
	}
	leased, release, err = reader.leaseInteractive(ctx, project)
	if err != nil {
		t.Fatal(err)
	}
	var schemaRows int64
	err = leased.DB.QueryRowContext(ctx, `SELECT count(*) FROM lake.main.mirror_schema_fixture`).Scan(&schemaRows)
	release()
	if err != nil || schemaRows != 0 {
		t.Fatalf("attached engine could not read new schema: rows %d error %v", schemaRows, err)
	}
	evict(project)

	fence := owner.Fence(selected.StreamID)
	seal, err := writer.SealHostedProject(ctx, fence)
	if err != nil {
		t.Fatal(err)
	}
	requireDenied := func(project, state string) {
		t.Helper()
		var phases []string
		traced := WithHostedQueryTrace(fresh, func(phase string, _ uint64) { phases = append(phases, phase) })
		result, err := reader.Query(traced, project, statement, nil, limits)
		if queryStatus(err) != http.StatusServiceUnavailable || len(result.Data) != 0 || slices.Contains(phases, "native_execute") {
			t.Fatalf("%s project query returned %+v, %v with phases %v", state, result, err, phases)
		}
	}
	requireDenied(project, "sealed")
	if _, kept := store.queryMirror.sizes()[project]; kept {
		t.Fatal("sealed project remained in the mirror")
	}
	if err := writer.AcknowledgeNativeEffects(ctx, fence, selected, seal.FinalSequence); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.InventorySealedHostedProject(ctx, seal); err != nil {
		t.Fatal(err)
	}
	if err := writer.DropSealedHostedProject(ctx, seal); err != nil {
		t.Fatal(err)
	}
	requireDenied(project, "deleted")
	read(fresh, siblingProject, siblingEvents...)
	if !store.queryMirror.isCurrent(siblingProject, siblingMetadata) {
		t.Fatal("selected project removal discarded the sibling's catalog generation")
	}
	evict(siblingProject)
	testHostedQueryWarmJoin(t, ctx, reader, siblingProject, limits, len(siblingEvents))
	const updateFingerprint = `UPDATE pc_native_sources SET fingerprint=$1 WHERE source_id=$2`
	fingerprint := store.registry.(*postgresNativeRegistry).fingerprint
	if _, err := writer.SharedCatalog.ExecContext(ctx, updateFingerprint, "changed fixture fingerprint", config.SharedSourceID); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if _, err := writer.SharedCatalog.ExecContext(ctx, updateFingerprint, fingerprint, config.SharedSourceID); err != nil {
			t.Error(err)
		}
	}()
	requireDenied(sibling.Key.ProjectID, "changed source fingerprint")
}

func testHostedQueryWarmJoin(t *testing.T, ctx context.Context, reader *HostedReader, project string, limits QueryExecutionLimits, rows int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	warmStarted := make(chan uint64, 1)
	allowOpen := make(chan struct{})
	warmDone := make(chan struct{})
	var warmAttached bool
	go func() {
		defer close(warmDone)
		started := false
		warming := WithHostedQueryTrace(ctx, func(phase string, id uint64) {
			if phase == "engine_attach" {
				warmAttached = true
			}
			if phase == "engine_open" && !started {
				started = true
				warmStarted <- id
				select {
				case <-allowOpen:
				case <-ctx.Done():
				}
			}
		})
		reader.WarmQueryEngine(warming, project)
	}()
	defer func() {
		cancel()
		<-warmDone
	}()
	var warmedID uint64
	select {
	case warmedID = <-warmStarted:
	case <-warmDone:
		t.Fatal("warmup completed without opening an engine")
	case <-ctx.Done():
		t.Fatal("warmup did not start")
	}
	waiting := make(chan struct{})
	queryDone := make(chan struct{})
	var result AnalyticsResult
	var err error
	phases := make(map[string]uint64)
	go func() {
		defer close(queryDone)
		traced := WithHostedQueryTrace(ctx, func(phase string, id uint64) {
			if _, visited := phases[phase]; !visited && phase == "engine_open_wait" {
				close(waiting)
			}
			phases[phase] = id
		})
		result, err = reader.Query(traced, project, `SELECT project_id FROM events`, nil, limits)
	}()
	defer func() {
		cancel()
		<-queryDone
	}()
	select {
	case <-waiting:
	case <-queryDone:
		t.Fatalf("panel completed without waiting for the open: %v", phases)
	case <-ctx.Done():
		t.Fatal("panel did not join the background open")
	}
	close(allowOpen)
	<-queryDone
	<-warmDone
	if err != nil || len(result.Data) != rows || !warmAttached || phases["native_execute"] != warmedID || phases["engine_open"] != 0 ||
		phases["engine_attach"] != 0 || phases["catalog_cache_hit"] != warmedID {
		t.Fatalf("panel did not reuse warm engine %d: result %+v, error %v, phases %v", warmedID, result, err, phases)
	}
	for _, row := range result.Data {
		var got string
		if err := json.Unmarshal(row["project_id"], &got); err != nil || got != project {
			t.Fatalf("warm engine returned project %q, want %q, error %v", got, project, err)
		}
	}
}

type hostedQueryCacheHTTPClient func(*http.Request) (*http.Response, error)

func (c hostedQueryCacheHTTPClient) Do(request *http.Request) (*http.Response, error) {
	return c(request)
}

type hostedQueryPostgresTrace struct {
	mu         sync.Mutex
	statements []string
}

func (t *hostedQueryPostgresTrace) take() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	statements := t.statements
	t.statements = nil
	return statements
}

func (t *hostedQueryPostgresTrace) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	t.mu.Lock()
	t.statements = append(t.statements, data.SQL)
	t.mu.Unlock()
	return ctx
}

func (*hostedQueryPostgresTrace) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func (*hostedQueryPostgresTrace) TraceBatchStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchStartData) context.Context {
	return ctx
}

func (t *hostedQueryPostgresTrace) TraceBatchQuery(_ context.Context, _ *pgx.Conn, data pgx.TraceBatchQueryData) {
	t.mu.Lock()
	t.statements = append(t.statements, data.SQL)
	t.mu.Unlock()
}

func (*hostedQueryPostgresTrace) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData) {}

func traceHostedQueryPostgres(t *testing.T, store *DuckLakeStore) *hostedQueryPostgresTrace {
	t.Helper()
	config, err := pgx.ParseConfig(store.Config.PostgresURL)
	if err != nil {
		t.Fatal("could not parse PostgreSQL fixture configuration")
	}
	trace := &hostedQueryPostgresTrace{}
	config.Tracer = trace
	db := stdlib.OpenDB(*config)
	original := store.queryMirror.db
	store.queryMirror.db = db
	t.Cleanup(func() {
		store.queryMirror.db = original
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	return trace
}
