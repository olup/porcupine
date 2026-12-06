package lake

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestDuckLakeS3SharedPostgresDirectCompactionEquivalence(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx, writer, reader, config := sharedNativeStores(t)
	accounted := time.Now().UTC()
	writer.liveClock = func() time.Time { return accounted }
	coordinator := directLiveTestCoordinator(t, writer.SharedCatalog)
	native := newCompactionTestProject(t, reader, config.SharedSourceID, "native")
	direct := newCompactionTestProject(t, reader, config.SharedSourceID, "direct")
	for _, scope := range []HostedProjectScope{native, direct} {
		var checkpoint NativeEffectCheckpoint
		for i, month := range []int{1, 2, 1, 1} {
			checkpoint = appendCompactionTestEvents(t, writer, coordinator, scope, checkpoint, i, month)
		}
	}
	columns := `SELECT to_json(e)::VARCHAR FROM
(SELECT rowid, * EXCLUDE (project_id) FROM lake.current_events%s) e ORDER BY id`
	rowsAt := func(scope HostedProjectScope, version string) []string {
		t.Helper()
		return compactionTestQuery(t, reader, scope, fmt.Sprintf(columns, version))
	}
	snapshot := compactionTestSnapshot(t, writer, direct)
	expected := rowsAt(direct, "")
	earlyVersion := fmt.Sprintf(" AT (VERSION => %d)", snapshot-3)
	early := rowsAt(direct, earlyVersion)
	if len(expected) != 8 || len(early) != 2 || !slices.Equal(expected, rowsAt(native, "")) {
		t.Fatal("baseline and direct fixtures have different rows or row IDs")
	}

	owner := acquireFenceSession(t, coordinator, native.Key)
	var baseline DuckLakeMaintenanceStats
	err := reader.runHostedMaintenance(ctx, owner, func(ctx context.Context, fence ProjectWriteFence, _ HostedProjectScope, open func() (*ProjectLake, error)) error {
		p, err := open()
		if err != nil {
			return err
		}
		return p.hostedMaintenanceStatement(ctx, owner, fence, "CALL ducklake_merge_adjacent_files('lake','current_events',max_compacted_files=>1)", false, &baseline)
	})
	if err != nil || baseline.FilesProcessed != 3 || baseline.FilesCreated != 1 {
		t.Fatal("native fixture failed to compact January files", baseline, err)
	}
	if err := owner.Release(); err != nil {
		t.Fatal(err)
	}
	plan := compactionTestPlan(t, writer, direct, "current_events", "1")
	assertCompactionTestSuccess(t, writer.compactHostedGroup(ctx, coordinator, nil, []hostedCompactionPlan{plan})[0], 3)
	if got := compactionTestSnapshot(t, writer, direct); got != snapshot+1 {
		t.Fatalf("direct compaction advanced snapshot from %d to %d", snapshot, got)
	}
	if len(writer.Projects) != 0 {
		t.Fatal("direct compaction opened a DuckDB project engine")
	}

	for _, version := range []string{"", fmt.Sprintf(" AT (VERSION => %d)", snapshot), fmt.Sprintf(" AT (VERSION => %d)", snapshot+1)} {
		if got := rowsAt(direct, version); !slices.Equal(expected, got) {
			t.Fatalf("direct rows at %q differ: got %q, want %q", version, got, expected)
		}
	}
	if got := rowsAt(direct, earlyVersion); !slices.Equal(early, got) {
		t.Fatalf("historical rows changed at %q: got %q, want %q", earlyVersion, got, early)
	}
	if got := rowsAt(native, ""); !slices.Equal(expected, got) {
		t.Fatalf("native merge changed rows or row IDs: %q", got)
	}
	compareCompactionTestMetadata(t, reader, native, direct)
	project := direct.Key.ProjectID
	p, release, err := reader.LeaseProject(ctx, project)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	files := directLiveTestRows(t, p.DB, `SELECT data_file FROM ducklake_list_files('lake','current_events') WHERE data_file LIKE '%-period-4.parquet'`)
	if len(files) != 1 || !strings.Contains(files[0], "/year=2026/month=1/") {
		t.Fatalf("unexpected compacted partition paths: %v", files)
	}
	// The batches arrive in reverse chronological order. Row IDs still match
	// the original inserts even though their physical positions have changed.
	if got := directLiveTestRows(t, p.DB, `SELECT uuid FROM read_parquet(?,file_row_number=true) ORDER BY file_row_number`, files[0]); len(got) != 6 || got[0] != "batch-3-second" || got[5] != "batch-0-first" {
		t.Fatalf("compacted physical rows are not ordered by event time: %v", got)
	}

	member := acquireFenceSession(t, coordinator, direct.Key)
	fence := member.Fence(direct.StreamID)
	if err := reader.AdvanceWriteFence(ctx, fence); err != nil {
		t.Fatal(err)
	}
	deleteCompactionTestEvent(t, reader, member, direct, "batch-0-first")
	archive := nativeImportInput(t, reader, direct, "compaction-import", "events", ImportFileCheckpoint{}, "bytes",
		nativeImportRow(project, "import-after-merge", "archive", "actor"))
	archive.TenantID = "tenant"
	if proof := commitNativeImport(t, reader, member, archive); proof.AcceptedImport != 1 {
		t.Fatalf("DuckDB import failed after direct compaction: %+v", proof)
	}
	nativeRewrite, err := reader.MaintainHostedProject(ctx, member)
	if err != nil || nativeRewrite.FilesProcessed == 0 || !nativeRewrite.Completed {
		t.Fatalf("DuckDB maintenance failed after direct compaction: %+v, %v", nativeRewrite, err)
	}
	if got := directLiveTestRows(t, p.DB, `SELECT uuid FROM lake.current_events ORDER BY uuid`); len(got) != 8 || slices.Contains(got, "batch-0-first") || !slices.Contains(got, "import-after-merge") {
		t.Fatalf("unexpected rows after native mutation, import and maintenance: %v", got)
	}
	if got := rowsAt(direct, fmt.Sprintf(" AT (VERSION => %d)", snapshot+1)); !slices.Equal(expected, got) {
		t.Fatalf("native rewrite changed rows at the direct compaction snapshot: %q", got)
	}
}

func TestDuckLakeS3SharedPostgresDirectCompactionNativeInputs(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx, writer, reader, config := sharedNativeStores(t)
	coordinator := directLiveTestCoordinator(t, writer.SharedCatalog)
	scope := newCompactionTestProject(t, reader, config.SharedSourceID, "duckdb-inputs")
	owner := acquireFenceSession(t, coordinator, scope.Key)
	fence := owner.Fence(scope.StreamID)
	if err := reader.AdvanceWriteFence(ctx, fence); err != nil {
		t.Fatal(err)
	}
	const batchRows, batches = 60, 3
	var checkpoint NativeEffectCheckpoint
	for i := range batches {
		batch := compactionTestBatch(t, reader, scope, i, 1)
		input := batch.Inputs[0]
		batch.Inputs = make([]LiveCommitInput, batchRows)
		for row := range batch.Inputs {
			input.Event.UUID = fmt.Sprintf("%s-event-%08x", batch.ID, row)
			input.Event.MessageID = input.Event.UUID
			batch.Inputs[row] = input
		}
		result, err := commitNativeLiveTest(ctx, reader, owner, batch, reserveDirectLiveTestIDs(t, owner, batch),
			&liveProofStager{objects: reader.Remote, attempt: fence.AcquisitionID}, checkpoint)
		committed, ok := result.(CommittedLiveBatch)
		if err != nil || !ok || !committed.Fresh || committed.Evidence.AcceptedLive != batchRows {
			t.Fatalf("commit native fixture batch %s: %#v, %v", batch.ID, result, err)
		}
		checkpoint = NativeEffectCheckpoint{Sequence: committed.Evidence.Sequence, Fingerprint: committed.Evidence.ProofFingerprint}
	}
	if err := owner.Release(); err != nil {
		t.Fatal(err)
	}
	queries := []string{
		`SELECT to_json(e)::VARCHAR FROM (SELECT rowid, * FROM lake.current_events) e ORDER BY id`,
		`SELECT to_json(h)::VARCHAR FROM (SELECT rowid, * FROM lake.heads) h ORDER BY event_id`,
	}
	expected := make([][]string, len(queries))
	for i, query := range queries {
		expected[i] = compactionTestQuery(t, reader, scope, query)
		if len(expected[i]) != batchRows*batches {
			t.Fatalf("native fixture query found %d rows: %s", len(expected[i]), query)
		}
	}
	plan := compactionTestPlan(t, writer, scope, "current_events", "1")
	heads := compactionTestPlan(t, writer, scope, "heads", "")
	plan.units = append(plan.units, heads.units...)
	outcome := writer.compactHostedGroup(ctx, coordinator, nil, []hostedCompactionPlan{plan})[0]
	if outcome.err != nil || !outcome.stats.Completed || outcome.stats.FilesProcessed != 6 || outcome.stats.FilesCreated != 2 {
		t.Fatalf("direct compaction of DuckDB inputs failed: %+v, %v", outcome.stats, outcome.err)
	}
	if len(writer.Projects) != 0 {
		t.Fatal("compacting DuckDB-written files opened a DuckDB project engine")
	}
	for i, query := range queries {
		if got := compactionTestQuery(t, reader, scope, query); !slices.Equal(expected[i], got) {
			t.Fatalf("compacting DuckDB inputs changed rows or row IDs for %s: got %q, want %q", query, got, expected[i])
		}
	}
}

func TestDuckLakeS3SharedPostgresDirectCompactionSweep(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx, writer, reader, config := sharedNativeStores(t)
	coordinator := directLiveTestCoordinator(t, writer.SharedCatalog)
	scope := newCompactionTestProject(t, writer, config.SharedSourceID, "aged-files")
	var checkpoint NativeEffectCheckpoint
	for i := range 3 {
		checkpoint = appendCompactionTestEvents(t, writer, coordinator, scope, checkpoint, i, 1)
	}
	plan := compactionTestPlan(t, writer, scope, "current_events", "1")
	plan.units[0].tier = 2
	if got := writer.compactHostedGroup(ctx, coordinator, nil, []hostedCompactionPlan{plan})[0]; got.err != nil || !got.stats.Completed ||
		got.stats.FilesProcessed != 3 || got.stats.FilesCreated != 6 {
		t.Fatalf("day compaction = %+v", got)
	}
	oldSnapshot := compactionTestSnapshot(t, writer, scope)
	rowsAt := func(snapshot int64) []string {
		t.Helper()
		return compactionTestQuery(t, reader, scope, fmt.Sprintf(`SELECT to_json(e)::VARCHAR FROM
(SELECT rowid, * FROM lake.current_events AT (VERSION => %d)) e ORDER BY id`, snapshot))
	}
	oldRows := rowsAt(oldSnapshot)
	appendCompactionTestEvents(t, writer, coordinator, scope, checkpoint, 3, 1)
	tip := compactionTestSnapshot(t, writer, scope)
	rows := rowsAt(tip)

	now := time.Now().Add(2 * time.Hour)
	if err := writer.CompactHostedGroupsDue(ctx, now, coordinator, nil, writer.MaintainHostedProject); err != nil {
		t.Fatal(err)
	}
	if got := compactionTestSnapshot(t, writer, scope); got != tip+1 {
		t.Fatalf("sweep advanced snapshot from %d to %d", tip, got)
	}
	if len(oldRows) != 6 || len(rows) != 8 || !slices.Equal(rowsAt(oldSnapshot), oldRows) || !slices.Equal(rowsAt(tip+1), rows) {
		t.Fatal("sweep changed current or historical rows and row IDs")
	}
	p, release, err := reader.LeaseProject(ctx, scope.Key.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	files := directLiveTestRows(t, p.DB, `SELECT data_file FROM ducklake_list_files('lake','current_events')`)
	if len(files) != 1 || !strings.HasSuffix(files[0], "-period-4.parquet") {
		t.Fatalf("sweep wrote unexpected event files: %v", files)
	}
	if got := directLiveTestRows(t, p.DB, `SELECT uuid FROM read_parquet(?,file_row_number=true) ORDER BY file_row_number`, files[0]); len(got) != 8 || got[0] != "batch-3-second" || got[7] != "batch-0-first" {
		t.Fatalf("sweep did not sort rows by event time: %v", got)
	}
}

func TestDuckLakeS3SharedPostgresDirectCompactionCommitFaults(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx, writer, reader, config := sharedNativeStores(t)
	coordinator := directLiveTestCoordinator(t, writer.SharedCatalog)
	scope := newCompactionTestProject(t, reader, config.SharedSourceID, "commit-fault")
	var checkpoint NativeEffectCheckpoint
	for i := range 3 {
		checkpoint = appendCompactionTestEvents(t, writer, coordinator, scope, checkpoint, i, 1)
	}
	plan := compactionTestPlan(t, writer, scope, "current_events", "1")
	snapshot := compactionTestSnapshot(t, writer, scope)
	existing := directLiveTestParquetKeys(t, writer, scope.Key.ProjectID)
	fault := errors.New("compaction commit interrupted")
	for _, commit := range []bool{false, true} {
		prepared := make([]preparedHostedCompaction, 1)
		if err := writer.prepareHostedCompaction(ctx, plan, &prepared[0]); err != nil {
			t.Fatal(err)
		}
		defer prepared[0].catalog.releaseBuffers()
		group := acquireDirectLiveTestGroup(t, coordinator, scope.Key)
		group.commit = func(tx *sql.Tx) error {
			if commit {
				if err := tx.Commit(); err != nil {
					return err
				}
			}
			return fault
		}
		outcomes := make([]hostedCompactionOutcome, len(prepared))
		writer.installHostedCompactionGroup(ctx, group, prepared, outcomes)
		releaseDirectLiveTestGroup(t, group)
		if outcome := outcomes[0]; !errors.Is(outcome.err, fault) || outcome.stats.Completed {
			t.Fatalf("commit=%t: unexpected outcome %+v", commit, outcome)
		}
		want := snapshot
		if commit {
			want++
		}
		if got := compactionTestSnapshot(t, writer, scope); got != want {
			t.Fatalf("commit=%t: snapshot=%d, want %d", commit, got, want)
		}
	}
	registered := compactionTestQuery(t, reader, scope, `SELECT replace(data_file,?, '') FROM ducklake_list_files('lake','current_events')`, "s3://"+writer.Remote.Config.Bucket+"/")
	written := newDirectLiveTestParquetKeys(t, writer, scope.Key.ProjectID, existing)
	if len(registered) != 1 || len(written) != 2 || !slices.Contains(written, registered[0]) {
		t.Fatalf("committed and rolled-back output objects: registered=%v, written=%v", registered, written)
	}
	orphans := slices.DeleteFunc(written, func(key string) bool { return slices.Contains(registered, key) })
	if err := writer.compactHostedGroup(ctx, coordinator, nil, []hostedCompactionPlan{plan})[0].err; !errors.Is(err, errDirectSnapshotConflict) {
		t.Fatalf("replayed compaction with already-retired inputs returned %v", err)
	}
	if got := compactionTestSnapshot(t, writer, scope); got != snapshot+1 {
		t.Fatalf("replay changed snapshot %d, want %d", got, snapshot+1)
	}
	expireClosedCompactionTestUploads(t, writer, scope)
	assertDirectLiveTestOrphanCleanup(t, reader, coordinator, scope.Key, orphans, registered)
	if got := compactionTestQuery(t, reader, scope, `SELECT count(*)::VARCHAR FROM lake.current_events`); !slices.Equal(got, []string{"6"}) {
		t.Fatalf("compaction faults changed visible rows: %v", got)
	}
}

func TestDuckLakeS3SharedPostgresDirectCompactionConcurrentWrites(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	fixture := nativeS3Fixture(t)
	const staleProject = "stale"
	pause := compactionTestPauseGET(t, &fixture, staleProject)
	writer, reader, config := openSharedNativeStores(t, sharedPostgresDSN(t), fixture)
	coordinator := directLiveTestCoordinator(t, writer.SharedCatalog)
	stale := newCompactionTestProject(t, reader, config.SharedSourceID, staleProject)
	healthy := newCompactionTestProject(t, reader, config.SharedSourceID, "healthy")
	// The mutation below writes a positional delete to one selected event file
	// while a different project's live append creates a new, unselected file.
	var plans []hostedCompactionPlan
	var checkpoint NativeEffectCheckpoint
	for _, scope := range []HostedProjectScope{stale, healthy} {
		checkpoint = NativeEffectCheckpoint{}
		for i := range 3 {
			checkpoint = appendCompactionTestEvents(t, writer, coordinator, scope, checkpoint, i, 1)
		}
		plans = append(plans, compactionTestPlan(t, writer, scope, "current_events", "1"))
	}
	before := directLiveTestParquetKeys(t, writer, stale.Key.ProjectID)
	result := make(chan []hostedCompactionOutcome, 1)
	done := make(chan struct{})
	pause.armed.Store(true)
	go func() {
		defer close(done)
		result <- writer.compactHostedGroup(ctx, coordinator, nil, plans)
	}()
	defer func() { pause.release(); <-done }()
	select {
	case <-pause.entered:
	case outcomes := <-result:
		t.Fatalf("compaction returned before reading its inputs: %+v", outcomes)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	appendCompactionTestEvents(t, writer, coordinator, healthy, checkpoint, 3, 1)
	owner := acquireFenceSession(t, coordinator, stale.Key)
	if err := reader.AdvanceWriteFence(ctx, owner.Fence(stale.StreamID)); err != nil {
		t.Fatal(err)
	}
	deleteCompactionTestEvent(t, reader, owner, stale, "batch-0-first")
	if err := owner.Release(); err != nil {
		t.Fatal(err)
	}
	staleSnapshot := compactionTestSnapshot(t, writer, stale)
	healthySnapshot := compactionTestSnapshot(t, writer, healthy)
	pause.release()
	select {
	case outcomes := <-result:
		if outcome := outcomes[0]; !errors.Is(outcome.err, errDirectSnapshotConflict) || outcome.stats.Completed {
			t.Fatalf("stale project compaction committed across a native mutation: %+v", outcome)
		}
		assertCompactionTestSuccess(t, outcomes[1], 3)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if got := compactionTestSnapshot(t, writer, stale); got != staleSnapshot {
		t.Fatalf("stale compaction changed snapshot from %d to %d", staleSnapshot, got)
	}
	if got := compactionTestSnapshot(t, writer, healthy); got != healthySnapshot+1 {
		t.Fatalf("healthy compaction did not append one snapshot after %d, got %d", healthySnapshot, got)
	}
	for _, probe := range []struct {
		scope       HostedProjectScope
		rows, files string
	}{
		{stale, "5", "3"},
		{healthy, "8", "2"},
	} {
		got := compactionTestQuery(t, reader, probe.scope, `SELECT
(SELECT count(*) FROM lake.current_events)::VARCHAR || '/' ||
(SELECT count(*) FROM ducklake_list_files('lake','current_events'))::VARCHAR`)
		if !slices.Equal(got, []string{probe.rows + "/" + probe.files}) {
			t.Fatalf("concurrent write changed %s project layout: %v", probe.scope.Key.ProjectID, got)
		}
	}
	keys := newDirectLiveTestParquetKeys(t, writer, stale.Key.ProjectID, before)
	orphans := slices.DeleteFunc(keys, func(key string) bool { return !strings.HasSuffix(key, "-period-4.parquet") })
	if len(orphans) != 1 {
		t.Fatalf("stale compaction left no staged output for reconciliation: %v", orphans)
	}
	healthyKeys := directLiveTestParquetKeys(t, writer, healthy.Key.ProjectID)
	expireClosedCompactionTestUploads(t, writer, stale)
	assertDirectLiveTestOrphanCleanup(t, reader, coordinator, stale.Key, orphans, healthyKeys)
	deleteDirectLiveTestProject(t, reader, coordinator, healthy, healthyKeys)
	if got := directLiveTestParquetKeys(t, reader, healthy.Key.ProjectID); len(got) != 0 {
		t.Fatalf("project deletion left compaction objects: %v", got)
	}
	if got := compactionTestQuery(t, reader, stale, `SELECT DISTINCT project_id FROM lake.current_events`); !slices.Equal(got, []string{stale.Key.ProjectID}) {
		t.Fatalf("project deletion crossed the compacted project boundary: %v", got)
	}
}

func TestDuckLakeS3SharedPostgresDirectCompactionRollsBackFailedMember(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx, writer, reader, config := sharedNativeStores(t)
	db := writer.SharedCatalog
	coordinator := directLiveTestCoordinator(t, db)
	healthy := newCompactionTestProject(t, reader, config.SharedSourceID, "healthy")
	broken := newCompactionTestProject(t, reader, config.SharedSourceID, "broken")
	peer := newCompactionTestProject(t, reader, config.SharedSourceID, "peer")
	scopes := []HostedProjectScope{healthy, broken, peer}
	plans := make([]hostedCompactionPlan, len(scopes))
	before := make([]int64, len(scopes))
	for i, scope := range scopes {
		var checkpoint NativeEffectCheckpoint
		for batch := range 3 {
			checkpoint = appendCompactionTestEvents(t, writer, coordinator, scope, checkpoint, batch, 1)
		}
		plans[i] = compactionTestPlan(t, writer, scope, "current_events", "1")
		before[i] = compactionTestSnapshot(t, writer, scope)
	}

	// Fail the last write for the broken project after the first two
	// projects have changed their catalogs.
	if _, err := db.ExecContext(ctx, `
CREATE FUNCTION reject_compaction_upload_settlement() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'injected compaction upload settlement failure'; END;
$$;
CREATE TRIGGER reject_compaction_upload_settlement BEFORE DELETE ON pc_native_direct_uploads
FOR EACH ROW WHEN (OLD.project_id='broken') EXECUTE FUNCTION reject_compaction_upload_settlement()`); err != nil {
		t.Fatal(err)
	}
	outcomes := writer.compactHostedGroup(ctx, coordinator, nil, plans)
	assertCompactionTestSuccess(t, outcomes[0], 3)
	assertCompactionTestSuccess(t, outcomes[2], 3)
	if broken := outcomes[1]; broken.err == nil || broken.stats.Completed ||
		!strings.Contains(broken.err.Error(), "injected compaction upload settlement failure") {
		t.Fatalf("failed member outcome = %+v", broken)
	}

	for i, scope := range scopes {
		wantSnapshot, wantFiles, wantUploads := before[i], 3, 1
		if scope != broken {
			wantSnapshot, wantFiles, wantUploads = before[i]+1, 1, 0
		}
		if snapshot := compactionTestSnapshot(t, writer, scope); snapshot != wantSnapshot {
			t.Fatalf("%s snapshot = %d, want %d", scope.Key.ProjectID, snapshot, wantSnapshot)
		}
		rows := compactionTestQuery(t, reader, scope, `SELECT
(SELECT count(*) FROM lake.current_events)::VARCHAR || '/' ||
(SELECT count(*) FROM ducklake_list_files('lake','current_events'))::VARCHAR`)
		if want := []string{fmt.Sprintf("6/%d", wantFiles)}; !slices.Equal(rows, want) {
			t.Fatalf("%s layout = %v, want %v", scope.Key.ProjectID, rows, want)
		}
		var uploads int
		if err := db.QueryRowContext(ctx, `SELECT count(*) FROM pc_native_direct_uploads
WHERE source_id=$1 AND project_id=$2 AND state='uploaded'`, scope.Key.SourceID, scope.Key.ProjectID).Scan(&uploads); err != nil || uploads != wantUploads {
			t.Fatalf("%s uploaded intents = %d, want %d: %v", scope.Key.ProjectID, uploads, wantUploads, err)
		}
	}
	// PostgreSQL assigns separate xmin values when each member writes in a
	// savepoint. Both successful writes should belong to the same transaction.
	var healthyXID, peerXID string
	if err := db.QueryRowContext(ctx, `SELECT
 (SELECT xmin::text FROM `+SharedNativeSchema(healthy.CatalogID)+`.ducklake_snapshot WHERE snapshot_id=$1),
 (SELECT xmin::text FROM `+SharedNativeSchema(peer.CatalogID)+`.ducklake_snapshot WHERE snapshot_id=$2)`,
		before[0]+1, before[2]+1).Scan(&healthyXID, &peerXID); err != nil || healthyXID != peerXID {
		t.Fatalf("healthy snapshots have transaction IDs %q and %q: %v", healthyXID, peerXID, err)
	}
}

func newCompactionTestProject(t *testing.T, store *DuckLakeStore, source, name string) HostedProjectScope {
	t.Helper()
	scope, err := store.InitializeHostedProject(t.Context(), ProjectWriteKey{SourceID: source, ProjectID: name})
	if err != nil {
		t.Fatal(err)
	}
	return scope
}

func appendCompactionTestEvents(t *testing.T, store *DuckLakeStore, coordinator *PostgresProjectCoordinator, scope HostedProjectScope, checkpoint NativeEffectCheckpoint, batchNumber, month int) NativeEffectCheckpoint {
	t.Helper()
	group := acquireDirectLiveTestGroup(t, coordinator, scope.Key)
	defer releaseDirectLiveTestGroup(t, group)
	session := group.Session(scope.Key)
	fence := session.Fence(scope.StreamID)
	batch := compactionTestBatch(t, store, scope, batchNumber, month)
	// Match event IDs across the two fixture catalogs.
	ids := int64(1000 + batchNumber*2 + 1)
	reservation := EventIDReservation{fence: fence, batchID: batch.ID, ids: []int64{ids, ids + 1}}
	result, err := commitDirectLiveTest(t.Context(), store, group, batch, reservation,
		&liveProofStager{objects: store.Remote, attempt: fence.AcquisitionID}, checkpoint)
	committed, ok := result.(CommittedLiveBatch)
	if err != nil || !ok || !committed.Fresh || committed.Evidence.AcceptedLive != 2 {
		t.Fatalf("commit compaction fixture batch %s: %#v, %v", batch.ID, result, err)
	}
	return NativeEffectCheckpoint{Sequence: committed.Evidence.Sequence, Fingerprint: committed.Evidence.ProofFingerprint}
}

func compactionTestBatch(t *testing.T, store *DuckLakeStore, scope HostedProjectScope, batchNumber, month int) LiveCommitBatch {
	t.Helper()
	batch := LiveCommitBatch{ID: fmt.Sprintf("batch-%d", batchNumber), TenantID: "tenant", Scope: scope}
	for i, suffix := range []string{"first", "second"} {
		input := newLiveInput(t, scope.Key.ProjectID, "page", batch.ID+"-"+suffix, "actor", fmt.Sprintf(`{"rank":%d,"tag":"éclair"}`, i+2*batchNumber))
		input.Event.Timestamp = time.Date(2026, time.Month(month), 27-batchNumber*2-i, 6, 0, 0, 0, time.UTC).Format(time.RFC3339)
		input.AdmittedAt = store.liveCommitTime()
		batch.Inputs = append(batch.Inputs, input)
	}
	return batch
}

func compactionTestPlan(t *testing.T, store *DuckLakeStore, scope HostedProjectScope, table, month string) hostedCompactionPlan {
	t.Helper()
	tier := 1
	if table == "current_events" {
		tier = 4
	}
	unit := hostedCompactionUnit{table: table, tier: tier}
	query := compactionTestSQL(scope, `
SELECT d.data_file_id,d.file_size_bytes FROM meta.ducklake_data_file d
JOIN meta.ducklake_table t USING(table_id)
WHERE t.table_name=$1 AND d.end_snapshot IS NULL AND ($2='' OR EXISTS (
 SELECT 1 FROM meta.ducklake_file_partition_value v
 WHERE v.data_file_id=d.data_file_id AND v.table_id=d.table_id AND v.partition_key_index=1 AND v.partition_value=$2))
ORDER BY d.data_file_id`)
	rows, err := store.SharedCatalog.QueryContext(t.Context(), query, unit.table, month)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var id, size int64
		if err := rows.Scan(&id, &size); err != nil {
			t.Fatal(err)
		}
		unit.fileIDs = append(unit.fileIDs, id)
		unit.bytes += size
	}
	if err := rows.Err(); err != nil || len(unit.fileIDs) != 3 {
		t.Fatalf("expected 3 eligible input files, got %+v: %v", unit, err)
	}
	return hostedCompactionPlan{key: scope.Key, units: []hostedCompactionUnit{unit}}
}

func compactionTestSnapshot(t *testing.T, store *DuckLakeStore, scope HostedProjectScope) int64 {
	t.Helper()
	var snapshot int64
	if err := store.SharedCatalog.QueryRowContext(t.Context(), compactionTestSQL(scope, `SELECT max(snapshot_id) FROM meta.ducklake_snapshot`)).Scan(&snapshot); err != nil {
		t.Fatal(err)
	}
	return snapshot
}

func compactionTestSQL(scope HostedProjectScope, statement string) string {
	return strings.ReplaceAll(statement, "meta.", SharedNativeSchema(scope.CatalogID)+".")
}

func compactionTestQuery(t *testing.T, store *DuckLakeStore, scope HostedProjectScope, statement string, args ...any) []string {
	t.Helper()
	p, release, err := store.LeaseProject(t.Context(), scope.Key.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	return directLiveTestRows(t, p.DB, statement, args...)
}

func assertCompactionTestSuccess(t *testing.T, result hostedCompactionOutcome, processed int64) {
	t.Helper()
	if result.err != nil || !result.stats.Completed || result.stats.FilesProcessed != processed || result.stats.FilesCreated != 1 {
		t.Fatalf("direct compaction failed: %+v, %v", result.stats, result.err)
	}
}

func compareCompactionTestMetadata(t *testing.T, store *DuckLakeStore, native, direct HostedProjectScope) {
	t.Helper()
	for _, query := range []string{
		`SELECT row_to_json(f)::text FROM (
  SELECT d.record_count, d.partition_id,
  (SELECT string_agg(v.partition_value,',' ORDER BY v.partition_key_index)
   FROM meta.ducklake_file_partition_value v WHERE v.data_file_id=d.data_file_id) AS partitions
  FROM meta.ducklake_data_file d JOIN meta.ducklake_table t USING(table_id)
  WHERE t.table_name='current_events' AND t.end_snapshot IS NULL AND d.end_snapshot IS NULL
  ORDER BY partitions) f`,
		`SELECT row_to_json(s)::text FROM (
  SELECT st.record_count,st.next_row_id
  FROM meta.ducklake_table_stats st JOIN meta.ducklake_table t USING(table_id)
  WHERE t.table_name='current_events' AND t.end_snapshot IS NULL) s`,
		`SELECT row_to_json(s)::text FROM (
  SELECT c.column_name,s.value_count,s.null_count,s.min_value,s.max_value,s.min_is_exact,s.max_is_exact
  FROM meta.ducklake_file_column_stats s JOIN meta.ducklake_data_file f USING(data_file_id,table_id)
  JOIN meta.ducklake_table t USING(table_id) JOIN meta.ducklake_column c USING(table_id,column_id)
  WHERE t.table_name='current_events' AND t.end_snapshot IS NULL AND f.end_snapshot IS NULL AND c.end_snapshot IS NULL
    AND f.record_count=6 AND c.column_name IN ('id','uuid','event_time','original_snapshot')
  ORDER BY c.column_name) s`,
		`SELECT row_to_json(s)::text FROM (
  SELECT c.column_name,s.min_value,s.max_value,s.contains_null
  FROM meta.ducklake_table_column_stats s JOIN meta.ducklake_table t USING(table_id)
  JOIN meta.ducklake_column c USING(table_id,column_id)
  WHERE t.table_name='current_events' AND t.end_snapshot IS NULL AND c.end_snapshot IS NULL
    AND c.column_name IN ('id','uuid','event_time','original_snapshot') ORDER BY c.column_name) s`,
	} {
		want := directLiveTestRows(t, store.SharedCatalog, compactionTestSQL(native, query))
		got := directLiveTestRows(t, store.SharedCatalog, compactionTestSQL(direct, query))
		if len(want) == 0 || !slices.Equal(want, got) {
			t.Errorf("compacted metadata differs: Go=%v, DuckDB=%v", got, want)
		}
	}
}

func deleteCompactionTestEvent(t *testing.T, store *DuckLakeStore, session *ProjectWriteSession, scope HostedProjectScope, uuid string) {
	t.Helper()
	err := session.RunNative(t.Context(), func(ctx context.Context) error {
		proof, err := store.CommitHostedMutation(ctx, session.Fence(scope.StreamID), HostedMutationInput{
			Scope: scope, TenantID: "tenant", MutationID: "delete-" + uuid,
			Deletion: &HostedEventDeletion{Revision: 1, Targets: []HostedEventDeletionTarget{{UUID: uuid}}},
		})
		if err == nil && (proof.Mutation == nil || proof.Mutation.ErrorCode != "" || proof.Mutation.MatchedCount == nil || *proof.Mutation.MatchedCount != 1) {
			return fmt.Errorf("unexpected DuckDB mutation: %+v", proof.Mutation)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}

func compactionTestPauseGET(t *testing.T, fixture *duckLakeS3Fixture, project string) *maintenanceS3Pause {
	t.Helper()
	return compactionTestPauseRequest(t, fixture, project, http.MethodGet)
}

func compactionTestPauseRequest(t *testing.T, fixture *duckLakeS3Fixture, project, method string) *maintenanceS3Pause {
	t.Helper()
	target, err := url.Parse(fixture.storage.Endpoint)
	if err != nil {
		t.Fatal(err)
	}
	if target.Scheme != "http" {
		t.Skip("paused compaction requires the isolated HTTP S3 fixture")
	}
	proxy := httputil.NewSingleHostReverseProxy(target)
	eventPath := "/" + projectLakeDigest(project) + "/main/current_events/"
	pause := &maintenanceS3Pause{entered: make(chan struct{}), resume: make(chan struct{})}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == method && strings.Contains(r.URL.Path, eventPath) &&
			(method != http.MethodPut || strings.HasSuffix(r.URL.Path, "-period-4.parquet")) && pause.armed.CompareAndSwap(true, false) {
			close(pause.entered)
			select {
			case <-pause.resume:
			case <-r.Context().Done():
				return
			}
		}
		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	t.Cleanup(pause.release)
	fixture.storage.Endpoint = server.URL
	return pause
}

// Prepared attempts (unlike fenced train attempts) cannot be retired merely
// because a successor acquires the project. Advance only this fixture's lease
// to simulate the crashed runner reaching its PostgreSQL-owned deadline.
func expireClosedCompactionTestUploads(t *testing.T, store *DuckLakeStore, scope HostedProjectScope) {
	t.Helper()
	if _, err := store.SharedCatalog.ExecContext(t.Context(), `UPDATE pc_native_direct_uploads
SET prepared_until=clock_timestamp()-INTERVAL '1 second',next_check_at=clock_timestamp()-INTERVAL '1 second'
WHERE source_id=$1 AND project_id=$2 AND stream_id=$3 AND prepared_until IS NOT NULL`,
		scope.Key.SourceID, scope.Key.ProjectID, scope.StreamID); err != nil {
		t.Fatal(err)
	}
}
