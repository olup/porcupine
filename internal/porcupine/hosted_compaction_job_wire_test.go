package porcupine

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/acceptance"
	eventapi "github.com/olup/porcupine/internal/event"
	lakeapi "github.com/olup/porcupine/internal/lake"
)

func TestDuckLakeS3SharedPostgresCompactionJobWireBudget(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx := t.Context()
	fixture := nativeS3Fixture(t)
	dsn, wire := recordHostedPostgresWire(t, sharedPostgresDSN(t))
	config := hostedJourneyConfig(t, dsn, fixture)
	config.DuckLake.QueryOwnedMetadata = new(false)
	config.Roles = RoleCapture | RoleQuery | RoleJobs
	config.HostedLiveWriter = HostedLiveWriterDirect
	buffer := acceptance.DefaultBufferConfig()
	buffer.FlushInterval = time.Hour
	s, host, _ := hostedCleanupWorkerWithBuffer(t, config, buffer)
	// This fixture claims the queued job itself. Stop the automatically
	// started jobs runner so it cannot take the plan during the late writes.
	s.hosted.jobWorker.stop()
	<-s.hosted.jobWorker.done
	s.hosted.jobScheduler.stop()
	<-s.hosted.jobScheduler.done
	s.stopHostedJobSampling()
	s.pipelines.Stop()
	s.exports.Stop()
	s.stopUsage()
	s.eventCatalogRefresh.Stop()
	<-s.eventCatalogRefresh.Done()
	project, _ := sharedJourneyProject(t, host.URL, defaultTenantID, "job wire budget")
	// Each train file spans two UTC hours of the same still-open day.
	// This drives the main phase-2 planner's split-output path without
	// depending on the wall clock crossing an hour during the journey.
	at := time.Now().UTC().Truncate(24 * time.Hour)
	write := func(name string) {
		t.Helper()
		admitted := time.Now().UTC()
		batch := acceptance.FlushBatch{ID: eventapi.NewID(), ProjectID: project}
		for i := range 2 {
			e := eventapi.Event{ProjectID: project, UUID: eventapi.NewID(), Event: name, DistinctID: "actor",
				Properties: json.RawMessage(`{"plan":"pro"}`), Context: json.RawMessage(`{}`),
				Timestamp: at.Add(time.Duration(i) * time.Hour).Format(time.RFC3339Nano), ReceivedAt: admitted.Format(time.RFC3339Nano)}
			batch.Events = append(batch.Events, acceptance.BufferedEvent{Input: acceptance.Input{Event: e}, AdmittedAt: admitted})
		}
		if err := flushHostedFixtureBatch(ctx, s.hosted.flusher, batch); err != nil {
			t.Fatal(err)
		}
	}
	for range 3 {
		write("warm compaction")
	}
	source := s.hosted.native.Config.SharedSourceID
	schema := lakeapi.SharedNativeSchema(lakeapi.SharedNativeCatalogID(source, project))
	if _, err := s.control.ExecContext(ctx, "UPDATE "+schema+".ducklake_snapshot SET snapshot_time=clock_timestamp()-interval '20 minutes'"); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	// The automatically started scheduler may already have reserved its next
	// source-wide tick. Make the stopped fixture's explicit pass due.
	if _, err := s.control.ExecContext(ctx, `UPDATE pc_native_job_scheduler SET next_run=$1 WHERE source_id=$2`, now, source); err != nil {
		t.Fatal(err)
	}
	if _, err := s.control.ExecContext(ctx, `UPDATE pc_native_compaction SET next_attempt=$1,sweep_after=$2,native_pending=true WHERE project_id=$3`, now.UnixMilli(), now.Add(time.Hour).UnixMilli(), project); err != nil {
		t.Fatal(err)
	}
	if err := s.enqueueDueHostedCompactions(ctx, now); err != nil {
		t.Fatal(err)
	}
	var originalRef string
	if err := s.control.QueryRowContext(ctx, `SELECT input_ref FROM hosted_jobs WHERE project_id=$1 AND kind='compact' AND state='pending'`, project).Scan(&originalRef); err != nil {
		t.Fatal(err)
	}
	var queued struct {
		Files []int64 `json:"file_ids"`
	}
	if err := json.Unmarshal([]byte(originalRef), &queued); err != nil || len(queued.Files) != 3 {
		t.Fatalf("scheduler must queue exactly the initial three inputs: %s %v", originalRef, err)
	}
	// The scheduler planned the original three inputs. New immutable files
	// in that same group must join the claim, not wait for another minute.
	for range 17 {
		write("late compaction input")
	}
	owner, err := s.hosted.incarnation.current()
	if err != nil {
		t.Fatal(err)
	}
	queue := hostedJobQueue{control: s.control}
	wire.take()
	claimed, ok, err := s.hosted.native.ClaimHostedCompactionJob(ctx, owner, hostedJobLease)
	if err != nil || !ok {
		t.Fatalf("claim: %v %v", ok, err)
	}
	job := hostedJob{ID: claimed.ID, ProjectID: claimed.ProjectID, Kind: hostedJobCompact, Attempt: claimed.Attempt,
		LeaseOwner: claimed.LeaseOwner, LeaseExpiresAt: claimed.LeaseExpiresAt, UnitKey: claimed.UnitKey, PeriodKey: claimed.PeriodKey, InputRef: claimed.InputRef}
	stats, err := s.compactClaimedHostedJob(ctx, queue, claimed, job)
	if err != nil || stats.FilesCreated != 2 || stats.FilesProcessed != 16 || stats.RowsCompacted != 32 || stats.JobRoute != "direct" || stats.JobFallbackReason != "" || stats.JobFallbackStage != "" {
		t.Fatalf("unexpected direct job result: %+v %v", stats, err)
	}
	timing := stats.JobTiming
	if claimed.ClaimMS <= 0 || timing.Download <= 0 || timing.Merge <= 0 ||
		timing.Upload <= 0 || timing.Commit <= 0 || timing.Native != 0 ||
		timing.DownloadWork <= 0 || timing.DecodeWork <= 0 {
		t.Fatalf("missing direct job timings: claim=%f timing=%+v", claimed.ClaimMS, timing)
	}
	trace := wire.take()
	assertPersonCompactionJobWireBudget(t, trace, false)
	var state, manifest, input string
	var ledger, activity int
	var nativePending bool
	if err := s.control.QueryRowContext(ctx, `SELECT state,output_manifest,input_ref,
 (SELECT count(*) FROM pc_native_direct_uploads WHERE job_id=$1),
 (SELECT count(*) FROM hosted_project_activity WHERE project_id=$2 AND activity_id=$3),
 (SELECT native_pending FROM pc_native_compaction WHERE source_id=$4 AND project_id=$2)
 FROM hosted_jobs WHERE id=$1`, claimed.ID, project, claimed.ActivityID, source).Scan(&state, &manifest, &input, &ledger, &activity, &nativePending); err != nil {
		t.Fatal(err)
	}
	if !nativePending {
		t.Fatal("direct commit lost the native continuation")
	}
	var ref struct {
		Snapshot int64   `json:"snapshot"`
		Files    []int64 `json:"file_ids"`
	}
	if err := json.Unmarshal([]byte(input), &ref); err != nil || ref.Snapshot <= 0 || len(ref.Files) != 16 || state != "done" || manifest == "" || ledger != 0 || activity != 0 {
		t.Fatalf("claim/commit left an inconsistent job: state=%s manifest=%s input=%s ledger=%d activity=%d err=%v", state, manifest, input, ledger, activity, err)
	}

	var activeRows, periodOutputs int64
	if err := s.control.QueryRowContext(ctx, `SELECT coalesce(sum(record_count),0),count(*) FILTER (WHERE d.path LIKE '%-props-v1-cGxhbg-period-1.parquet') FROM `+schema+`.ducklake_data_file d JOIN `+schema+`.ducklake_table t USING(table_id) WHERE t.table_name='current_events' AND d.end_snapshot IS NULL`).Scan(&activeRows, &periodOutputs); err != nil || activeRows != 40 || periodOutputs != 2 {
		t.Fatalf("multi-output commit changed logical rows or output layout: rows=%d typed period outputs=%d err=%v", activeRows, periodOutputs, err)
	}

	// A delayed/replayed plan selecting already-retired IDs is a cheap claim,
	// not a catalog or object rewrite. It should not reserve another output.
	if err := queue.enqueue(ctx, project, hostedJobCompact, "stale-copy", "", input); err != nil {
		t.Fatal(err)
	}
	wire.take()
	stale, ok, err := s.hosted.native.ClaimHostedCompactionJob(ctx, owner, hostedJobLease)
	if err != nil || !ok {
		t.Fatalf("stale claim: %v %v", ok, err)
	}
	s.runClaimedHostedJob(ctx, queue, stale)
	trace = wire.take()
	if trace.statements != 1 {
		t.Fatalf("stale input used %d statements, want claim only: %v", trace.statements, trace.exchanges)
	}
	if err := s.control.QueryRowContext(ctx, `SELECT state,output_manifest,
 (SELECT count(*) FROM pc_native_direct_uploads WHERE job_id=$1),
 (SELECT count(*) FROM hosted_project_activity WHERE project_id=$2 AND activity_id=$3)
 FROM hosted_jobs WHERE id=$1`, stale.ID, project, stale.ActivityID).Scan(&state, &manifest, &ledger, &activity); err != nil {
		t.Fatal(err)
	}
	if state != "done" || manifest != "{\"stale_input\":true}" || ledger != 0 || activity != 0 {
		t.Fatalf("stale claim left state=%s manifest=%s ledger=%d activity=%d", state, manifest, ledger, activity)
	}

	// The same scheduler and lease protocol must also execute a closed
	// streaming job. Backdate the input timestamps, not their publication
	// snapshots, so this is an old period independent of wall-clock date.
	if _, err := s.control.ExecContext(ctx, `UPDATE pc_native_compaction
 SET next_attempt=$1,pending_files=0,pending_weight=0,state='ok',native_pending=false WHERE project_id=$2`, time.Now().Add(time.Hour).UnixMilli(), project); err != nil {
		t.Fatal(err)
	}
	project, _ = sharedJourneyProject(t, host.URL, defaultTenantID, "closed job wire")
	at = time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	for range 3 {
		write("closed compaction")
	}
	now = time.Now()
	if _, err := s.control.ExecContext(ctx, `UPDATE pc_native_job_scheduler SET next_run=$1 WHERE source_id=$2`, now, source); err != nil {
		t.Fatal(err)
	}
	if _, err := s.control.ExecContext(ctx, `UPDATE pc_native_compaction SET next_attempt=$1,native_pending=false WHERE project_id=$2`, now.UnixMilli(), project); err != nil {
		t.Fatal(err)
	}
	if err := s.enqueueDueHostedCompactions(ctx, now); err != nil {
		t.Fatal(err)
	}
	wire.take()
	closed, ok, err := s.hosted.native.ClaimHostedCompactionJob(ctx, owner, hostedJobLease)
	if err != nil || !ok || closed.ClaimOutcome() != "direct" {
		t.Fatalf("closed claim: %s %v %v", closed.ClaimOutcome(), ok, err)
	}
	var closedRef struct {
		Tier  int     `json:"tier"`
		Files []int64 `json:"file_ids"`
	}
	if err := json.Unmarshal([]byte(closed.InputRef), &closedRef); err != nil || closedRef.Tier != 4 || len(closedRef.Files) != 3 {
		t.Fatalf("expected closed monthly unit, got %s (%v)", closed.InputRef, err)
	}
	job = hostedJob{ID: closed.ID, ProjectID: closed.ProjectID, Kind: hostedJobCompact, Attempt: closed.Attempt,
		LeaseOwner: closed.LeaseOwner, LeaseExpiresAt: closed.LeaseExpiresAt, UnitKey: closed.UnitKey, InputRef: closed.InputRef}
	stats, err = s.compactClaimedHostedJob(ctx, queue, closed, job)
	if err != nil || !stats.CompletedByJobCommit || stats.FilesProcessed != 3 || stats.FilesCreated != 1 || stats.RowsCompacted != 6 ||
		stats.JobRoute != "direct" || stats.JobTiming.Download <= 0 || stats.JobTiming.Merge <= 0 ||
		stats.JobTiming.Upload <= 0 || stats.JobTiming.Commit <= 0 {
		t.Fatalf("closed streaming job: %+v (%v)", stats, err)
	}
	assertPersonCompactionJobWireBudget(t, wire.take(), true)
	if err := s.control.QueryRowContext(ctx, `SELECT state,output_manifest,
 (SELECT count(*) FROM pc_native_direct_uploads WHERE job_id=$1),
 (SELECT count(*) FROM hosted_project_activity WHERE project_id=$2 AND activity_id=$3)
 FROM hosted_jobs WHERE id=$1`, closed.ID, project, closed.ActivityID).Scan(&state, &manifest, &ledger, &activity); err != nil {
		t.Fatal(err)
	}
	if state != "done" || !strings.Contains(manifest, "ducklake-"+closed.UploadAttempt+"-") || !strings.Contains(manifest, "-closed-v1-person-full-v1-") || !strings.Contains(manifest, "-props-v1-cGxhbg-period-4.parquet") || ledger != 0 || activity != 0 {
		t.Fatalf("closed commit and prefix ledger disagreed: state=%s manifest=%s ledger=%d activity=%d", state, manifest, ledger, activity)
	}

	// A due native compatibility job reports its bounded scheduler reason.
	// Unlike direct completion it returns its activity ticket separately.
	if err := queue.enqueue(ctx, project, hostedJobCompact, "native-compatibility", "", `{"native_fallback":true,"native_reason":"native_inventory"}`); err != nil {
		t.Fatal(err)
	}
	native, ok, err := s.hosted.native.ClaimHostedCompactionJob(ctx, owner, hostedJobLease)
	if err != nil || !ok || native.ClaimOutcome() != "native" {
		t.Fatalf("native claim: %s %v %v", native.ClaimOutcome(), ok, err)
	}
	job = hostedJob{ID: native.ID, ProjectID: native.ProjectID, Kind: hostedJobCompact, Attempt: native.Attempt,
		LeaseOwner: native.LeaseOwner, LeaseExpiresAt: native.LeaseExpiresAt, UnitKey: native.UnitKey, InputRef: native.InputRef}
	stats, err = s.compactClaimedHostedJob(ctx, queue, native, job)
	if err != nil || stats.JobRoute != "native" || stats.JobFallbackReason != "native_inventory" || stats.JobFallbackStage != "claim" {
		t.Fatalf("unexpected native job result: %+v %v", stats, err)
	}
	if native.ClaimMS <= 0 || stats.JobTiming != (lakeapi.HostedCompactionJobTiming{Native: stats.JobTiming.Native}) || stats.JobTiming.Native <= 0 {
		t.Fatalf("unexpected native job timings: claim=%f timing=%+v", native.ClaimMS, stats.JobTiming)
	}
	if native.NeedsActivityAcknowledgement(stats) {
		if err := s.hosted.flusher.finishProjectActivity(ctx, project, native.ActivityID); err != nil {
			t.Fatal(err)
		}
	}
}

func assertPersonCompactionJobWireBudget(t *testing.T, trace hostedPostgresWireTrace, closed bool) {
	t.Helper()
	var exchanges []hostedPostgresWireExchange
	for _, exchange := range trace.exchanges {
		if exchange.query != hostedPostgresPing {
			exchanges = append(exchanges, exchange)
		}
	}
	// One claim, one read-only identity transaction, one bulk reservation
	// for the fixture's single person, and one atomic optimistic commit.
	// Closed jobs also renew their upload prefix before reading objects;
	// this pre-existing lease-fenced transaction has seven statements.
	wantStatements := 9
	if closed {
		wantStatements += 7
	}
	if trace.statements != wantStatements {
		t.Fatalf("compaction issued %d statements, want %d: %v", trace.statements, wantStatements, trace.exchanges)
	}
	take := func(match string, cachedStatement bool) hostedPostgresWireExchange {
		t.Helper()
		if len(exchanges) == 0 || !strings.Contains(exchanges[0].query, match) {
			t.Fatalf("expected compaction exchange %q, remaining %v", match, exchanges)
		}
		got := exchanges[0]
		exchanges = exchanges[1:]
		// The upload-prefix transaction uses the driver's statement cache.
		// A cold connection may first Parse/Describe, then execute the same
		// SQL; a warm one executes immediately. Only those five pre-existing
		// cached statements may have this extra exchange.
		if cachedStatement && len(exchanges) > 0 && exchanges[0] == got {
			exchanges = exchanges[1:]
		}
		return got
	}
	assertConn := func(connection int, exchange hostedPostgresWireExchange) {
		t.Helper()
		if exchange.connection != connection {
			t.Fatalf("compaction transaction switched PostgreSQL connections: %v", trace.exchanges)
		}
	}
	take("SELECT claim_hosted_compaction_job(", false)
	if closed {
		connection := take("begin", false).connection
		for _, match := range []string{
			"SELECT t.id FROM tenants t JOIN projects p ON p.tenant_id=t.id WHERE p.id=$1 FOR SHARE OF t",
			"SELECT id FROM projects WHERE id=$1 AND tenant_id=$2 FOR SHARE",
			"SELECT EXISTS(SELECT 1 FROM project_deletions WHERE project_id=$1)",
			"SELECT id FROM hosted_jobs WHERE id=$1 AND project_id=$2 AND kind=$3",
			"UPDATE pc_native_direct_uploads\nSET next_check_at=greatest",
		} {
			assertConn(connection, take(match, true))
		}
		assertConn(connection, take("commit", false))
	}
	connection := take("begin isolation level repeatable read read only", false).connection
	for _, match := range []string{
		".ducklake_metadata",
		"layout_columns AS",
		"SELECT EXISTS(SELECT 1 FROM pc_native_person_index_state",
		"SELECT d.data_file_id,d.path,d.path_is_relative,d.record_count",
		"rollback",
	} {
		assertConn(connection, take(match, false))
	}
	take("SELECT id,idx FROM pc_native_reserve_person_indices(", false)
	take("FROM pc_native_commit_compaction_job(", false)
	if len(exchanges) != 0 {
		t.Fatalf("unexpected extra compaction exchanges: %v", exchanges)
	}
}
