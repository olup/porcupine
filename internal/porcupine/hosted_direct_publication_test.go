package porcupine

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/acceptance"
	eventapi "github.com/olup/porcupine/internal/event"
	lakeapi "github.com/olup/porcupine/internal/lake"
	"github.com/olup/porcupine/internal/output"
	"github.com/olup/porcupine/internal/query"
)

func TestSharedDirectLiveAuthorizationSkipsLockedAndFencedProjects(t *testing.T) {
	t.Parallel()
	db, _ := sharedControlFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	config, _ := query.Normalize(nil)
	if err := initializeSharedControl(ctx, db, adminToken, config, false); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `
INSERT INTO projects(id,tenant_id,name,created_at)
VALUES ('busy','default','busy',''),('available','default','available',''),('deleting','default','deleting',''),('racing','default','racing','');
INSERT INTO project_deletions(project_id,tenant_id,completed) VALUES ('deleting','default',0);
ALTER FUNCTION lock_hosted_direct_projects(text[]) RENAME TO test_lock_direct_projects;
CREATE FUNCTION lock_hosted_direct_projects(project_ids text[]) RETURNS text[] LANGUAGE plpgsql VOLATILE AS $$
DECLARE locked_projects text[];
BEGIN
 locked_projects := test_lock_direct_projects(project_ids);
 PERFORM pg_advisory_xact_lock(45958914);
 RETURN locked_projects;
END $$`); err != nil {
		t.Fatal(err)
	}
	busy, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer busy.Rollback()
	if _, err := busy.ExecContext(ctx, `SELECT id FROM projects WHERE id IN ('busy','racing') FOR UPDATE;
INSERT INTO project_deletions(project_id,tenant_id,completed) VALUES ('racing','default',0);
SELECT pg_advisory_xact_lock(45958914)`); err != nil {
		t.Fatal(err)
	}
	var blockingPID int
	if err := busy.QueryRowContext(ctx, `SELECT pg_backend_pid()`).Scan(&blockingPID); err != nil {
		t.Fatal(err)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		cancel()
		_ = tx.Rollback()
	}()
	var inputs []lakeapi.DirectLiveAuthorization
	for _, project := range []string{"busy", "available", "deleting", "missing", "racing"} {
		inputs = append(inputs, lakeapi.DirectLiveAuthorization{
			Scope: lakeapi.HostedProjectScope{Key: lakeapi.ProjectWriteKey{ProjectID: project}}, TenantID: defaultTenantID,
		})
	}
	type authorizationResult struct {
		results []error
		err     error
	}
	done := make(chan authorizationResult, 1)
	go func() {
		results, err := authorizeDirectLiveProjects(ctx, tx, inputs)
		done <- authorizationResult{results, err}
	}()
	// Commit the racing fence after the authorization query has taken its row locks.
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		var waiting bool
		if err := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM pg_locks WHERE NOT granted AND locktype='advisory' AND $1=ANY(pg_blocking_pids(pid)))`, blockingPID).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting {
			break
		}
		select {
		case early := <-done:
			t.Fatalf("authorization returned before the racing fence committed: %v, %v", early.results, early.err)
		case <-tick.C:
		case <-ctx.Done():
			t.Fatal("authorization did not reach the post-lock fence check")
		}
	}
	if err := busy.Commit(); err != nil {
		t.Fatal(err)
	}
	result := <-done
	got, err := result.results, result.err
	if err != nil || len(got) != len(inputs) {
		t.Fatalf("group authorization = %v, %v", got, err)
	}
	if !errors.Is(got[0], acceptance.ErrFlushDeferred) || got[1] != nil ||
		!errors.Is(got[2], errHostedProjectFenced) || !errors.Is(got[3], errHostedProjectFenced) || !errors.Is(got[4], errHostedProjectFenced) {
		t.Fatalf("group authorization = %v", got)
	}
}

func TestDuckLakeS3SharedPostgresDirectPublicationReplaysLostCommit(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	dsn := sharedPostgresDSN(t)
	config := hostedJourneyConfig(t, dsn, nativeS3Fixture(t))
	config.HostedLiveWriter = HostedLiveWriterDirect
	service, host, stop := hostedCleanupWorker(t, config)
	ctx := t.Context()
	flusher := service.hosted.flusher
	projects := make([]string, 2)
	scopes := make([]lakeapi.HostedProjectScope, len(projects))
	batches := make([]acceptance.FlushBatch, len(projects))
	for i := range projects {
		project, _ := sharedJourneyProject(t, host.URL, defaultTenantID, "direct publication")
		projects[i] = project
		hostedCleanupWrite(t, service, project, "initialize checkpoint")
		key := lakeapi.ProjectWriteKey{SourceID: flusher.native.Config.SharedSourceID, ProjectID: project}
		scope, err := flusher.native.LookupDirectHostedProjectExisting(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		scopes[i] = scope
		at := time.Now().UTC()
		event := eventapi.Event{
			ProjectID: project, UUID: eventapi.NewID(), Event: "$exception", DistinctID: "actor",
			Properties: []byte(`{}`), Context: []byte(`{}`),
			Timestamp: at.Format(time.RFC3339Nano), ReceivedAt: at.Format(time.RFC3339Nano),
		}
		batches[i] = acceptance.FlushBatch{
			ID: eventapi.NewID(), ProjectID: project,
			Events: []acceptance.BufferedEvent{{Input: acceptance.Input{Event: event}, AdmittedAt: at}},
		}
	}
	assertPublished := func(service *Service, sequences [2]int64, accepted, exceptionCount int64) {
		t.Helper()
		for i, scope := range scopes {
			sequence := sequences[i]
			var reservations, usedProofs, usedRows, nativeHigh, projectUsage int64
			if err := service.control.QueryRowContext(ctx, `
SELECT (SELECT count(*) FROM pipeline_effect_reservations WHERE project_id=$1),
 used_proofs,used_rows,
 (SELECT next_effect_seq FROM pc_native_hosted_streams WHERE project_id=$1 AND stream_id=$2),
 (SELECT sum(live_events) FROM usage_rollups WHERE project_id=$1 AND source_id=$2)
FROM pipeline_capacity WHERE scope_kind='project' AND scope_id=$1`, scope.Key.ProjectID, scope.StreamID).
				Scan(&reservations, &usedProofs, &usedRows, &nativeHigh, &projectUsage); err != nil {
				t.Fatal(err)
			}
			checkpoint, fingerprint, err := service.hosted.flusher.publisher.checkpoint(ctx, scope, defaultTenantID)
			if err != nil || checkpoint != sequence || fingerprint == "" || reservations != 0 || usedProofs != 0 || usedRows != 1 ||
				nativeHigh != sequence || projectUsage != sequence {
				t.Fatalf("project %s checkpoint %d, native sequence %d, usage %d, reservations %d, charged proofs %d, charged rows %d: %v",
					scope.Key.ProjectID, checkpoint, nativeHigh, projectUsage, reservations, usedProofs, usedRows, err)
			}
		}
		var usage, exceptions int64
		if err := service.control.QueryRowContext(ctx, `
SELECT sum(accepted_events),sum(accepted_exceptions) FROM tenant_usage WHERE tenant_id=$1`, defaultTenantID).Scan(&usage, &exceptions); err != nil ||
			usage != accepted || exceptions != exceptionCount {
			t.Fatalf("tenant usage %d, exceptions %d: %v", usage, exceptions, err)
		}
	}

	// Fail the last write in the transaction. Neither the proof nor the earlier
	// usage and checkpoint writes may survive.
	if _, err := service.control.ExecContext(ctx, `
CREATE FUNCTION reject_direct_test_usage() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'injected tenant usage rejection'; END;
$$;
CREATE TRIGGER reject_direct_test_usage BEFORE UPDATE ON tenant_usage
FOR EACH ROW EXECUTE FUNCTION reject_direct_test_usage()`); err != nil {
		t.Fatal(err)
	}
	for _, err := range flusher.FlushLiveGroup(ctx, batches) {
		if err == nil || !strings.Contains(err.Error(), "injected tenant usage rejection") {
			t.Fatalf("failed publication returned %v", err)
		}
	}
	assertPublished(service, [2]int64{1, 1}, 2, 0)
	if _, err := service.control.ExecContext(ctx, `DROP TRIGGER reject_direct_test_usage ON tenant_usage`); err != nil {
		t.Fatal(err)
	}

	// A missing checkpoint update must abort publication for its project and
	// leave its peer free to progress.
	if _, err := service.control.ExecContext(ctx, `
CREATE FUNCTION reject_direct_test_checkpoint() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RETURN NULL; END;
$$;
CREATE TRIGGER reject_direct_test_checkpoint BEFORE UPDATE ON pipeline_effect_streams
FOR EACH ROW WHEN (NEW.project_id=`+lakeapi.LakeLiteral(projects[1])+`)
EXECUTE FUNCTION reject_direct_test_checkpoint()`); err != nil {
		t.Fatal(err)
	}
	results := flusher.FlushLiveGroup(ctx, batches)
	if results[0] != nil || !errors.Is(results[1], output.ErrPipelineConflict) {
		t.Fatalf("isolated publication returned %v", results)
	}
	assertPublished(service, [2]int64{2, 1}, 3, 1)
	if _, err := service.control.ExecContext(ctx, `DROP TRIGGER reject_direct_test_checkpoint ON pipeline_effect_streams`); err != nil {
		t.Fatal(err)
	}
	batches[0].ID = eventapi.NewID()
	batches[0].Events[0].Input.Event.UUID = eventapi.NewID()

	var lose atomic.Bool
	control, err := openLostHostedCommitDB(dsn, &lose, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	flusher.coordinator, err = lakeapi.NewPostgresProjectCoordinator(control, lakeapi.DefaultProjectCoordinatorConfig())
	if err != nil {
		t.Fatal(err)
	}
	lose.Store(true)
	for _, err := range flusher.FlushLiveGroup(ctx, batches) {
		if err == nil || !strings.Contains(err.Error(), "injected lost actual PG commit response") {
			t.Fatalf("lost response returned %v", err)
		}
	}
	assertPublished(service, [2]int64{3, 2}, 5, 3)
	stop()

	restarted, _, _ := hostedCleanupWorker(t, config)
	for _, err := range restarted.hosted.flusher.FlushLiveGroup(ctx, batches) {
		if err != nil {
			t.Fatalf("replayed published input: %v", err)
		}
	}
	assertPublished(restarted, [2]int64{3, 2}, 5, 3)

	// A catalog write exception aborts the combined statement before COMMIT.
	// Retrying the isolated members must publish only the healthy project.
	catalog := lakeapi.SharedNativeSchema(scopes[1].CatalogID)
	if _, err := restarted.control.ExecContext(ctx, `
CREATE FUNCTION reject_direct_test_snapshot() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'injected snapshot rejection'; END;
$$;
CREATE TRIGGER reject_direct_test_snapshot BEFORE INSERT ON `+catalog+`.ducklake_snapshot
FOR EACH ROW EXECUTE FUNCTION reject_direct_test_snapshot()`); err != nil {
		t.Fatal(err)
	}
	for i := range batches {
		batches[i].ID = eventapi.NewID()
		batches[i].Events[0].Input.Event.UUID = eventapi.NewID()
	}
	results = restarted.hosted.flusher.FlushLiveGroup(ctx, batches)
	if results[0] != nil || results[1] == nil || !strings.Contains(results[1].Error(), "injected snapshot rejection") {
		t.Fatalf("isolated catalog write returned %v", results)
	}
	assertPublished(restarted, [2]int64{4, 2}, 6, 4)

	// A duplicate receipt uses the separate member write path. An exception
	// there must also let a fresh peer finish.
	if _, err := restarted.control.ExecContext(ctx, `
DROP TRIGGER reject_direct_test_snapshot ON `+catalog+`.ducklake_snapshot;
CREATE FUNCTION reject_direct_test_duplicate() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'injected duplicate receipt rejection'; END;
$$;
CREATE TRIGGER reject_direct_test_duplicate BEFORE INSERT ON pc_native_direct_live_duplicates
FOR EACH ROW WHEN (NEW.project_id=`+lakeapi.LakeLiteral(projects[0])+`)
EXECUTE FUNCTION reject_direct_test_duplicate()`); err != nil {
		t.Fatal(err)
	}
	batches[0].ID = eventapi.NewID()
	results = restarted.hosted.flusher.FlushLiveGroup(ctx, batches)
	if results[0] == nil || !strings.Contains(results[0].Error(), "injected duplicate receipt rejection") || results[1] != nil {
		t.Fatalf("isolated duplicate receipt returned %v", results)
	}
	assertPublished(restarted, [2]int64{4, 3}, 7, 5)
}
