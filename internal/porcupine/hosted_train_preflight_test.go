package porcupine

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/acceptance"
	eventapi "github.com/olup/porcupine/internal/event"
	lakeapi "github.com/olup/porcupine/internal/lake"
)

// The reservation call can time out before the group obtains any authorization
// to send objects or publish. Exercise the real flusher's error boundary with
// deterministic driver failure instead of a multi-second sleep.
type hostedTrainDeadlineDriver struct{ calls *atomic.Int64 }

func (d hostedTrainDeadlineDriver) Open(string) (driver.Conn, error) {
	return hostedTrainDeadlineConn{calls: d.calls}, nil
}

type hostedTrainDeadlineConn struct{ calls *atomic.Int64 }

func (hostedTrainDeadlineConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("unexpected prepare")
}
func (hostedTrainDeadlineConn) Begin() (driver.Tx, error) {
	return nil, errors.New("unexpected transaction")
}
func (hostedTrainDeadlineConn) Close() error { return nil }
func (c hostedTrainDeadlineConn) QueryContext(_ context.Context, q string, _ []driver.NamedValue) (driver.Rows, error) {
	if !strings.HasPrefix(q, "CALL reserve_hosted_direct_train(") {
		return nil, errors.New("unexpected statement in train reservation fixture")
	}
	c.calls.Add(1)
	return nil, context.DeadlineExceeded
}
func (hostedTrainDeadlineConn) CheckNamedValue(*driver.NamedValue) error { return nil }

func preflightTestBatch(project string) acceptance.FlushBatch {
	at := time.Now().UTC()
	e := eventapi.Event{ProjectID: project, UUID: eventapi.NewID(), Event: "view", DistinctID: "actor",
		Properties: []byte(`{}`), Context: []byte(`{}`), Timestamp: at.Format(time.RFC3339Nano), ReceivedAt: at.Format(time.RFC3339Nano)}
	return acceptance.FlushBatch{ID: "live-" + eventapi.NewID(), ProjectID: project,
		Events: []acceptance.BufferedEvent{{Input: acceptance.Input{Event: e}, AdmittedAt: at}}}
}

func TestHostedDirectTrainPreflightTimeoutDefersAllMembers(t *testing.T) {
	t.Parallel()
	var calls atomic.Int64
	name := "hosted_train_deadline_" + eventapi.NewID()
	sql.Register(name, hostedTrainDeadlineDriver{calls: &calls})
	db, err := sql.Open(name, "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	coordinator, err := lakeapi.NewPostgresProjectCoordinator(db, lakeapi.DefaultProjectCoordinatorConfig())
	if err != nil {
		t.Fatal(err)
	}
	flusher := &hostedLiveFlusher{coordinator: coordinator, native: &lakeapi.DuckLakeStore{
		Config: lakeapi.DuckLakeConfig{SharedSourceID: eventapi.NewID()}, SharedCatalog: db,
		Remote: &lakeapi.DuckLakeObjectStore{Namespace: "fixture/"},
	}}
	batches := []acceptance.FlushBatch{preflightTestBatch("first"), preflightTestBatch("second")}
	results := flusher.FlushLiveGroup(t.Context(), batches)
	if calls.Load() != 1 || len(results) != 2 {
		t.Fatalf("expected one ambiguous reservation attempt for two members, got %d calls and %v", calls.Load(), results)
	}
	for _, result := range results {
		if !errors.Is(result, acceptance.ErrFlushDeferred) || !errors.Is(result, context.DeadlineExceeded) || hostedFlushRetryReason(result) != "timeout" {
			t.Fatalf("a reservation timeout must defer before publication and retain its timeout cause: %v", result)
		}
	}
	var returned int
	flusher.returnedActivities.Range(func(key, _ any) bool {
		activity := key.(returnedHostedProjectActivity)
		if activity.ticket == "" || (activity.project != "first" && activity.project != "second") {
			t.Errorf("invalid returned reservation activity: %+v", activity)
		}
		returned++
		return true
	})
	if returned != 2 {
		t.Fatalf("lost reservation response left %d activities to settle, want 2", returned)
	}
}

func TestDuckLakeS3SharedPostgresDirectTrainLostReservationDefers(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	dsn := sharedPostgresDSN(t)
	config := hostedJourneyConfig(t, dsn, nativeS3Fixture(t))
	config.Roles = RoleCapture | RoleQuery
	config.HostedLiveWriter = HostedLiveWriterDirect
	config.AcceptanceMode = AcceptanceModeDurable
	config.DBPath = filepath.Join(t.TempDir(), "acceptance.sqlite")
	service, host, _ := hostedCleanupWorker(t, config)
	flusher := service.hosted.flusher
	var batches []acceptance.FlushBatch
	var scopes []lakeapi.HostedProjectScope
	var before, beforeUsage []int64
	for _, name := range []string{"first", "second"} {
		project, _ := sharedJourneyProject(t, host.URL, defaultTenantID, name)
		hostedCleanupWrite(t, service, project, "warm direct writer")
		scope, err := flusher.native.LookupDirectHostedProjectExisting(t.Context(), lakeapi.ProjectWriteKey{SourceID: flusher.native.Config.SharedSourceID, ProjectID: project})
		if err != nil {
			t.Fatal(err)
		}
		sequence, _, err := flusher.publisher.checkpoint(t.Context(), scope, defaultTenantID)
		if err != nil {
			t.Fatal(err)
		}
		var usage int64
		if err := service.control.QueryRowContext(t.Context(), `SELECT coalesce(sum(live_events),0) FROM usage_rollups WHERE project_id=$1`, project).Scan(&usage); err != nil {
			t.Fatal(err)
		}
		batches, scopes, before = append(batches, preflightTestBatch(project)), append(scopes, scope), append(before, sequence)
		beforeUsage = append(beforeUsage, usage)
	}
	var lose atomic.Bool
	lose.Store(true)
	name := "hosted_lost_train_reservation_" + eventapi.NewID()
	sql.Register(name, hostedLostCommitDriver{lose: new(atomic.Bool), reserveDeadline: &lose})
	db, err := sql.Open(name, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	coordinator, err := lakeapi.NewPostgresProjectCoordinator(db, lakeapi.DefaultProjectCoordinatorConfig())
	if err != nil {
		t.Fatal(err)
	}
	oldCoordinator := flusher.coordinator
	flusher.coordinator = coordinator
	defer func() { flusher.coordinator = oldCoordinator }()

	results := flusher.FlushLiveGroup(t.Context(), batches)
	if lose.Load() {
		t.Fatal("fixture did not lose the committed reservation response")
	}
	for _, result := range results {
		if !errors.Is(result, acceptance.ErrFlushDeferred) || !errors.Is(result, context.DeadlineExceeded) {
			t.Fatalf("lost reservation must defer: %v", result)
		}
	}
	for i, scope := range scopes {
		sequence, _, err := flusher.publisher.checkpoint(t.Context(), scope, defaultTenantID)
		if err != nil || sequence != before[i] {
			t.Fatalf("lost reservation published data for member %d: sequence=%d, err=%v", i, sequence, err)
		}
	}
	var returned int
	flusher.returnedActivities.Range(func(key, _ any) bool {
		activity := key.(returnedHostedProjectActivity)
		var count int
		if err := service.control.QueryRowContext(t.Context(), `SELECT count(*) FROM hosted_project_activity WHERE project_id=$1 AND activity_id=$2`, activity.project, activity.ticket).Scan(&count); err != nil || count != 1 {
			t.Errorf("lost response must retain the exact committed activity until cleanup: count=%d, err=%v", count, err)
		}
		returned++
		return true
	})
	if returned != len(batches) {
		t.Fatalf("returned activities %d, want %d", returned, len(batches))
	}
	flusher.flushReturnedProjectActivities(t.Context())
	for _, scope := range scopes {
		var count int
		if err := service.control.QueryRowContext(t.Context(), `SELECT count(*) FROM hosted_project_activity WHERE project_id=$1`, scope.Key.ProjectID).Scan(&count); err != nil || count != 0 {
			t.Fatalf("reservation cleanup retained %d tickets: %v", count, err)
		}
		// The discarded backend's session locks must be released before a
		// successor retries the original batch IDs.
		writer, err := coordinator.Acquire(t.Context(), scope.Key)
		if err != nil {
			t.Fatal("reservation lock was not released", err)
		}
		if err := writer.Release(); err != nil {
			t.Fatal(err)
		}
	}
	for attempt := 0; attempt < 2; attempt++ {
		for _, result := range flusher.FlushLiveGroup(t.Context(), batches) {
			if result != nil {
				t.Fatal("retry or replay failed", result)
			}
		}
	}
	for i, scope := range scopes {
		sequence, _, err := flusher.publisher.checkpoint(t.Context(), scope, defaultTenantID)
		if err != nil || sequence != before[i]+1 {
			t.Fatalf("retry and replay must publish the original member exactly once: sequence=%d, want=%d, err=%v", sequence, before[i]+1, err)
		}
		var usage int64
		if err := service.control.QueryRowContext(t.Context(), `SELECT coalesce(sum(live_events),0) FROM usage_rollups WHERE project_id=$1`, scope.Key.ProjectID).Scan(&usage); err != nil || usage != beforeUsage[i]+1 {
			t.Fatalf("retry and replay must meter once: usage=%d, want=%d, err=%v", usage, beforeUsage[i]+1, err)
		}
		var count int
		if err := service.control.QueryRowContext(t.Context(), `SELECT count(*) FROM hosted_project_activity WHERE project_id=$1`, scope.Key.ProjectID).Scan(&count); err != nil || count != 0 {
			t.Fatalf("project retained %d activity tickets after cleanup and retry: %v", count, err)
		}
	}
}
