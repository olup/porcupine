package porcupine

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/acceptance"
	eventapi "github.com/olup/porcupine/internal/event"
	lakeapi "github.com/olup/porcupine/internal/lake"
)

func TestHostedDirectFlushMemberRetriesTimeout(t *testing.T) {
	t.Parallel()
	expired, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	prepared := &preparedHostedLiveCommit{canSplit: true}
	member := hostedDirectFlushMember{prepared: prepared}
	for _, tt := range []struct {
		ctx context.Context
		err error
	}{
		{t.Context(), context.DeadlineExceeded},
		{expired, lakeapi.ErrProjectWriteSessionLost},
	} {
		if got := member.finish(tt.ctx, lakeapi.DirectLiveOutcome{Err: tt.err}); got != tt.err {
			t.Errorf("direct flush must retry the original batch after %v, got %v", tt.err, got)
		}
		if got := prepared.finish(tt.ctx, nil, tt.err); !errors.Is(got, acceptance.ErrNativeFlushTimeout) {
			t.Errorf("single-project flush must recover before splitting after %v, got %v", tt.err, got)
		}
	}
	isolated := lakeapi.DirectLiveOutcome{Err: context.DeadlineExceeded, MemberTimedOut: true}
	if got := member.finish(t.Context(), isolated); !errors.Is(got, acceptance.ErrNativeFlushTimeout) {
		t.Errorf("splittable member must recover after its own timeout, got %v", got)
	}
	prepared.canSplit = false
	if got := member.finish(t.Context(), isolated); got != isolated.Err {
		t.Errorf("unsplittable member must retry the original batch, got %v", got)
	}
}

func TestHostedDirectFlushMemberDefersTransientPUT(t *testing.T) {
	t.Parallel()
	member := hostedDirectFlushMember{prepared: &preparedHostedLiveCommit{canSplit: true}}
	err := errors.Join(lakeapi.ErrDirectUploadDeferred, context.DeadlineExceeded)
	got := member.finish(t.Context(), lakeapi.DirectLiveOutcome{Err: err})
	if !errors.Is(got, acceptance.ErrFlushDeferred) || !errors.Is(got, context.DeadlineExceeded) ||
		errors.Is(got, acceptance.ErrNativeFlushTimeout) {
		t.Fatalf("failed pre-commit PUT must defer the original batch without splitting: %v", got)
	}
}

func TestDuckLakeS3SharedPostgresDirectFlusherSkipsOccupiedProject(t *testing.T) {
	t.Parallel()
	checkDirectFlusherGroup(t, false)
}

func TestDuckLakeS3SharedPostgresDirectFlusherEncryptedFallback(t *testing.T) {
	t.Parallel()
	checkDirectFlusherGroup(t, true)
}

func TestDuckLakeS3SharedPostgresDefaultWriterFallsBackPerProject(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	config := hostedJourneyConfig(t, sharedPostgresDSN(t), nativeS3Fixture(t))
	config.AcceptanceMode = AcceptanceModeDurable
	config.DBPath = filepath.Join(t.TempDir(), "worker.sqlite")
	config.HostedFlushInterval = 30 * time.Second
	config.MetricsEnabled = true
	service, host, _ := hostedCleanupWorker(t, config)
	fallback, fallbackIngest := sharedJourneyProject(t, host.URL, defaultTenantID, "DuckDB compression")
	direct, directIngest := sharedJourneyProject(t, host.URL, defaultTenantID, "Direct writer")
	p, release, err := service.lake.LeaseProject(t.Context(), fallback)
	if err != nil {
		t.Fatal(err)
	}
	_, err = p.DB.ExecContext(t.Context(), `CALL ducklake_set_option('lake','parquet_compression','zstd')`)
	release()
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{fallbackIngest, directIngest} {
		ack := sharedJourneyNative(t, host.URL, key, `{"type":"track","message_id":"mixed","name":"mixed writer","actor_id":"test"}`, 200)
		if ack["durability"] != "durable" || ack["received"] != float64(1) {
			t.Fatalf("capture acknowledgment = %v", ack)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	if err := service.hosted.buffer.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	var metrics strings.Builder
	service.metrics.Write(&metrics, nil)
	requireMetric(t, metrics.String(), `porcupine_direct_live_fallbacks_total{profile="hosted",reason="catalog_options"} 1`)
	requireMetric(t, metrics.String(), `porcupine_direct_live_phase_duration_seconds_count{profile="hosted",phase="publish"} 1`)
	for _, project := range []string{fallback, direct} {
		_, reader := sharedJourneyKey(t, host.URL, project, []string{"events:read"})
		result := sharedJourneyQuery(t, host.URL, project, reader, `SELECT project_id,event FROM events`, 200)
		rows := result["result"].(map[string]any)["data"].([]any)
		if len(rows) != 1 || rows[0].(map[string]any)["project_id"] != project || rows[0].(map[string]any)["event"] != "mixed writer" {
			t.Fatalf("project %s returned %v", project, rows)
		}
	}
}

func checkDirectFlusherGroup(t *testing.T, encrypted bool) {
	t.Helper()
	skipInShort(t)
	config := hostedJourneyConfig(t, sharedPostgresDSN(t), nativeS3Fixture(t))
	config.HostedLiveWriter = HostedLiveWriterDirect
	config.DuckLake.Encrypted = encrypted
	config.MetricsEnabled = true
	service, host, _ := hostedCleanupWorker(t, config)
	flusher := service.hosted.flusher
	ctx := t.Context()
	makeBatch := func(name string) (acceptance.FlushBatch, lakeapi.HostedProjectScope) {
		t.Helper()
		project, _ := sharedJourneyProject(t, host.URL, defaultTenantID, name)
		key := lakeapi.ProjectWriteKey{SourceID: flusher.native.Config.SharedSourceID, ProjectID: project}
		scope, err := flusher.native.InitializeHostedProject(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		at := time.Now().UTC()
		event := eventapi.Event{ProjectID: project, UUID: eventapi.NewID(), Event: "view", DistinctID: "actor",
			Properties: []byte(`{}`), Context: []byte(`{}`), Timestamp: at.Format(time.RFC3339Nano), ReceivedAt: at.Format(time.RFC3339Nano)}
		return acceptance.FlushBatch{ID: "live-" + eventapi.NewID(), ProjectID: project,
			Events: []acceptance.BufferedEvent{{Input: acceptance.Input{Event: event}, AdmittedAt: at}}}, scope
	}
	busy, busyScope := makeBatch("occupied direct project")
	free, freeScope := makeBatch("available direct project")
	held, err := flusher.coordinator.Acquire(ctx, busyScope.Key)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Release()
	batches := []acceptance.FlushBatch{free, busy}
	results := flusher.FlushLiveGroup(ctx, batches)
	if len(results) != 2 || results[0] != nil || !errors.Is(results[1], lakeapi.ErrProjectWriteBusy) || !errors.Is(results[1], acceptance.ErrFlushDeferred) {
		t.Fatalf("group with an occupied project returned %v", results)
	}
	freeSequence, _, err := flusher.publisher.checkpoint(ctx, freeScope, defaultTenantID)
	if err != nil || freeSequence != 1 {
		t.Fatalf("available project's checkpoint is %d: %v", freeSequence, err)
	}
	if err := held.Release(); err != nil {
		t.Fatal(err)
	}
	results = flusher.FlushLiveGroup(ctx, batches)
	if len(results) != 2 || results[0] != nil || results[1] != nil {
		t.Fatalf("retry after the occupied project released returned %v", results)
	}
	for _, scope := range []lakeapi.HostedProjectScope{freeScope, busyScope} {
		sequence, _, err := flusher.publisher.checkpoint(ctx, scope, defaultTenantID)
		if err != nil || sequence != 1 {
			t.Fatalf("project %s checkpoint after retry is %d: %v", scope.Key.ProjectID, sequence, err)
		}
	}
	var activities int
	if err := flusher.publisher.control.QueryRowContext(ctx, `SELECT count(*) FROM hosted_project_activity WHERE project_id IN ($1,$2)`, free.ProjectID, busy.ProjectID).Scan(&activities); err != nil || activities != 0 {
		t.Fatalf("flush group left %d project activities: %v", activities, err)
	}
	var metrics strings.Builder
	flusher.metrics.Write(&metrics, nil)
	requireMetric(t, metrics.String(), `porcupine_direct_live_phase_duration_seconds_count{profile="hosted",phase="preflight"} 2`)
	requireMetric(t, metrics.String(), `porcupine_direct_live_phase_duration_seconds_count{profile="hosted",phase="cleanup"} 2`)
	if encrypted {
		requireMetric(t, metrics.String(), `porcupine_direct_live_fallbacks_total{profile="hosted",reason="encrypted"} 3`)
	} else {
		requireMetric(t, metrics.String(), `porcupine_direct_live_phase_duration_seconds_count{profile="hosted",phase="publish"} 2`)
		if strings.Contains(metrics.String(), "porcupine_direct_live_fallbacks_total{") {
			t.Fatal("plaintext project unexpectedly fell back to the DuckDB writer")
		}
	}
	if err := flusher.FlushLiveGroupFallback(ctx, free); err != nil {
		t.Fatal("write through scheduler fallback", err)
	}
	metrics.Reset()
	flusher.metrics.Write(&metrics, nil)
	requireMetric(t, metrics.String(), `porcupine_direct_live_fallbacks_total{profile="hosted",reason="cycle_bytes"} 1`)
}
