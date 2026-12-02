package porcupine

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/acceptance"
	eventapi "github.com/olup/porcupine/internal/event"
	lakeapi "github.com/olup/porcupine/internal/lake"
)

func TestDuckLakeS3SharedPostgresDirectFlusherSkipsOccupiedProject(t *testing.T) {
	t.Parallel()
	checkDirectFlusherGroup(t, false)
}

func TestDuckLakeS3SharedPostgresDirectFlusherEncryptedFallback(t *testing.T) {
	t.Parallel()
	checkDirectFlusherGroup(t, true)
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
	if len(results) != 2 || results[0] != nil || !errors.Is(results[1], lakeapi.ErrProjectWriteBusy) {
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
	if encrypted {
		requireMetric(t, metrics.String(), `porcupine_direct_live_fallbacks_total{profile="hosted",reason="encrypted"} 3`)
	} else if strings.Contains(metrics.String(), "porcupine_direct_live_fallbacks_total{") {
		t.Fatal("plaintext project unexpectedly fell back to the DuckDB writer")
	}
	if err := flusher.FlushLiveGroupFallback(ctx, free); err != nil {
		t.Fatal("write through scheduler fallback", err)
	}
	metrics.Reset()
	flusher.metrics.Write(&metrics, nil)
	requireMetric(t, metrics.String(), `porcupine_direct_live_fallbacks_total{profile="hosted",reason="cycle_bytes"} 1`)
}
