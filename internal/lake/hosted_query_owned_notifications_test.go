package lake

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/event"
)

func TestDuckLakeS3SharedPostgresQueryOwnedReconciliation(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx := t.Context()
	dsn, fixture := sharedPostgresDSN(t), nativeS3Fixture(t)
	config := DuckLakeConfig{
		Directory: t.TempDir(), PostgresURL: dsn, SharedSourceID: event.NewID(),
		S3: &fixture.storage, MemoryLimitMB: 128, Threads: 1, MaxOpenProjects: 2, DisableCleanup: true,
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
	coordinator := directLiveTestCoordinator(t, writer.SharedCatalog)
	selected := newCompactionTestProject(t, writer, config.SharedSourceID, "reconcile-selected")
	sibling := newCompactionTestProject(t, writer, config.SharedSourceID, "reconcile-sibling")
	selectedID, siblingID := selected.Key.ProjectID, sibling.Key.ProjectID
	checkpoint := appendCompactionTestEvents(t, writer, coordinator, selected, NativeEffectCheckpoint{}, 0, 1)
	siblingCheckpoint := appendCompactionTestEvents(t, writer, coordinator, sibling, NativeEffectCheckpoint{}, 1, 1)

	// No regular poll can account for the changes in this phase.
	reader := newQueryOwnedReconciliationReader(t, config, time.Hour)
	pid := waitQueryOwnedListener(t, ctx, writer.SharedCatalog, 0)
	assertQueryOwnedUntracked(t, reader.store, selectedID, siblingID)
	first := readQueryOwnedReconciled(t, reader, selectedID, 2)

	// Commit to a project the reader has never queried. The next selected
	// commit's notification serves as a barrier for the earlier notification.
	appendCompactionTestEvents(t, writer, coordinator, sibling, siblingCheckpoint, 2, 1)
	checkpoint = appendCompactionTestEvents(t, writer, coordinator, selected, checkpoint, 3, 1)
	waitQueryOwnedSnapshot(t, reader.store, selectedID, compactionTestSnapshot(t, writer, selected))
	assertQueryOwnedUntracked(t, reader.store, siblingID)
	if first.Current() {
		t.Fatal("remote train did not invalidate the old selected pin")
	}
	if _, err := first.Query(ctx, "SELECT count(*) FROM events", nil, DefaultQueryExecutionLimits()); !errors.Is(err, ErrPinnedQueryStale) {
		t.Fatalf("stale selected pin served a query: %v", err)
	}
	selectedPin := readQueryOwnedReconciled(t, reader, selectedID, 4)
	siblingPin := readQueryOwnedReconciled(t, reader, siblingID, 4)

	// Simulate a missed notification without racing a fast commit against
	// the listener's reconnect backoff. Reconnect must reconcile it even
	// though there is no notification to replay and the regular poll is an hour away.
	checkpoint = commitWithoutQueryOwnedNotice(t, writer, coordinator, selected, checkpoint, 4)
	if !selectedPin.Current() {
		t.Fatal("the suppressed notification unexpectedly invalidated the selected pin")
	}
	var terminated bool
	if err := writer.SharedCatalog.QueryRowContext(ctx, "SELECT pg_terminate_backend($1)", pid).Scan(&terminated); err != nil || !terminated {
		t.Fatalf("terminate reader listener: %v, %v", terminated, err)
	}
	pid = waitQueryOwnedListener(t, ctx, writer.SharedCatalog, pid)
	waitQueryOwnedSnapshot(t, reader.store, selectedID, compactionTestSnapshot(t, writer, selected))
	if selectedPin.Current() || !siblingPin.Current() {
		t.Fatal("reconnect did not invalidate only the changed project's pin")
	}
	selectedPin = readQueryOwnedReconciled(t, reader, selectedID, 6)

	// The reconnected listener should consume new commits, not merely issue
	// a one-off reconciliation at startup.
	checkpoint = appendCompactionTestEvents(t, writer, coordinator, selected, checkpoint, 5, 1)
	waitQueryOwnedSnapshot(t, reader.store, selectedID, compactionTestSnapshot(t, writer, selected))
	if selectedPin.Current() || !siblingPin.Current() {
		t.Fatal("reconnected listener did not isolate pin invalidation")
	}
	readQueryOwnedReconciled(t, reader, selectedID, 8)

	// A replacement worker starts with no manifests and recovers current
	// project state on first demand. Its own regular poll recovers missed
	// notifications while the listener remains connected.
	if err := reader.store.Close(); err != nil {
		t.Fatal(err)
	}
	if siblingPin.Current() {
		t.Fatal("pin remained current across worker shutdown")
	}
	reader = newQueryOwnedReconciliationReader(t, config, 5*time.Second)
	pid = waitQueryOwnedListener(t, ctx, writer.SharedCatalog, pid)
	assertQueryOwnedUntracked(t, reader.store, selectedID, siblingID)
	selectedPin = readQueryOwnedReconciled(t, reader, selectedID, 8)
	commitWithoutQueryOwnedNotice(t, writer, coordinator, selected, checkpoint, 6)
	waitQueryOwnedSnapshot(t, reader.store, selectedID, compactionTestSnapshot(t, writer, selected))
	if current := waitQueryOwnedListener(t, ctx, writer.SharedCatalog, 0); current != pid {
		t.Fatal("missed notification was recovered by reconnect, not the regular poll")
	}
	if selectedPin.Current() {
		t.Fatal("durable poll did not invalidate the old selected pin")
	}
	assertQueryOwnedUntracked(t, reader.store, siblingID)
	selectedPin = readQueryOwnedReconciled(t, reader, selectedID, 10)
	restartedSibling := readQueryOwnedReconciled(t, reader, siblingID, 4)
	if restartedSibling.Key() == siblingPin.Key() {
		t.Fatal("replacement worker reused an old publication key")
	}

	owner := acquireFenceSession(t, coordinator, selected.Key)
	fence := owner.Fence(selected.StreamID)
	if err := writer.AdvanceWriteFence(ctx, fence); err != nil {
		t.Fatal(err)
	}
	seal, err := writer.SealHostedProject(ctx, fence)
	if err != nil {
		t.Fatal(err)
	}
	waitQueryOwnedReconciliation(t, "remote seal invalidation", func() bool {
		cache := reader.store.queryOwned
		cache.mu.Lock()
		defer cache.mu.Unlock()
		return cache.projects[selectedID] == nil && cache.pending[selectedID] == nil
	})
	if selectedPin.Current() {
		t.Fatal("sealed project pin remained current")
	}
	assertQueryOwnedDenied(t, reader, selectedID)
	if err := writer.AcknowledgeNativeEffects(ctx, fence, selected, seal.FinalSequence); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.InventorySealedHostedProject(ctx, seal); err != nil {
		t.Fatal(err)
	}
	if err := writer.DropSealedHostedProject(ctx, seal); err != nil {
		t.Fatal(err)
	}
	assertQueryOwnedDenied(t, reader, selectedID)
	if got := readQueryOwnedReconciled(t, reader, siblingID, 4); got.Key() != restartedSibling.Key() {
		t.Fatal("remote commits, polls, or deletion changed the sibling's publication")
	}
}

func newQueryOwnedReconciliationReader(t *testing.T, config DuckLakeConfig, poll time.Duration) *HostedReader {
	t.Helper()
	config.Directory = t.TempDir()
	config.Hosted = true
	config.QueryOwnedMetadata = new(true)
	config.QueryOwnedPollInterval = poll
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
	reader, err := NewHostedReader(store)
	if err != nil {
		t.Fatal(err)
	}
	return reader
}

func commitWithoutQueryOwnedNotice(t *testing.T, writer *DuckLakeStore, coordinator *PostgresProjectCoordinator, scope HostedProjectScope, checkpoint NativeEffectCheckpoint, batch int) NativeEffectCheckpoint {
	t.Helper()
	// Only suppress the advisory wake trigger on this test's isolated
	// catalog. Native commit bookkeeping and durable snapshot state remain intact.
	table := SharedNativeSchema(scope.CatalogID) + ".ducklake_snapshot"
	if _, err := writer.SharedCatalog.ExecContext(t.Context(), "ALTER TABLE "+table+" DISABLE TRIGGER pc_native_query_head"); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if _, err := writer.SharedCatalog.ExecContext(t.Context(), "ALTER TABLE "+table+" ENABLE TRIGGER pc_native_query_head"); err != nil {
			t.Error(err)
		}
	}()
	return appendCompactionTestEvents(t, writer, coordinator, scope, checkpoint, batch, 1)
}

func waitQueryOwnedListener(t *testing.T, ctx context.Context, db *sql.DB, previous int) int {
	t.Helper()
	// sharedPostgresDSN allocates a private database; never target a backend
	// outside it. The non-hosted writer has no LISTEN connection.
	var pid int
	waitQueryOwnedReconciliation(t, "reader LISTEN session", func() bool {
		err := db.QueryRowContext(ctx, `SELECT pid FROM pg_stat_activity
WHERE datname=current_database() AND state='idle' AND query='LISTEN pc_native_query_head'
AND pid<>$1`, previous).Scan(&pid)
		if err != nil && err != sql.ErrNoRows {
			t.Fatal(err)
		}
		return err == nil
	})
	return pid
}

func waitQueryOwnedSnapshot(t *testing.T, store *DuckLakeStore, project string, snapshot int64) {
	t.Helper()
	waitQueryOwnedReconciliation(t, fmt.Sprintf("unsolicited manifest for %s snapshot %d", project, snapshot), func() bool {
		manifest := store.queryOwned.get(project)
		return manifest != nil && manifest.head.snapshot == snapshot
	})
}

func waitQueryOwnedReconciliation(t *testing.T, stage string, ready func() bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	tick := time.NewTicker(25 * time.Millisecond)
	defer tick.Stop()
	for !ready() {
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for %s: %v", stage, ctx.Err())
		case <-tick.C:
		}
	}
}

func assertQueryOwnedUntracked(t *testing.T, store *DuckLakeStore, projects ...string) {
	t.Helper()
	cache := store.queryOwned
	cache.mu.Lock()
	defer cache.mu.Unlock()
	for _, project := range projects {
		if cache.projects[project] != nil || cache.pending[project] != nil {
			t.Fatalf("unrequested project %s was tracked or queued", project)
		}
	}
}

func readQueryOwnedReconciled(t *testing.T, reader *HostedReader, project string, count int) *PinnedQuery {
	t.Helper()
	var trace queryOwnedRound7Trace
	result, err := reader.Query(WithHostedQueryTrace(t.Context(), trace.mark), project,
		`SELECT project_id,count(*) AS total FROM events GROUP BY project_id`, nil, DefaultQueryExecutionLimits())
	if err != nil || len(result.Data) != 1 || string(result.Data[0]["project_id"]) != fmt.Sprintf("%q", project) ||
		string(result.Data[0]["total"]) != fmt.Sprintf("%q", fmt.Sprint(count)) ||
		!trace.has("query_owned_metadata_hit") || trace.has("catalog_cache_fallback") {
		t.Fatalf("read %s: got %v, want %d rows, error %v, phases %v", project, result.Data, count, err, trace.phases)
	}
	pin, err := reader.PinQuery(t.Context(), project)
	if err != nil || pin == nil || !pin.Current() {
		t.Fatalf("pin %s: %v, error %v", project, pin, err)
	}
	return pin
}

func assertQueryOwnedDenied(t *testing.T, reader *HostedReader, project string) {
	t.Helper()
	var trace queryOwnedRound7Trace
	result, err := reader.Query(WithHostedQueryTrace(t.Context(), trace.mark), project, `SELECT count(*) FROM events`, nil, DefaultQueryExecutionLimits())
	if queryStatus(err) != http.StatusServiceUnavailable || len(result.Data) != 0 || trace.has("native_execute") ||
		reader.store.queryOwned.get(project) != nil {
		t.Fatalf("deleted/sealed project %s remained queryable: %v, %v, phases %v", project, result.Data, err, trace.phases)
	}
}
