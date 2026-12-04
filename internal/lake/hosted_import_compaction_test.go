package lake

import (
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/importer"
	"github.com/olup/porcupine/internal/workermemory"
)

func TestDuckLakeS3SharedPostgresHostedImportCompaction(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx, store, _, config := sharedNativeStores(t)
	// On the default 2 GiB worker this is the deployed 512 MiB engine limit.
	// Larger test hosts still exercise a budget that admits only one active engine.
	budget := workermemory.Detect()
	config.Hosted = true
	config.MemoryLimitMB = int(budget.EngineBytes() / 2 >> 20)
	config.Threads = 2
	openWorker := func() *DuckLakeStore {
		t.Helper()
		config.Directory = t.TempDir()
		worker, err := NewDuckLake(config)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := worker.Close(); err != nil {
				t.Error(err)
			}
		})
		return worker
	}
	worker := openWorker()
	coordinator := directLiveTestCoordinator(t, store.SharedCatalog)
	scope := newCompactionTestProject(t, store, config.SharedSourceID, "imports")
	untouched := newCompactionTestProject(t, store, config.SharedSourceID, "untouched")
	appendCompactionTestEvents(t, store, coordinator, untouched, NativeEffectCheckpoint{}, 0, 1)
	unchanged := compactionTestQuery(t, store, untouched, `SELECT to_json(e)::VARCHAR FROM lake.current_events e ORDER BY id`)
	owner := acquireFenceSession(t, coordinator, scope.Key)
	if err := store.AdvanceWriteFence(ctx, owner.Fence(scope.StreamID)); err != nil {
		t.Fatal(err)
	}
	const batches, batchRows = 33, 42
	for batch := range batches {
		rows := make([]importer.Row, batchRows)
		for i := range rows {
			rows[i] = nativeImportRow(scope.Key.ProjectID, fmt.Sprintf("event-%d-%d", batch, i), "page", "actor")
		}
		input := nativeImportInput(t, store, scope, "job", fmt.Sprintf("file-%d", batch), ImportFileCheckpoint{}, "bytes", rows...)
		if got := commitNativeImport(t, store, owner, input); got.AcceptedImport != batchRows {
			t.Fatalf("accepted %d", got.AcceptedImport)
		}
	}
	if err := owner.Release(); err != nil {
		t.Fatal(err)
	}
	expected := compactionTestQuery(t, store, scope, `SELECT to_json(e)::VARCHAR FROM (SELECT rowid,* FROM lake.current_events) e ORDER BY id`)
	now := time.Now().Add(time.Hour)
	// Model the persisted native fallback from a previous direct preparation.
	if _, err := store.SharedCatalog.ExecContext(ctx, `UPDATE pc_native_compaction SET native_pending=true,next_attempt=0 WHERE source_id=$1 AND project_id=$2`, scope.Key.SourceID, scope.Key.ProjectID); err != nil {
		t.Fatal(err)
	}
	reader, release, err := worker.leaseHostedProjectExisting(ctx, untouched.Key.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	released := false
	defer func() {
		if !released {
			release()
		}
	}()
	if err := worker.CompactHostedGroupsDue(ctx, now, coordinator, nil, worker.MaintainHostedProject); !errors.Is(err, ErrHostedEngineMemory) {
		t.Fatalf("active reader reservation: %v", err)
	}
	if worker.privateEngines != 0 || worker.maintaining != "" {
		t.Fatal("failed maintenance leaked its reservation")
	}
	var count int
	if err := reader.DB.QueryRowContext(ctx, `SELECT count(*) FROM lake.current_events`).Scan(&count); err != nil || count != 2 {
		t.Fatalf("active reader changed: %d %v", count, err)
	}
	var state string
	var nativePending bool
	if err := store.SharedCatalog.QueryRowContext(ctx, `SELECT state,native_pending FROM pc_native_compaction WHERE source_id=$1 AND project_id=$2`, scope.Key.SourceID, scope.Key.ProjectID).Scan(&state, &nativePending); err != nil || state != "failed" || !nativePending {
		t.Fatalf("retry state: %s %t %v", state, nativePending, err)
	}
	release()
	released = true
	if err := worker.Close(); err != nil {
		t.Fatal(err)
	}
	worker = openWorker()
	for pass := range 12 {
		if err := worker.CompactHostedGroupsDue(ctx, now.Add(time.Duration(pass+1)*time.Minute), coordinator, nil, worker.MaintainHostedProject); err != nil {
			t.Fatalf("retry pass %d: %v", pass, err)
		}
	}
	for _, table := range []string{"current_events", "heads"} {
		var files, records int64
		if err := store.SharedCatalog.QueryRowContext(ctx, compactionTestSQL(scope, `SELECT count(*),sum(d.record_count) FROM meta.ducklake_data_file d JOIN meta.ducklake_table t USING(table_id) WHERE t.table_name=$1 AND t.end_snapshot IS NULL AND d.end_snapshot IS NULL`), table).Scan(&files, &records); err != nil {
			t.Fatal(err)
		}
		if files != 1 || records != batches*batchRows {
			t.Fatalf("%s: files=%d records=%d", table, files, records)
		}
	}
	if got := compactionTestQuery(t, store, scope, `SELECT to_json(e)::VARCHAR FROM (SELECT rowid,* FROM lake.current_events) e ORDER BY id`); !slices.Equal(expected, got) {
		t.Fatal("compaction changed import rows or IDs")
	}
	if got := compactionTestQuery(t, store, untouched, `SELECT to_json(e)::VARCHAR FROM lake.current_events e ORDER BY id`); !slices.Equal(unchanged, got) {
		t.Fatal("compaction changed the other project")
	}
	if worker.privateEngines != 0 || worker.maintaining != "" || len(worker.Projects) != 0 {
		t.Fatal("maintenance retained an engine or reservation")
	}
	if err := store.SharedCatalog.QueryRowContext(ctx, `SELECT state,native_pending FROM pc_native_compaction WHERE source_id=$1 AND project_id=$2`, scope.Key.SourceID, scope.Key.ProjectID).Scan(&state, &nativePending); err != nil || state != "ok" || nativePending {
		t.Fatalf("completed state: %s %t %v", state, nativePending, err)
	}
}
