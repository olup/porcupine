package lake

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/event"
)

func TestPreferredQueryWorkerRendezvous(t *testing.T) {
	t.Parallel()
	now := time.Now()
	expiry := now.Add(time.Minute)
	base := []QueryWorkerLease{{"a", expiry}, {"b", expiry}, {"c", expiry}}
	added := append(slices.Clone(base), QueryWorkerLease{"d", expiry})
	reordered := slices.Clone(base)
	slices.Reverse(reordered)
	removed := []QueryWorkerLease{{"a", expiry}, {"c", expiry}, {"b", now}}
	joins, leaves := 0, 0
	for i := range 4000 {
		project := fmt.Sprint("project-", i)
		before := PreferredQueryWorker(project, base, now)
		if got := PreferredQueryWorker(project, reordered, now); got != before {
			t.Fatal("ranking depends on registration order")
		}
		if after := PreferredQueryWorker(project, added, now); after != before {
			joins++
			if after != "d" {
				t.Fatalf("joining worker changed ranking among existing workers: %s -> %s", before, after)
			}
		}
		if after := PreferredQueryWorker(project, removed, now); after != before {
			leaves++
			if before != "b" || after == "b" {
				t.Fatalf("expired worker changed other rankings: %s -> %s", before, after)
			}
		}
	}
	if joins < 850 || joins > 1150 || leaves < 1200 || leaves > 1450 {
		t.Fatalf("unexpected rendezvous distribution: %d joins, %d leaves", joins, leaves)
	}
	if PreferredQueryWorker("project", base, expiry) != "" || PreferredQueryWorker("project", nil, now) != "" {
		t.Fatal("expired or absent workers were eligible")
	}
}

func TestQueryCompactionNoticeIsBackwardCompatible(t *testing.T) {
	t.Parallel()
	scope := HostedProjectScope{Key: ProjectWriteKey{"source", "project"}, CatalogID: SharedNativeCatalogID("source", "project"), StreamID: "stream"}
	values := []any{scope.Key.SourceID, scope.Key.ProjectID, scope.CatalogID, scope.StreamID, int64(7)}
	encode := func(v []any) string {
		body, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		return string(body)
	}
	raw := encode(values)
	if _, ok := parseQueryOwnedCompactionNotice(raw); ok {
		t.Fatal("ordinary live notification scheduled prefetch")
	}
	values = append(values, "compaction")
	raw = encode(values)
	notice, ok := parseQueryOwnedCompactionNotice(raw)
	if !ok || notice.scope != scope || notice.snapshot != 7 {
		t.Fatal("compaction notice not recognized", notice, ok)
	}
	if _, _, ok := parseQueryOwnedNotice(raw); ok {
		t.Fatal("compaction hint mistaken for mandatory snapshot notice")
	}
	values[2] = SharedNativeCatalogID("source", "other")
	if _, ok := parseQueryOwnedCompactionNotice(encode(values)); ok {
		t.Fatal("foreign catalog accepted")
	}
}

func TestQueryPrefetchQueueNeverWaitsForTransfer(t *testing.T) {
	t.Parallel()
	p := &queryOwnedPrefetch{notices: make(chan queryOwnedCompactionNotice, queryPrefetchQueueSize)}
	// No consumer: a listener must still return when all slots are occupied.
	for range queryPrefetchQueueSize * 2 {
		p.offer(queryOwnedCompactionNotice{})
	}
	if len(p.notices) != queryPrefetchQueueSize {
		t.Fatal("preload queue is not bounded")
	}
}

func TestDuckLakeS3SharedPostgresPreferredWorkerPrefetch(t *testing.T) {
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
	workers := []QueryWorkerLease{{"local", time.Now().Add(time.Hour)}, {"peer", time.Now().Add(time.Hour)}}
	names := map[string]string{}
	for i := 0; len(names) < 2; i++ {
		project := fmt.Sprint("prefetch-", i)
		names[PreferredQueryWorker(project, workers, time.Now())] = project
	}
	selected := newCompactionTestProject(t, writer, config.SharedSourceID, names["local"])
	sibling := newCompactionTestProject(t, writer, config.SharedSourceID, names["peer"])
	reader := newQueryOwnedReconciliationReader(t, config, time.Hour)
	store := reader.store
	membershipReady := make(chan struct{}, 1)
	stop := store.StartQueryPrefetch(func(context.Context) ([]QueryWorkerLease, error) {
		select {
		case membershipReady <- struct{}{}:
		default:
		}
		return workers, nil
	}, func() string { return "local" }, func(ctx context.Context, scope HostedProjectScope, run func(context.Context)) {
		run(ctx)
	})
	t.Cleanup(stop)
	<-membershipReady
	waitQueryOwnedListener(t, ctx, writer.SharedCatalog, 0)

	coordinator := directLiveTestCoordinator(t, writer.SharedCatalog)
	for _, scope := range []HostedProjectScope{sibling, selected} {
		var checkpoint NativeEffectCheckpoint
		for i := range 3 {
			checkpoint = appendCompactionTestEvents(t, writer, coordinator, scope, checkpoint, i, 1)
		}
	}
	cache := store.queryParquet
	if cache.downloadBytes.Load() != 0 {
		t.Fatal("ordinary live commit warmed files without query demand")
	}
	for _, scope := range []HostedProjectScope{sibling, selected} {
		plan := compactionTestPlan(t, writer, scope, "current_events", "1")
		assertCompactionTestSuccess(t, writer.compactHostedGroup(ctx, coordinator, nil, []hostedCompactionPlan{plan})[0], 3)
	}
	snapshot := compactionTestSnapshot(t, writer, selected)
	// Merge-adjacent output preserves the earliest input begin_snapshot.
	// Its physical creation is reflected by the snapshot file-ID allocation.
	var begin, fileID, priorNext, next int64
	err = writer.SharedCatalog.QueryRowContext(ctx, compactionTestSQL(selected, `
SELECT d.begin_snapshot,d.data_file_id,prior.next_file_id,snap.next_file_id
FROM meta.ducklake_snapshot snap
JOIN meta.ducklake_snapshot prior ON prior.snapshot_id=snap.snapshot_id-1
JOIN meta.ducklake_data_file d ON d.data_file_id>=prior.next_file_id AND d.data_file_id<snap.next_file_id
WHERE snap.snapshot_id=$1 AND d.end_snapshot IS NULL`), snapshot).Scan(&begin, &fileID, &priorNext, &next)
	if err != nil || begin >= snapshot || fileID < priorNext || fileID >= next {
		t.Fatalf("compaction output must preserve historical visibility and allocate a new file ID: begin=%d snap=%d id=%d interval=[%d,%d), err=%v", begin, snapshot, fileID, priorNext, next, err)
	}
	notice := queryOwnedCompactionNotice{scope: selected, snapshot: snapshot}
	objs, err := store.queryPrefetchObjects(ctx, notice)
	if err != nil || len(objs) != 1 {
		t.Fatalf("verified replacement: %v, %v", objs, err)
	}
	key := hostedQueryParquetKey{catalogID: selected.CatalogID, stream: selected.StreamID,
		object: cache.remote.ProjectPrefix(selected.Key.ProjectID) + objs[0].path}
	// No query has run. Only the preferred worker's compaction notification
	// can put this exact replacement file in its disk cache.
	waitQueryOwnedReconciliation(t, "preferred worker compacted file prefetch", func() bool {
		cache.mu.Lock()
		defer cache.mu.Unlock()
		return cache.files[key] != nil
	})
	cache.mu.Lock()
	n := len(cache.files)
	cache.mu.Unlock()
	if n != 1 {
		t.Fatalf("unexpected sibling or live-file prefetch: %d files", n)
	}
	assertQueryOwnedUntracked(t, store, selected.Key.ProjectID, sibling.Key.ProjectID)
	readQueryOwnedReconciled(t, reader, selected.Key.ProjectID, 6)

	if stale, err := store.queryPrefetchObjects(ctx, queryOwnedCompactionNotice{scope: HostedProjectScope{
		Key: selected.Key, CatalogID: selected.CatalogID, StreamID: "expired-stream",
	}, snapshot: snapshot}); err != nil || len(stale) != 0 {
		t.Fatalf("old stream object inventory: %v, %v", stale, err)
	}
}
