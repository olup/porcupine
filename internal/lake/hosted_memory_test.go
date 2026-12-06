package lake

import (
	"errors"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/workermemory"
	"golang.org/x/sync/semaphore"
)

func TestHostedQueryEngineEvictionPrefersOneTimeQueries(t *testing.T) {
	t.Parallel()
	now := time.Now()
	hot := &ProjectLake{query: &hostedQueryEngine{}, lastUsed: now.Add(-3 * time.Second), leasesStarted: 2}
	once := &ProjectLake{query: &hostedQueryEngine{}, lastUsed: now.Add(-2 * time.Second), leasesStarted: 1}
	writer := &ProjectLake{lastUsed: now.Add(-time.Second)}
	store := &DuckLakeStore{Projects: map[string]*ProjectLake{"hot": hot, "once": once, "writer": writer}}
	if got := store.oldestIdleProjectLocked(nil, true); got != "once" {
		t.Fatalf("query eviction chose %q, want one-time query engine", got)
	}
	if got := store.oldestIdleProjectLocked(nil, false); got != "hot" {
		t.Fatalf("pressure eviction chose %q, want oldest engine", got)
	}
	writer.lastUsed = now.Add(-4 * time.Second)
	if got := store.oldestIdleProjectLocked(nil, true); got != "writer" {
		t.Fatalf("query eviction chose %q, want oldest writer", got)
	}
	hot.lastUsed = now.Add(-time.Minute)
	if got := store.oldestIdleProjectLocked(nil, true); got != "hot" {
		t.Fatalf("query eviction chose %q, want expired query engine", got)
	}
}

func TestColocatedJobBudgetBoundsEnginesBuffersAndCache(t *testing.T) {
	t.Parallel()
	store, err := NewDuckLake(DuckLakeConfig{
		Hosted: true, Directory: t.TempDir(), HostedJobMemoryMB: 512,
		MemoryLimitMB: 170, QueryParquetCacheMB: 2048,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	wantBudget := workermemory.Detect().Capped(512 << 20)
	if store.memoryBudget.EngineBytes() != wantBudget.EngineBytes() || store.Config.QueryParquetCacheMB != int(wantBudget.EngineBytes()/4>>20) {
		t.Fatalf("unexpected child limits: engine=%d cache=%d", store.memoryBudget.EngineBytes(), store.Config.QueryParquetCacheMB)
	}
	if !store.directBuffers.TryAcquire(wantBudget.FlushBytes()) || store.directBuffers.TryAcquire(1) {
		t.Fatal("direct staging did not honor child budget")
	}
	store.directBuffers.Release(wantBudget.FlushBytes())
	workers, input := store.directCompactionMemory()
	workspace := wantBudget.GoBytes() - wantBudget.GoBytes()/4 - wantBudget.FlushBytes()
	if workers != 1 || input != workspace/3 {
		t.Fatalf("direct compaction budget workers=%d input=%d", workers, input)
	}
	// A retained export's engine reservation cannot be ignored by a second
	// native open in the same child. Direct Parquet jobs do not need one.
	if err := store.Mu.Lock(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer store.Mu.Unlock()
	store.privateEngines = 1
	used, active := store.hostedEngineReservationLocked(nil)
	if used != 2*active || used <= wantBudget.EngineBytes() {
		t.Fatalf("overlapping native reservation used=%d active=%d limit=%d", used, active, wantBudget.EngineBytes())
	}
	if err := store.reserveHostedEngineLocked(nil, true); !errors.Is(err, ErrHostedEngineMemory) {
		t.Fatalf("overcommit admission returned %v", err)
	}
	store.privateEngines = 0
}

func TestColocatedJobAutomaticCacheRespectsMemoryLimit(t *testing.T) {
	t.Parallel()
	store, err := NewDuckLake(DuckLakeConfig{
		Hosted: true, Directory: t.TempDir(), HostedJobMemoryMB: 512,
		MemoryLimitMB: 170,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	wantBudget := workermemory.Detect().Capped(512 << 20)
	if want := int(wantBudget.EngineBytes() / 4 >> 20); store.Config.QueryParquetCacheMB != want {
		t.Fatalf("automatic cache exceeds child budget: got %d want %d", store.Config.QueryParquetCacheMB, want)
	}
}

func TestHostedMemoryEvictsIdleAndProtectsLeasedEngines(t *testing.T) {
	t.Parallel()
	store, err := NewDuckLake(DuckLakeConfig{Hosted: true, Directory: t.TempDir(), MemoryLimitMB: 256})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	first, releaseFirst, err := store.LeaseProject(t.Context(), "first")
	if err != nil {
		t.Fatal(err)
	}
	defer releaseFirst()
	_, releaseSecond, err := store.LeaseProject(t.Context(), "second")
	if err != nil {
		t.Fatal(err)
	}
	defer releaseSecond()
	idle, releaseIdle, err := store.LeaseProject(t.Context(), "idle")
	if err != nil {
		t.Fatal(err)
	}
	releaseIdle()

	activeCost := int64(store.Config.MemoryLimitMB)<<20 + hostedEngineOverhead
	// Occupy all remaining full reservations with openings. A live lease
	// must survive, even when the candidate idle engine is expensive.
	openings := int(store.memoryBudget.EngineBytes()/activeCost) - 2
	if err := store.Mu.Lock(t.Context()); err != nil {
		t.Fatal(err)
	}
	for i := range openings {
		store.opening[string(rune('a'+i))] = &projectOpening{}
	}
	store.Projects["idle"].idleMemoryBytes = store.memoryBudget.EngineBytes()
	admission := store.reserveHostedEngineLocked(nil, false)
	clear(store.opening)
	store.Mu.Unlock()

	if !errors.Is(admission, ErrHostedEngineMemory) {
		t.Fatalf("budget exhaustion = %v", admission)
	}
	if err := idle.DB.PingContext(t.Context()); err == nil {
		t.Fatal("idle engine remains open")
	}
	if err := first.DB.PingContext(t.Context()); err != nil {
		t.Fatal("active engine was closed", err)
	}
	if _, finish, err := store.LeaseProject(t.Context(), "next"); err != nil {
		t.Fatal(err)
	} else {
		finish()
	}
}

func TestDirectParquetStagingReservesBufferCapacity(t *testing.T) {
	t.Parallel()
	credits := semaphore.NewWeighted(8192)
	a := directParquetBuffer{budget: credits, limit: 8192}
	b := directParquetBuffer{budget: credits, limit: 8192}
	defer a.release()
	defer b.release()
	if _, err := a.Write(make([]byte, 4096)); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Write([]byte{1}); !errors.Is(err, ErrDirectBufferBusy) {
		t.Fatalf("resize can exceed shared budget: %v", err)
	}
	if _, err := b.Write(make([]byte, 4096)); err != nil {
		t.Fatal(err)
	}
	blocked := directParquetBuffer{budget: credits, limit: 8192}
	columns := []directColumn{{id: 1, name: "value", kind: "varchar"}}
	rows := [][]any{{"small value"}}
	if _, err := encodeDirectParquet(t.Context(), columns, rows, &blocked, nil); !errors.Is(err, ErrDirectBufferBusy) {
		t.Fatalf("encoding with all staging memory occupied = %v", err)
	}
	a.release()
	a = directParquetBuffer{budget: credits, limit: 8192}
	if _, err := a.Write(make([]byte, 4096)); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Write(make([]byte, 4097)); DirectLiveFallbackReason(err) != directFallbackFileSize {
		t.Fatalf("oversized file error = %v", err)
	}
	bounded := directParquetBuffer{limit: 100}
	if _, err := encodeDirectParquet(t.Context(), columns, rows, &bounded, nil); DirectLiveFallbackReason(err) != directFallbackFileSize {
		t.Fatalf("encoding with oversized footer = %v", err)
	}
}

func TestHostedQueryEngineWarmupRespectsSpareCapacity(t *testing.T) {
	t.Parallel()
	store := &DuckLakeStore{
		Config:       DuckLakeConfig{Hosted: true, MemoryLimitMB: 64, MaxOpenProjects: 2},
		memoryBudget: workermemory.Detect(),
		Projects:     map[string]*ProjectLake{},
		opening:      map[string]*projectOpening{},
	}
	requested := hostedQueryEngineKey("requested")
	if !store.hasWarmEngineRoomLocked(requested) {
		t.Fatal("empty hosted pool refused to warm an engine")
	}

	store.Projects[requested] = &ProjectLake{}
	if store.hasWarmEngineRoomLocked(requested) {
		t.Fatal("warmup raced a resident query engine")
	}
	delete(store.Projects, requested)
	store.opening[requested] = &projectOpening{}
	if store.hasWarmEngineRoomLocked(requested) {
		t.Fatal("warmup raced an opening query engine")
	}
	delete(store.opening, requested)

	store.Projects["writer"] = &ProjectLake{}
	store.Projects[hostedQueryEngineKey("sibling")] = &ProjectLake{}
	if store.hasWarmEngineRoomLocked(requested) {
		t.Fatal("warmup exceeded the resident engine limit")
	}
	delete(store.Projects, "writer")
	store.privateEngines = int(store.memoryBudget.EngineBytes() / (64<<20 + hostedEngineOverhead))
	if store.hasWarmEngineRoomLocked(requested) {
		t.Fatal("warmup exceeded the memory budget")
	}
	if len(store.Projects) != 1 || store.Projects[hostedQueryEngineKey("sibling")] == nil {
		t.Fatal("warmup evicted a resident engine")
	}
	store.privateEngines = 0
	store.closed = true
	if store.hasWarmEngineRoomLocked(requested) {
		t.Fatal("warmup admitted work after close")
	}
}
