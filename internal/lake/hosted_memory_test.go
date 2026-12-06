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

func TestClosedCompactionWorkspaceReservation(t *testing.T) {
	t.Parallel()
	store := &DuckLakeStore{
		Config:       DuckLakeConfig{Hosted: true, MaxOpenProjects: 4},
		memoryBudget: workermemory.Detect(),
		Projects:     map[string]*ProjectLake{},
		opening:      map[string]*projectOpening{},
	}
	limit := store.memoryBudget.EngineBytes()
	sortBytes := closedCompactionSortBytes(limit)
	charge := sortBytes + hostedEngineOverhead
	if sortBytes == 0 {
		if _, _, err := store.reserveClosedCompactionMemoryLocked(false); !errors.Is(err, ErrHostedEngineMemory) {
			t.Fatalf("sub-minimum engine budget admitted compaction: %v", err)
		}
		return
	}
	// A foreground engine fits on its own, but not beside this reservation.
	store.Config.MemoryLimitMB = int((limit-charge-hostedEngineOverhead)>>20) + 2
	key := hostedQueryEngineKey("query")
	if !store.hasWarmEngineRoomLocked(key) {
		t.Fatal("empty pool incorrectly refused warm room")
	}

	// Drive the same locked admission independently of the host's current
	// pressure, which can vary during parallel tests.
	reserve := func(pressure bool) (int64, func(), error) {
		t.Helper()
		if err := store.Mu.Lock(t.Context()); err != nil {
			t.Fatal(err)
		}
		defer store.Mu.Unlock()
		return store.reserveClosedCompactionMemoryLocked(pressure)
	}
	if _, _, err := reserve(true); !errors.Is(err, ErrHostedEngineMemory) || store.privateCompactionBytes != 0 {
		t.Fatalf("memory pressure admitted work or leaked charge: %v; %d", err, store.privateCompactionBytes)
	}

	idle := &ProjectLake{idleMemoryBytes: limit - charge}
	store.Projects["idle"] = idle
	if _, _, err := reserve(false); !errors.Is(err, ErrHostedEngineMemory) ||
		store.privateCompactionBytes != 0 || store.Projects["idle"] != idle {
		t.Fatalf("compaction evicted an idle engine or exceeded budget: %v", err)
	}
	delete(store.Projects, "idle")

	got, release, err := reserve(false)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if got != sortBytes || store.privateCompactionBytes != charge {
		t.Fatalf("sort budget=%d, charge=%d; want %d, %d", got, store.privateCompactionBytes, sortBytes, charge)
	}
	if _, _, err := reserve(false); !errors.Is(err, ErrHostedEngineMemory) || store.privateCompactionBytes != charge {
		t.Fatalf("second closed preparation bypassed runner isolation: %v, charge %d", err, store.privateCompactionBytes)
	}
	if store.hasWarmEngineRoomLocked(key) {
		t.Fatal("warmup ignored native compaction reservation")
	}
	if err := store.reserveHostedEngineLocked(nil, false); !errors.Is(err, ErrHostedEngineMemory) {
		t.Fatalf("foreground engine ignored compaction reservation: %v", err)
	}
	if err := store.Close(); err == nil {
		t.Fatal("store closed during private compaction")
	}
	release()
	release()
	if store.privateCompactionBytes != 0 || !store.hasWarmEngineRoomLocked(key) {
		t.Fatalf("released workspace still prevents admission: %d", store.privateCompactionBytes)
	}
}

func TestClosedCompactionSharedStoreWithoutHostedBudget(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	idle := &ProjectLake{idleMemoryBytes: 128 << 20}
	store := &DuckLakeStore{
		Config:   DuckLakeConfig{PostgresURL: "postgresql://fixture", MemoryLimitMB: 128},
		Projects: map[string]*ProjectLake{"idle": idle},
	}
	got, release, err := store.reserveClosedCompactionMemory(ctx)
	if err != nil {
		t.Fatal("non-hosted shared compaction requires a bounded sort workspace:", err)
	}
	defer release()
	charge := int64(directClosedCompactionSortDefaultBytes + hostedEngineOverhead)
	if got != directClosedCompactionSortDefaultBytes || store.privateCompactionBytes != charge ||
		store.Projects["idle"] != idle {
		t.Fatalf("non-hosted workspace got=%d charge=%d idle=%v", got, store.privateCompactionBytes, store.Projects["idle"])
	}
	if _, _, err := store.reserveClosedCompactionMemory(ctx); !errors.Is(err, ErrHostedEngineMemory) {
		t.Fatalf("second shared compaction bypassed workspace isolation: %v", err)
	}
	if err := store.Close(); err == nil {
		t.Fatal("store closed during shared compaction")
	}
	release()
	release()
	if store.privateCompactionBytes != 0 {
		t.Fatalf("shared workspace leaked reservation: %d", store.privateCompactionBytes)
	}

	// Hosted workers must never bypass their budget using this fallback.
	store.Config.Hosted = true
	if _, _, err := store.reserveClosedCompactionMemory(ctx); !errors.Is(err, ErrHostedEngineMemory) {
		t.Fatalf("hosted zero budget admitted compaction: %v", err)
	}
}

func TestClosedCompactionChildClaimLimits(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		memoryMB  int64
		sortBytes int64
		limits    closedCompactionClaimLimits
	}{
		{192, 0, closedCompactionClaimLimits{}},
		{512, 128 << 20, closedCompactionClaimLimits{16 << 20, 131072, 16}},
		{2048, 384 << 20, closedCompactionClaimLimits{directClosedCompactionInputBytes, directClosedCompactionMaxRows, directClosedCompactionMaxFiles}},
	} {
		engineBytes := tc.memoryMB << 19
		if got := closedCompactionSortBytes(engineBytes); got != tc.sortBytes {
			t.Fatalf("worker %d MiB sort=%d want %d", tc.memoryMB, got, tc.sortBytes)
		}
		if got := closedCompactionLimitsFor(engineBytes, true); got != tc.limits {
			t.Fatalf("worker %d MiB claim=%+v want %+v", tc.memoryMB, got, tc.limits)
		}
	}
	// The capped parent budget drives actual store admission, not just
	// the planner's independently computed close-period limits.
	store := &DuckLakeStore{Config: DuckLakeConfig{Hosted: true}, memoryBudget: workermemory.Detect().Capped(512 << 20)}
	if store.memoryBudget.EngineBytes() == 256<<20 {
		got, release, err := store.reserveClosedCompactionMemoryLocked(false)
		if err != nil || got != 128<<20 {
			t.Fatalf("512 MiB worker cannot reserve its minimum sort: %d %v", got, err)
		}
		release()
	}
	store.memoryBudget = workermemory.Detect().Capped(192 << 20)
	if _, _, err := store.reserveClosedCompactionMemoryLocked(false); !errors.Is(err, ErrHostedEngineMemory) {
		t.Fatalf("192 MiB worker admitted unsafe sort: %v", err)
	}
}
