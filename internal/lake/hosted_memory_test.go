package lake

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"

	"golang.org/x/sync/semaphore"
)

func TestHostedQueryLeasesShareOneReservationAndPromoteForWrites(t *testing.T) {
	t.Parallel()
	store, err := NewDuckLake(DuckLakeConfig{Hosted: true, Directory: t.TempDir(), MemoryLimitMB: 256})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	queryLease := func() (*ProjectLake, func()) {
		t.Helper()
		if err := store.Mu.Lock(t.Context()); err != nil {
			t.Fatal(err)
		}
		defer store.Mu.Unlock()
		p, release, err := store.leaseProjectModeLocked(t.Context(), "query", false, hostedEngineQuery)
		if err != nil {
			t.Fatal(err)
		}
		return p, release
	}
	checkLimit := func(p *ProjectLake, memoryMB int) {
		t.Helper()
		var current string
		if err := p.DB.QueryRowContext(t.Context(), "SELECT current_setting('memory_limit')").Scan(&current); err != nil {
			t.Fatal(err)
		}
		if !strings.HasPrefix(current, strconv.Itoa(memoryMB)+".") {
			t.Fatalf("DuckDB memory limit = %s, want %d MiB", current, memoryMB)
		}
	}
	checkReserved := func(want int64) {
		t.Helper()
		stats, err := store.HostedQueryMemoryStats(t.Context())
		if err != nil || stats.ReservedBytes != want {
			t.Fatalf("pool charge = %d, want %d, error = %v", stats.ReservedBytes, want, err)
		}
	}
	p, release := queryLease()
	defer func() {
		if release != nil {
			release()
		}
	}()
	queryLimit := store.hostedMemoryLimit(hostedEngineQuery)
	checkLimit(p, queryLimit)
	checkReserved(hostedMemoryCharge(queryLimit))

	same, finish := queryLease()
	if same != p {
		t.Fatal("same-project queries opened separate engines")
	}
	checkReserved(hostedMemoryCharge(queryLimit))
	finish()

	writer, finish, err := store.LeaseProject(t.Context(), "query")
	if err != nil {
		t.Fatal(err)
	}
	if writer != p {
		t.Fatal("a full lease did not reuse the query engine")
	}
	checkLimit(p, store.Config.MemoryLimitMB)
	checkReserved(hostedMemoryCharge(store.Config.MemoryLimitMB))
	finish()
	checkReserved(hostedMemoryCharge(store.Config.MemoryLimitMB))

	release()
	release = nil
	p, release = queryLease()
	checkLimit(p, queryLimit)
	checkReserved(hostedMemoryCharge(queryLimit))
	for _, raw := range []string{"SET memory_limit='1GiB'", "SELECT set_config('memory_limit','1GiB',true)"} {
		if _, err := queryProject(t.Context(), func(context.Context, string) (*ProjectLake, func(), error) {
			return p, func() {}, nil
		}, "query", raw, nil, DefaultQueryExecutionLimits()); err == nil {
			t.Fatalf("public query changed a configuration setting: %s", raw)
		}
	}
	checkLimit(p, queryLimit)
}

func TestHostedQueryMemoryLeavesSpaceForFullEngine(t *testing.T) {
	t.Parallel()
	store, err := NewDuckLake(DuckLakeConfig{Hosted: true, Directory: t.TempDir(), MemoryLimitMB: 256})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	queryLimit := store.hostedMemoryLimit(hostedEngineQuery)
	if store.hostedQueryBudget(hostedMemoryCharge(queryLimit))+hostedMemoryCharge(store.Config.MemoryLimitMB) > store.memoryBudget.EngineBytes() {
		t.Skip("worker cgroup fits only one engine")
	}
	if err := store.Mu.Lock(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer store.Mu.Unlock()
	defer clear(store.opening)
	for i := range store.HostedQueryCapacity() {
		id := fmt.Sprint(i)
		if err := store.reserveHostedEngineForLocked(id, nil, queryLimit, true); err != nil {
			t.Fatalf("open %d rejected before budget was filled: %v", i, err)
		}
		store.opening[id] = &projectOpening{memoryLimitMB: queryLimit, query: true}
	}
	if err := store.reserveHostedEngineForLocked("overflow", nil, queryLimit, true); !errors.Is(err, ErrHostedEngineMemory) {
		t.Fatalf("read entered native work reserve: %v", err)
	}
	if err := store.reserveHostedEngineLocked(nil); err != nil {
		t.Fatalf("full non-query engine could not use its reserve: %v", err)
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
	admission := store.reserveHostedEngineLocked(nil)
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
	if _, err := encodeDirectParquet(t.Context(), columns, rows, &blocked); !errors.Is(err, ErrDirectBufferBusy) {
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
	if _, err := encodeDirectParquet(t.Context(), columns, rows, &bounded); DirectLiveFallbackReason(err) != directFallbackFileSize {
		t.Fatalf("encoding with oversized footer = %v", err)
	}
}
