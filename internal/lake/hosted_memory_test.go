package lake

import (
	"errors"
	"testing"

	"golang.org/x/sync/semaphore"
)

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
