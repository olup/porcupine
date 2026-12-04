package lake

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"github.com/olup/porcupine/internal/workermemory"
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

func TestHostedQueryBurstRespectsTwoGiBWorkerBudget(t *testing.T) {
	t.Parallel()
	const workerBytes int64 = 2 << 30
	const queryBytes = 64 << 20
	const captureBytes = 272 << 20
	for _, test := range []struct{ requests, admitted int }{{8, 8}, {24, 11}} {
		t.Run(strconv.Itoa(test.requests), func(t *testing.T) {
			t.Parallel()
			current := &fstest.MapFile{Data: []byte(strconv.Itoa(512 << 20))}
			budget := workermemory.DetectFrom(fstest.MapFS{
				"proc/self/cgroup":                    {Data: []byte("0::/worker\n")},
				"sys/fs/cgroup/worker/memory.max":     {Data: []byte(strconv.FormatInt(workerBytes, 10))},
				"sys/fs/cgroup/worker/memory.current": current,
			})
			store := &DuckLakeStore{
				Config:  DuckLakeConfig{Hosted: true, MemoryLimitMB: 256, MaxOpenProjects: DefaultHostedDuckLakeMaxOpenProjects},
				opening: make(map[string]*projectOpening), memoryBudget: budget,
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			finish := make(chan struct{})
			stop := sync.OnceFunc(func() { close(finish) })
			defer stop()
			admissions := make(chan error, test.requests+1)
			completed := make(chan error, test.requests+1)
			await := func(results <-chan error) error {
				select {
				case err := <-results:
					return err
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			open := func(project string, demand hostedEngineDemand) {
				go func() {
					// Pause each admitted open after the store charges it. The
					// missing catalog ends the open before DuckDB is initialized.
					admitted := false
					ctx := WithHostedQueryTrace(ctx, func(phase string, _ uint64) {
						if phase == "engine_open" {
							admitted = true
							admissions <- nil
							<-finish
						}
					})
					if err := store.Mu.Lock(ctx); err != nil {
						admissions <- err
						return
					}
					_, _, err := store.openResidentProjectLocked(ctx, project, true, demand)
					store.Mu.Unlock()
					if admitted {
						completed <- err
					} else {
						admissions <- err
					}
				}()
			}
			for i := range test.requests {
				open(strconv.Itoa(i), hostedEngineQuery)
			}
			admitted := 0
			for range test.requests {
				err := await(admissions)
				if err == nil {
					admitted++
				} else if !errors.Is(err, ErrHostedEngineMemory) {
					t.Fatalf("query admission = %v", err)
				}
			}
			if admitted != test.admitted {
				t.Fatalf("admitted %d requests, want %d", admitted, test.admitted)
			}
			open("capture", hostedEngineWrite)
			if err := await(admissions); err != nil {
				t.Fatalf("capture could not use its reserved memory: %v", err)
			}
			stats, err := store.HostedQueryMemoryStats(ctx)
			wantBytes := int64(admitted)*queryBytes + captureBytes
			if err != nil || stats.Opening != admitted+1 || stats.ReservedBytes != wantBytes || stats.ReservedBytes > workerBytes/2 {
				t.Fatalf("active wave charged %+v, want %d openings and %d bytes within 1 GiB, error = %v", stats, admitted+1, wantBytes, err)
			}
			stop()
			for range admitted + 1 {
				if err := await(completed); !errors.Is(err, ErrHostedProjectNotReady) {
					t.Fatalf("cold open returned %v", err)
				}
			}
			stats, err = store.HostedQueryMemoryStats(ctx)
			if err != nil || stats != (HostedQueryMemoryStats{}) {
				t.Fatalf("opening charges survived the failed opens: %+v, error = %v", stats, err)
			}

			guard := workerBytes*4/5 - queryBytes
			current.Data = []byte(strconv.FormatInt(guard-1, 10))
			if !store.CanAdmitHostedQuery("next") {
				t.Fatal("worker refused a new query below the projected cgroup guard")
			}
			current.Data = []byte(strconv.FormatInt(guard, 10))
			if store.CanAdmitHostedQuery("next") {
				t.Fatal("worker admitted a new query at the projected cgroup guard")
			}
			if err := store.Mu.Lock(ctx); err != nil {
				t.Fatal(err)
			}
			_, _, err = store.openResidentProjectLocked(ctx, "next", true, hostedEngineQuery)
			store.Mu.Unlock()
			if !errors.Is(err, ErrHostedEngineMemory) {
				t.Fatalf("engine reservation bypassed the cgroup guard: %v", err)
			}
		})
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
