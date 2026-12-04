package query

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/olup/porcupine/internal/observability"
)

func TestHostedFlushReservesAnalyticalCapacity(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		r := New(InteractiveQueryConfig{MaxConcurrent: 2}, time.Now, nil)
		first, err := r.capacity.acquireHosted(t.Context(), "a", time.Now().Add(time.Second), 0)
		if err != nil {
			t.Fatal(err)
		}
		defer first()
		second, err := r.capacity.acquireHosted(t.Context(), "a", time.Now().Add(time.Second), 0)
		if err != nil {
			t.Fatal(err)
		}
		defer second()

		endFirstFlush := r.BeginLiveFlush()
		defer endFirstFlush()
		endSecondFlush := r.BeginLiveFlush()
		defer endSecondFlush()
		queued := make(chan func(), 1)
		go func() {
			release, err := r.capacity.acquireHosted(t.Context(), "a", time.Now().Add(time.Second), 0)
			if err != nil {
				t.Error(err)
			}
			queued <- release
		}()
		synctest.Wait()
		first()
		endFirstFlush()
		endFirstFlush()
		synctest.Wait()
		select {
		case release := <-queued:
			if release != nil {
				release()
			}
			t.Fatal("an overlapping flush lost its reserved capacity")
		default:
		}
		second()
		synctest.Wait()
		release := <-queued
		if release == nil {
			t.Fatal("a live flush blocked all interactive queries")
		}
		release()
		endSecondFlush()
		background, ok := r.TryBackground(t.Context())
		if !ok {
			t.Fatal("background capacity did not recover after the last flush")
		}
		background()
	})
}

func TestBackgroundWorkRunsDuringContinuousLiveFlushes(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		r := New(InteractiveQueryConfig{MaxConcurrent: 2}, time.Now, nil)
		// Overlap each flush with the next so a flush is always in progress.
		endFlush := r.BeginLiveFlush()
		for range 8 {
			endNext := r.BeginLiveFlush()
			endFlush()
			endFlush = endNext

			background, ok := r.TryBackground(t.Context())
			if !ok {
				t.Fatal("background work starved behind continuous live flushes")
			}
			// The flush keeps its reserved slot, so a reader queues behind
			// the background job instead of displacing the writer.
			queued := make(chan func(), 1)
			go func() {
				release, err := r.capacity.acquireHosted(t.Context(), "a", time.Now().Add(time.Second), 0)
				if err != nil {
					t.Error(err)
				}
				queued <- release
			}()
			synctest.Wait()
			if _, ok := r.TryBackground(t.Context()); ok {
				t.Fatal("background work took a second slot ahead of a waiting reader")
			}
			select {
			case release := <-queued:
				if release != nil {
					release()
				}
				t.Fatal("a reader displaced the live flush reservation")
			default:
			}
			background()
			synctest.Wait()
			reader := <-queued
			if reader == nil {
				t.Fatal("the waiting reader did not take the released slot")
			}
			if _, ok := r.TryBackground(t.Context()); ok {
				t.Fatal("background work started while a reader was running")
			}
			reader()
		}
		endFlush()
	})
}

func TestHostedQueryQueueIsBounded(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		r := New(InteractiveQueryConfig{MaxConcurrent: 2}, time.Now, nil)
		defer r.BeginLiveFlush()()
		active, err := r.capacity.acquireHosted(t.Context(), "a", time.Now().Add(time.Second), 0)
		if err != nil {
			t.Fatal(err)
		}
		defer active()

		results := make([]chan error, hostedQueryMaxQueued)
		cancels := make([]context.CancelFunc, len(results))
		for i := range results {
			ctx, cancel := context.WithCancel(t.Context())
			cancels[i] = cancel
			defer cancel()
			results[i] = make(chan error, 1)
			go func() {
				release, err := r.capacity.acquireHosted(ctx, "a", time.Now().Add(time.Second), 0)
				if release != nil {
					release()
				}
				results[i] <- err
			}()
			synctest.Wait()
		}
		if _, err := r.capacity.acquireHosted(t.Context(), "a", time.Now().Add(time.Second), 0); !errors.Is(err, errHostedWorkerFull) {
			t.Fatalf("full queue returned %v", err)
		}
		cancels[0]()
		if err := <-results[0]; !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled waiter returned %v", err)
		}
		for _, result := range results[1:] {
			if err := <-result; !errors.Is(err, errHostedWorkerFull) {
				t.Fatalf("wait deadline returned %v", err)
			}
		}
		active()
		release, err := r.capacity.acquireHosted(t.Context(), "a", time.Now().Add(time.Second), 0)
		if err != nil {
			t.Fatalf("waiters leaked capacity: %v", err)
		}
		release()
	})
}

func TestHostedQueueYieldsToResourcePressure(t *testing.T) {
	t.Parallel()
	for _, reason := range []string{refuseMemory, refuseCPU, refuseCapture} {
		t.Run(reason, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				registry := observability.NewRegistry("hosted")
				r := New(InteractiveQueryConfig{MaxConcurrent: 16}, time.Now, registry)
				var pressured atomic.Bool
				pressured.Store(true)
				r.capacity.hosted = hostedResources{
					cpus: 2, metrics: registry,
					capture: func() bool { return reason == refuseCapture && pressured.Load() },
					cpu:     func() (bool, bool) { return reason == refuseCPU && pressured.Load(), true },
					memory:  func(string) bool { return reason != refuseMemory || !pressured.Load() },
				}
				start := time.Now()
				_, err := r.capacity.acquireHosted(t.Context(), "a", start.Add(5*time.Second), hostedExecutionReserve)
				if !errors.Is(err, errHostedWorkerFull) || time.Since(start) != hostedQueryMaxWait {
					t.Fatalf("refused after %v with %v", time.Since(start), err)
				}
				var all strings.Builder
				registry.Write(&all, nil)
				if !strings.Contains(all.String(), `porcupine_query_refused_total{profile="hosted",reason="`+reason+`"} 1`) {
					t.Fatalf("refusal reason %s missing from %s", reason, all.String())
				}

				admitted := make(chan func(), 1)
				go func() {
					release, _ := r.capacity.acquireHosted(t.Context(), "a", time.Now().Add(time.Second), 0)
					admitted <- release
				}()
				synctest.Wait()
				pressured.Store(false)
				if release := <-admitted; release == nil {
					t.Fatal("request did not recover when pressure cleared")
				} else {
					release()
				}
			})
		})
	}
}

func TestHostedQueryQueueLeavesTimeForExecution(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		r := New(InteractiveQueryConfig{MaxConcurrent: 2}, time.Now, nil)
		r.capacity.hosted.capture = func() bool { return true }

		start := time.Now()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, err := r.capacity.acquireHosted(ctx, "a", start.Add(5*time.Second), 250*time.Millisecond)
		if !errors.Is(err, errHostedWorkerFull) || time.Since(start) != 750*time.Millisecond || ctx.Err() != nil {
			t.Fatalf("queued for %v, got %v with caller context %v", time.Since(start), err, ctx.Err())
		}

		// Insufficient time to execute is a refusal even with free capacity.
		r.capacity.hosted.capture = nil
		if _, err := r.capacity.acquireHosted(ctx, "a", start.Add(5*time.Second), hostedExecutionReserve); !errors.Is(err, errHostedWorkerFull) {
			t.Fatalf("insufficient execution time returned %v", err)
		}
	})
}

func TestHostedQueryQueueGivesOtherProjectsATurn(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		r := New(InteractiveQueryConfig{MaxConcurrent: 2}, time.Now, nil)
		defer r.BeginLiveFlush()()
		active, err := r.capacity.acquireHosted(t.Context(), "a", time.Now().Add(time.Second), 0)
		if err != nil {
			t.Fatal(err)
		}
		defer active()
		type grant struct {
			request string
			release func()
		}
		grants := make(chan grant, 3)
		for _, request := range []string{"a1", "a2", "b1"} {
			go func() {
				release, err := r.capacity.acquireHosted(t.Context(), request[:1], time.Now().Add(time.Second), 0)
				if err != nil {
					t.Errorf("%s refused: %v", request, err)
				}
				grants <- grant{request, release}
			}()
			synctest.Wait()
		}
		active()
		for _, want := range []string{"a1", "b1", "a2"} {
			g := <-grants
			if g.request != want || g.release == nil {
				t.Fatalf("got grant %s, expected %s", g.request, want)
			}
			g.release()
		}
	})
}

func TestHostedQueryFallsBackToCPUCeiling(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		r := New(InteractiveQueryConfig{MaxConcurrent: 16}, time.Now, nil)
		r.capacity.hosted = hostedResources{cpus: 2, cpu: func() (bool, bool) { return false, false }}
		defer r.BeginLiveFlush()()
		for range 3 {
			release, err := r.capacity.acquireHosted(t.Context(), "project", time.Now().Add(time.Second), 0)
			if err != nil {
				t.Fatal(err)
			}
			defer release()
		}
		if _, err := r.capacity.acquireHosted(t.Context(), "project", time.Now().Add(time.Second), 0); !errors.Is(err, errHostedWorkerFull) {
			t.Fatalf("expected CPU fallback to limit fan-out, got %v", err)
		}
	})
}
