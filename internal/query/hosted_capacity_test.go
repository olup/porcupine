package query

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/olup/porcupine/internal/apierr"
	"github.com/olup/porcupine/internal/observability"
)

func requireHostedRefusal(t *testing.T, err error, retryAfter string) {
	t.Helper()
	var refusal *apierr.Error
	if !errors.As(err, &refusal) || refusal.GetStatus() != http.StatusTooManyRequests ||
		refusal.Code != "worker_limited" || refusal.GetHeaders().Get("Retry-After") != retryAfter {
		t.Fatalf("expected 429 worker_limited with Retry-After %s, got %#v", retryAfter, err)
	}
}

func requireHostedMetric(t *testing.T, registry *observability.Registry, want string) {
	t.Helper()
	var metrics strings.Builder
	registry.Write(&metrics, nil)
	if !strings.Contains(metrics.String(), want+"\n") {
		t.Fatalf("metric %q missing from %s", want, metrics.String())
	}
}

func TestHostedFlushReservesAnalyticalCapacity(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		r := New(InteractiveQueryConfig{MaxConcurrent: 2}, time.Now, nil)
		first, err := r.capacity.acquireHosted(t.Context(), "a", time.Now().Add(time.Second))
		if err != nil {
			t.Fatal(err)
		}
		defer first()
		second, err := r.capacity.acquireHosted(t.Context(), "a", time.Now().Add(time.Second))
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
			release, err := r.capacity.acquireHosted(t.Context(), "a", time.Now().Add(time.Second))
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
				release, err := r.capacity.acquireHosted(t.Context(), "a", time.Now().Add(time.Second))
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
		registry := observability.NewRegistry("hosted")
		r := New(InteractiveQueryConfig{MaxConcurrent: 2}, time.Now, registry)
		r.capacity.hosted.metrics = registry
		defer r.BeginLiveFlush()()
		active, err := r.capacity.acquireHosted(t.Context(), "a", time.Now().Add(time.Second))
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
				release, err := r.capacity.acquireHosted(ctx, "a", time.Now().Add(time.Second))
				if release != nil {
					release()
				}
				results[i] <- err
			}()
			synctest.Wait()
		}
		_, err = r.capacity.acquireHosted(t.Context(), "a", time.Now().Add(time.Second))
		requireHostedRefusal(t, err, "1")
		requireHostedMetric(t, registry, `porcupine_query_refused_total{profile="hosted",reason="fairness"} 1`)
		cancels[0]()
		if err := <-results[0]; !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled waiter returned %v", err)
		}
		for _, result := range results[1:] {
			requireHostedRefusal(t, <-result, "1")
		}
		requireHostedMetric(t, registry, `porcupine_query_refused_total{profile="hosted",reason="slot"} 63`)
		active()
		release, err := r.capacity.acquireHosted(t.Context(), "a", time.Now().Add(time.Second))
		if err != nil {
			t.Fatalf("waiters leaked capacity: %v", err)
		}
		release()
	})
}

func TestHostedQueueWaitsForMemory(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		registry := observability.NewRegistry("hosted")
		r := New(InteractiveQueryConfig{MaxConcurrent: 16}, time.Now, registry)
		var pressured atomic.Bool
		pressured.Store(true)
		r.capacity.hosted = hostedResources{metrics: registry, memory: func(string) bool { return !pressured.Load() }}
		start := time.Now()
		_, err := r.capacity.acquireHosted(t.Context(), "a", hostedAdmissionDeadline(t.Context(), start, 5*time.Second))
		requireHostedRefusal(t, err, "1")
		if time.Since(start) != hostedQueryMaxWait {
			t.Fatalf("memory refusal after %v", time.Since(start))
		}
		requireHostedMetric(t, registry, `porcupine_query_refused_total{profile="hosted",reason="memory"} 1`)

		admitted := make(chan func(), 1)
		go func() {
			release, _ := r.capacity.acquireHosted(t.Context(), "a", time.Now().Add(time.Second))
			admitted <- release
		}()
		synctest.Wait()
		pressured.Store(false)
		release := <-admitted
		if release == nil {
			t.Fatal("request did not recover when memory became available")
		}
		release()
		requireHostedMetric(t, registry, `porcupine_query_queued_total{profile="hosted"} 2`)
	})
}

func TestHostedQueryRefusesPressureBeforeQueuing(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		registry := observability.NewRegistry("hosted")
		r := New(InteractiveQueryConfig{MaxConcurrent: 13}, time.Now, registry)
		cpuPressure := true
		r.capacity.hosted = hostedResources{
			cpus: 2, metrics: registry,
			cpu: func() (bool, bool) { return cpuPressure, true },
		}
		start := time.Now()
		deadline := start.Add(hostedQueryMaxWait)
		first, err := r.capacity.acquireHosted(t.Context(), "a", deadline)
		if err != nil {
			t.Fatalf("pressure should leave one slot at two CPUs: %v", err)
		}
		defer first()
		_, err = r.capacity.acquireHosted(t.Context(), "b", deadline)
		requireHostedRefusal(t, err, "1")
		requireHostedMetric(t, registry, `porcupine_query_refused_total{profile="hosted",reason="cpu_pressure"} 1`)
		if r.UsedSlots() != 1 {
			t.Fatalf("CPU pressure admitted %d requests", r.UsedSlots())
		}

		r.SetHostedCapturePressure(func() time.Duration { return 1200 * time.Millisecond })
		first()
		_, err = r.capacity.acquireHosted(t.Context(), "b", deadline)
		requireHostedRefusal(t, err, "2")
		requireHostedMetric(t, registry, `porcupine_query_refused_total{profile="hosted",reason="capture_pressure"} 1`)
		var metrics strings.Builder
		registry.Write(&metrics, nil)
		if time.Since(start) != 0 || strings.Contains(metrics.String(), "porcupine_query_queued_total") ||
			strings.Contains(metrics.String(), "porcupine_query_queue_wait_seconds") {
			t.Fatalf("pressure refusal queued for %s: %s", time.Since(start), metrics.String())
		}

		r.SetHostedCapturePressure(nil)
		cpuPressure = false
		time.Sleep(hostedCPUSampleInterval)
		for range 13 {
			release, err := r.capacity.acquireHosted(t.Context(), "a", deadline)
			if err != nil {
				t.Fatalf("CPU recovery did not restore the resource ceiling: %v", err)
			}
			defer release()
		}
	})
}

func TestHostedQueryShedsQueuedWaitersWhenPressureStarts(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		registry := observability.NewRegistry("hosted")
		r := New(InteractiveQueryConfig{MaxConcurrent: 13}, time.Now, registry)
		var capture atomic.Bool
		r.capacity.hosted = hostedResources{metrics: registry, memory: func(string) bool { return false }}
		r.SetHostedCapturePressure(func() time.Duration {
			if capture.Load() {
				return time.Second
			}
			return 0
		})
		start := time.Now()
		results := make(chan error, 2)
		for _, project := range []string{"a", "b"} {
			go func() {
				_, err := r.capacity.acquireHosted(t.Context(), project, start.Add(hostedQueryMaxWait))
				results <- err
			}()
			synctest.Wait()
		}
		capture.Store(true)
		for range 2 {
			requireHostedRefusal(t, <-results, "1")
		}
		if time.Since(start) != hostedPressurePoll {
			t.Fatalf("queued requests refused after %v", time.Since(start))
		}
		requireHostedMetric(t, registry, `porcupine_query_queued_total{profile="hosted"} 2`)
		requireHostedMetric(t, registry, `porcupine_query_refused_total{profile="hosted",reason="capture_pressure"} 2`)
	})
}

func TestHostedQueryQueueLeavesTimeForExecution(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		r := New(InteractiveQueryConfig{MaxConcurrent: 2}, time.Now, nil)
		registry := observability.NewRegistry("hosted")
		r.capacity.hosted = hostedResources{metrics: registry, memory: func(string) bool { return false }}

		start := time.Now()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		_, err := r.capacity.acquireHosted(ctx, "a", hostedAdmissionDeadline(ctx, start, 5*time.Second))
		requireHostedRefusal(t, err, "1")
		if time.Since(start) != 500*time.Millisecond || ctx.Err() != nil {
			t.Fatalf("queued for %v, got %v with caller context %v", time.Since(start), err, ctx.Err())
		}

		// Insufficient time to execute is a refusal even with free capacity.
		r.capacity.hosted.memory = nil
		_, err = r.capacity.acquireHosted(ctx, "a", hostedAdmissionDeadline(ctx, start, 5*time.Second))
		requireHostedRefusal(t, err, "1")
		requireHostedMetric(t, registry, `porcupine_query_refused_total{profile="hosted",reason="deadline"} 1`)
	})
}

func TestHostedQueryQueueGivesOtherProjectsATurn(t *testing.T) {
	t.Parallel()
	for _, reason := range []string{refuseSlot, refuseMemory} {
		t.Run(reason, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				r := New(InteractiveQueryConfig{MaxConcurrent: 2}, time.Now, nil)
				if reason == refuseSlot {
					defer r.BeginLiveFlush()()
				} else {
					r.capacity.hosted.memory = func(string) bool { return r.capacity.active == 0 }
				}
				active, err := r.capacity.acquireHosted(t.Context(), "a", time.Now().Add(time.Second))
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
						release, err := r.capacity.acquireHosted(t.Context(), request[:1], time.Now().Add(time.Second))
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
		})
	}
}

func TestHostedQueryFallsBackToCPUCeiling(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		r := New(InteractiveQueryConfig{MaxConcurrent: 16}, time.Now, nil)
		r.capacity.hosted = hostedResources{cpus: 2, cpu: func() (bool, bool) { return false, false }}
		defer r.BeginLiveFlush()()
		for range 3 {
			release, err := r.capacity.acquireHosted(t.Context(), "project", time.Now().Add(time.Second))
			if err != nil {
				t.Fatal(err)
			}
			defer release()
		}
		_, err := r.capacity.acquireHosted(t.Context(), "project", time.Now().Add(time.Second))
		requireHostedRefusal(t, err, "1")
	})
}
