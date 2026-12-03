package query

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

func TestHostedFlushReservesAnalyticalCapacity(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		r := New(InteractiveQueryConfig{MaxConcurrent: 2}, time.Now, nil)
		first, err := r.capacity.acquireHosted(t.Context(), "project", "tenant", 2, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer first()
		second, err := r.capacity.acquireHosted(t.Context(), "project", "tenant", 2, time.Second)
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
			release, err := r.capacity.acquireHosted(t.Context(), "project", "tenant", 2, time.Second)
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
				release, err := r.capacity.acquireHosted(t.Context(), "project", "tenant", 2, time.Second)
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
		active, err := r.capacity.acquireHosted(t.Context(), "project", "tenant", 2, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer active()

		results := make([]chan error, 4)
		cancels := make([]context.CancelFunc, len(results))
		for i := range results {
			ctx, cancel := context.WithCancel(t.Context())
			cancels[i] = cancel
			defer cancel()
			results[i] = make(chan error, 1)
			go func() {
				release, err := r.capacity.acquireHosted(ctx, "project", "tenant", 2, time.Second)
				if release != nil {
					release()
				}
				results[i] <- err
			}()
			synctest.Wait()
		}
		if _, err := r.capacity.acquireHosted(t.Context(), "project", "tenant", 2, time.Second); !errors.Is(err, errWorkerFull) {
			t.Fatalf("full queue returned %v", err)
		}
		cancels[0]()
		if err := <-results[0]; !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled waiter returned %v", err)
		}
		for _, result := range results[1:] {
			if err := <-result; !errors.Is(err, errWorkerFull) {
				t.Fatalf("wait deadline returned %v", err)
			}
		}
		active()
		release, err := r.capacity.acquireHosted(t.Context(), "project", "tenant", 2, time.Second)
		if err != nil {
			t.Fatalf("waiters leaked capacity: %v", err)
		}
		release()
	})
}

func TestHostedQueueMakesRoomForProjectsDuringABurst(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		r := New(InteractiveQueryConfig{MaxConcurrent: 2}, time.Now, nil)
		defer r.BeginLiveFlush()()
		active, err := r.capacity.acquireHosted(t.Context(), "burst", "tenant", 2, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer active()

		type result struct {
			release func()
			err     error
		}
		queue := func(project string) <-chan result {
			done := make(chan result, 1)
			go func() {
				release, err := r.capacity.acquireHosted(t.Context(), project, "tenant", 2, time.Second)
				done <- result{release: release, err: err}
			}()
			synctest.Wait()
			return done
		}
		first, second := queue("burst"), queue("burst")
		third, fourth := queue("burst"), queue("burst")
		other, another := queue("other"), queue("another")
		for _, dropped := range []<-chan result{third, fourth} {
			select {
			case got := <-dropped:
				if !errors.Is(got.err, errWorkerFull) {
					t.Fatalf("displaced request returned %v", got.err)
				}
			default:
				t.Fatal("a full burst blocked another project's entry into the queue")
			}
		}
		active()
		for _, next := range []<-chan result{first, other, another, second} {
			synctest.Wait()
			select {
			case got := <-next:
				if got.err != nil {
					t.Fatal(got.err)
				}
				got.release()
			default:
				t.Fatal("the next project did not receive its turn")
			}
		}
	})
}

func TestHostedQueueStopsAtCallerDeadline(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		r := New(InteractiveQueryConfig{MaxConcurrent: 1}, time.Now, nil)
		endFlush := r.BeginLiveFlush()
		defer endFlush()
		if _, ok := r.TryBackground(t.Context()); ok {
			t.Fatal("background work took the single slot reserved for ingestion")
		}
		const budget = 100 * time.Millisecond
		ctx, cancel := context.WithTimeout(t.Context(), budget)
		defer cancel()
		started := time.Now()
		if _, err := r.capacity.acquireHosted(ctx, "project", "tenant", 2, hostedQueryMaxWait); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("request deadline returned %v", err)
		}
		if elapsed := time.Since(started); elapsed != budget {
			t.Fatalf("the queue waited %s for a %s request", elapsed, budget)
		}
		endFlush()
		release, ok := r.TryBackground(t.Context())
		if !ok {
			t.Fatal("the expired request blocked background admission after the flush")
		}
		release()
	})
}

func TestHostedQueueSkipsAProjectWaitingForItsTenant(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		r := New(InteractiveQueryConfig{MaxConcurrent: 4}, time.Now, nil)
		defer r.BeginLiveFlush()()
		take := func(project, tenant string) func() {
			t.Helper()
			release, err := r.capacity.acquireHosted(t.Context(), project, tenant, 2, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			return release
		}
		first := take("first", "full")
		defer first()
		defer take("second", "full")()
		independent := take("third", "independent")
		defer independent()

		type result struct {
			release func()
			err     error
		}
		queue := func(project, tenant string) <-chan result {
			done := make(chan result, 1)
			go func() {
				release, err := r.capacity.acquireHosted(t.Context(), project, tenant, 2, time.Second)
				done <- result{release: release, err: err}
			}()
			synctest.Wait()
			return done
		}
		blocked := queue("fourth", "full")
		eligible := queue("fifth", "another")
		independent()
		synctest.Wait()
		select {
		case result := <-eligible:
			if result.err != nil {
				t.Fatal(result.err)
			}
			defer result.release()
		default:
			t.Fatal("a tenant at its own limit blocked an eligible tenant")
		}
		select {
		case result := <-blocked:
			if result.release != nil {
				result.release()
			}
			t.Fatalf("a tenant waiter returned early: %v", result.err)
		default:
		}
		first()
		got := <-blocked
		if got.err != nil {
			t.Fatal(got.err)
		}
		got.release()
	})
}
