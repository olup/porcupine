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
		first, err := r.capacity.acquireHosted(t.Context(), time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer first()
		second, err := r.capacity.acquireHosted(t.Context(), time.Second)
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
			release, err := r.capacity.acquireHosted(t.Context(), time.Second)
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
				release, err := r.capacity.acquireHosted(t.Context(), time.Second)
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
		r := New(InteractiveQueryConfig{MaxConcurrent: 3}, time.Now, nil)
		defer r.BeginLiveFlush()()
		active, err := r.capacity.acquireHosted(t.Context(), time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer active()
		other, err := r.capacity.acquireHosted(t.Context(), time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer other()

		results := make([]chan error, 8)
		cancels := make([]context.CancelFunc, len(results))
		for i := range results {
			ctx, cancel := context.WithCancel(t.Context())
			cancels[i] = cancel
			defer cancel()
			results[i] = make(chan error, 1)
			go func() {
				release, err := r.capacity.acquireHosted(ctx, time.Second)
				if release != nil {
					release()
				}
				results[i] <- err
			}()
			synctest.Wait()
			select {
			case err := <-results[i]:
				t.Fatalf("panel %d returned before waiting: %v", i+1, err)
			default:
			}
		}
		started := time.Now()
		if _, err := r.capacity.acquireHosted(t.Context(), time.Second); !errors.Is(err, errWorkerFull) {
			t.Fatalf("full queue returned %v", err)
		}
		if time.Since(started) != 0 {
			t.Fatal("full queue did not return immediately")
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
		release, err := r.capacity.acquireHosted(t.Context(), time.Second)
		if err != nil {
			t.Fatalf("waiters leaked capacity: %v", err)
		}
		release()
	})
}
