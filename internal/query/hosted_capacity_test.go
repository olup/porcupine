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
		r.hosted = &hostedQueries{}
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

func TestHostedBackgroundYieldsToInteractiveAndFlushDemand(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		r := New(InteractiveQueryConfig{MaxConcurrent: 3}, time.Now, nil)
		r.hosted = &hostedQueries{}
		background, ok := r.TryBackground(t.Context())
		if !ok {
			t.Fatal("idle worker refused background work")
		}
		defer background()
		if _, ok := r.TryBackground(t.Context()); ok || r.UsedSlots() != 0 || r.backgroundSlotsUsed() != 1 {
			t.Fatal("background slot was not independent and exclusive")
		}

		acquire := func() func() {
			release, err := r.capacity.acquireHosted(t.Context(), time.Second)
			if err != nil {
				t.Fatal(err)
			}
			return release
		}
		wait := func(ctx context.Context) <-chan error {
			done := make(chan error, 1)
			go func() { done <- r.WaitHostedBackground(ctx) }()
			return done
		}
		assertWaiting := func(done <-chan error) {
			t.Helper()
			synctest.Wait()
			select {
			case err := <-done:
				t.Fatalf("background work did not yield: %v", err)
			default:
			}
		}
		first := acquire()
		defer first()
		if err := r.WaitHostedBackground(t.Context()); err != nil {
			t.Fatal("background blocked with ample capacity", err)
		}
		second := acquire()
		defer second()
		third := acquire()
		defer third()
		if r.UsedSlots() != 3 {
			t.Fatal("background job displaced an interactive slot")
		}
		yielded := wait(t.Context())
		assertWaiting(yielded)
		queued := make(chan func(), 1)
		go func() {
			release, err := r.capacity.acquireHosted(t.Context(), time.Second)
			if err != nil {
				t.Error(err)
			}
			queued <- release
		}()
		assertWaiting(yielded)
		first()
		synctest.Wait()
		reader := <-queued
		if reader == nil {
			t.Fatal("background blocked queued readers")
		}
		defer reader()
		second()
		assertWaiting(yielded)

		endFlush := r.BeginLiveFlush()
		defer endFlush()
		endNext := r.BeginLiveFlush()
		defer endNext()
		third()
		reader()
		endFlush()
		assertWaiting(yielded)
		cancelCtx, cancel := context.WithCancel(t.Context())
		canceled := wait(cancelCtx)
		assertWaiting(canceled)
		cancel()
		if err := <-canceled; !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled wait: %v", err)
		}

		endNext()
		if err := <-yielded; err != nil {
			t.Fatal("background did not resume when pressure subsided", err)
		}
		if _, ok := r.TryBackground(t.Context()); ok {
			t.Fatal("paused attempt lost its exclusive slot")
		}
		background()
		foreground := acquire()
		if _, ok := r.TryBackground(t.Context()); ok {
			t.Fatal("background started while an interactive read was active")
		}
		foreground()
		endFlush = r.BeginLiveFlush()
		if _, ok := r.TryBackground(t.Context()); ok {
			t.Fatal("background started while a live flush was active")
		}
		endFlush()
		if release, ok := r.TryBackground(t.Context()); !ok {
			t.Fatal("background capacity did not recover")
		} else {
			release()
		}
	})
}

func TestHostedBackgroundSlotExclusiveAcrossContenders(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		r := New(InteractiveQueryConfig{MaxConcurrent: 3}, time.Now, nil)
		r.hosted = &hostedQueries{}
		const contenders = 16
		grants := make(chan func(), contenders)
		for range contenders {
			go func() {
				release, _ := r.TryBackground(t.Context())
				grants <- release
			}()
		}
		var granted func()
		for range contenders {
			if release := <-grants; release != nil {
				if granted != nil {
					t.Fatal("multiple background grants")
				}
				granted = release
			}
		}
		if granted == nil {
			t.Fatal("no background grant on idle worker")
		}
		defer granted()
		for _, gauge := range r.AppendGauges(nil) {
			switch gauge.Name {
			case "porcupine_hosted_background_slots_used":
				if gauge.Value != 1 {
					t.Fatal("background gauge does not report reservation")
				}
			case "porcupine_query_slots_used":
				if gauge.Value != 0 {
					t.Fatal("background reservation polluted interactive utilization")
				}
			}
		}
		granted()
		granted()
		if r.backgroundSlotsUsed() != 0 {
			t.Fatal("background slot leaked")
		}
	})
}

func TestHostedBackgroundWaitDeadline(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		r := New(InteractiveQueryConfig{MaxConcurrent: 2}, time.Now, nil)
		r.hosted = &hostedQueries{}
		background, ok := r.TryBackground(t.Context())
		if !ok {
			t.Fatal("idle worker refused background work")
		}
		defer background()
		defer r.BeginLiveFlush()()
		bounded, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		if err := r.WaitHostedBackground(bounded); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("background wait exceeded the attempt deadline: %v", err)
		}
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
