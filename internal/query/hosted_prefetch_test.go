package query

import (
	"context"
	"testing"
	"time"
)

func TestPrefetchYieldsWithoutWaitingForCaptureOrQuery(t *testing.T) {
	t.Parallel()
	r := New(InteractiveQueryConfig{MaxConcurrent: 2}, time.Now, nil)
	prefetch, finish, ok := r.TryPrefetch(t.Context())
	if !ok || r.UsedSlots() != 0 {
		t.Fatal("idle speculative work did not start permit-free")
	}
	if _, _, ok := r.TryPrefetch(t.Context()); ok {
		t.Fatal("two speculative workers admitted")
	}
	// Leave the canceled transfer running until after the capture path has
	// returned. Capture must not wait for the transfer or lose its slot.
	endFlush := r.BeginLiveFlush()
	if prefetch.Err() != context.Canceled {
		t.Fatal("live flush did not cancel speculative prefetch")
	}
	if _, _, ok := r.TryPrefetch(t.Context()); ok {
		t.Fatal("prefetch admitted during live flush")
	}
	reader, err := r.capacity.acquireHosted(t.Context(), time.Second)
	if err != nil {
		t.Fatal("speculative work displaced the interactive slot", err)
	}
	finish()
	endFlush()
	if _, _, ok := r.TryPrefetch(t.Context()); ok {
		t.Fatal("prefetch admitted while a query is active")
	}
	reader()

	prefetch, finish, ok = r.TryPrefetch(t.Context())
	if !ok {
		t.Fatal("idle capacity not restored")
	}
	defer finish()
	reader, err = r.capacity.acquireHosted(t.Context(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer reader()
	if prefetch.Err() != context.Canceled || r.UsedSlots() != 1 {
		t.Fatal("foreground query did not displace speculation without waiting")
	}
	reader()
	finish()

	prefetch, finish, ok = r.TryPrefetch(t.Context())
	if !ok {
		t.Fatal("idle capacity not restored after demand")
	}
	defer finish()
	// Capture handlers do not reserve an analytical slot or take its
	// capacity lock. Cancellation must work even with that lock held.
	r.capacity.mu.Lock()
	r.CancelPrefetch()
	r.capacity.mu.Unlock()
	if prefetch.Err() != context.Canceled {
		t.Fatal("capture admission did not cancel prefetch")
	}
}
