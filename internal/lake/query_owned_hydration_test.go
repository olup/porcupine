package lake

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestQueryOwnedHydrationWaitersShareJob(t *testing.T) {
	t.Parallel()

	// With no free slots the job stays pending until the test publishes its
	// result. Every caller signals once it is waiting on the pending job.
	lifetime, stop := context.WithCancel(context.Background())
	cache := &queryOwnedMetadata{
		projects: make(map[string]*queryOwnedEntry), pending: make(map[string]*queryOwnedHydration),
		prefetch: make(chan struct{}), demand: make(chan struct{}), ctx: lifetime, interval: time.Second,
	}
	t.Cleanup(func() {
		stop()
		cache.mu.Lock()
		cache.mu.Unlock()
		cache.workers.Wait()
	})
	store := &DuckLakeStore{queryOwned: cache}
	manifest := &queryOwnedManifest{}
	waiting := make(chan struct{}, 8)
	type result struct {
		got *queryOwnedManifest
		err error
	}
	results := make(chan result, 8)
	first, cancelFirst := context.WithCancel(lifetime)
	defer cancelFirst()
	for i := range 8 {
		ctx := lifetime
		if i == 0 {
			ctx = first
		}
		go func() {
			got, err := store.awaitQueryOwnedManifest(queryOwnedWaitingContext{ctx, waiting}, "project")
			results <- result{got, err}
		}()
	}
	for range 8 {
		select {
		case <-waiting:
		case <-time.After(time.Second):
			t.Fatal("panel did not wait for hydration")
		}
	}
	cancelFirst()
	select {
	case result := <-results:
		if !errors.Is(result.err, context.Canceled) {
			t.Fatalf("canceled panel error = %v", result.err)
		}
	case <-time.After(time.Second):
		t.Fatal("panel cancellation did not stop waiting")
	}
	cache.mu.Lock()
	job, queued := cache.pending["project"], cache.queued
	if job == nil || queued != 1 {
		cache.mu.Unlock()
		t.Fatalf("queued %d jobs for one project", queued)
	}
	err := cache.publishLocked("project", &queryOwnedEntry{manifest: manifest, checked: time.Now()})
	job.cancel()
	cache.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	for range 7 {
		select {
		case result := <-results:
			if result.err != nil || result.got != manifest {
				t.Fatalf("panel received %p, %v", result.got, result.err)
			}
		case <-time.After(time.Second):
			t.Fatal("panel did not receive the shared manifest")
		}
	}
}

type queryOwnedWaitingContext struct {
	context.Context
	waiting chan<- struct{}
}

func (c queryOwnedWaitingContext) Done() <-chan struct{} {
	c.waiting <- struct{}{}
	return c.Context.Done()
}
