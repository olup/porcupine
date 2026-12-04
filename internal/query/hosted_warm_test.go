package query

import (
	"context"
	"sync"
	"testing"
	"time"
)

type warmingReader struct {
	Reader
	open func(context.Context, string)
}

func (r warmingReader) WarmQueryEngine(ctx context.Context, project string) {
	r.open(ctx, project)
}

func TestHostedEngineWarmupDeduplicatesAndDrains(t *testing.T) {
	t.Parallel()
	r := &Runtime{worker: "test", hosted: &hostedQueries{}}
	type open struct {
		context.Context
		project string
	}
	started := make(chan open, 4)
	returning := make(chan struct{}, 4)
	allowReturn := make(chan struct{})
	release := sync.OnceFunc(func() { close(allowReturn) })
	t.Cleanup(func() {
		r.Drain()
		release()
	})
	reader := warmingReader{open: func(ctx context.Context, project string) {
		started <- open{ctx, project}
		<-ctx.Done()
		returning <- struct{}{}
		<-allowReturn
	}}

	request, cancel := context.WithCancel(t.Context())
	defer cancel()
	r.WarmHostedEngine(request, reader, "first")
	var first open
	select {
	case first = <-started:
	case <-time.After(time.Second):
		t.Fatal("warmup did not start")
	}
	cancel()
	if first.project != "first" || first.Err() != nil {
		t.Fatalf("warmup depends on request lifetime: project %q, error %v", first.project, first.Err())
	}
	r.WarmHostedEngine(t.Context(), reader, "second")
	r.Drain()
	select {
	case <-returning:
	case <-time.After(time.Second):
		t.Fatal("drain did not cancel warmup")
	}
	if !r.WarmingEngine() {
		t.Fatal("warmup stopped reporting before the native call returned")
	}
	release()
	deadline := time.Now().Add(time.Second)
	for r.WarmingEngine() && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if r.WarmingEngine() {
		t.Fatal("returned warmup still holds the worker slot")
	}
	r.WarmHostedEngine(t.Context(), reader, "third")
	if r.WarmingEngine() {
		t.Fatal("draining worker admitted a new warmup")
	}
	select {
	case unexpected := <-started:
		t.Fatalf("warmup started a second engine for %q", unexpected.project)
	default:
	}
}
