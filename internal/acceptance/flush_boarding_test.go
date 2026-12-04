package acceptance

import "testing"

func TestFlushBoardingSnapshotsChargedWork(t *testing.T) {
	t.Parallel()
	batch := FlushBatch{ID: "sealed", ProjectID: "hot", Events: make([]BufferedEvent, 2), bytes: 500}
	project := &bufferedProject{pending: make([]BufferedEvent, 1), pendingBytes: 150, ready: []*FlushBatch{&batch}}
	b := Buffer{projects: map[string]*bufferedProject{"hot": project}, events: 4, bytes: 1000}
	ctx := t.Context()
	if got := b.traceFlushBoarding(ctx, []FlushBatch{batch}, nil); got != ctx || LiveFlushBoarding(got) != nil {
		t.Fatal("disabled flush tracing changed the context")
	}
	b.config.TraceFlushes = true
	b.mu.Lock()
	boarding := LiveFlushBoarding(b.traceFlushBoarding(ctx, []FlushBatch{batch}, nil))
	b.mu.Unlock()
	project.pending = nil
	project.pendingBytes = 0
	if boarding.At.IsZero() || boarding.WorkerEvents != 4 || boarding.WorkerBytes != 1000 {
		t.Fatalf("incorrect worker snapshot: %+v", boarding)
	}
	if got, want := boarding.Projects["hot"], (FlushBoardingProject{Events: 3, Bytes: 650, BatchBytes: 500}); got != want {
		t.Fatalf("incorrect project snapshot: got %+v, want %+v", got, want)
	}
}
