package acceptance

import (
	"context"
	"time"
)

// FlushBoarding captures charged occupancy when the scheduler dispatches a batch.
// It includes the batch itself, any waiting work, and running work on the worker.
type FlushBoarding struct {
	At           time.Time
	WorkerEvents int
	WorkerBytes  int64
	Projects     map[string]FlushBoardingProject
	Departure    *FlushDeparture
}

type FlushDeparture struct {
	Trigger, Closure string
	Events           int
	Bytes            int64
	LeftBehind       int
	Interval         time.Duration
}

type FlushBoardingProject struct {
	Events     int
	Bytes      int64
	BatchBytes int64
}

type flushBoardingKey struct{}

// LiveFlushBoarding returns the optional diagnostic snapshot for this dispatch.
func LiveFlushBoarding(ctx context.Context) *FlushBoarding {
	boarding, _ := ctx.Value(flushBoardingKey{}).(*FlushBoarding)
	return boarding
}

// The scheduler calls traceFlushBoarding under b.mu before starting work.
func (b *Buffer) traceFlushBoarding(ctx context.Context, batches []FlushBatch, departure *FlushDeparture) context.Context {
	if !b.config.TraceFlushes {
		return ctx
	}
	boarding := &FlushBoarding{
		At: time.Now(), WorkerEvents: b.events, WorkerBytes: b.bytes,
		Projects: make(map[string]FlushBoardingProject, len(batches)), Departure: departure,
	}
	for _, batch := range batches {
		p := b.projects[batch.ProjectID]
		state := FlushBoardingProject{Events: len(p.pending), Bytes: p.pendingBytes, BatchBytes: batch.bytes}
		for _, ready := range p.ready {
			state.Events += len(ready.Events)
			state.Bytes += ready.bytes
		}
		boarding.Projects[batch.ProjectID] = state
	}
	return context.WithValue(ctx, flushBoardingKey{}, boarding)
}
