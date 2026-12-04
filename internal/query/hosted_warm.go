package query

import (
	"context"
	"time"
)

const hostedQueryWarmTimeout = 2 * time.Second

// WarmHostedEngine gives a cold engine a chance to open during admission.
// The handler calls it after authorizing the project. Each native query still
// obtains its own admission and validates the current stream and snapshot.
func (r *Runtime) WarmHostedEngine(ctx context.Context, reader Reader, project string) {
	warmer, ok := reader.(interface {
		WarmQueryEngine(context.Context, string)
	})
	if !ok || r.hosted == nil || ctx.Err() != nil {
		return
	}
	m := &r.keeper
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.warming != nil || m.allowLocked(project) != nil {
		return
	}
	warm, cancel := context.WithTimeout(context.Background(), hostedQueryWarmTimeout)
	m.warming = cancel
	go func() {
		defer func() {
			cancel()
			m.mu.Lock()
			m.warming = nil
			m.mu.Unlock()
		}()
		warmer.WarmQueryEngine(warm, project)
	}()
}

func (r *Runtime) WarmingEngine() bool {
	m := &r.keeper
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.warming != nil
}
