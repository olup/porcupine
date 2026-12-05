package lake

import (
	"context"
	"time"
)

// WarmQueryEngine starts DuckDB and loads extensions without attaching a
// catalog. The caller schedules at most one warmup on this worker.
func (r *HostedReader) WarmQueryEngine(ctx context.Context, project string) {
	s := r.store
	key := hostedQueryEngineKey(project)
	if s.Mu.Lock(ctx) != nil {
		return
	}
	if !s.hasWarmEngineRoomLocked(key) || s.memoryBudget.UnderPressure() {
		s.Mu.Unlock()
		return
	}
	pending := &projectOpening{done: make(chan struct{}), warming: true}
	s.opening[key] = pending
	s.Mu.Unlock()

	// A foreground query must hold project activity before touching the
	// catalog, configuring a Parquet route, or accessing project objects.
	p, err := s.prepareHostedQueryEngine(ctx, project, s.queryOwned != nil)
	if err == nil {
		p.idleMemoryBytes = hostedEngineMemory(p.DB)
		p.lastUsed = time.Now()
	}

	_ = s.Mu.Lock(context.Background())
	if err == nil {
		err = ctx.Err()
		if err == nil && (s.memoryBudget.UnderPressure() || p.idleMemoryBytes > int64(s.Config.MemoryLimitMB)<<20) {
			err = ErrHostedEngineMemory
		}
	}
	err = s.completeHostedQueryOpenLocked(key, pending, p, err)
	s.Mu.Unlock()
	if err == nil {
		HostedQueryPhase(ctx, "engine_publish", p.engineID)
		s.observeHostedEngine(hostedEnginePreopened)
	}
}

// A speculative open uses spare capacity. Foreground reads and writes can
// evict idle engines or retry on pressure using their normal admission rules.
func (s *DuckLakeStore) hasWarmEngineRoomLocked(key string) bool {
	if !s.Config.Hosted || s.closed || s.deletionActive ||
		s.Projects[key] != nil || s.opening[key] != nil ||
		len(s.Projects)+len(s.opening) >= s.Config.MaxOpenProjects {
		return false
	}
	used, _ := s.hostedEngineReservationLocked(nil)
	return used <= s.memoryBudget.EngineBytes()
}
