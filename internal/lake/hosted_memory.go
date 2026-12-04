package lake

import (
	"context"
	"database/sql"
	"time"

	"github.com/olup/porcupine/internal/apierr"
	"github.com/olup/porcupine/internal/observability"
)

const hostedEngineOverhead = 16 << 20

// ErrHostedEngineMemory indicates that active analytical work owns the engine budget.
var ErrHostedEngineMemory = apierr.Detailed(429, "worker_limited", "analytics query concurrency limit reached", "Retry after active analytical work finishes.", "")

// Caller holds s.Mu. Active engines and opens reserve their full DuckDB
// budget. Idle engines retain their last reported memory plus native overhead.
func (s *DuckLakeStore) reserveHostedEngineLocked(existing *ProjectLake) error {
	if s.memoryBudget.EngineBytes() == 0 {
		return nil
	}
	active := (int64(s.Config.MemoryLimitMB) << 20) + hostedEngineOverhead
	used := (int64(len(s.opening)+s.privateEngines) + 1) * active
	for _, p := range s.Projects {
		if p != existing {
			used += hostedEngineCharge(p, active)
		}
	}
	pressure := s.memoryBudget.UnderPressure()
	for used > s.memoryBudget.EngineBytes() || pressure {
		id := s.oldestIdleProjectLocked(existing)
		if id == "" {
			return ErrHostedEngineMemory
		}
		p := s.Projects[id]
		used -= hostedEngineCharge(p, active)
		if err := s.closeIdleProjectLocked(id); err != nil {
			return err
		}
		if pressure {
			pressure = s.memoryBudget.UnderPressure()
		}
	}
	return nil
}

func (s *DuckLakeStore) leaseResidentProjectLocked(p *ProjectLake) (func(), error) {
	if len(p.leases) == 0 {
		if err := s.reserveHostedEngineLocked(p); err != nil {
			return nil, err
		}
	}
	return s.addProjectLease(p), nil
}

func (s *DuckLakeStore) releaseHostedEngineLease(p *ProjectLake, lease *projectLease) {
	_ = s.Mu.Lock(context.Background())
	if len(p.leases) > 1 {
		delete(p.leases, lease)
		s.Mu.Unlock()
		return
	}
	started := p.leasesStarted
	s.Mu.Unlock()

	// Keep the full reservation while measuring. If another lease started
	// meanwhile, its work may have added memory after the measurement.
	idle := hostedEngineMemory(p.DB)
	_ = s.Mu.Lock(context.Background())
	defer s.Mu.Unlock()
	delete(p.leases, lease)
	p.lastUsed = time.Now()
	if p.leasesStarted != started {
		idle = -1
	}
	p.idleMemoryBytes = idle
	if len(p.leases) == 0 && (idle > int64(s.Config.MemoryLimitMB)<<20 || s.memoryBudget.UnderPressure()) {
		_ = s.closeIdleProjectLocked(p.engineKey())
	}
	p.notifyIdle()
}

func hostedEngineCharge(p *ProjectLake, active int64) int64 {
	if len(p.leases) != 0 || p.idleMemoryBytes < 0 {
		return active
	}
	return p.idleMemoryBytes + hostedEngineOverhead
}

func (s *DuckLakeStore) oldestIdleProjectLocked(exclude *ProjectLake) string {
	oldest := ""
	for id, p := range s.Projects {
		if p != exclude && len(p.leases) == 0 && (oldest == "" || p.lastUsed.Before(s.Projects[oldest].lastUsed)) {
			oldest = id
		}
	}
	return oldest
}

func (s *DuckLakeStore) closeIdleProjectLocked(project string) error {
	err := s.Projects[project].close()
	delete(s.Projects, project)
	s.observeHostedEngine(hostedEngineEvicted)
	return err
}

type hostedEngineOutcome uint8

const (
	hostedEngineWarm hostedEngineOutcome = iota
	hostedEngineCold
	hostedEngineEvicted
)

var hostedEngineOutcomes = [...]string{"warm", "cold", "evicted"}

type hostedEngineMetrics struct {
	registry *observability.Registry
	counters [len(hostedEngineOutcomes)]observability.CounterMetric
}

// SetHostedEngineMetrics connects the engine pool to the worker registry.
func (s *DuckLakeStore) SetHostedEngineMetrics(registry *observability.Registry) {
	m := &hostedEngineMetrics{registry: registry}
	for i, outcome := range hostedEngineOutcomes {
		m.counters[i] = registry.BindCounter("porcupine_hosted_query_engines_total",
			observability.Label{Name: "outcome", Value: outcome})
	}
	s.engineMetrics.Store(m)
}

func (s *DuckLakeStore) observeHostedEngine(outcome hostedEngineOutcome) {
	if m := s.engineMetrics.Load(); m != nil {
		m.registry.AddCounter(m.counters[outcome], 1)
	}
}

func hostedEngineMemory(db *sql.DB) int64 {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	var tracked int64
	if err := db.QueryRowContext(ctx, "SELECT coalesce(sum(memory_usage_bytes),0)::BIGINT FROM duckdb_memory()").Scan(&tracked); err != nil {
		return -1
	}
	return tracked
}
