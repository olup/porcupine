package lake

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/olup/porcupine/internal/apierr"
	"github.com/olup/porcupine/internal/observability"
)

const hostedEngineOverhead = 16 << 20

// Most of the measured DuckDB working set for interactive reads is evictable
// Parquet cache. Use a smaller buffer manager for queries, with a fully
// charged retry available for a read that needs the deployment limit.
const hostedQueryMemoryMB = 48

type hostedEngineDemand uint8

const (
	hostedEngineWrite hostedEngineDemand = iota
	hostedEngineQuery
	hostedEngineFullQuery
)

// ErrHostedEngineMemory indicates that active analytical work owns the engine budget.
var ErrHostedEngineMemory = apierr.WorkerLimited(1)

func (s *DuckLakeStore) hostedMemoryLimit(demand hostedEngineDemand) int {
	if s.Config.Hosted && demand == hostedEngineQuery {
		return min(s.Config.MemoryLimitMB, hostedQueryMemoryMB)
	}
	return s.Config.MemoryLimitMB
}

func hostedMemoryCharge(limitMB int) int64 {
	return int64(limitMB)<<20 + hostedEngineOverhead
}

// HostedQueryCapacity counts query-only engines by their maximum charge.
func (s *DuckLakeStore) HostedQueryCapacity() int {
	charge := hostedMemoryCharge(s.hostedMemoryLimit(hostedEngineQuery))
	return int(s.hostedQueryBudget(charge) / charge)
}

func (s *DuckLakeStore) hostedQueryBudget(charge int64) int64 {
	// Keep one full native engine available for live fallback. On a
	// smaller deployment a query can still run when that is all that fits.
	return min(s.memoryBudget.EngineBytes(), max(charge, s.memoryBudget.EngineBytes()-hostedMemoryCharge(s.Config.MemoryLimitMB)))
}

func (s *DuckLakeStore) hostedQueryWorkLocked(exclude string) int64 {
	var used int64
	for id, opening := range s.opening {
		if id != exclude && opening.query {
			used += hostedMemoryCharge(opening.memoryLimitMB)
		}
	}
	for id, p := range s.Projects {
		if id != exclude {
			for lease := range p.leases {
				if lease.query {
					used += hostedEngineCharge(p)
					break
				}
			}
		}
	}
	return used
}

// CanAdmitHostedQuery is advisory. Idle engines are evictable, and a query
// waiting on an opener uses the same engine. The lease checks again under Mu.
func (s *DuckLakeStore) CanAdmitHostedQuery(project string) bool {
	if !s.Config.Hosted {
		return true
	}
	if !s.Mu.TryLock() {
		return false
	}
	defer s.Mu.Unlock()
	existing := s.Projects[project]
	limit := s.hostedMemoryLimit(hostedEngineQuery)
	if existing != nil && len(existing.leases) != 0 {
		limit = existing.memoryLimitMB
	}
	charge := hostedMemoryCharge(limit)
	if pending := s.opening[project]; pending != nil {
		charge = hostedMemoryCharge(pending.memoryLimitMB)
	}
	if s.hostedQueryWorkLocked(project)+charge > s.hostedQueryBudget(charge) {
		return false
	}
	additional := s.hostedQueryAdditionalBytes(existing, charge)
	engines := len(s.opening)
	if s.opening[project] != nil {
		charge, additional = 0, 0
	} else if existing == nil || len(existing.leases) == 0 {
		engines++
	}
	var evictable bool
	used := s.hostedOpeningBytesLocked() + charge
	for _, p := range s.Projects {
		if p != existing && len(p.leases) == 0 {
			evictable = true
		}
		if len(p.leases) != 0 {
			engines++
			if p != existing {
				used += hostedEngineCharge(p)
			}
		}
	}
	return !s.closed && engines <= s.Config.MaxOpenProjects && used <= s.memoryBudget.EngineBytes() &&
		(evictable || !s.memoryBudget.UnderPressureFor(additional))
}

func (s *DuckLakeStore) reserveHostedEngineLocked(existing *ProjectLake) error {
	return s.reserveHostedEngineForLocked("", existing, s.Config.MemoryLimitMB, false)
}

// Caller holds s.Mu. The reservation and the change to a project's effective
// limit or the insertion of an opening entry are one critical section.
func (s *DuckLakeStore) reserveHostedEngineForLocked(project string, existing *ProjectLake, limitMB int, query bool) error {
	if s.memoryBudget.EngineBytes() == 0 {
		return nil
	}
	charge := hostedMemoryCharge(limitMB)
	if query && s.hostedQueryWorkLocked(project)+charge > s.hostedQueryBudget(charge) {
		return ErrHostedEngineMemory
	}
	used := s.hostedOpeningBytesLocked() + charge
	for _, p := range s.Projects {
		if p != existing {
			used += hostedEngineCharge(p)
		}
	}
	var additional int64
	if query {
		additional = s.hostedQueryAdditionalBytes(existing, charge)
	}
	pressure := s.memoryBudget.UnderPressureFor(additional)
	for used > s.memoryBudget.EngineBytes() || pressure {
		id := s.oldestIdleProjectLocked(existing)
		if id == "" {
			return ErrHostedEngineMemory
		}
		p := s.Projects[id]
		used -= hostedEngineCharge(p)
		if err := s.closeIdleProjectLocked(id); err != nil {
			return err
		}
		if pressure {
			pressure = s.memoryBudget.UnderPressureFor(additional)
		}
	}
	return nil
}

func (s *DuckLakeStore) hostedOpeningBytesLocked() int64 {
	used := int64(s.privateEngines) * hostedMemoryCharge(s.Config.MemoryLimitMB)
	for _, opening := range s.opening {
		limit := opening.memoryLimitMB
		if limit == 0 {
			limit = s.Config.MemoryLimitMB
		}
		used += hostedMemoryCharge(limit)
	}
	return used
}

func (s *DuckLakeStore) hostedQueryAdditionalBytes(existing *ProjectLake, charge int64) int64 {
	if existing == nil {
		return charge
	}
	if len(existing.leases) != 0 {
		return max(0, charge-hostedMemoryCharge(existing.memoryLimitMB))
	}
	return max(0, charge-hostedEngineOverhead-max(0, existing.idleMemoryBytes))
}

func (s *DuckLakeStore) leaseResidentProjectLocked(ctx context.Context, p *ProjectLake, demand hostedEngineDemand) (func(), error) {
	if s.Config.Hosted {
		limit := s.hostedMemoryLimit(demand)
		if len(p.leases) != 0 {
			// A full lease can share a query engine only after upgrading its
			// charge. Keep the larger limit while any lease can still be active.
			limit = max(limit, p.memoryLimitMB)
		}
		query := demand != hostedEngineWrite
		if query || len(p.leases) == 0 || limit != p.memoryLimitMB {
			if err := s.reserveHostedEngineForLocked(p.projectID, p, limit, query); err != nil {
				return nil, err
			}
		}
		if limit != p.memoryLimitMB || p.memoryLimitUncertain {
			if _, err := p.DB.ExecContext(ctx, hostedMemoryLimitSQL(limit)); err != nil {
				// Cancellation can race with the SET. Keep the larger charge
				// until the next successful adjustment establishes the limit.
				p.memoryLimitMB = max(limit, p.memoryLimitMB)
				p.memoryLimitUncertain = true
				return nil, err
			}
			p.memoryLimitMB = limit
			p.memoryLimitUncertain = false
		}
		if demand == hostedEngineQuery {
			s.observeHostedEngine("warm")
		}
	}
	return s.addProjectLease(p, demand), nil
}

func hostedMemoryLimitSQL(limitMB int) string {
	return fmt.Sprintf("SET GLOBAL memory_limit='%dMiB'", limitMB)
}

// SetHostedEngineMetrics connects the pool's counters to the worker registry.
func (s *DuckLakeStore) SetHostedEngineMetrics(metrics *observability.Registry) {
	s.engineMetrics.Store(metrics)
}

func (s *DuckLakeStore) observeHostedEngine(outcome string) {
	if metrics := s.engineMetrics.Load(); metrics != nil {
		metrics.Add("porcupine_hosted_query_engines_total", 1, observability.Label{Name: "outcome", Value: outcome})
	}
}

type HostedQueryMemoryStats struct {
	Resident, Opening, Active, SampledEngines int
	ReservedBytes, DuckDBBytes                int64
}

// HostedQueryMemoryStats uses the latest duckdb_memory() samples taken at
// lease release. Scrapes do not issue queries against resident engines.
func (s *DuckLakeStore) HostedQueryMemoryStats(ctx context.Context) (HostedQueryMemoryStats, error) {
	if err := s.Mu.Lock(ctx); err != nil {
		return HostedQueryMemoryStats{}, err
	}
	defer s.Mu.Unlock()
	stats := HostedQueryMemoryStats{
		Resident: len(s.Projects), Opening: len(s.opening),
		Active: s.privateEngines, ReservedBytes: s.hostedOpeningBytesLocked(),
	}
	for _, p := range s.Projects {
		stats.ReservedBytes += hostedEngineCharge(p)
		if len(p.leases) != 0 {
			stats.Active++
		}
		if p.idleMemoryBytes >= 0 {
			stats.SampledEngines++
			stats.DuckDBBytes += p.idleMemoryBytes
		}
	}
	return stats, nil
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
	if len(p.leases) == 0 && (idle > int64(p.memoryLimitMB)<<20 || s.memoryBudget.UnderPressure()) {
		_ = s.closeIdleProjectLocked(p.projectID)
	}
}

func hostedEngineCharge(p *ProjectLake) int64 {
	if len(p.leases) != 0 || p.idleMemoryBytes < 0 {
		return hostedMemoryCharge(p.memoryLimitMB)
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
	err := s.Projects[project].DB.Close()
	delete(s.Projects, project)
	s.observeHostedEngine("evicted")
	return err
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
