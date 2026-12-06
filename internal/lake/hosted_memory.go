package lake

import (
	"context"
	"database/sql"
	"sync"
	"time"

	"github.com/olup/porcupine/internal/apierr"
	"github.com/olup/porcupine/internal/observability"
)

const hostedEngineOverhead = 16 << 20

// ErrHostedEngineMemory indicates that active analytical work owns the engine budget.
var ErrHostedEngineMemory = apierr.Detailed(429, "worker_limited", "analytics query concurrency limit reached", "Retry after active analytical work finishes.", "")

// Caller holds s.Mu. Active engines and opens reserve their full DuckDB
// budget. Idle engines retain their last reported memory plus native overhead.
func (s *DuckLakeStore) hostedEngineReservationLocked(existing *ProjectLake) (used, active int64) {
	active = (int64(s.Config.MemoryLimitMB) << 20) + hostedEngineOverhead
	used = (int64(len(s.opening)+s.privateEngines)+1)*active + s.privateCompactionBytes
	for _, p := range s.Projects {
		if p != existing {
			used += hostedEngineCharge(p, active)
		}
	}
	return used, active
}

// Closed compaction is background work: it can reserve spare native memory
// but never evicts an engine. The reservation covers both the sort and the
// subsequent property extractor, which are not open simultaneously.
func (s *DuckLakeStore) reserveClosedCompactionMemory(ctx context.Context) (sortBytes int64, release func(), err error) {
	if err := s.Mu.Lock(ctx); err != nil {
		return 0, nil, err
	}
	defer s.Mu.Unlock()
	return s.reserveClosedCompactionMemoryLocked(s.memoryBudget.UnderPressure())
}

func (s *DuckLakeStore) reserveClosedCompactionMemoryLocked(pressure bool) (sortBytes int64, release func(), err error) {
	if pressure || s.closed || s.privateCompactionBytes != 0 {
		return 0, nil, ErrHostedEngineMemory
	}
	limit := s.memoryBudget.EngineBytes()
	if !s.Config.Hosted && limit == 0 {
		// Shared native stores outside the hosted profile never allocate a
		// worker memory budget. Keep their sort bounded and isolated, but
		// do not apply hosted foreground-engine admission to a zero budget.
		sortBytes = directClosedCompactionSortDefaultBytes
	} else {
		sortBytes = closedCompactionSortBytes(limit)
		if sortBytes == 0 {
			return 0, nil, ErrHostedEngineMemory
		}
		// Subtract the prospective foreground engine charge from the shared
		// admission calculation; reserve this smaller, private engine instead.
		used, active := s.hostedEngineReservationLocked(nil)
		if used-active > limit-sortBytes-hostedEngineOverhead {
			return 0, nil, ErrHostedEngineMemory
		}
	}
	charge := sortBytes + hostedEngineOverhead
	s.privateCompactionBytes += charge
	return sortBytes, sync.OnceFunc(func() {
		_ = s.Mu.Lock(context.Background())
		s.privateCompactionBytes -= charge
		s.Mu.Unlock()
	}), nil
}

// A smaller job process can use the minimum sorter only when both its
// native engine and overhead fit the actual native allocation share.
func closedCompactionSortBytes(engineBytes int64) int64 {
	if engineBytes < directClosedCompactionSortDefaultBytes+hostedEngineOverhead {
		return 0
	}
	return max(directClosedCompactionSortDefaultBytes, min(directClosedCompactionSortMaxBytes, (engineBytes*3/8)>>20<<20))
}

func (s *DuckLakeStore) reserveHostedEngineLocked(existing *ProjectLake, preferRecentQueries bool) error {
	if s.memoryBudget.EngineBytes() == 0 {
		return nil
	}
	used, active := s.hostedEngineReservationLocked(existing)
	pressure := s.memoryBudget.UnderPressure()
	for used > s.memoryBudget.EngineBytes() || pressure {
		id := s.oldestIdleProjectLocked(existing, preferRecentQueries && !pressure)
		if id == "" {
			return ErrHostedEngineMemory
		}
		p := s.Projects[id]
		used -= hostedEngineCharge(p, active)
		if err := s.closeIdleProjectLocked(id, true); err != nil {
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
		if err := s.reserveHostedEngineLocked(p, true); err != nil {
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
	invalidated := p.query != nil && p.query.invalidated
	if len(p.leases) == 0 && (invalidated || idle > int64(s.Config.MemoryLimitMB)<<20 || s.memoryBudget.UnderPressure()) {
		_ = s.closeIdleProjectLocked(p.engineKey(), !invalidated)
	}
	p.notifyIdle()
}

func hostedEngineCharge(p *ProjectLake, active int64) int64 {
	if len(p.leases) != 0 || p.idleMemoryBytes < 0 {
		return active
	}
	return p.idleMemoryBytes + hostedEngineOverhead
}

func (s *DuckLakeStore) oldestIdleProjectLocked(exclude *ProjectLake, preferRecentQueries bool) string {
	var oldest, replaceableQuery string
	recent := time.Now().Add(-30 * time.Second)
	for id, p := range s.Projects {
		if p == exclude || len(p.leases) != 0 {
			continue
		}
		if oldest == "" || p.lastUsed.Before(s.Projects[oldest].lastUsed) {
			oldest = id
		}
		if preferRecentQueries && p.query != nil && (p.leasesStarted <= 1 || p.lastUsed.Before(recent)) &&
			(replaceableQuery == "" || p.lastUsed.Before(s.Projects[replaceableQuery].lastUsed)) {
			replaceableQuery = id
		}
	}
	// Prefer a one-off or stale query engine only when LRU already chose a
	// query engine. The writer eviction order stays the same.
	if replaceableQuery != "" && s.Projects[oldest].query != nil {
		return replaceableQuery
	}
	return oldest
}

func (s *DuckLakeStore) closeIdleProjectLocked(project string, keepQueryImage bool) error {
	p := s.Projects[project]
	var image *hostedQueryImage
	if keepQueryImage && p.query != nil {
		image, p.query.image = p.query.image, nil
	}
	err := p.close()
	delete(s.Projects, project)
	if image != nil {
		if err == nil {
			catalog := p.query.catalog
			image.head, image.clone = catalog.head, catalog.clone
			image.basePath, image.rebase = catalog.basePath, catalog.dataPath != catalog.basePath
			s.queryImages.keep(image)
		} else {
			image.remove()
		}
	}
	s.observeHostedEngine(hostedEngineEvicted)
	return err
}

type hostedEngineOutcome uint8

const (
	hostedEngineWarm hostedEngineOutcome = iota
	hostedEngineCold
	hostedEngineEvicted
	hostedEnginePreopened
)

var hostedEngineOutcomes = [...]string{"warm", "cold", "evicted", "preopened"}

type queryOwnedFallbackReason uint8

const (
	queryOwnedFallbackUnsupported queryOwnedFallbackReason = iota
	queryOwnedFallbackCapacity
	queryOwnedFallbackNotReady
	queryOwnedFallbackParquetCapacity
)

var queryOwnedFallbackReasons = [...]string{"unsupported_layout", "manifest_capacity", "project_not_ready", "parquet_cache_capacity"}

type hostedEngineMetrics struct {
	registry *observability.Registry
	counters [len(hostedEngineOutcomes)]observability.CounterMetric
	fallback [len(queryOwnedFallbackReasons)]observability.CounterMetric
}

// SetHostedEngineMetrics connects the engine pool to the worker registry.
func (s *DuckLakeStore) SetHostedEngineMetrics(registry *observability.Registry) {
	m := &hostedEngineMetrics{registry: registry}
	for i, outcome := range hostedEngineOutcomes {
		m.counters[i] = registry.BindCounter("porcupine_hosted_query_engines_total",
			observability.Label{Name: "outcome", Value: outcome})
	}
	for i, reason := range queryOwnedFallbackReasons {
		m.fallback[i] = registry.BindCounter("porcupine_hosted_query_owned_fallbacks_total",
			observability.Label{Name: "reason", Value: reason})
	}
	s.engineMetrics.Store(m)
}

func (s *DuckLakeStore) observeQueryOwnedFallback(reason queryOwnedFallbackReason) {
	if m := s.engineMetrics.Load(); m != nil {
		m.registry.AddCounter(m.fallback[reason], 1)
	}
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
