package query

import (
	"context"
	"math/bits"
	"time"

	"github.com/olup/porcupine/internal/observability"
)

// PhaseOperation is the bounded operation dimension of hosted query timings.
type PhaseOperation uint8

const (
	PhaseSQL PhaseOperation = iota
	PhaseCatalog
	PhaseProfile
	PhaseTrends
	PhaseFunnel
	PhaseRetention
	PhaseVisibility
	phaseOperationSharedSQL
	phaseOperationCount
)

var phaseOperationNames = [phaseOperationCount]string{"sql", "catalog", "profile", "trends", "funnel", "retention", "visibility", "shared_sql"}
var defaultPhaseOperations = [...]PhaseOperation{opSQL: PhaseSQL, opCatalog: PhaseCatalog, opProfile: PhaseProfile}

type QueryPhase uint8

const (
	PhaseControlAuth QueryPhase = iota
	PhaseRequestDecode
	PhaseControl
	phaseAdmission
	phaseAdmissionQueueWait
	phaseSharedPermit
	phaseUsageAdmission
	phaseRead
	phaseProjectScopeLookup
	phaseEngineLease
	phaseEngineRegistryLookup
	phaseEngineReservation
	phaseEngineOpenWait
	phaseEngineOpen
	phaseEngineAttach
	phaseEnginePublish
	phaseCatalogCacheHit
	phaseCatalogCacheWait
	phaseCatalogCacheFill
	phaseCatalogCacheRefresh
	phaseCatalogCacheFallback
	phaseOwnedMetadataHit
	phaseOwnedMetadataMiss
	phaseQueryOwnedBind
	phaseQueryOwnedRange
	phasePrepareSQL
	phaseNativeConnection
	phaseBindResultColumns
	phaseBeginNativeTransaction
	phaseNativeExecute
	phaseNativeResultRead
	phaseNativeRowsClose
	phaseNativeCommit
	phaseNativeTransactionClose
	phaseNativeConnectionClose
	phaseEngineRelease
	phaseRelease
	PhaseResultEncoding
	phaseTotal
	queryPhaseCount
)

var queryPhaseNames = [queryPhaseCount]string{
	PhaseControlAuth:            "control_auth",
	PhaseRequestDecode:          "request_decode",
	PhaseControl:                "control",
	phaseAdmission:              "admission",
	phaseAdmissionQueueWait:     "admission_queue_wait",
	phaseSharedPermit:           "shared_permit",
	phaseUsageAdmission:         "usage_admission",
	phaseRead:                   "read",
	phaseProjectScopeLookup:     "project_scope_lookup",
	phaseEngineLease:            "engine_lease",
	phaseEngineRegistryLookup:   "engine_registry_lookup",
	phaseEngineReservation:      "engine_reservation",
	phaseEngineOpenWait:         "engine_open_wait",
	phaseEngineOpen:             "engine_open",
	phaseEngineAttach:           "engine_attach",
	phaseEnginePublish:          "engine_publish",
	phaseCatalogCacheHit:        "catalog_cache_hit",
	phaseCatalogCacheWait:       "catalog_cache_wait",
	phaseCatalogCacheFill:       "catalog_cache_fill",
	phaseCatalogCacheRefresh:    "catalog_cache_refresh",
	phaseCatalogCacheFallback:   "catalog_cache_fallback",
	phaseOwnedMetadataHit:       "query_owned_metadata_hit",
	phaseOwnedMetadataMiss:      "query_owned_metadata_unavailable",
	phaseQueryOwnedBind:         "query_owned_bind",
	phaseQueryOwnedRange:        "query_owned_range",
	phasePrepareSQL:             "prepare_sql",
	phaseNativeConnection:       "native_connection",
	phaseBindResultColumns:      "bind_result_columns",
	phaseBeginNativeTransaction: "begin_native_transaction",
	phaseNativeExecute:          "native_execute",
	phaseNativeResultRead:       "native_result_read",
	phaseNativeRowsClose:        "native_rows_close",
	phaseNativeCommit:           "native_commit",
	phaseNativeTransactionClose: "native_transaction_close",
	phaseNativeConnectionClose:  "native_connection_close",
	phaseEngineRelease:          "engine_release",
	phaseRelease:                "release",
	PhaseResultEncoding:         "result_encoding",
	phaseTotal:                  "total",
}

var queryPhaseIndex = func() map[string]QueryPhase {
	index := make(map[string]QueryPhase, phaseTotal)
	for phase, name := range queryPhaseNames[:phaseTotal] {
		index[name] = QueryPhase(phase)
	}
	return index
}()

type phaseEngine uint8

const (
	phaseEngineNone phaseEngine = iota
	phaseEngineWarm
	phaseEngineWait
	phaseEngineCold
	phaseEngineCount
)

var phaseEngineNames = [phaseEngineCount]string{"none", "warm", "open_wait", "cold"}

type activePhasesKey struct{}

func activeQueryPhases(ctx context.Context) *phaseTiming {
	phases, _ := ctx.Value(activePhasesKey{}).(*phaseTiming)
	return phases
}

// MeasureHostedRequest keeps a trace across management admission, execution and
// response writing. Direct runtime callers start their trace at admission.
func (r *Runtime) MeasureHostedRequest(ctx context.Context, op PhaseOperation) (context.Context, func()) {
	if r.hosted == nil || r.metrics.Registry == nil {
		return ctx, func() {}
	}
	phases := newPhaseTiming(op, PhaseControlAuth, time.Now())
	return context.WithValue(ctx, activePhasesKey{}, phases), func() { phases.finish(&r.metrics, time.Now()) }
}

// MarkQueryPhase ends the current phase of a hosted management request.
func MarkQueryPhase(ctx context.Context, phase QueryPhase) {
	activeQueryPhases(ctx).enter(phase)
}

// The request owner accumulates repeated intervals before publishing one
// sample per observed phase. The named intervals partition the total.
type phaseTiming struct {
	started, changed time.Time
	durations        [queryPhaseCount]time.Duration
	seen             uint64
	operation        PhaseOperation
	phase            QueryPhase
	engine           phaseEngine
	refusal          string
}

func newPhaseTiming(op PhaseOperation, initial QueryPhase, started time.Time) *phaseTiming {
	return &phaseTiming{started: started, changed: started, operation: op, phase: initial}
}

func (p *phaseTiming) trace(name string) {
	if p != nil {
		if phase, ok := queryPhaseIndex[name]; ok {
			p.enter(phase)
		}
	}
}

func (p *phaseTiming) enter(phase QueryPhase) {
	if p != nil && phase != p.phase {
		p.transition(phase, time.Now())
	}
}

func (p *phaseTiming) refuse(reason string) {
	if p != nil {
		p.refusal = reason
	}
}

func (p *phaseTiming) transition(phase QueryPhase, at time.Time) {
	p.closePhase(at)
	p.phase, p.changed = phase, at
	switch phase {
	case phaseEngineReservation, phaseEngineAttach, phaseCatalogCacheHit, phaseCatalogCacheRefresh, phaseQueryOwnedBind:
		p.engine = max(p.engine, phaseEngineWarm)
	case phaseEngineOpenWait:
		p.engine = max(p.engine, phaseEngineWait)
	case phaseEngineOpen:
		p.engine = phaseEngineCold
	}
}

func (p *phaseTiming) closePhase(at time.Time) {
	p.durations[p.phase] += at.Sub(p.changed)
	p.seen |= 1 << p.phase
}

func (p *phaseTiming) finish(m *metrics, at time.Time) {
	p.closePhase(at)
	p.durations[phaseTotal] = at.Sub(p.started)
	p.seen |= 1 << phaseTotal
	m.observeQueryPhases(p)
	if p.refusal != "" {
		m.Add("porcupine_query_admission_refusals_total", 1,
			observability.Label{Name: "operation", Value: phaseOperationNames[p.operation]},
			observability.Label{Name: "reason", Value: p.refusal})
	}
}

const phaseDurationMetric = "porcupine_query_phase_duration_seconds"

type phaseDurationMetrics [queryPhaseCount]observability.DurationMetric

func (m *metrics) observeQueryPhases(p *phaseTiming) {
	cache := &m.phaseSeries[p.operation][p.engine]
	series := cache.Load()
	if series == nil {
		series = new(phaseDurationMetrics)
		for phase, name := range queryPhaseNames {
			series[phase] = m.BindDuration(phaseDurationMetric,
				observability.Label{Name: "operation", Value: phaseOperationNames[p.operation]},
				observability.Label{Name: "phase", Value: name},
				observability.Label{Name: "engine", Value: phaseEngineNames[p.engine]})
		}
		if !cache.CompareAndSwap(nil, series) {
			series = cache.Load()
		}
	}
	var observations [queryPhaseCount]observability.DurationObservation
	batch := observations[:0]
	for seen := p.seen; seen != 0; seen &= seen - 1 {
		phase := bits.TrailingZeros64(seen)
		batch = append(batch, observability.DurationObservation{Metric: series[phase], Elapsed: p.durations[phase]})
	}
	m.ObserveDurations(batch)
}
