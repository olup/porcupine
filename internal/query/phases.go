package query

import (
	"context"
	"time"

	"github.com/olup/porcupine/internal/observability"
)

// PhaseOperation is the bounded operation dimension of hosted query timings.
// Admission and usage use their existing operation categories independently.
type PhaseOperation uint8

const (
	PhaseSQL PhaseOperation = iota
	PhaseCatalog
	PhaseProfile
	PhaseEventList
	PhaseSchema
	PhaseSourceMap
	PhaseErrorGroups
	PhaseDeleteSelection
	PhaseCorrectionSelection
	PhaseTrends
	PhaseFunnel
	PhaseRetention
	PhaseVisibility
	phaseOperationCount
)

var phaseOperationNames = [phaseOperationCount]string{
	"sql", "catalog", "profile", "recent_events", "schema", "source_map", "error_groups",
	"delete_selection", "correction_selection",
	"trends", "funnel", "retention", "visibility",
}

var defaultPhaseOperations = [...]PhaseOperation{opSQL: PhaseSQL, opCatalog: PhaseCatalog, opProfile: PhaseProfile}

type phaseOperationKey struct{}

// WithPhaseOperation sets the operation label for hosted query phase metrics.
func WithPhaseOperation(ctx context.Context, op PhaseOperation) context.Context {
	if op >= phaseOperationCount {
		return ctx
	}
	return context.WithValue(ctx, phaseOperationKey{}, op)
}

type queryPhase uint8

const (
	phaseAdmission queryPhase = iota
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
	phaseEnginePublish
	phasePrepareSQL
	phaseNativeConnection
	phasePinNativeSnapshot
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
	phaseCoalescing
	phaseCoalescingProbe
	phaseCoalescingWait
	phaseMetadata
	phaseTotal
	queryPhaseCount
)

var queryPhaseNames = [queryPhaseCount]string{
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
	phaseEnginePublish:          "engine_publish",
	phasePrepareSQL:             "prepare_sql",
	phaseNativeConnection:       "native_connection",
	phasePinNativeSnapshot:      "pin_native_snapshot",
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
	phaseCoalescing:             "coalescing",
	phaseCoalescingProbe:        "coalescing_probe",
	phaseCoalescingWait:         "coalescing_wait",
	phaseMetadata:               "metadata",
	phaseTotal:                  "total",
}

var queryPhaseIndex = func() map[string]queryPhase {
	index := make(map[string]queryPhase, len(queryPhaseNames)-1)
	for phase, name := range queryPhaseNames[:phaseTotal] {
		index[name] = queryPhase(phase)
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

// A trace marks the start of each phase. Consecutive starts close the prior
// phase, including when a read retries or rolls back. The request owner
// accumulates intervals and publishes one sample per phase on return.
type phaseTiming struct {
	started, changed time.Time
	durations        [queryPhaseCount]time.Duration
	seen             uint64
	operation        PhaseOperation
	phase            queryPhase
	engine           phaseEngine
	refusal          string
}

func (r *Runtime) startQueryPhases(ctx context.Context, fallback PhaseOperation, initial queryPhase, started time.Time) *phaseTiming {
	if r.hosted == nil || r.metrics.Registry == nil {
		return nil
	}
	op, ok := ctx.Value(phaseOperationKey{}).(PhaseOperation)
	if !ok {
		op = fallback
	}
	return &phaseTiming{started: started, changed: started, operation: op, phase: initial}
}

// MeasureMetadataQuery times a hosted read that uses control metadata only.
func (r *Runtime) MeasureMetadataQuery(ctx context.Context, op PhaseOperation) func() {
	if op >= phaseOperationCount {
		return func() {}
	}
	phases := r.startQueryPhases(ctx, op, phaseMetadata, time.Now())
	if phases == nil {
		return func() {}
	}
	return func() { phases.finish(&r.metrics, time.Now()) }
}

func (p *phaseTiming) trace(name string, _ uint64) {
	if p != nil {
		if phase, ok := queryPhaseIndex[name]; ok {
			p.enter(phase)
		}
	}
}

func (p *phaseTiming) enter(phase queryPhase) {
	if p != nil && phase != p.phase {
		p.transition(phase, time.Now())
	}
}

func (p *phaseTiming) transition(phase queryPhase, at time.Time) {
	p.closePhase(at)
	p.phase, p.changed = phase, at
	switch phase {
	case phaseEngineReservation:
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
	if p == nil {
		return
	}
	p.closePhase(at)
	p.durations[phaseTotal] = at.Sub(p.started)
	p.seen |= 1 << phaseTotal
	m.observeQueryPhases(p)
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
	for phase, elapsed := range p.durations {
		if p.seen&(1<<phase) != 0 {
			batch = append(batch, observability.DurationObservation{Metric: series[phase], Elapsed: elapsed})
		}
	}
	m.ObserveDurations(batch)
}
