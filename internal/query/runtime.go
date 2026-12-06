// Package query owns admission and the lifetime of interactive analytical reads.
package query

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"time"

	"github.com/olup/porcupine/internal/apierr"
	"github.com/olup/porcupine/internal/lake"
	"github.com/olup/porcupine/internal/observability"
	"github.com/olup/porcupine/internal/usage"
)

type Runtime struct {
	limits   InteractiveQueryConfig
	capacity capacity
	control  *sql.DB
	worker   string
	ioGrace  time.Duration
	keeper   keeper
	hosted   *hostedQueries
	recorder *usage.Recorder
	results  *hostedResultCache
	clock    func() time.Time
	metrics  metrics
}

func New(limits InteractiveQueryConfig, clock func() time.Time, registry *observability.Registry) *Runtime {
	return &Runtime{limits: limits, clock: clock, metrics: metrics{Registry: registry},
		keeper:   keeper{metrics: registry},
		capacity: capacity{max: limits.MaxConcurrent, byTenant: make(map[string]int)}}
}

func (r *Runtime) Bind(control *sql.DB, worker string, ioGrace time.Duration) {
	r.control, r.worker, r.ioGrace = control, worker, ioGrace
}

func (r *Runtime) SetLocalRecorder(recorder *usage.Recorder) {
	r.recorder = recorder
}

func (r *Runtime) Limits() InteractiveQueryConfig {
	return r.limits
}

type ResponseBounds struct {
	Deadline time.Time
	MaxBytes int
}

type hostedAuthorityKey struct{}

type hostedAuthority struct {
	project, tenant, incarnation string
	scope                        string
	partialScope                 func() string
	limits                       InteractiveQueryConfig
	check                        func(context.Context) (InteractiveQueryConfig, error)
}

// WithHostedAuthority supplies the pre-queue policy and a guard that returns
// the current tenant policy. New leases are granted by PostgreSQL.
func WithHostedAuthority(ctx context.Context, project, tenant, incarnation string, limits InteractiveQueryConfig, check func(context.Context) (InteractiveQueryConfig, error), credentialScope ...string) context.Context {
	var scope string
	if len(credentialScope) == 1 {
		scope = credentialScope[0]
	}
	return context.WithValue(ctx, hostedAuthorityKey{}, hostedAuthority{project: project, tenant: tenant, incarnation: incarnation, limits: limits, check: check, scope: scope})
}

// WithHostedPartialCacheScope supplies a worker-independent scope digest. It is
// evaluated only inside an admitted native read, after the authority recheck.
func WithHostedPartialCacheScope(ctx context.Context, scope func() string) context.Context {
	authority, ok := ctx.Value(hostedAuthorityKey{}).(hostedAuthority)
	if !ok {
		return ctx
	}
	authority.partialScope = scope
	return context.WithValue(ctx, hostedAuthorityKey{}, authority)
}

func (r *Runtime) partialCacheScope(ctx context.Context, project string) string {
	if authority, ok := r.authority(ctx, project); ok && authority.partialScope != nil {
		return authority.partialScope()
	}
	return ""
}

func (r *Runtime) authority(ctx context.Context, project string) (hostedAuthority, bool) {
	authority, ok := ctx.Value(hostedAuthorityKey{}).(hostedAuthority)
	return authority, r.hosted != nil && ok && authority.project == project
}

// run keeps worker and tenant capacity until the backend returns. The native
// context may be canceled much earlier when an operation ignores interruption.
func (r *Runtime) run(ctx context.Context, project string, operation operation, read func(context.Context, InteractiveQueryConfig) error) (ResponseBounds, error) {
	return r.runExecution(ctx, project, operation, true, read)
}

// Shared result executions keep the native reservation, without starting an
// extra usage record for work already accounted for by their requests.
func (r *Runtime) runExecution(ctx context.Context, project string, operation operation, recordUsage bool, read func(context.Context, InteractiveQueryConfig) error) (bounds ResponseBounds, resultErr error) {
	started := time.Now()
	report := r.metrics.Registry != nil
	var phases *phaseTiming
	if r.hosted != nil && report {
		phases = activeQueryPhases(ctx)
		if phases == nil {
			phases = newPhaseTiming(defaultPhaseOperations[operation], phaseAdmission, started)
			ctx = context.WithValue(ctx, activePhasesKey{}, phases)
			defer func() { phases.finish(&r.metrics, time.Now()) }()
		} else {
			phases.transition(phaseAdmission, started)
		}
	}
	native, limits, release, err := r.admit(ctx, project, operation)
	var execution *usage.Execution
	if err == nil && recordUsage && r.recorder != nil {
		phases.enter(phaseUsageAdmission)
		execution, err = r.recorder.StartExecution(native, release.tenant, project, operation.name())
		if err != nil {
			err = apierr.New(503, "usage admission unavailable; query was not executed")
			phases.enter(phaseRelease)
			if stopped := release.finish(); stopped != nil {
				err = resultError(native, stopped, nil)
			}
		}
	}
	if report {
		r.metrics.admission(ctx.Err(), err, operation, time.Since(started))
	}
	if err != nil {
		return ResponseBounds{}, err
	}
	if report {
		r.metrics.active[operation].Add(1)
	}
	returned := false
	defer func() {
		phases.enter(phaseRelease)
		if release.returned != nil {
			release.returned()
		}
		elapsed, contextErr := time.Since(started), native.Err()
		if report {
			r.metrics.active[operation].Add(-1)
		}
		if execution != nil {
			execution.Finish()
		}
		stopped := release.finish()
		if returned {
			resultErr = resultError(native, stopped, resultErr)
			if report {
				if errors.Is(stopped, errPermitUncertain) {
					contextErr = nil
				}
				r.metrics.backend(contextErr, resultErr, operation, elapsed)
			}
		}
	}()
	deadline, _ := native.Deadline()
	if authority, ok := r.authority(ctx, project); ok {
		current, err := authority.check(native)
		if err != nil {
			release.permit.reuseUntil = time.Time{}
			return ResponseBounds{}, err
		}
		if limits.Effective(current) != limits {
			release.permit.reuseUntil = time.Time{}
			return ResponseBounds{}, apierr.New(503, "query limits changed during admission")
		}
	}
	started = time.Now()
	if execution != nil {
		execution.Begin()
	}
	lake.HostedQueryPhase(native, "read", 0)
	resultErr = read(native, limits)
	returned = true
	return ResponseBounds{Deadline: deadline, MaxBytes: limits.MaxResultBytes}, resultErr
}

type reservation struct {
	permit   *permit
	tenant   string
	returned func() error
	finish   func() error
}

func (r *Runtime) admit(ctx context.Context, project string, op operation) (context.Context, InteractiveQueryConfig, reservation, error) {
	var phases *phaseTiming
	if r.hosted != nil && r.metrics.Registry != nil {
		phases = activeQueryPhases(ctx)
	}
	if r.worker != "" {
		if err := r.keeper.allow(project); err != nil {
			return nil, InteractiveQueryConfig{}, reservation{}, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, InteractiveQueryConfig{}, reservation{}, lake.DuckLakeQueryError(ctx, err)
	}
	phases.enter(PhaseControl)
	authority, cached := r.authority(ctx, project)
	tenant, limits := authority.tenant, authority.limits
	var err error
	if !cached {
		lookup, stopLookup := context.WithTimeout(ctx, r.limits.timeout())
		tenant, limits, err = projectPolicy(lookup, r.control, project)
		stopLookup()
		if err != nil {
			return nil, InteractiveQueryConfig{}, reservation{}, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, InteractiveQueryConfig{}, reservation{}, lake.DuckLakeQueryError(ctx, err)
	}
	started := time.Now()
	limits = r.limits.Effective(limits)
	localTenant := tenant
	if r.worker != "" {
		localTenant = ""
	}
	var releaseSlot func()
	if r.hosted != nil {
		// Queue before acquiring the shared permit and project activity blocker.
		phases.enter(phaseAdmissionQueueWait)
		releaseSlot, err = r.capacity.acquireHosted(ctx, min(hostedQueryMaxWait, limits.timeout()))
	} else {
		releaseSlot, err = r.capacity.tryAcquire(localTenant, limits.MaxConcurrent)
	}
	if err != nil {
		if ctx.Err() != nil {
			err = lake.DuckLakeQueryError(ctx, err)
		}
		return nil, InteractiveQueryConfig{}, reservation{}, err
	}
	if cached {
		current, err := authority.check(ctx)
		if err != nil {
			releaseSlot()
			return nil, InteractiveQueryConfig{}, reservation{}, err
		}
		limits = r.limits.Effective(current)
	}
	var permit *permit
	if r.worker != "" {
		phases.enter(phaseSharedPermit)
		var ticket *projectTicket
		if cached {
			ticket = r.hosted.takeProject(project, tenant, authority.incarnation)
			permit = r.hosted.takeIdle(project, tenant, limits)
		}
		if permit == nil {
			var granted InteractiveQueryConfig
			granted, permit, err = r.acquirePermit(ctx, project, tenant, cached, ticket, authority.incarnation)
			if cached {
				limits = limits.Effective(granted)
			} else {
				limits = granted
			}
			if err != nil && ticket != nil {
				r.returnProject(ticket, true)
			}
		} else if ticket != nil {
			permit.ticket = ticket
		} else {
			permit.ticket, err = r.acquireProject(ctx, project, tenant, authority.incarnation)
			if err != nil {
				r.hosted.noteReturn(permit)
				_ = r.releasePermit(permit)
			}
		}
		if err != nil {
			if phases != nil && errors.Is(err, errTenantFull) {
				phases.refuse("tenant")
			}
			releaseSlot()
			return nil, InteractiveQueryConfig{}, reservation{}, err
		}
	}

	// Shared admission uses part of the execution budget.
	deadline := started.Add(limits.timeout())
	native, cancel := context.WithDeadline(ctx, deadline)
	var returned func() error
	if permit != nil {
		returned = sync.OnceValue(func() error { return r.keeper.returned(native, permit) })
	}
	finish := sync.OnceValue(func() error {
		if permit == nil {
			stopped := native.Err()
			cancel()
			releaseSlot()
			return stopped
		}
		stopped := returned()
		cancel()
		var cleanupErr error
		healthy := cached && stopped == nil && !permit.reuseUntil.IsZero() && r.keeper.allow(project) == nil
		if permit.ticket != nil && r.returnProject(permit.ticket, healthy) {
			permit.retiredTicket = permit.ticket
		}
		if !healthy || !r.keepIdle(permit) {
			if r.hosted != nil {
				r.hosted.noteReturn(permit)
			}
			if healthy {
				go r.releasePermit(permit)
			} else {
				cleanupErr = r.releasePermit(permit)
			}
		} else if permit.retiredTicket != nil {
			go r.releaseProject(permit.retiredTicket)
		}
		releaseSlot()
		if q := r.keeper.complete(permit, cleanupErr); q != nil {
			go r.recoverProject(permit.project, q.pending)
		}
		return stopped
	})
	if err := native.Err(); err != nil {
		finish()
		return nil, InteractiveQueryConfig{}, reservation{}, lake.DuckLakeQueryError(native, err)
	}
	if permit != nil {
		if err := r.keeper.start(permit, cancel, deadline.Add(r.ioGrace+unresponsiveGrace), r.control, r.worker, op); err != nil {
			finish()
			return nil, InteractiveQueryConfig{}, reservation{}, err
		}
		return lake.WithHostedQueryTrace(native, func(phase string, engineID uint64) {
			phases.trace(phase)
			r.metrics.observeHostedPartialPhase(phase)
			r.keeper.phase(permit, phase, engineID)
		}), limits, reservation{permit: permit, tenant: tenant, returned: returned, finish: finish}, nil
	}
	if phases != nil {
		native = lake.WithHostedQueryTrace(native, func(phase string, _ uint64) { phases.trace(phase) })
	}
	return native, limits, reservation{tenant: tenant, finish: finish}, nil
}

func resultError(ctx context.Context, stopped, nativeErr error) error {
	if errors.Is(stopped, errPermitUncertain) {
		return apierr.Detailed(503, "query_permit_uncertain", "shared query reservation is unavailable", "Retry on a healthy worker after shared control recovers.", "")
	}
	if nativeErr != nil {
		return nativeErr
	}
	if stopped != nil {
		return lake.DuckLakeQueryError(ctx, stopped)
	}
	return nil
}
