package query

import (
	"context"
	"database/sql"
	"errors"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/olup/porcupine/internal/apierr"
	"github.com/olup/porcupine/internal/syncx"
	"github.com/olup/porcupine/internal/usage"
)

const HostedUsageSource = "hosted_query_executions"
const completionLimit = 256
const hostedQueryLostAfter = 5 * time.Minute
const hostedQueryRecoverBatch = 1000
const hostedReturnDelay = 500 * time.Millisecond

type hostedQueries struct {
	register         func(context.Context, *sql.Tx, string, string) error
	finish           func(context.Context, *sql.DB, string, string) error
	recycleEngine    func(context.Context, string) bool
	singleAdmission  bool
	mu               sync.Mutex
	returned         map[string]*permit
	idle             map[string]*idlePermit
	projects         map[string]map[string]*projectTicket
	returnedProjects map[string]*projectTicket
	projectCount     int
	inFlight         int
	draining         bool
	returnTimer      *time.Timer
	moreReturns      bool
	flushingReturns  syncx.ContextMutex
}

// UseHostedActivity installs the lifecycle callbacks for hosted query work.
// A cold permit grant and its project ticket can share one transaction. The
// project ticket outlives request cancellation.
func (r *Runtime) UseHostedActivity(register func(context.Context, *sql.Tx, string, string) error, finish func(context.Context, *sql.DB, string, string) error, recycleEngine func(context.Context, string) bool) error {
	if r.worker == "" || r.control == nil || register == nil || finish == nil || recycleEngine == nil {
		return errors.New("hosted reads require shared query admission, usage and project lifetime authority")
	}
	r.hosted = &hostedQueries{
		register: register, finish: finish, recycleEngine: recycleEngine,
		returned: make(map[string]*permit), idle: make(map[string]*idlePermit),
		projects: make(map[string]map[string]*projectTicket), returnedProjects: make(map[string]*projectTicket),
	}
	r.recorder = usage.NewBatchRecorder(r.control, HostedUsageSource, r.clock, completionLimit)
	return nil
}

// UseHostedAdmission uses the shared control schema to grant a cached
// authority's cold permit and activity ticket in one statement.
func (r *Runtime) UseHostedAdmission() {
	r.hosted.singleAdmission = true
}

func (r *Runtime) recycleHostedEngine(ctx context.Context, project string) bool {
	m := &r.keeper
	m.mu.Lock()
	if m.draining {
		m.mu.Unlock()
		return false
	}
	m.retiring++
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		m.retiring--
		m.mu.Unlock()
	}()
	return r.hosted.recycleEngine(ctx, project)
}

func (h *hostedQueries) registerPermit(ctx context.Context, tx *sql.Tx, p *permit) error {
	if err := h.reservePermit(); err != nil {
		return err
	}
	if !p.tenantLease {
		if err := h.register(ctx, tx, p.project, p.id); err != nil {
			h.discardUncommittedPermit()
			return err
		}
	}
	return nil
}

func (h *hostedQueries) reservePermit() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.inFlight+len(h.returned) >= completionLimit {
		return apierr.New(503, "hosted query completion backlog unavailable")
	}
	h.inFlight++
	return nil
}

func (h *hostedQueries) discardUncommittedPermit() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.inFlight--
}

func (h *hostedQueries) noteReturn(p *permit) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.noteReturnLocked(p)
}

func (h *hostedQueries) noteReturnLocked(p *permit) {
	h.inFlight--
	h.returned[p.id] = p
}

func (h *hostedQueries) acknowledgeReturn(ctx context.Context, db *sql.DB, p *permit) error {
	if !p.tenantLease {
		if err := h.finish(ctx, db, p.project, p.id); err != nil {
			return err
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.returned, p.id)
	return nil
}

func (r *Runtime) ObserveHostedUsage(ctx context.Context) error {
	return errors.Join(r.flushPendingHostedReturns(ctx), r.recorder.Observe(ctx))
}

func (r *Runtime) scheduleHostedReturns() {
	h := r.hosted
	h.mu.Lock()
	defer h.mu.Unlock()
	r.scheduleHostedReturnsLocked()
}

func (r *Runtime) scheduleHostedReturnsLocked() {
	h := r.hosted
	if h.draining || (len(h.returned) == 0 && len(h.returnedProjects) == 0) {
		return
	}
	h.moreReturns = true
	if h.returnTimer != nil {
		return
	}
	h.returnTimer = time.AfterFunc(hostedReturnDelay, func() {
		h.mu.Lock()
		h.moreReturns = false
		h.mu.Unlock()
		ctx, cancel := context.WithTimeout(context.Background(), controlTimeout)
		_ = r.flushPendingHostedReturns(ctx)
		cancel()
		h.mu.Lock()
		defer h.mu.Unlock()
		h.returnTimer = nil
		if h.moreReturns {
			r.scheduleHostedReturnsLocked()
		}
	})
}

func (r *Runtime) flushPendingHostedReturns(ctx context.Context) error {
	h := r.hosted
	if err := h.flushingReturns.Lock(ctx); err != nil {
		return err
	}
	defer h.flushingReturns.Unlock()
	h.mu.Lock()
	pending := slices.Collect(maps.Values(h.returned))
	projects := slices.Collect(maps.Values(h.returnedProjects))
	h.mu.Unlock()

	if h.singleAdmission {
		return r.flushSharedControlReturns(ctx, pending, projects)
	}
	return errors.Join(r.flushHostedReturns(ctx, pending), r.flushProjectReturns(ctx, projects))
}

func (r *Runtime) flushSharedControlReturns(ctx context.Context, pending []*permit, projects []*projectTicket) error {
	if len(pending) == 0 && len(projects) == 0 {
		return nil
	}
	permitIDs := make([]string, 0, len(pending))
	projectIDs := make([]string, 0, len(projects))
	ticketIDs := make([]string, 0, len(projects))
	for _, p := range pending {
		permitIDs = append(permitIDs, p.id)
		if !p.tenantLease {
			projectIDs = append(projectIDs, p.project)
			ticketIDs = append(ticketIDs, p.id)
		}
	}
	for _, ticket := range projects {
		projectIDs = append(projectIDs, ticket.project)
		ticketIDs = append(ticketIDs, ticket.id)
	}
	if _, err := r.control.ExecContext(ctx, `WITH permits AS (
 DELETE FROM shared_query_permits WHERE worker_id=$1 AND permit_id=ANY($2::text[])
)
DELETE FROM hosted_project_activity WHERE (project_id,activity_id) IN (
 SELECT * FROM unnest($3::text[],$4::text[])
)`, pgx.QueryExecModeExec, r.worker, permitIDs, projectIDs, ticketIDs); err != nil {
		return err
	}
	h := r.hosted
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, p := range pending {
		delete(h.returned, p.id)
	}
	for _, ticket := range projects {
		h.acknowledgeProjectLocked(ticket)
	}
	return nil
}

func (r *Runtime) flushHostedReturns(ctx context.Context, pending []*permit) error {
	if len(pending) == 0 {
		return nil
	}
	ids := make([]string, len(pending))
	for i, p := range pending {
		ids[i] = p.id
	}
	if _, err := r.control.ExecContext(ctx, `DELETE FROM shared_query_permits WHERE worker_id=$1 AND permit_id=ANY($2::text[])`, r.worker, ids); err != nil {
		return err
	}
	for _, p := range pending {
		if err := r.hosted.acknowledgeReturn(ctx, r.control, p); err != nil {
			return err
		}
	}
	return nil
}

func (r *Runtime) flushProjectReturns(ctx context.Context, projects []*projectTicket) error {
	for _, ticket := range projects {
		if err := r.cleanupProject(ctx, ticket); err != nil {
			return err
		}
	}
	return nil
}

func (r *Runtime) PruneHostedUsage(ctx context.Context, retentionDays int) error {
	return r.recorder.PruneExecutions(ctx, retentionDays)
}

// A live owner observes its usage executions every ObservationInterval. A
// stale record is provisional because a partitioned worker can observe it again.
func (r *Runtime) RecoverHostedUsage(ctx context.Context) (bool, error) {
	recovered, err := r.recorder.RecoverStale(ctx, r.clock().Add(-hostedQueryLostAfter), hostedQueryRecoverBatch)
	return recovered < hostedQueryRecoverBatch, err
}
