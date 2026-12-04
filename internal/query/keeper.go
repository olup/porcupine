package query

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/olup/porcupine/internal/apierr"
	"github.com/olup/porcupine/internal/observability"
)

type QueryExecutionFailure struct {
	ProjectID string `json:"project_id"`
	Reason    string `json:"reason" enum:"native_query_unresponsive,query_permit_uncertain"`
}

type QueryExecutionStatus struct {
	Active            int                     `json:"active" doc:"Interactive scopes that have not returned, including canceled native calls. Their worker slots remain occupied."`
	UncertainPermits  int                     `json:"uncertain_permits" doc:"Active scopes whose latest PostgreSQL renewal failed or whose permit was lost. An expired permit may already have been reassigned."`
	Draining          bool                    `json:"draining" doc:"New shared analytical work is refused while this worker shuts down."`
	UnhealthyProjects []QueryExecutionFailure `json:"unhealthy_projects" doc:"Worker-local query quarantine. New interactive executions are refused until affected scopes return and recovery completes."`
}

type sharedExecution struct {
	permit    *permit
	cancel    context.CancelFunc
	timer     *time.Timer
	returned  bool
	uncertain bool
	stopErr   error
	operation operation
	started   time.Time
	phase     string
	engineID  uint64
}

type queryQuarantine struct {
	reason  string
	pending []*permit
}

type executionAlert struct {
	project, reason, operation, phase string
	engineID                          uint64
	elapsed                           time.Duration
}

var errPermitUncertain = errors.New("shared query permit is uncertain")

// The keeper belongs to actual execution scopes, not HTTP request contexts.
// Expiry recovers crashed workers but cannot fence an uninterruptible native
// call on a live worker that lost PostgreSQL connectivity.
type keeper struct {
	mu        sync.Mutex
	active    map[string]*sharedExecution
	unhealthy map[string]*queryQuarantine
	draining  bool
	retiring  int
	warming   context.CancelFunc
	running   bool
	wake      chan struct{}
	drain     chan struct{}
	logging   bool
	alerts    []executionAlert
	metrics   *observability.Registry
}

func (m *keeper) allowLocked(project string) error {
	if m.draining {
		return apierr.Detailed(503, "analytics_worker_draining", "analytics worker is shutting down", "Retry on another available worker.", "")
	}
	if m.unhealthy[project] != nil {
		return apierr.Retryable("analytics_engine_unhealthy", "project analytics engine is recovering on this worker", "Retry after Retry-After or route to another healthy worker.", 1)
	}
	return nil
}

func (m *keeper) allow(project string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.allowLocked(project)
}

func (m *keeper) start(p *permit, cancel context.CancelFunc, unhealthyAt time.Time, control *sql.DB, worker string, op operation) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := m.allowLocked(p.project); err != nil {
		return err
	}
	if m.active == nil {
		m.active = make(map[string]*sharedExecution)
		m.unhealthy = make(map[string]*queryQuarantine)
		m.wake = make(chan struct{}, 1)
		m.drain = make(chan struct{})
	}
	e := &sharedExecution{permit: p, cancel: cancel, operation: op, started: time.Now(), phase: "usage_admission"}
	m.active[p.scopeID()] = e
	e.timer = time.AfterFunc(max(0, time.Until(unhealthyAt)), func() {
		m.quarantine(p.scopeID(), "native_query_unresponsive", false)
	})
	if !m.running {
		m.running = true
		go m.keepAlive(control, worker)
	}
	return nil
}

func (m *keeper) phase(p *permit, phase string, engineID uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if e := m.active[p.scopeID()]; e != nil && !e.returned {
		e.phase = phase
		if engineID != 0 {
			e.engineID = engineID
		}
	}
}

func (m *keeper) returned(ctx context.Context, p *permit) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	stopped := ctx.Err()
	if e := m.active[p.scopeID()]; e != nil {
		if errors.Is(e.stopErr, errPermitUncertain) || stopped == nil {
			stopped = e.stopErr
		}
		e.returned = true
		e.timer.Stop()
		select {
		case m.wake <- struct{}{}:
		default:
		}
	}
	return stopped
}

// complete runs after native return, PostgreSQL cleanup and local slot release.
// Only the last completion for a quarantined project can start recovery.
func (m *keeper) complete(p *permit, cleanupErr error) *queryQuarantine {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.active[p.scopeID()] == nil {
		return nil
	}
	delete(m.active, p.scopeID())
	q := m.unhealthy[p.project]
	if q == nil || m.draining {
		return nil
	}
	if cleanupErr != nil {
		q.pending = append(q.pending, p)
	}
	for _, e := range m.active {
		if e.permit.project == p.project {
			return nil
		}
	}
	return q
}

func (m *keeper) recovered(project string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.unhealthy, project)
	if m.metrics != nil {
		m.metrics.Add("porcupine_query_project_recoveries_total", 1)
	}
}

func (m *keeper) keepAlive(control *sql.DB, worker string) {
	ticker := time.NewTicker(renewInterval)
	defer ticker.Stop()
	for {
		m.mu.Lock()
		if !m.hasNativeWorkLocked() {
			m.running = false
			m.mu.Unlock()
			return
		}
		m.mu.Unlock()
		select {
		case <-m.wake:
		case <-ticker.C:
			m.renew(control, worker)
		}
	}
}

func (m *keeper) hasNativeWorkLocked() bool {
	for _, e := range m.active {
		if !e.returned {
			return true
		}
	}
	return false
}

func (m *keeper) renew(control *sql.DB, worker string) {
	m.mu.Lock()
	permits := make(map[string]string, len(m.active))
	ids := make([]string, 0, len(m.active))
	for scope, e := range m.active {
		if !e.returned {
			permits[scope] = e.permit.id
			ids = append(ids, e.permit.id)
		}
	}
	m.mu.Unlock()
	if len(ids) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), controlTimeout)
	defer cancel()
	rows, err := control.QueryContext(ctx, `UPDATE shared_query_permits SET expires_at=clock_timestamp()+$2::bigint*interval '1 millisecond'
WHERE worker_id=$1 AND expires_at>clock_timestamp() AND permit_id=ANY($3::text[]) RETURNING permit_id`, worker, permitLifetime.Milliseconds(), ids)
	renewed := make(map[string]bool, len(ids))
	if err == nil {
		for rows.Next() {
			var id string
			if err = rows.Scan(&id); err != nil {
				break
			}
			renewed[id] = true
		}
		err = errors.Join(err, rows.Err(), rows.Close())
	}
	for scope, id := range permits {
		if err != nil || !renewed[id] {
			m.quarantine(scope, "query_permit_uncertain", true)
		} else {
			m.mu.Lock()
			if e := m.active[scope]; e != nil {
				e.uncertain = false
			}
			m.mu.Unlock()
		}
	}
}

func (m *keeper) quarantine(id, reason string, uncertain bool) {
	m.mu.Lock()
	e := m.active[id]
	if e == nil || e.returned {
		m.mu.Unlock()
		return
	}
	if uncertain {
		e.uncertain = true
	}
	project := e.permit.project
	q := m.unhealthy[project]
	newReason := q == nil || (uncertain && q.reason != reason)
	if newReason {
		if q == nil {
			q = &queryQuarantine{}
			m.unhealthy[project] = q
		}
		q.reason = reason
	}
	var cancels []context.CancelFunc
	for _, scope := range m.active {
		if !scope.returned && scope.permit.project == project {
			if uncertain {
				scope.stopErr = errPermitUncertain
			} else if scope.stopErr == nil {
				scope.stopErr = context.Canceled
			}
			cancels = append(cancels, scope.cancel)
		}
	}
	if !uncertain && m.metrics != nil {
		m.metrics.Add("porcupine_query_watchdog_firings_total", 1, observability.Label{Name: "operation", Value: e.operation.name()})
	}
	alert := executionAlert{project: project, reason: reason, operation: e.operation.name(), phase: e.phase,
		engineID: e.engineID, elapsed: time.Since(e.started)}
	m.mu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
	if !uncertain || newReason {
		m.log(alert)
	}
}

func (m *keeper) log(alert executionAlert) {
	m.mu.Lock()
	defer m.mu.Unlock()
	// State changes and renewal must proceed even if the log sink is blocked.
	if len(m.alerts) < 64 {
		m.alerts = append(m.alerts, alert)
	}
	if m.logging {
		return
	}
	m.logging = true
	go func() {
		for {
			m.mu.Lock()
			if len(m.alerts) == 0 {
				m.logging = false
				m.mu.Unlock()
				return
			}
			alert := m.alerts[0]
			m.alerts[0] = executionAlert{}
			m.alerts = m.alerts[1:]
			m.mu.Unlock()
			slog.Error("shared analytics execution is unhealthy; worker remains running", "project_id", alert.project,
				"reason", alert.reason, "operation", alert.operation, "phase", alert.phase,
				"engine_id", alert.engineID, "elapsed_ms", alert.elapsed.Milliseconds())
		}
	}()
}

func (m *keeper) status() QueryExecutionStatus {
	m.mu.Lock()
	defer m.mu.Unlock()
	status := QueryExecutionStatus{Draining: m.draining, UnhealthyProjects: []QueryExecutionFailure{}}
	for _, e := range m.active {
		if e.returned {
			continue
		}
		status.Active++
		if e.uncertain {
			status.UncertainPermits++
		}
	}
	for project, q := range m.unhealthy {
		status.UnhealthyProjects = append(status.UnhealthyProjects, QueryExecutionFailure{ProjectID: project, Reason: q.reason})
	}
	sort.Slice(status.UnhealthyProjects, func(i, j int) bool {
		return status.UnhealthyProjects[i].ProjectID < status.UnhealthyProjects[j].ProjectID
	})
	return status
}

func (s QueryExecutionStatus) Unavailable() bool {
	return s.Draining || s.UncertainPermits != 0 || len(s.UnhealthyProjects) != 0
}

func (r *Runtime) Status() QueryExecutionStatus {
	return r.keeper.status()
}

// RetiringEngines counts native engine closes started by project recovery.
func (r *Runtime) RetiringEngines() int {
	m := &r.keeper
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.retiring
}

// Drain cancels the shared executions while retaining their keeper and permits.
func (r *Runtime) Drain() {
	if r.worker == "" {
		return
	}
	m := &r.keeper
	m.mu.Lock()
	if !m.draining && m.drain != nil {
		close(m.drain)
	}
	m.draining = true
	warming := m.warming
	cancels := make([]context.CancelFunc, 0, len(m.active))
	for _, e := range m.active {
		if e.returned {
			continue
		}
		if e.stopErr == nil {
			e.stopErr = context.Canceled
		}
		cancels = append(cancels, e.cancel)
	}
	m.mu.Unlock()
	if r.hosted != nil {
		r.hosted.drainIdle()
	}
	for _, cancel := range cancels {
		cancel()
	}
	if warming != nil {
		warming()
	}
}
