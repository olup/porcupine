package query

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/olup/porcupine/internal/apierr"
	"github.com/olup/porcupine/internal/event"
	"github.com/olup/porcupine/internal/lake"
	"github.com/olup/porcupine/internal/observability"
)

const (
	permitLifetime    = 30 * time.Second
	renewInterval     = 5 * time.Second
	controlTimeout    = 2 * time.Second
	admissionTimeout  = 10 * time.Second
	unresponsiveGrace = 15 * time.Second
)

type permit struct {
	id, project, tenant   string
	scope                 string
	limits                InteractiveQueryConfig
	reuseUntil            time.Time
	tenantLease           bool
	ticket, retiredTicket *projectTicket
}

func (p *permit) scopeID() string {
	if p.scope != "" {
		return p.scope
	}
	return p.id
}

const policySQL = `SELECT t.id,t.hot_query_max_concurrent,t.hot_query_timeout_ms,t.hot_query_max_rows,t.hot_query_max_result_bytes
FROM tenants t JOIN projects p ON p.tenant_id=t.id
WHERE p.id=$1 AND NOT EXISTS(SELECT 1 FROM project_deletions WHERE project_id=p.id)`

func scanPolicy(row *sql.Row) (string, InteractiveQueryConfig, error) {
	var tenant string
	var limits InteractiveQueryConfig
	err := row.Scan(&tenant, &limits.MaxConcurrent, &limits.TimeoutMS, &limits.MaxRows, &limits.MaxResultBytes)
	if errors.Is(err, sql.ErrNoRows) {
		err = apierr.New(404, "project not found")
	}
	return tenant, limits, err
}

func projectPolicy(ctx context.Context, db *sql.DB, project string) (string, InteractiveQueryConfig, error) {
	tenant, limits, err := scanPolicy(db.QueryRowContext(ctx, policySQL, project))
	var managed *apierr.Error
	if err != nil && !errors.As(err, &managed) {
		err = apierr.New(503, "tenant storage unavailable")
	}
	return tenant, limits, err
}

// Shared admission serializes concurrent grants and policy changes on the
// tenant row and locks the project against deletion.
func (r *Runtime) acquirePermit(ctx context.Context, project, tenant string, reusable bool, ticket *projectTicket, incarnation string, expected InteractiveQueryConfig) (_ InteractiveQueryConfig, _ *permit, resultErr error) {
	started := time.Now()
	// Leave enough lease lifetime for the first renewal after commit.
	ctx, cancel := context.WithTimeout(ctx, min(r.limits.timeout(), admissionTimeout))
	defer cancel()
	if r.metrics.Registry != nil {
		defer func() {
			r.metrics.ObserveDuration("porcupine_query_shared_permit_duration_seconds", time.Since(started),
				observability.Label{Name: "outcome", Value: admissionOutcome(ctx.Err(), resultErr)})
		}()
	}
	var options *sql.TxOptions
	if reusable && r.hosted.singleAdmission {
		p := &permit{id: event.NewID(), project: project, tenant: tenant, tenantLease: true, limits: expected,
			reuseUntil: started.Add(hostedPermitReuseWindow)}
		if _, err := r.acquireHostedResources(ctx, project, tenant, incarnation, p, ticket); err == nil {
			return p.limits, p, nil
		} else if !errors.Is(err, errHostedQueryIsolation) {
			return InteractiveQueryConfig{}, nil, err
		}
		options = &sql.TxOptions{Isolation: sql.LevelReadCommitted}
	}
	tx, err := r.control.BeginTx(ctx, options)
	if err != nil {
		return InteractiveQueryConfig{}, nil, admissionError(ctx, err)
	}
	defer tx.Rollback()

	lockStarted := time.Now()
	_, limits, err := scanPolicy(tx.QueryRowContext(ctx, policySQL+` AND t.id=$2 FOR UPDATE OF t,p`, project, tenant))
	if r.metrics.Registry != nil {
		r.metrics.ObserveDuration("porcupine_query_shared_permit_lock_duration_seconds", time.Since(lockStarted))
	}
	if err != nil {
		return InteractiveQueryConfig{}, nil, admissionError(ctx, err)
	}
	limits = r.limits.Effective(limits)
	var idle []string
	if r.hosted != nil {
		idle = r.hosted.retireIdle(tenant, limits, reusable)
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM shared_query_permits WHERE tenant_id=$1 AND (expires_at<=clock_timestamp() OR (worker_id=$2 AND permit_id=ANY($3::text[])))`, tenant, r.worker, idle); err != nil {
		return InteractiveQueryConfig{}, nil, admissionError(ctx, err)
	}
	var active int
	if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM shared_query_permits WHERE tenant_id=$1`, tenant).Scan(&active); err != nil {
		return InteractiveQueryConfig{}, nil, admissionError(ctx, err)
	}
	if active >= limits.MaxConcurrent {
		if len(idle) > 0 {
			if err := tx.Commit(); err != nil {
				return InteractiveQueryConfig{}, nil, admissionError(ctx, err)
			}
		}
		return InteractiveQueryConfig{}, nil, errTenantFull
	}
	p := &permit{id: event.NewID(), project: project, tenant: tenant, limits: limits, tenantLease: reusable, ticket: ticket}
	rowProject := project
	if reusable {
		p.reuseUntil = started.Add(hostedPermitReuseWindow)
		rowProject = ""
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO shared_query_permits(permit_id,tenant_id,project_id,worker_id,expires_at) VALUES($1,$2,NULLIF($3,''),$4,clock_timestamp()+$5::bigint*interval '1 millisecond')`, p.id, tenant, rowProject, r.worker, permitLifetime.Milliseconds())
	if err != nil {
		return InteractiveQueryConfig{}, nil, admissionError(ctx, err)
	}
	if h := r.hosted; h != nil {
		if err := h.registerPermit(ctx, tx, p); err != nil {
			return InteractiveQueryConfig{}, nil, admissionError(ctx, err)
		}
	}
	if reusable && ticket == nil {
		p.ticket, err = r.hosted.registerProject(ctx, tx, project, tenant, incarnation)
		if err != nil {
			r.hosted.discardUncommittedPermit()
			return InteractiveQueryConfig{}, nil, admissionError(ctx, err)
		}
	}
	err = tx.Commit()
	if reusable && ticket == nil {
		r.hosted.registeredProject(p.ticket, err == nil)
	}
	if err != nil {
		if r.hosted != nil {
			// A missed commit acknowledgement may leave a blocker. No
			// execution starts unless the transaction succeeds.
			r.hosted.noteReturn(p)
		}
		return InteractiveQueryConfig{}, nil, admissionError(ctx, err)
	}
	return limits, p, nil
}

func admissionError(ctx context.Context, err error) error {
	var managed *apierr.Error
	if errors.As(err, &managed) {
		return managed
	}
	if ctx.Err() != nil {
		return lake.DuckLakeQueryError(ctx, err)
	}
	return apierr.New(503, "shared query admission unavailable")
}

func (r *Runtime) releasePermit(p *permit) error {
	cleanup, cancel := context.WithTimeout(context.Background(), controlTimeout)
	defer cancel()
	return r.cleanupPermit(cleanup, p)
}

func (r *Runtime) cleanupPermit(ctx context.Context, p *permit) error {
	// A failed release leaves the reservation in place until expiry.
	_, err := r.control.ExecContext(ctx, `DELETE FROM shared_query_permits WHERE permit_id=$1 AND worker_id=$2`, p.id, r.worker)
	if r.hosted != nil && (err == nil || !p.tenantLease) {
		err = errors.Join(err, r.hosted.acknowledgeReturn(ctx, r.control, p))
	}
	if p.retiredTicket != nil {
		err = errors.Join(err, r.cleanupProject(ctx, p.retiredTicket))
	}
	return err
}

func (r *Runtime) recoverProject(project string, pending []*permit) {
	for {
		select {
		case <-r.keeper.drain:
			return
		default:
		}
		ctx, cancel := context.WithTimeout(context.Background(), controlTimeout)
		for len(pending) > 0 && r.cleanupPermit(ctx, pending[0]) == nil {
			pending = pending[1:]
		}
		recovered := len(pending) == 0 && (r.hosted == nil || r.recycleHostedEngine(ctx, project))
		cancel()
		if recovered {
			r.keeper.recovered(project)
			return
		}
		timer := time.NewTimer(renewInterval)
		select {
		case <-timer.C:
		case <-r.keeper.drain:
			timer.Stop()
			return
		}
	}
}
