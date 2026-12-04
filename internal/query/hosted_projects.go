package query

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/olup/porcupine/internal/apierr"
	"github.com/olup/porcupine/internal/event"
)

const (
	hostedProjectReuseWindow = 60 * time.Second
	hostedProjectIdleGrace   = 8 * time.Second
)

// A project ticket independently protects storage while any query uses it.
// A tenant permit can be reused by a different project after native return.
type projectTicket struct {
	id, project, tenant, incarnation string
	reuseUntil                       time.Time
	idle                             *time.Timer
	idleUntil                        time.Time
	users                            int
}

func (h *hostedQueries) takeProject(project, tenant, incarnation string) *projectTicket {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.draining {
		return nil
	}
	now := time.Now()
	for _, ticket := range h.projects[project] {
		if ticket.tenant != tenant || ticket.incarnation != incarnation || !now.Before(ticket.reuseUntil) || (ticket.users == 0 && !now.Before(ticket.idleUntil)) {
			continue
		}
		if ticket.idle != nil {
			ticket.idle.Stop()
			ticket.idle = nil
		}
		ticket.users++
		return ticket
	}
	return nil
}

func (h *hostedQueries) registerProject(ctx context.Context, tx *sql.Tx, project, tenant, incarnation string) (*projectTicket, error) {
	ticket, err := h.reserveProject(project, tenant, incarnation)
	if err != nil {
		return nil, err
	}
	if err := h.register(ctx, tx, project, ticket.id); err != nil {
		h.discardUncommittedProject()
		return nil, err
	}
	return ticket, nil
}

func (h *hostedQueries) reserveProject(project, tenant, incarnation string) (*projectTicket, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.projectCount >= completionLimit || h.draining {
		return nil, apierr.New(503, "hosted project activity admission unavailable")
	}
	h.projectCount++
	return &projectTicket{id: event.NewID(), project: project, tenant: tenant, incarnation: incarnation, reuseUntil: time.Now().Add(hostedProjectReuseWindow), users: 1}, nil
}

func (h *hostedQueries) discardUncommittedProject() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.projectCount--
}

func (h *hostedQueries) registeredProject(ticket *projectTicket, committed bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if committed {
		tickets := h.projects[ticket.project]
		if tickets == nil {
			tickets = make(map[string]*projectTicket)
			h.projects[ticket.project] = tickets
		}
		tickets[ticket.id] = ticket
		return
	}
	// The commit may have succeeded. Retire the ticket without dispatching.
	ticket.users = 0
	h.retireProjectLocked(ticket)
}

func (r *Runtime) acquireProject(ctx context.Context, project, tenant, incarnation string) (*projectTicket, error) {
	ctx, cancel := context.WithTimeout(ctx, min(r.limits.timeout(), admissionTimeout))
	defer cancel()
	var options *sql.TxOptions
	if r.hosted.singleAdmission {
		ticket, err := r.acquireHostedResources(ctx, project, tenant, incarnation, nil, nil)
		if !errors.Is(err, errHostedQueryIsolation) {
			return ticket, err
		}
		options = &sql.TxOptions{Isolation: sql.LevelReadCommitted}
	}
	tx, err := r.control.BeginTx(ctx, options)
	if err != nil {
		return nil, admissionError(ctx, err)
	}
	defer tx.Rollback()
	// The authority snapshot can precede a project ownership change. Validate
	// the tenant binding in the same transaction that installs the ticket.
	if _, _, err := scanPolicy(tx.QueryRowContext(ctx, policySQL+` AND t.id=$2 FOR SHARE OF t,p`, project, tenant)); err != nil {
		return nil, admissionError(ctx, err)
	}
	ticket, err := r.hosted.registerProject(ctx, tx, project, tenant, incarnation)
	if err != nil {
		return nil, admissionError(ctx, err)
	}
	err = tx.Commit()
	r.hosted.registeredProject(ticket, err == nil)
	if err != nil {
		return nil, admissionError(ctx, err)
	}
	return ticket, nil
}

func (r *Runtime) returnProject(ticket *projectTicket, reusable bool) bool {
	h := r.hosted
	h.mu.Lock()
	defer h.mu.Unlock()
	ticket.users--
	if !reusable {
		ticket.reuseUntil = time.Time{}
	}
	if ticket.users != 0 {
		return false
	}
	now := time.Now()
	if h.draining || !now.Before(ticket.reuseUntil) {
		h.retireProjectLocked(ticket)
		return true
	}
	ticket.idleUntil = earliest(ticket.reuseUntil, now.Add(hostedProjectIdleGrace-hostedReturnDelay))
	idleUntil := ticket.idleUntil
	ticket.idle = time.AfterFunc(time.Until(idleUntil), func() {
		h.mu.Lock()
		if ticket.idle == nil || ticket.idleUntil != idleUntil {
			h.mu.Unlock()
			return
		}
		h.retireProjectLocked(ticket)
		r.scheduleHostedReturnsLocked()
		h.mu.Unlock()
	})
	return false
}

func (h *hostedQueries) retireProjectLocked(ticket *projectTicket) {
	if ticket.idle != nil {
		ticket.idle.Stop()
		ticket.idle = nil
	}
	tickets := h.projects[ticket.project]
	delete(tickets, ticket.id)
	if len(tickets) == 0 {
		delete(h.projects, ticket.project)
	}
	h.returnedProjects[ticket.id] = ticket
}

func (r *Runtime) cleanupProject(ctx context.Context, ticket *projectTicket) error {
	h := r.hosted
	if err := h.finish(ctx, r.control, ticket.project, ticket.id); err != nil {
		return err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.acknowledgeProjectLocked(ticket)
	return nil
}

func (h *hostedQueries) acknowledgeProjectLocked(ticket *projectTicket) {
	if h.returnedProjects[ticket.id] != nil {
		delete(h.returnedProjects, ticket.id)
		h.projectCount--
	}
}
