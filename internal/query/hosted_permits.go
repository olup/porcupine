package query

import (
	"time"

	"github.com/olup/porcupine/internal/event"
)

const (
	hostedPermitReuseWindow = 12 * time.Second
	hostedPermitIdleGrace   = 4 * time.Second
)

type idlePermit struct {
	permit  *permit
	timer   *time.Timer
	expires time.Time
}

func (h *hostedQueries) takeIdle(project, tenant string, limits InteractiveQueryConfig) *permit {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.draining {
		return nil
	}
	now := time.Now()
	for id, idle := range h.idle {
		p := idle.permit
		if p.tenant == tenant && p.limits == limits && now.Before(idle.expires) {
			delete(h.idle, id)
			idle.timer.Stop()
			claimed := *p
			claimed.scope = event.NewID()
			claimed.project, claimed.ticket, claimed.retiredTicket = project, nil, nil
			return &claimed
		}
	}
	return nil
}

// A lease has one slot. Only an actual return can make it available again.
// Project lifetime tickets are tracked independently.
func (r *Runtime) keepIdle(p *permit) bool {
	h := r.hosted
	h.mu.Lock()
	defer h.mu.Unlock()
	now := time.Now()
	if h.draining || !now.Before(p.reuseUntil) {
		return false
	}
	idle := &idlePermit{permit: p, expires: earliest(p.reuseUntil, now.Add(hostedPermitIdleGrace-hostedReturnDelay))}
	idle.timer = time.AfterFunc(time.Until(idle.expires), func() {
		h.mu.Lock()
		if h.idle[p.id] != idle {
			h.mu.Unlock()
			return
		}
		h.retireIdleLocked(idle)
		r.scheduleHostedReturnsLocked()
		h.mu.Unlock()
	})
	h.idle[p.id] = idle
	return true
}

func earliest(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

// A miss can reclaim this worker's idle slots before competing for capacity.
// The caller deletes these same tokens in its tenant-locked grant transaction.
func (h *hostedQueries) retireIdle(tenant string, limits InteractiveQueryConfig, reusable bool) []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	now := time.Now()
	for _, idle := range h.idle {
		if idle.permit.tenant == tenant && (!reusable || idle.permit.limits != limits || !now.Before(idle.expires)) {
			h.retireIdleLocked(idle)
		}
	}
	var ids []string
	for id, p := range h.returned {
		if p.tenantLease && p.tenant == tenant {
			ids = append(ids, id)
		}
	}
	return ids
}

func (h *hostedQueries) drainIdle() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.draining = true
	if h.returnTimer != nil {
		h.returnTimer.Stop()
	}
	for _, idle := range h.idle {
		h.retireIdleLocked(idle)
	}
	for _, tickets := range h.projects {
		for _, ticket := range tickets {
			if ticket.users == 0 {
				h.retireProjectLocked(ticket)
			}
		}
	}
}

func (h *hostedQueries) retireIdleLocked(idle *idlePermit) {
	p := idle.permit
	idle.timer.Stop()
	delete(h.idle, p.id)
	h.noteReturnLocked(p)
}
