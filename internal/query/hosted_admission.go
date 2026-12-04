package query

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/olup/porcupine/internal/apierr"
)

var errHostedQueryIsolation = errors.New("shared query admission requires read committed isolation")

func (r *Runtime) acquireHostedResources(ctx context.Context, project, tenant, incarnation string, p *permit, ticket *projectTicket) (*projectTicket, error) {
	h := r.hosted
	var permitID, ticketID string
	var retired []string
	if p != nil {
		if err := h.reservePermit(); err != nil {
			return nil, err
		}
		permitID = p.id
		retired = h.retireIdle(tenant, p.limits, true)
		if len(retired) != 0 {
			defer r.scheduleHostedReturns()
		}
	}
	var newTicket *projectTicket
	if ticket == nil {
		var err error
		newTicket, err = h.reserveProject(project, tenant, incarnation)
		if err != nil {
			if p != nil {
				h.discardUncommittedPermit()
			}
			return nil, err
		}
		ticketID = newTicket.id
	}

	var admission string
	var granted InteractiveQueryConfig
	err := r.control.QueryRowContext(ctx, `SELECT admission,max_concurrent,timeout_ms,max_rows,max_result_bytes
FROM admit_hosted_query($1,$2,$3,$4,$5,$6,$7::integer,$8::text[],$9::bigint)`, pgx.QueryExecModeExec,
		project, tenant, permitID, ticketID, r.worker, incarnation, r.limits.MaxConcurrent, retired, permitLifetime.Milliseconds()).
		Scan(&admission, &granted.MaxConcurrent, &granted.TimeoutMS, &granted.MaxRows, &granted.MaxResultBytes)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "PCQ01" {
		err = errHostedQueryIsolation
	}
	if err == nil && (admission == "granted" || admission == "full") && len(retired) != 0 {
		h.mu.Lock()
		for _, id := range retired {
			delete(h.returned, id)
		}
		h.mu.Unlock()
	}
	if err == nil && admission == "granted" {
		if newTicket != nil {
			ticket = newTicket
			h.registeredProject(ticket, true)
		}
		if p != nil {
			p.limits, p.ticket = r.limits.Effective(granted), ticket
		}
		return ticket, nil
	}

	if err == nil || errors.Is(err, errHostedQueryIsolation) || (pgErr != nil && pgErr.Code == "PCQ02") {
		if p != nil {
			h.discardUncommittedPermit()
		}
		if newTicket != nil {
			h.discardUncommittedProject()
		}
	} else {
		// Treat an uncertain reply as a potential commit, without dispatching.
		if p != nil {
			h.noteReturn(p)
		}
		if newTicket != nil {
			h.registeredProject(newTicket, false)
		}
		r.scheduleHostedReturns()
	}
	if errors.Is(err, errHostedQueryIsolation) {
		return nil, err
	}
	if err != nil {
		return nil, admissionError(ctx, err)
	}
	switch admission {
	case "fenced":
		err = apierr.New(404, "project not found")
	case "full":
		err = errTenantFull
	default:
		err = apierr.New(503, "shared query admission unavailable")
	}
	return nil, err
}
