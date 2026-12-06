package porcupine

import (
	"context"
	"time"

	eventapi "github.com/olup/porcupine/internal/event"
	lakeapi "github.com/olup/porcupine/internal/lake"
)

// Prefetch membership is independent of request authority and is sampled
// only by the background reader. Convert PostgreSQL's remaining lease to a
// conservative local deadline, avoiding dependence on synchronized clocks.
func (s *Service) queryWorkerMembership(ctx context.Context) ([]lakeapi.QueryWorkerLease, error) {
	sent := time.Now()
	rows, err := s.control.QueryContext(ctx, `
SELECT incarnation_id,floor(EXTRACT(EPOCH FROM (expires_at-statement_timestamp()))*1000)::bigint
FROM hosted_worker_incarnations
WHERE expires_at>statement_timestamp() AND 'query'=ANY(string_to_array(roles,','))`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var workers []lakeapi.QueryWorkerLease
	for rows.Next() {
		var w lakeapi.QueryWorkerLease
		var remaining int64
		if err := rows.Scan(&w.Incarnation, &remaining); err != nil {
			return nil, err
		}
		w.Expires = sent.Add(time.Duration(remaining) * time.Millisecond)
		workers = append(workers, w)
	}
	return workers, rows.Err()
}

func (s *Service) runQueryPrefetchIfIdle(ctx context.Context, scope lakeapi.HostedProjectScope, run func(context.Context)) {
	if len(s.captureSlots) > 0 || s.JobsShouldPause() {
		return
	}
	ctx, release, ok := s.queries.TryPrefetch(ctx)
	if !ok {
		return
	}
	defer release()
	// A capture may have acquired its admission slot in between the
	// first check and publishing the speculative cancellation context.
	if len(s.captureSlots) > 0 {
		return
	}
	h := s.hosted
	ctx, cancel := context.WithCancel(ctx)
	finish := h.incarnation.cancelOnLoss(cancel)
	defer finish()
	ticket := eventapi.NewID()
	// Even a speculative read participates in the project's deletion fence.
	// Retain the acknowledgement on a failed registration response, which
	// may have committed the ticket before returning an error.
	defer h.flusher.finishProjectActivity(ctx, scope.Key.ProjectID, ticket)
	if err := h.flusher.beginNativeActivity(ctx, scope.Key, ticket); err != nil {
		return
	}
	if ctx.Err() == nil {
		run(ctx)
	}
}
