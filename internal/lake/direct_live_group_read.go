package lake

import (
	"context"
	"strconv"
	"strings"
	"time"
)

const (
	directLiveGroupedReadMaxProjects = 16
	directLiveGroupedReadMaxInputs   = 16_384
	directLiveGroupedReadTimeout     = 250 * time.Millisecond
)

type directLiveBookkeepingPrefetch struct {
	row      directLiveBookkeepingRow
	at       time.Time
	duration time.Duration
}

// Each nested SELECT keeps its own schema and scope arguments. All reads use
// one PostgreSQL snapshot. A failed statement leaves preparation to each member
// so an unavailable or legacy catalog cannot fail another project's read.
func (s *DuckLakeStore) prefetchDirectLiveBookkeeping(ctx context.Context, prepared []*directPreparedLive, deadline time.Time,
	groupAuthorize bool, stats *DirectLiveCycleStats) {
	if len(prepared) < 2 || len(prepared) > directLiveGroupedReadMaxProjects {
		return
	}
	var members []*directPreparedLive
	var catalogs []*directCatalog
	remainingInputs := directLiveGroupedReadMaxInputs
	for _, p := range prepared {
		member, batch := p.member, p.member.Batch
		if p.outcome.Err != nil || p.ctx.Err() != nil || member.Checkpoint.Sequence <= 0 ||
			member.Stager == nil || member.Authorize == nil && !groupAuthorize ||
			batch.ID == "" || len(batch.ID) > 200 || len(batch.Inputs) == 0 || len(batch.Inputs) > remainingInputs ||
			!member.Reservation.matches(p.fence, batch.ID, len(batch.Inputs)) {
			continue
		}
		if !directLiveGroupReadInputs(batch.Inputs) {
			continue
		}
		catalog, err := newDirectCatalog(s, batch.Scope, nil)
		if err != nil {
			continue
		}
		members = append(members, p)
		catalogs = append(catalogs, catalog)
		remainingInputs -= len(batch.Inputs)
	}
	if len(members) < 2 {
		return
	}

	at := s.liveCommitTime()
	queries := make([]string, len(members))
	var args []any
	for i, p := range members {
		catalog := catalogs[i]
		queries[i] = "SELECT " + strconv.Itoa(i) + ",project.* FROM (" +
			directLiveBookkeepingWithCatalog(catalog, len(args)) + ") project"
		args = append(args, directLiveBookkeepingArgs(p.member.Batch, p.member.Checkpoint, at, catalog)...)
	}
	query := strings.Join(queries, " UNION ALL ")

	started := time.Now()
	// Reserve most of a short cycle for independent reads and staging.
	timeout := min(directLiveGroupedReadTimeout, deadline.Sub(started)/8)
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if ctx.Err() != nil {
		return
	}
	stats.AttemptedPGStatements++
	rows, err := s.SharedCatalog.QueryContext(ctx, query, directCatalogArgs(args)...)
	if err != nil {
		return
	}
	defer rows.Close()
	results := make([]*directLiveBookkeepingPrefetch, len(members))
	for rows.Next() {
		var ordinal int
		result := &directLiveBookkeepingPrefetch{at: at}
		if err := rows.Scan(append([]any{&ordinal}, result.row.fields(true)...)...); err != nil {
			return
		}
		if ordinal < 0 || ordinal >= len(results) || results[ordinal] != nil {
			return
		}
		results[ordinal] = result
	}
	if rows.Err() != nil {
		return
	}
	elapsed := time.Since(started)
	for i, result := range results {
		if result != nil {
			result.duration = elapsed
			members[i].prefetch = result
		}
	}
}

func directLiveGroupReadInputs(inputs []LiveCommitInput) bool {
	for _, input := range inputs {
		if input.Identity != nil || !validLiveEventUUID(input.Event.UUID) {
			return false
		}
	}
	return true
}
