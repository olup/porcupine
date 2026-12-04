package lake

import (
	"context"
	"database/sql"
	"regexp"
	"strconv"
	"strings"
)

// These are the CTE names in the live snapshot, file registration and UUID
// index statements. Local aliases and schema-qualified tables stay unchanged.
var directLiveMutationSQLNames = regexp.MustCompile(`\$[0-9]+|\b(latest|claimed|changed|position|pruned|indexed|receipt|uploads|stats|updated|inserted|files|deltas|grown|initialized|registered|partitioned|file_stats)\b`)

func (s *DuckLakeStore) writeDirectLiveGroupAppends(ctx context.Context, tx *sql.Tx, ready []*directPreparedLive,
	groupAuthorized bool, stats *DirectLiveCycleStats) (map[*directPreparedLive]bool, error) {
	if !groupAuthorized || len(ready) < 2 {
		return nil, nil
	}
	var candidates []*directPreparedLive
	for _, p := range ready {
		if p.outcome.Err == nil && p.ctx.Err() == nil && p.duplicateFingerprint == "" &&
			p.catalog.preparedLiveStats != nil && len(p.deletes) == 0 {
			candidates = append(candidates, p)
		}
	}
	if len(candidates) < 2 {
		return nil, nil
	}

	// All mutations use distinct project schemas and UUID/intent scopes.
	// PostgreSQL executes one statement. The caller rolls back and splits the
	// group on an exceptional write failure before reporting any fresh proof.
	ctes := make([]string, 0, len(candidates))
	results := make([]string, 0, len(candidates))
	counts := make([]int, 0, len(candidates))
	var args []any
	for _, p := range candidates {
		mutation, count, err := prepareDirectLiveFileMutation(p)
		if err != nil {
			return nil, err
		}
		if _, err := s.directUploadRegistry(p.member.Batch.Scope, p.fence); err != nil {
			return nil, err
		}
		if s.queryMirror != nil {
			p.captureQueryDelta(mutation, count)
		}
		query := directLiveMutationSQL(p, p.catalog.snapshot.id+1, &mutation, "clock_timestamp()")
		suffix := "_" + strconv.Itoa(len(ctes))
		offset := len(args)
		rename := func(token string) string {
			if token[0] == '$' {
				arg, _ := strconv.Atoi(token[1:])
				return "$" + strconv.Itoa(arg+offset)
			}
			return token + suffix
		}
		ctes = append(ctes, directLiveMutationSQLNames.ReplaceAllStringFunc(query.ctes, rename))
		results = append(results, directLiveMutationSQLNames.ReplaceAllStringFunc(query.result, rename))
		counts = append(counts, int(count))
		args = append(args, query.args...)
	}
	rowResults := make([]directLiveMutationResult, len(candidates))
	dest := make([]any, 0, len(candidates)*4)
	for i := range rowResults {
		r := &rowResults[i]
		dest = append(dest, &r.scopeID, &r.uploaded, &r.snapshotClaimed, &r.snapshotTime)
	}
	stats.AttemptedPGStatements++
	if err := tx.QueryRowContext(ctx, "WITH "+strings.Join(ctes, ",")+" SELECT "+strings.Join(results, ","),
		directCatalogArgs(args)...).Scan(dest...); err != nil {
		return nil, directSnapshotWriteError(err)
	}
	batched := make(map[*directPreparedLive]bool, len(candidates))
	for i, p := range candidates {
		if err := rowResults[i].validate(counts[i]); err != nil {
			return nil, err
		}
		if err := context.Cause(p.ctx); err != nil {
			return nil, err
		}
		if s.queryMirror != nil && rowResults[i].snapshotTime.Valid {
			p.queryDelta.to.time = rowResults[i].snapshotTime.Time.UTC()
		}
		batched[p] = true
	}
	return batched, nil
}
