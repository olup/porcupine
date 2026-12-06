package lake

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/olup/porcupine/internal/event"
)

const hostedCompactionDispatchSpread = time.Minute

type hostedGroupedCompactionClaim struct {
	nativeCleanupAttempt
	catalogID     string
	sweep         time.Time
	nativePending bool
	threshold     bool
}

type hostedCompactionScheduleResult struct {
	Project       string `json:"project"`
	State         string `json:"state"`
	Next          int64  `json:"next_attempt"`
	Sweep         int64  `json:"sweep_after"`
	RawSingleton  int64  `json:"raw_singleton_after"`
	NativePending bool   `json:"native_pending"`
}

// CompactHostedGroupsDue claims one bounded group of projects. It plans and
// prepares immutable inputs off the write locks. The executor revalidates the
// exact inputs under their coordinator sessions. Each pass schedules at most
// one native fallback, which uses the existing maintenance fence.
func (s *DuckLakeStore) CompactHostedGroupsDue(ctx context.Context, now time.Time, coordinator *PostgresProjectCoordinator, activity HostedCompactionActivity, nativeFallback func(context.Context, *ProjectWriteSession) (DuckLakeMaintenanceStats, error)) error {
	dispatched := time.Now()
	registry, ok := s.registry.(*postgresNativeRegistry)
	if coordinator == nil || nativeFallback == nil || s.SharedCatalog == nil || !ok {
		return ErrHostedProjectNotReady
	}
	parent := ctx
	ctx, cancel := context.WithTimeout(parent, hostedCompactionTimeout)
	defer cancel()
	if err := s.Mu.Lock(ctx); err != nil {
		return err
	}
	closed := s.closed
	s.Mu.Unlock()
	if closed {
		return errors.New("DuckLake is closed")
	}
	attempt, claims, err := registry.claimHostedCompactionGroup(ctx, now)
	if err != nil || len(claims) == 0 {
		return err
	}

	started := time.Now()
	results := make([]hostedCompactionOutcome, len(claims))
	native := make([]bool, len(claims))
	plans := make([]hostedCompactionPlan, 0, len(claims))
	members := make([]int, 0, len(claims))
	var groupBytes int64
	var groupFiles int
	closedUnit := false
	var inventories map[int]hostedCompactionInventory
	if !s.Config.Encrypted {
		inventories = registry.prefetchHostedCompaction(ctx, claims, now)
	}
	for i, claim := range claims {
		if claim.catalogID != SharedNativeCatalogID(registry.source, claim.ProjectID) {
			results[i].err = errors.New("shared analytical catalog identity changed")
			continue
		}
		sweep := !claim.sweep.After(now)
		if claim.nativePending {
			native[i] = true
			continue
		}
		if !s.Config.Encrypted {
			inventory, prefetched := inventories[i]
			unit, raw := inventory.unit, inventory.raw
			var err error
			if !prefetched {
				unit, raw, err = registry.planHostedCompaction(ctx, claim.catalogID, now, sweep)
			}
			if err != nil {
				if errors.Is(err, ErrDirectLiveUnsupported) {
					native[i] = true
				} else {
					results[i].err = err
				}
				continue
			}
			if len(unit.fileIDs) > 0 {
				// Closed periods have an independent, disk-backed execution budget.
				// Never prepare them alongside other project units.
				if closedUnit || (unit.isClosedEventCompaction() && len(plans) != 0) ||
					(!unit.isClosedEventCompaction() && (groupBytes+unit.bytes > hostedCompactionGroupBytes || groupFiles+len(unit.fileIDs) > hostedCompactionGroupFiles)) {
					results[i].stats.More = true
					continue
				}
				members = append(members, i)
				key := ProjectWriteKey{SourceID: registry.source, ProjectID: claim.ProjectID}
				plans = append(plans, hostedCompactionPlan{key: key, units: []hostedCompactionUnit{unit}})
				closedUnit = unit.isClosedEventCompaction()
				groupBytes += unit.bytes
				groupFiles += len(unit.fileIDs)
				continue
			}
			results[i].raw = raw
			if prefetched {
				native[i] = inventory.native.Bool
				continue
			}
		}
		if sweep || claim.threshold || s.Config.Encrypted {
			native[i], results[i].err = registry.hostedCompactionNeedsNative(ctx, claim.catalogID, s.Config.Encrypted)
			if errors.Is(results[i].err, ErrDirectLiveUnsupported) {
				native[i], results[i].err = true, nil
			}
		}
	}
	ranFallback := false
	runFallback := func(i int) {
		ranFallback = true
		key := ProjectWriteKey{SourceID: registry.source, ProjectID: claims[i].ProjectID}
		result := &results[i]
		result.stats, result.err = runHostedCompaction(ctx, coordinator, key, nativeFallback)
		native[i] = result.err != nil || result.stats.More
	}
	// Honor the least recently attempted project when a known fallback
	// reaches the front. It can otherwise wait indefinitely behind groups
	// whose preparations consume the pass budget.
	if first := slices.Index(native, true); first >= 0 && (len(members) == 0 || first < members[0]) {
		runFallback(first)
	}
	if closedUnit {
		// Release all other claims before the long isolated preparation.
		// Keep their computed deadlines and native fallback decisions.
		member := members[0]
		finished := make([]hostedCompactionScheduleResult, 0, len(claims)-1)
		for i, claim := range claims {
			if i == member {
				continue
			}
			result, record := scheduleHostedCompactionResult(ctx, now, claim, results[i], native[i])
			err = errors.Join(err, result.err)
			finished = append(finished, record)
		}
		if len(finished) > 0 {
			if err := registry.finishHostedCompactionGroup(ctx, attempt, now, finished); err != nil {
				return err
			}
		}
		if err := registry.extendClosedCompactionClaim(ctx, claims[member]); err != nil {
			return err
		}
		// Planning is still bounded at 30 seconds; the selected unit gets
		// its own preparation and transfer deadline, with lease coverage.
		// The outer parent retains worker-incarnation cancellation.
		cancel()
		outcome := s.compactHostedGroup(parent, coordinator, activity, plans)[0]
		if errors.Is(outcome.err, ErrDirectLiveUnsupported) && !errors.Is(outcome.err, errDirectCompactionInputBudget) {
			native[member], outcome.err = true, nil
		}
		outcome, record, finishedAt := scheduleClosedCompactionResult(parent, now, time.Since(dispatched), claims[member], outcome, native[member])
		bounded, stop := context.WithTimeout(context.WithoutCancel(parent), 2*time.Second)
		defer stop()
		return errors.Join(err, outcome.err, registry.finishHostedCompactionGroup(bounded, attempt, finishedAt, []hostedCompactionScheduleResult{record}))
	}
	if len(plans) > 0 {
		for i, item := range s.compactHostedGroup(ctx, coordinator, activity, plans) {
			member := members[i]
			results[member] = item
			if errors.Is(item.err, ErrDirectLiveUnsupported) {
				native[member], results[member].err = true, nil
			}
		}
	}

	finished := make([]hostedCompactionScheduleResult, len(claims))
	for i, claim := range claims {
		if native[i] && !ranFallback && ctx.Err() == nil && time.Since(started) < hostedCompactionBudget {
			runFallback(i)
		}
		var result hostedCompactionOutcome
		result, finished[i] = scheduleHostedCompactionResult(ctx, now, claim, results[i], native[i])
		err = errors.Join(err, result.err)
	}
	record, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer stop()
	return errors.Join(err, registry.finishHostedCompactionGroup(record, attempt, now, finished))
}

// Closed preparation may outlast the retry interval. Use elapsed monotonic
// time to preserve the caller's scheduling clock while basing retries and
// pending live-write deadlines on completion rather than dispatch.
func scheduleClosedCompactionResult(ctx context.Context, dispatched time.Time, elapsed time.Duration, claim hostedGroupedCompactionClaim, result hostedCompactionOutcome, native bool) (hostedCompactionOutcome, hostedCompactionScheduleResult, time.Time) {
	finished := dispatched.Add(elapsed)
	result, record := scheduleHostedCompactionResult(ctx, finished, claim, result, native)
	return result, record, finished
}

func scheduleHostedCompactionResult(ctx context.Context, now time.Time, claim hostedGroupedCompactionClaim, result hostedCompactionOutcome, native bool) (hostedCompactionOutcome, hostedCompactionScheduleResult) {
	sweep, next, state := claim.sweep, claim.sweep, "ok"
	switch {
	case errors.Is(result.err, ErrProjectWriteBusy):
		state, next, result.err = "waiting", now.Add(hostedCompactionRetry), nil
	case ctx.Err() != nil:
		state, next, result.err = "interrupted", now.Add(hostedCompactionRetry), errors.Join(result.err, ctx.Err())
	case result.err != nil:
		state, next = "failed", now.Add(hostedCompactionRetry)
	case native || result.stats.More || result.stats.FilesProcessed > 0:
		next = now
	default:
		if !sweep.After(now) {
			sweep = nextHostedCompactionSweep(now, claim.ProjectID)
		}
		next = sweep
		if !result.raw.pair.IsZero() && result.raw.pair.Before(next) {
			next = result.raw.pair
		}
	}
	var singleton int64
	if !result.raw.singleton.IsZero() {
		singleton = result.raw.singleton.UnixMilli()
	}
	return result, hostedCompactionScheduleResult{
		Project: claim.ProjectID, State: state, Next: next.UnixMilli(),
		Sweep: sweep.UnixMilli(), RawSingleton: singleton, NativePending: native,
	}
}

func nextHostedCompactionSweep(at time.Time, project string) time.Time {
	hash := sha256.Sum256([]byte(project))
	offset := binary.BigEndian.Uint64(hash[:8]) % uint64(hostedCompactionSweep)
	next := at.Truncate(hostedCompactionSweep).Add(time.Duration(offset))
	if !next.After(at) {
		next = next.Add(hostedCompactionSweep)
	}
	return next
}

func (r *postgresNativeRegistry) claimHostedCompactionGroup(ctx context.Context, at time.Time) (string, []hostedGroupedCompactionClaim, error) {
	ctx, cancel := r.metadataContext(ctx)
	defer cancel()
	id := event.NewID()
	// Consume the entire implicit transaction response before dispatching. A
	// lost response can leave the claim in place until its lease expires.
	rows, err := r.db.QueryContext(ctx, `
WITH source AS MATERIALIZED (
 SELECT 1 FROM pc_native_sources WHERE source_id=$1 AND fingerprint=$2
), candidates AS MATERIALIZED (
 SELECT p.source_id,p.project_id,c.catalog_id,p.last_attempt,p.pending_files >= $7 OR p.pending_weight >= $8 AS threshold
 FROM pc_native_compaction p
 JOIN pc_native_projects c USING(source_id,project_id)
 WHERE p.source_id=$1 AND p.next_attempt<=$3 AND c.ready=1 AND c.deleted=0
   AND EXISTS(SELECT 1 FROM source)
 ORDER BY p.last_attempt,p.project_id
 FOR UPDATE OF p SKIP LOCKED LIMIT $6
), claimed AS (
 UPDATE pc_native_compaction p SET attempt_id=$4,last_attempt=$3,next_attempt=$5,state='running',
   pending_files=0,pending_weight=0
 FROM candidates c WHERE p.source_id=c.source_id AND p.project_id=c.project_id
 RETURNING p.project_id,c.catalog_id,p.sweep_after,p.native_pending,c.last_attempt,c.threshold
)
SELECT EXISTS(SELECT 1 FROM source),c.project_id,c.catalog_id,c.sweep_after,c.native_pending,c.threshold
FROM (SELECT 1) v LEFT JOIN claimed c ON true ORDER BY c.last_attempt,c.project_id`,
		pgx.QueryExecModeExec, r.source, r.fingerprint, at.UnixMilli(), id, at.Add(hostedCompactionClaimTTL).UnixMilli(), hostedCompactionGroupProjects,
		hostedCompactionTierOneFiles, hostedCompactionGroupBytes)
	if err != nil {
		return "", nil, err
	}
	defer rows.Close()
	var claims []hostedGroupedCompactionClaim
	for rows.Next() {
		var valid bool
		var project, catalog sql.NullString
		var sweep sql.NullInt64
		var native, threshold sql.NullBool
		if err := rows.Scan(&valid, &project, &catalog, &sweep, &native, &threshold); err != nil {
			return "", nil, err
		}
		if !valid {
			return "", nil, errors.New("DuckLake source unavailable")
		}
		if project.Valid {
			claims = append(claims, hostedGroupedCompactionClaim{
				nativeCleanupAttempt: nativeCleanupAttempt{ProjectID: project.String, ID: id},
				catalogID:            catalog.String,
				sweep:                time.UnixMilli(sweep.Int64), nativePending: native.Bool, threshold: threshold.Bool,
			})
		}
	}
	if err := rows.Err(); err != nil {
		return "", nil, err
	}
	return id, claims, nil
}

func (r *postgresNativeRegistry) finishHostedCompactionGroup(ctx context.Context, attempt string, now time.Time, finished []hostedCompactionScheduleResult) error {
	ctx, cancel := r.metadataContext(ctx)
	defer cancel()
	encoded, err := json.Marshal(finished)
	if err != nil {
		return err
	}
	// Live groups can increment several of these rows in one catalog
	// transaction. Finish locks the same rows in project ID order.
	_, err = r.db.ExecContext(ctx, finishHostedCompactionGroupSQL,
		pgx.QueryExecModeExec, r.source, attempt, string(encoded), now.UnixMilli(), hostedCompactionTierOneFiles,
		hostedCompactionGroupBytes, hostedCompactionDispatchSpread.Milliseconds(), hostedCompactionTierOneAge.Milliseconds())
	return err
}

const finishHostedCompactionGroupSQL = `
WITH results AS (
 SELECT * FROM jsonb_to_recordset($3::jsonb) AS f(
   project text,state text,next_attempt bigint,sweep_after bigint,raw_singleton_after bigint,native_pending boolean)
), locked AS MATERIALIZED (
 SELECT f.* FROM results f JOIN pc_native_compaction p ON p.project_id=f.project
 WHERE p.source_id=$1 AND p.attempt_id=$2 AND p.state='running'
 ORDER BY p.project_id COLLATE "C" FOR UPDATE OF p
)
UPDATE pc_native_compaction p SET state=f.state,sweep_after=f.sweep_after,native_pending=f.native_pending,
 raw_singleton_after=f.raw_singleton_after,
 next_attempt=CASE WHEN f.state='ok' AND p.pending_files>0
   THEN least(f.next_attempt, CASE
     WHEN p.pending_files >= $5 OR p.pending_weight >= $6 THEN
       $4::bigint + mod(abs(hashtext(p.project_id)::bigint),$7::bigint)
     WHEN f.raw_singleton_after>0 THEN greatest(f.raw_singleton_after,$4::bigint+$7::bigint)
     ELSE $4::bigint+$8::bigint END)
   ELSE f.next_attempt END
FROM locked f
WHERE p.source_id=$1 AND p.attempt_id=$2 AND p.project_id=f.project AND p.state='running'`

// Extend only the selected running claim. The attempt ID stops a paused
// runner from reclaiming work already reassigned to another worker.
func (r *postgresNativeRegistry) extendClosedCompactionClaim(ctx context.Context, claim hostedGroupedCompactionClaim) error {
	ctx, cancel := r.metadataContext(ctx)
	defer cancel()
	result, err := r.db.ExecContext(ctx, `UPDATE pc_native_compaction
SET next_attempt=greatest(next_attempt, (extract(epoch FROM clock_timestamp())*1000)::bigint+$4)
WHERE source_id=$1 AND project_id=$2 AND attempt_id=$3 AND state='running'`,
		r.source, claim.ProjectID, claim.ID, (directClosedCompactionTimeout + 30*time.Second).Milliseconds())
	return directUploadRowCount(result, err, 1)
}
