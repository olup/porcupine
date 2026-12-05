package porcupine

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"strconv"
	"time"

	duckdb "github.com/duckdb/duckdb-go/v2"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	eventapi "github.com/olup/porcupine/internal/event"
	lakeapi "github.com/olup/porcupine/internal/lake"
	"github.com/olup/porcupine/internal/observability"
)

type hostedMaintenance struct {
	stop context.CancelFunc
	done chan struct{}
}

const hostedCompactionSpacing = 8 * time.Second

func (h *hostedRuntime) wakeMaintenance() {
	select {
	case h.maintenanceWake <- struct{}{}:
	default:
	}
}

// Notifications advance a timer for due work. Cleanup keeps its existing
// cadence while bounded compaction groups can drain between live trains.
func (s *Service) startHostedMaintenance(wakeSpacing, idleSpacing time.Duration) *hostedMaintenance {
	h := s.hosted
	wakeSpacing = max(wakeSpacing, 5*time.Second)
	idleSpacing = max(idleSpacing, wakeSpacing)
	compactionSpacing := max(hostedCompactionSpacing, h.native.Config.MaintenanceInterval)
	ctx, stop := context.WithCancel(context.Background())
	worker := &hostedMaintenance{stop: stop, done: make(chan struct{})}
	go func() {
		defer close(worker.done)
		wake := make(chan struct{}, 1)
		listenerDone := make(chan struct{})
		go func() {
			defer close(listenerDone)
			h.native.WatchHostedMaintenance(ctx, wake)
		}()
		defer func() { <-listenerDone }()
		initialDelay := min(idleSpacing, compactionSpacing)
		timer := time.NewTimer(initialDelay)
		defer timer.Stop()
		var retiredTimer *time.Timer
		var retiredWake <-chan time.Time
		if h.recoveryFloor != nil && !h.native.Config.DisableCleanup {
			retiredTimer = time.NewTimer(idleSpacing)
			retiredWake = retiredTimer.C
			defer retiredTimer.Stop()
		}
		nextProbe := time.Now().Add(initialDelay)
		probeAfter := nextProbe
		nextCompaction := time.Now().Add(compactionSpacing)
		var nextCleanup time.Time
		for {
			reason := "idle"
			select {
			case <-ctx.Done():
				return
			case <-wake:
				reason = "registry"
				if probeAfter.Before(nextProbe) {
					nextProbe = probeAfter
				}
			case <-h.maintenanceWake:
				if probeAfter.Before(nextProbe) {
					nextProbe = probeAfter
				}
				reason = "capture"
			case <-timer.C:
			case <-retiredWake:
				retiredTimer.Reset(s.runHostedRetiredUploadCleanup(ctx, idleSpacing))
				continue
			}
			wall := time.Now()
			now := s.clock()
			if !wall.Before(nextProbe) {
				probeAfter = wall.Add(compactionSpacing)
				if s.metrics != nil {
					s.metrics.Add("porcupine_hosted_maintenance_probes_total", 1, observability.Label{Name: "reason", Value: reason})
				}
				compaction, cleanup, err := h.native.HostedMaintenanceDeadlines(ctx)
				nextProbe = wall.Add(idleSpacing)
				switch {
				case err != nil:
					if ctx.Err() == nil {
						slog.Warn("hosted maintenance schedule deferred", "error_code", hostedMaintenanceErrorCode(err))
					}
				default:
					if !compaction.IsZero() {
						if !now.Before(compaction) && !wall.Before(nextCompaction) {
							if h.liveFlushes.Load() == 0 {
								s.runHostedCompaction(ctx, now)
								nextCompaction = probeAfter
							} else {
								nextCompaction = probeAfter
							}
						}
						nextProbe = earlierHostedProbe(nextProbe, maxTime(wall.Add(compaction.Sub(now)), nextCompaction))
					}
					if !cleanup.IsZero() {
						if !now.Before(cleanup) && !wall.Before(nextCleanup) {
							if err := h.native.CleanupHostedDue(ctx, now, h.flusher.coordinator, s.cleanupHostedHistory); err != nil && ctx.Err() == nil {
								slog.Warn("hosted history cleanup deferred", "error_code", hostedMaintenanceErrorCode(err))
							}
							nextCleanup = wall.Add(wakeSpacing)
						}
						nextProbe = earlierHostedProbe(nextProbe, maxTime(wall.Add(cleanup.Sub(now)), nextCleanup))
					}
					nextProbe = maxTime(nextProbe, probeAfter)
				}
			}
			timer.Reset(time.Until(nextProbe))
		}
	}()
	return worker
}

func (s *Service) runHostedRetiredUploadCleanup(ctx context.Context, spacing time.Duration) time.Duration {
	h := s.hosted
	now := s.clock()
	floor, err := h.recoveryFloor(ctx)
	var more bool
	if err == nil {
		more, err = h.native.CleanupHostedRetiredDirectUploads(ctx, now, floor)
	}
	if err == nil && !more || errors.Is(err, lakeapi.ErrHostedCleanupGuard) {
		return max(spacing, time.Minute)
	}
	if err != nil && ctx.Err() == nil {
		slog.Warn("hosted direct upload cleanup deferred", "error_code", hostedMaintenanceErrorCode(err))
	}
	return spacing
}

func earlierHostedProbe(current, candidate time.Time) time.Time {
	if candidate.Before(current) {
		return candidate
	}
	return current
}

func maxTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return b
	}
	return a
}

func (s *Service) runHostedCompaction(ctx context.Context, now time.Time) {
	h := s.hosted
	write, cancel := h.flusher.incarnation.writeContext(ctx)
	defer cancel()
	stats, err := h.native.CompactHostedGroups(write, now, h.flusher.coordinator, s.beginHostedCompactionActivity, s.compactHostedProject)
	if s.metrics != nil {
		s.metrics.Add("porcupine_hosted_compaction_input_files_total", uint64(stats.FilesProcessed))
		s.metrics.Add("porcupine_hosted_compaction_output_files_total", uint64(stats.FilesCreated))
	}
	if err != nil && ctx.Err() == nil {
		slog.Warn("hosted project compaction deferred", "error_code", hostedMaintenanceErrorCode(err))
	}
}

func (s *Service) beginHostedCompactionActivity(ctx context.Context, keys []lakeapi.ProjectWriteKey) (finish func() error, results []error) {
	f := s.hosted.flusher
	projects, tickets := make([]string, len(keys)), make([]string, len(keys))
	results = make([]error, len(keys))
	fail := func(err error) []error {
		for i := range results {
			results[i] = err
		}
		return results
	}
	incarnation, err := f.incarnation.current()
	if err != nil {
		return nil, fail(err)
	}
	for i, key := range keys {
		projects[i], tickets[i] = key.ProjectID, eventapi.NewID()
	}
	db := f.publisher.control
	// A lost registration response can still leave committed tickets.
	finish = func() error {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), hostedActivityControlTimeout)
		defer cancel()
		_, err := db.ExecContext(cleanup, `DELETE FROM hosted_project_activity a
USING unnest($1::text[],$2::text[]) r(project_id,activity_id)
WHERE a.project_id=r.project_id AND a.activity_id=r.activity_id`, pgx.QueryExecModeExec, projects, tickets)
		if err != nil {
			for i, project := range projects {
				f.returnedActivities.Store(returnedHostedProjectActivity{project: project, ticket: tickets[i]}, struct{}{})
			}
		}
		return err
	}
	bounded, cancel := context.WithTimeout(ctx, hostedActivityControlTimeout)
	defer cancel()
	onQueryError := func(err error) []error {
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "PCA01" {
			return fail(err)
		}
		// The default isolation may be stronger than the activity operation's
		// required read-committed snapshot for checking deletion fences.
		for i, project := range projects {
			results[i] = f.incarnation.beginActivityTx(bounded, db, project, tickets[i], &sql.TxOptions{Isolation: sql.LevelReadCommitted})
		}
		return results
	}
	rows, err := db.QueryContext(bounded, `SELECT input_order,registered,lease_valid
FROM register_hosted_direct_activity($1::text[],$2::text[],$3,$4)`,
		pgx.QueryExecModeExec, projects, tickets, incarnation, keys[0].SourceID)
	if err != nil {
		return finish, onQueryError(err)
	}
	defer rows.Close()
	for i := range results {
		results[i] = lakeapi.ErrProjectWriteBusy
	}
	for rows.Next() {
		var order int
		var registered, current bool
		if err := rows.Scan(&order, &registered, &current); err != nil {
			return finish, fail(err)
		}
		if order < 1 || order > len(results) {
			return finish, fail(errors.New("invalid compaction activity member"))
		}
		switch {
		case !current:
			results[order-1] = errHostedIncarnationLost
		case registered:
			results[order-1] = nil
		}
	}
	if err := rows.Err(); err != nil {
		return finish, onQueryError(err)
	}
	return finish, results
}

func (s *Service) compactHostedProject(ctx context.Context, session *lakeapi.ProjectWriteSession) (stats lakeapi.DuckLakeMaintenanceStats, err error) {
	h := s.hosted
	err = h.flusher.runActiveHostedProject(ctx, session, session.Fence("").Key.ProjectID, func(ctx context.Context) error {
		stats, err = h.native.MaintainHostedProject(ctx, session)
		return err
	})
	if errors.Is(err, errHostedProjectFenced) {
		err = nil
	}
	return stats, err
}

// cleanupHostedHistory reads the operator's recovery floor for every pass. A
// missing, unreadable or future floor deletes nothing.
func (s *Service) cleanupHostedHistory(ctx context.Context, session *lakeapi.ProjectWriteSession, now time.Time) (stats lakeapi.HostedCleanupStats, err error) {
	h := s.hosted
	if h.recoveryFloor == nil {
		return stats, lakeapi.ErrHostedCleanupGuard
	}
	floor, err := h.recoveryFloor(ctx)
	if err != nil {
		return stats, errors.Join(lakeapi.ErrHostedCleanupGuard, err)
	}
	err = h.flusher.runActiveHostedProject(ctx, session, session.Fence("").Key.ProjectID, func(ctx context.Context) error {
		stats, err = h.native.CleanupHostedProject(ctx, session, now, floor)
		return err
	})
	if errors.Is(err, errHostedProjectFenced) {
		err = nil
	}
	return stats, err
}

// Database messages can contain credentials, object URLs or event values.
// Log only known categories and typed database codes, never their messages.
func hostedMaintenanceErrorCode(err error) string {
	switch {
	case errors.Is(err, lakeapi.ErrHostedEngineMemory):
		return "engine_memory"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, lakeapi.ErrProjectWriteFenceStale):
		return "fence_stale"
	case errors.Is(err, lakeapi.ErrProjectWriteSessionLost):
		return "session_lost"
	case errors.Is(err, lakeapi.ErrProjectWriteBusy):
		return "writer_busy"
	case errors.Is(err, lakeapi.ErrHostedCleanupGuard):
		return "restore_guard"
	}
	var pg *pgconn.PgError
	if errors.As(err, &pg) {
		if len(pg.Code) == 5 {
			valid := true
			for _, c := range pg.Code {
				valid = valid && (c >= '0' && c <= '9' || c >= 'A' && c <= 'Z')
			}
			if valid {
				return "postgres_" + pg.Code
			}
		}
		return "postgres"
	}
	var native *duckdb.Error
	if errors.As(err, &native) {
		return "duckdb_" + strconv.Itoa(int(native.Type))
	}
	return "other"
}
