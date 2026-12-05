package porcupine

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"time"

	duckdb "github.com/duckdb/duckdb-go/v2"
	"github.com/jackc/pgx/v5/pgconn"

	eventapi "github.com/olup/porcupine/internal/event"
	lakeapi "github.com/olup/porcupine/internal/lake"
	"github.com/olup/porcupine/internal/observability"
)

type hostedMaintenance struct {
	stop context.CancelFunc
	done chan struct{}
}

func (h *hostedRuntime) wakeMaintenance() {
	select {
	case h.maintenanceWake <- struct{}{}:
	default:
	}
}

// Capture can wake maintenance between timer ticks. The idle timer keeps
// compaction and cleanup running when capture has no work.
func (s *Service) startHostedMaintenance(wakeSpacing, idleSpacing time.Duration) *hostedMaintenance {
	h := s.hosted
	wakeSpacing = max(wakeSpacing, 5*time.Second)
	idleSpacing = max(idleSpacing, wakeSpacing)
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
		idle := time.NewTimer(idleSpacing)
		defer idle.Stop()
		var nextPass time.Time
		var nextProbe, nextRetiredSweep time.Time
		for {
			reason := "idle"
			select {
			case <-ctx.Done():
				return
			case <-wake:
				nextProbe = time.Time{}
				continue
			case <-h.maintenanceWake:
				if time.Now().Before(nextPass) {
					continue
				}
				reason = "capture"
			case <-idle.C:
			}
			// Consume one pending registry notification before making a decision.
			select {
			case <-wake:
				nextProbe = time.Time{}
			default:
			}
			nextPass = time.Now().Add(wakeSpacing)
			idle.Reset(idleSpacing)
			now := s.clock()
			if !now.Before(nextProbe) {
				if s.metrics != nil {
					s.metrics.Add("porcupine_hosted_maintenance_probes_total", 1, observability.Label{Name: "reason", Value: reason})
				}
				nextProbe = s.runDueHostedMaintenance(ctx, now)
			}
			if h.recoveryFloor != nil && !h.native.Config.DisableCleanup && !now.Before(nextRetiredSweep) {
				var more bool
				floor, err := h.recoveryFloor(ctx)
				if err == nil {
					more, err = h.native.CleanupHostedRetiredDirectUploads(ctx, now, floor)
				}
				// Claimed uploads already wait a minute before rechecking.
				// After a partial sweep, check for peer work on that cadence.
				if err == nil && !more || errors.Is(err, lakeapi.ErrHostedCleanupGuard) {
					nextRetiredSweep = now.Add(time.Minute)
				}
				if err != nil && !errors.Is(err, lakeapi.ErrHostedCleanupGuard) && ctx.Err() == nil {
					slog.Warn("hosted direct upload cleanup deferred", "error_code", hostedMaintenanceErrorCode(err))
				}
			}
		}
	}()
	return worker
}

func (s *Service) runDueHostedMaintenance(ctx context.Context, now time.Time) time.Time {
	h := s.hosted
	compaction, cleanup, err := h.native.HostedMaintenanceDeadlines(ctx)
	if err != nil {
		if ctx.Err() == nil {
			slog.Warn("hosted maintenance schedule deferred", "error_code", hostedMaintenanceErrorCode(err))
		}
		return now.Add(time.Minute)
	}
	if !compaction.IsZero() && !now.Before(compaction) {
		write, cancel := h.flusher.incarnation.writeContext(ctx)
		err := h.native.CompactHostedGroupsDue(write, now, h.flusher.coordinator, s.beginHostedCompactionActivity, s.compactHostedProject)
		cancel()
		if err != nil && ctx.Err() == nil {
			slog.Warn("hosted project compaction deferred", "error_code", hostedMaintenanceErrorCode(err))
		}
	}
	if !cleanup.IsZero() && !now.Before(cleanup) {
		if err := h.native.CleanupHostedDue(ctx, now, h.flusher.coordinator, s.cleanupHostedHistory); err != nil && ctx.Err() == nil {
			slog.Warn("hosted history cleanup deferred", "error_code", hostedMaintenanceErrorCode(err))
		}
	}
	// A due schedule can have more work after one bounded pass. Recheck on
	// the next tick. When both are quiet, also recover missed notifications.
	next := now.Add(time.Minute)
	for _, at := range []time.Time{compaction, cleanup} {
		if !at.IsZero() && at.Before(next) {
			next = at
		}
	}
	return next
}

func (s *Service) beginHostedCompactionActivity(ctx context.Context, key lakeapi.ProjectWriteKey) (func() error, error) {
	f := s.hosted.flusher
	ticket := eventapi.NewID()
	finish := func() error { return f.finishProjectActivity(ctx, key.ProjectID, ticket) }
	// Return the acknowledgement even on a failed begin. PostgreSQL may have
	// committed the ticket before the connection lost the reply.
	return finish, f.beginNativeActivity(ctx, key, ticket)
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
