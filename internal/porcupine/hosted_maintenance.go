package porcupine

import (
	"context"
	"errors"
	"log/slog"
	"time"

	eventapi "github.com/olup/porcupine/internal/event"
	lakeapi "github.com/olup/porcupine/internal/lake"
)

type hostedMaintenance struct {
	stop context.CancelFunc
	done chan struct{}
}

// Each tick runs one bounded compaction group and one history cleanup pass.
func (s *Service) startHostedMaintenance(interval time.Duration) *hostedMaintenance {
	h := s.hosted
	ctx, stop := context.WithCancel(context.Background())
	worker := &hostedMaintenance{stop: stop, done: make(chan struct{})}
	go func() {
		defer close(worker.done)
		ticker := time.NewTicker(max(interval, 5*time.Second))
		defer ticker.Stop()
		var nextRetiredSweep time.Time
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				now := s.clock()
				write, cancel := h.flusher.incarnation.writeContext(ctx)
				err := h.native.CompactHostedGroupsDue(write, now, h.flusher.coordinator, s.beginHostedCompactionActivity, s.compactHostedProject)
				cancel()
				if err != nil && ctx.Err() == nil {
					slog.Warn("hosted project compaction deferred")
				}
				if err := h.native.CleanupHostedDue(ctx, now, h.flusher.coordinator, s.cleanupHostedHistory); err != nil && ctx.Err() == nil {
					slog.Warn("hosted history cleanup deferred")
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
						slog.Warn("hosted direct upload cleanup deferred")
					}
				}
			}
		}
	}()
	return worker
}

func (s *Service) beginHostedCompactionActivity(ctx context.Context, key lakeapi.ProjectWriteKey) (func() error, error) {
	f := s.hosted.flusher
	ticket := eventapi.NewID()
	finish := func() error { return f.finishProjectActivity(ctx, key.ProjectID, ticket) }
	// Return the acknowledgement even on a failed begin. PostgreSQL may have
	// committed the ticket before the connection lost the reply.
	return finish, f.incarnation.beginActivity(ctx, f.publisher.control, key.ProjectID, ticket)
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
