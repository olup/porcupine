package porcupine

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"time"

	"golang.org/x/sync/errgroup"

	lakeapi "github.com/olup/porcupine/internal/lake"
	"github.com/olup/porcupine/internal/observability"
)

const (
	hostedJobLease         = 45 * time.Second
	hostedJobRenewInterval = 15 * time.Second
	hostedJobRetryDelay    = time.Minute
	hostedJobConflictDelay = time.Second
	hostedJobIdlePoll      = time.Second
)

func (s *Service) startHostedJobScheduler() *hostedMaintenance {
	ctx, stop := context.WithCancel(context.Background())
	scheduler := &hostedMaintenance{stop: stop, done: make(chan struct{})}
	go func() {
		defer close(scheduler.done)
		ticker := time.NewTicker(time.Minute)
		defer ticker.Stop()
		for {
			schedule, cancel := context.WithTimeout(ctx, hostedActivityControlTimeout)
			err := s.enqueueDueHostedCompactions(schedule, s.clock())
			cancel()
			if err != nil && ctx.Err() == nil {
				slog.Warn("hosted job scheduling deferred", "error_code", hostedMaintenanceErrorCode(err))
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	return scheduler
}

// RunHostedJobs consumes only jobs of the selected kinds. In untilIdle mode
// each slot exits when no eligible unit is immediately claimable, rather
// than waiting indefinitely for delayed retries or other runners' leases.
func (s *Service) RunHostedJobs(ctx context.Context, kinds []string, concurrency int, untilIdle bool, paused func() bool) error {
	if !s.roles.Has(RoleJobs) {
		return errors.New("jobs role disabled")
	}
	if s.hosted == nil || s.hosted.incarnation == nil || s.hosted.flusher == nil {
		return errors.New("hosted job execution requires a hosted runtime")
	}
	if concurrency < 1 || concurrency > 16 {
		return errors.New("hosted job concurrency must be between 1 and 16")
	}
	if len(kinds) == 0 {
		kinds = []string{string(hostedJobCompact)}
	}
	if len(kinds) != 1 || hostedJobKind(kinds[0]) != hostedJobCompact {
		return errors.New("only the compact hosted job kind is currently executable")
	}
	if untilIdle {
		schedule, cancel := context.WithTimeout(ctx, hostedActivityControlTimeout)
		err := s.enqueueDueHostedCompactions(schedule, s.clock())
		cancel()
		if err != nil {
			return err
		}
	}
	queue := hostedJobQueue{control: s.control}
	workers, ctx := errgroup.WithContext(ctx)
	for range concurrency {
		workers.Go(func() error {
			return s.runHostedJobSlot(ctx, queue, untilIdle, paused)
		})
	}
	return workers.Wait()
}

func (s *Service) runHostedJobSlot(ctx context.Context, queue hostedJobQueue, untilIdle bool, paused func() bool) error {
	inc := s.hosted.incarnation
	for ctx.Err() == nil {
		// Dedicated runners do not run the live recovery loop. Retry any
		// previously returned project activities before claiming more work.
		ack, stop := context.WithTimeout(ctx, hostedActivityControlTimeout)
		s.hosted.flusher.flushReturnedProjectActivities(ack)
		stop()
		if paused != nil && paused() {
			if err := waitHostedJobPoll(ctx); err != nil {
				return nil
			}
			continue
		}

		owner, err := inc.current()
		var job hostedJob
		var claimed bool
		if err == nil {
			claimCtx, cancel := context.WithTimeout(ctx, hostedActivityControlTimeout)
			job, claimed, err = queue.claim(claimCtx, hostedJobCompact, owner, hostedJobLease)
			cancel()
		}
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			if untilIdle {
				return err
			}
			slog.Warn("hosted job claim deferred", "error_code", hostedMaintenanceErrorCode(err))
		} else if claimed {
			s.runClaimedHostedJob(ctx, queue, job)
			continue
		} else if untilIdle {
			return nil
		}
		if err := waitHostedJobPoll(ctx); err != nil {
			return nil
		}
	}
	return nil
}

func waitHostedJobPoll(ctx context.Context) error {
	timer := time.NewTimer(hostedJobIdlePoll)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (s *Service) runClaimedHostedJob(parent context.Context, queue hostedJobQueue, job hostedJob) {
	ctx, cancel := context.WithCancel(parent)
	finish := s.hosted.incarnation.cancelOnLoss(cancel)
	defer finish()
	started := time.Now()
	var stats lakeapi.DuckLakeMaintenanceStats
	err := runWithHostedJobRenewal(ctx, hostedJobRenewInterval, func(ctx context.Context) error {
		bounded, stop := context.WithTimeout(ctx, hostedActivityControlTimeout)
		defer stop()
		return queue.renew(bounded, job, hostedJobLease)
	}, func(ctx context.Context) error {
		var err error
		stats, err = s.compactClaimedHostedJob(ctx, queue, job)
		return err
	})
	outcome := "completed"
	if err != nil {
		outcome = "retry"
	}
	elapsed := time.Since(started)
	slog.Info("hosted job attempt", "kind", job.Kind, "attempt", job.Attempt,
		"outcome", outcome, "duration_ms", elapsed.Milliseconds(), "error_code", hostedMaintenanceErrorCode(err),
		"files_processed", stats.FilesProcessed, "files_created", stats.FilesCreated)
	if s.metrics != nil {
		labels := []observability.Label{{Name: "kind", Value: string(hostedJobCompact)}, {Name: "outcome", Value: outcome}}
		s.metrics.Add("porcupine_jobs_attempts_total", 1, labels...)
		s.metrics.ObserveDuration("porcupine_jobs_attempt_duration_seconds", elapsed, labels...)
	}
	if err == nil {
		return
	}

	delay := hostedJobRetryDelay
	if errors.Is(err, lakeapi.ErrHostedCompactionConflict) || errors.Is(err, lakeapi.ErrProjectWriteBusy) {
		delay = hostedJobConflictDelay
	}
	if parent.Err() != nil {
		delay = 0
	}
	requeue, stop := context.WithTimeout(context.WithoutCancel(parent), hostedActivityControlTimeout)
	defer stop()
	requeueErr := queue.requeue(requeue, job, delay)
	if errors.Is(requeueErr, errHostedJobLeaseLost) {
		requeueErr = nil
	}
	if requeueErr != nil {
		slog.Warn("hosted job retry deferred until lease expiry", "error_code", hostedMaintenanceErrorCode(requeueErr))
	}
}

func (s *Service) compactClaimedHostedJob(ctx context.Context, queue hostedJobQueue, job hostedJob) (stats lakeapi.DuckLakeMaintenanceStats, err error) {
	h := s.hosted
	key := lakeapi.ProjectWriteKey{SourceID: h.native.Config.SharedSourceID, ProjectID: job.ProjectID}
	register, cancel := context.WithTimeout(ctx, hostedActivityControlTimeout)
	finish, err := s.beginHostedCompactionActivity(register, key)
	cancel()
	defer func() {
		// The native commit may already have finished the queue row; a
		// failed activity acknowledgement is retried by hosted recovery.
		if ackErr := finish(); ackErr != nil {
			slog.Warn("hosted job activity acknowledgement deferred", "error_code", hostedMaintenanceErrorCode(ackErr))
		}
	}()
	if err != nil {
		return stats, err
	}
	stats, err = h.native.CompactHostedJob(ctx, h.flusher.coordinator, lakeapi.HostedCompactionJob{
		ID: job.ID, ProjectID: job.ProjectID, LeaseOwner: job.LeaseOwner, Attempt: job.Attempt,
		PeriodKey: job.PeriodKey, InputRef: job.InputRef,
	}, func(ctx context.Context, tx *sql.Tx) error {
		return queue.assertTx(ctx, tx, job)
	}, func(ctx context.Context, tx *sql.Tx, input string) error {
		return queue.recordInputTx(ctx, tx, job, input)
	}, func(ctx context.Context, tx *sql.Tx, manifest string, more bool) error {
		if err := queue.finishTx(ctx, tx, job, manifest); err != nil {
			return err
		}
		if more {
			return queue.enqueueTx(ctx, tx, job.ProjectID, job.Kind, job.UnitKey, job.PeriodKey, "")
		}
		return nil
	})
	return stats, err
}
