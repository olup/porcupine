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
	hostedJobScheduleEvery = 20 * time.Second
)

func (s *Service) startHostedJobScheduler() *hostedMaintenance {
	ctx, stop := context.WithCancel(context.Background())
	scheduler := &hostedMaintenance{stop: stop, done: make(chan struct{})}
	go func() {
		defer close(scheduler.done)
		ticker := time.NewTicker(hostedJobIdlePoll)
		defer ticker.Stop()
		var nextCompaction time.Time
		for {
			var err error
			if now := time.Now(); !now.Before(nextCompaction) {
				schedule, cancel := context.WithTimeout(ctx, 15*time.Second)
				err = s.enqueueDueHostedCompactions(schedule, s.clock())
				cancel()
				nextCompaction = now.Add(hostedJobScheduleEvery)
			}
			// Output reconciliation must not use up the compaction planner's
			// deadline. Both planners get their own bounded metadata call.
			schedule, cancel := context.WithTimeout(ctx, 15*time.Second)
			err = errors.Join(err, s.scheduleHostedOutputs(schedule))
			cancel()
			squash, stop := context.WithTimeout(ctx, 5*time.Second)
			err = errors.Join(err, s.enqueueDueHostedSquashes(squash, s.clock()))
			stop()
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
func (s *Service) RunHostedJobs(ctx context.Context, kinds []string, compactConcurrency, exportConcurrency int, untilIdle bool, paused func() bool) error {
	if !s.roles.Has(RoleJobs) {
		return errors.New("jobs role disabled")
	}
	if s.hosted == nil || s.hosted.incarnation == nil || s.hosted.flusher == nil {
		return errors.New("hosted job execution requires a hosted runtime")
	}
	slots, err := planHostedJobSlots(kinds, compactConcurrency, exportConcurrency)
	if err != nil {
		return err
	}
	selected, err := hostedExecutableKinds(kinds)
	if err != nil {
		return err
	}
	var maintenanceKinds []string
	for _, kind := range []hostedJobKind{hostedJobCompact, hostedJobSquash} {
		if selected[kind] {
			maintenanceKinds = append(maintenanceKinds, string(kind))
		}
	}
	if untilIdle {
		schedule, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		if selected[hostedJobCompact] {
			if err := s.enqueueDueHostedCompactions(schedule, s.clock()); err != nil {
				return err
			}
		}
		if selected[hostedJobSquash] {
			if err := s.enqueueDueHostedSquashes(schedule, s.clock()); err != nil {
				return err
			}
		}
		if selected[hostedJobExport] {
			if err := s.scheduleHostedOutputs(schedule); err != nil {
				return err
			}
		}
	}
	queue := hostedJobQueue{control: s.control}
	return runHostedJobSlots(ctx, slots, func(ctx context.Context, kind hostedJobKind) error {
		return s.runHostedJobSlot(ctx, queue, kind, maintenanceKinds, untilIdle, paused)
	})
}

// Bind each worker to the maintenance or export lane for its entire lifetime.
// Long output jobs never borrow a compact/squash slot.
func runHostedJobSlots(ctx context.Context, slots hostedJobSlots, run func(context.Context, hostedJobKind) error) error {
	workers, ctx := errgroup.WithContext(ctx)
	for kind, count := range slots {
		for range count {
			workers.Go(func() error { return run(ctx, kind) })
		}
	}
	return workers.Wait()
}

func (s *Service) runHostedJobSlot(ctx context.Context, queue hostedJobQueue, kind hostedJobKind, maintenanceKinds []string, untilIdle bool, paused func() bool) error {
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
		var job lakeapi.HostedCompactionJob
		var claimed bool
		if err == nil {
			switch kind {
			case hostedJobExport:
				var output hostedJob
				claimCtx, stop := context.WithTimeout(ctx, hostedActivityControlTimeout)
				output, claimed, err = queue.claim(claimCtx, hostedJobExport, owner, hostedJobLease)
				stop()
				if s.metrics != nil {
					outcome := "empty"
					if err != nil {
						outcome = "error"
					} else if claimed {
						outcome = "claimed"
					}
					s.metrics.Add("porcupine_jobs_claims_total", 1, observability.Label{Name: "kind", Value: string(kind)}, observability.Label{Name: "outcome", Value: outcome})
				}
				if err == nil && claimed {
					s.runClaimedHostedOutput(ctx, queue, output)
					continue
				}
			case hostedJobCompact:
				claimCtx, stop := context.WithTimeout(ctx, hostedActivityControlTimeout)
				job, claimed, err = s.hosted.native.ClaimHostedMaintenanceJob(claimCtx, owner, hostedJobLease, maintenanceKinds)
				stop()
				if s.metrics != nil {
					outcome := job.ClaimOutcome()
					if err != nil {
						outcome = "error"
					}
					claimKind := job.Kind
					if claimKind == "" {
						claimKind = string(kind)
						if len(maintenanceKinds) == 1 {
							claimKind = maintenanceKinds[0]
						}
					}
					s.metrics.Add("porcupine_jobs_claims_total", 1, observability.Label{Name: "kind", Value: claimKind}, observability.Label{Name: "outcome", Value: outcome})
				}
				if err == nil && claimed {
					s.runClaimedHostedJob(ctx, queue, job)
					continue
				}
			default:
				return errors.New("unsupported hosted job kind")
			}
		}
		if err != nil {
			if job.ActivityID != "" {
				// The claim may have committed before a lost reply. Its unique ticket
				// was never dispatched, even when the project ID is still unknown.
				if ackErr := s.hosted.flusher.finishProjectActivity(ctx, "", job.ActivityID); ackErr != nil {
					slog.Warn("failed hosted claim activity acknowledgement deferred", "error_code", hostedMaintenanceErrorCode(ackErr))
				}
			}
			if ctx.Err() != nil {
				return nil
			}
			if untilIdle {
				return err
			}
			slog.Warn("hosted job claim deferred", "error_code", hostedMaintenanceErrorCode(err))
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

func (s *Service) runClaimedHostedJob(parent context.Context, queue hostedJobQueue, claimed lakeapi.HostedCompactionJob) {
	kind := hostedJobKind(claimed.Kind)
	if kind == "" {
		kind = hostedJobCompact
	}
	job := hostedJob{ID: claimed.ID, ProjectID: claimed.ProjectID, Kind: kind, Attempt: claimed.Attempt, LeaseOwner: claimed.LeaseOwner, LeaseExpiresAt: claimed.LeaseExpiresAt, UnitKey: claimed.UnitKey, PeriodKey: claimed.PeriodKey, InputRef: claimed.InputRef}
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
		stats, err = s.compactClaimedHostedJob(ctx, queue, claimed, job)
		return err
	})
	outcome := "completed"
	if stats.JobRoute == "deferred" {
		outcome = "deferred"
	} else if claimed.ClaimOutcome() == "stale" {
		outcome = "stale"
	}
	if err != nil {
		outcome = "retry"
	}
	elapsed := time.Since(started)
	attrs := []slog.Attr{
		slog.String("kind", string(job.Kind)), slog.Int64("attempt", job.Attempt),
		slog.String("outcome", outcome), slog.Int64("duration_ms", elapsed.Milliseconds()), slog.String("error_code", hostedMaintenanceErrorCode(err)),
		slog.Int64("files_processed", stats.FilesProcessed), slog.Int64("files_created", stats.FilesCreated), slog.Int64("rows_compacted", stats.RowsCompacted),
		slog.String("route", stats.JobRoute), slog.String("fallback_reason", stats.JobFallbackReason), slog.String("fallback_stage", stats.JobFallbackStage),
	}
	slog.LogAttrs(ctx, slog.LevelInfo, "hosted job attempt", append(attrs, hostedJobTimingAttrs(claimed.ClaimMS, stats.JobTiming)...)...)
	if s.metrics != nil {
		labels := []observability.Label{{Name: "kind", Value: string(job.Kind)}, {Name: "outcome", Value: outcome}}
		s.metrics.Add("porcupine_jobs_attempts_total", 1, labels...)
		s.metrics.ObserveDuration("porcupine_jobs_attempt_duration_seconds", elapsed, labels...)
	}
	if err == nil {
		if claimed.NeedsActivityAcknowledgement(stats) {
			if ackErr := s.hosted.flusher.finishProjectActivity(parent, job.ProjectID, claimed.ActivityID); ackErr != nil {
				slog.Warn("hosted job activity acknowledgement deferred", "error_code", hostedMaintenanceErrorCode(ackErr))
			}
		}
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
	requeueErr := queue.settleClaim(requeue, job, claimed.ActivityID, s.hosted.native.Config.SharedSourceID, delay, errors.Is(err, lakeapi.ErrHostedCompactionConflict))
	if requeueErr != nil && !errors.Is(requeueErr, errHostedJobLeaseLost) {
		s.hosted.flusher.returnedActivities.Store(returnedHostedProjectActivity{project: job.ProjectID, ticket: claimed.ActivityID}, struct{}{})
	}
	if errors.Is(requeueErr, errHostedJobLeaseLost) {
		requeueErr = nil
	}
	if requeueErr != nil {
		slog.Warn("hosted job retry deferred until lease expiry", "error_code", hostedMaintenanceErrorCode(requeueErr))
	}
}

func hostedJobTimingAttrs(claimMS float64, timing lakeapi.HostedCompactionJobTiming) []slog.Attr {
	ms := func(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }
	return []slog.Attr{
		slog.Float64("claim_ms", claimMS),
		slog.Float64("prepare_ms", ms(timing.Prepare)),
		slog.Float64("download_ms", ms(timing.Download)),
		slog.Float64("merge_ms", ms(timing.Merge)),
		slog.Float64("upload_ms", ms(timing.Upload)),
		slog.Float64("commit_ms", ms(timing.Commit)),
		slog.Float64("native_ms", ms(timing.Native)),
		slog.Float64("download_work_ms", ms(timing.DownloadWork)),
		slog.Float64("decode_work_ms", ms(timing.DecodeWork)),
	}
}

func (s *Service) compactClaimedHostedJob(ctx context.Context, queue hostedJobQueue, claimed lakeapi.HostedCompactionJob, job hostedJob) (lakeapi.DuckLakeMaintenanceStats, error) {
	h := s.hosted
	return h.native.CompactClaimedHostedJob(ctx, h.flusher.coordinator, claimed, func(ctx context.Context, tx *sql.Tx) error {
		return queue.assertTx(ctx, tx, job)
	}, func(ctx context.Context, tx *sql.Tx, input string) error {
		return queue.recordInputTx(ctx, tx, job, input)
	}, func(ctx context.Context, tx *sql.Tx, manifest string, more bool) error {
		return queue.finishTx(ctx, tx, job, manifest)
	})
}
