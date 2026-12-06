package porcupine

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/olup/porcupine/internal/observability"
)

func acquireHostedOutputJob(ctx context.Context) (func(), bool) {
	return func() {}, ctx.Err() == nil
}

func (s *Service) enqueueHostedOutputJobTx(ctx context.Context, tx *sql.Tx, project, key, ref string) error {
	return (hostedJobQueue{control: s.control}).enqueueTx(ctx, tx, project, hostedJobExport, key, "", ref)
}

func (s *Service) scheduleHostedOutputs(ctx context.Context) error {
	return errors.Join(
		s.exports.ScheduleHostedJobs(ctx, s.enqueueHostedOutputJobTx),
		s.pipelines.ScheduleHostedJobs(ctx, s.enqueueHostedOutputJobTx),
	)
}

func (s *Service) runClaimedHostedOutput(parent context.Context, queue hostedJobQueue, job hostedJob) {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	finish := s.hosted.incarnation.cancelOnLoss(cancel)
	defer finish()
	started := time.Now()
	done := false
	err := runWithHostedJobRenewal(ctx, hostedJobRenewInterval, func(ctx context.Context) error {
		bounded, stop := context.WithTimeout(ctx, hostedActivityControlTimeout)
		defer stop()
		return queue.renew(bounded, job, hostedJobLease)
	}, func(ctx context.Context) error {
		assert := func(ctx context.Context, tx *sql.Tx) error {
			return queue.assertTx(ctx, tx, job)
		}
		var err error
		switch {
		case strings.HasPrefix(job.UnitKey, "export:"):
			done, err = s.exports.RunHostedJob(ctx, job.ProjectID, job.InputRef, assert)
		case strings.HasPrefix(job.UnitKey, "pipeline:"):
			done, err = s.pipelines.RunHostedJob(ctx, job.ProjectID, job.InputRef, assert)
		default:
			err = errors.New("unknown hosted output job")
		}
		return err
	})
	settle, stop := context.WithTimeout(context.WithoutCancel(parent), hostedActivityControlTimeout)
	defer stop()
	outcome := "completed"
	if err == nil && done {
		err = queue.finish(settle, job, "")
	} else {
		outcome = "retry"
		delay := hostedJobConflictDelay
		if parent.Err() != nil {
			delay = 0
		}
		err = errors.Join(err, queue.requeue(settle, job, delay))
	}
	if err != nil {
		outcome = "retry"
	}
	slog.Info("hosted job attempt", "kind", string(job.Kind), "attempt", job.Attempt, "outcome", outcome,
		"duration_ms", time.Since(started).Milliseconds(), "error_code", hostedMaintenanceErrorCode(err))
	if s.metrics != nil {
		labels := []observability.Label{{Name: "kind", Value: string(job.Kind)}, {Name: "outcome", Value: outcome}}
		s.metrics.Add("porcupine_jobs_attempts_total", 1, labels...)
		s.metrics.ObserveDuration("porcupine_jobs_attempt_duration_seconds", time.Since(started), labels...)
	}
}
