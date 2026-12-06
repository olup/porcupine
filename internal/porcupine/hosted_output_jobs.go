package porcupine

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"time"

	lakeapi "github.com/olup/porcupine/internal/lake"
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
	route, fallback := "none", ""
	var traceMu sync.Mutex
	ctx = lakeapi.WithHostedQueryTrace(ctx, func(phase string, _ uint64) {
		traceMu.Lock()
		defer traceMu.Unlock()
		switch phase {
		case "export_query_owned_snapshot":
			route = "owned"
		case "query_owned_range":
			route = "owned_ranges"
		case "export_ducklake_snapshot":
			route = "ducklake"
		case "export_owned_selection_budget":
			fallback = "selection_budget"
		}
	})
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
	traceMu.Lock()
	readRoute, fallbackReason := route, fallback
	traceMu.Unlock()
	slog.Info("hosted job attempt", "kind", string(job.Kind), "attempt", job.Attempt, "outcome", outcome,
		"duration_ms", time.Since(started).Milliseconds(), "error_code", hostedMaintenanceErrorCode(err),
		"route", readRoute, "fallback_reason", fallbackReason)
	if s.metrics != nil {
		labels := []observability.Label{{Name: "kind", Value: string(job.Kind)}, {Name: "outcome", Value: outcome}}
		s.metrics.Add("porcupine_jobs_attempts_total", 1, labels...)
		s.metrics.ObserveDuration("porcupine_jobs_attempt_duration_seconds", time.Since(started), labels...)
	}
}
