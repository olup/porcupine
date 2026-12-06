package output

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

const hostedPipelineJobPrefix = "pipeline:"
const hostedPipelineCleanupJobPrefix = hostedPipelineJobPrefix + "cleanup:"

func hostedScheduledJobRef(c hostedScheduledCandidate) string {
	return fmt.Sprintf("%s%s:%d", hostedPipelineJobPrefix, c.pipeline, c.start)
}

// ScheduleHostedJobs only schedules a closed receipt window or a due artifact
// cleanup. The runner captures the snapshot and reserves capacity under the
// original project write fence; the scheduler never runs analytical work.
func (s *PipelineJobs) ScheduleHostedJobs(ctx context.Context, enqueue func(context.Context, *sql.Tx, string, string, string) error) error {
	if !s.Enabled() || s.pg == nil || !s.pg.scheduled.ready() {
		return nil
	}
	candidates, err := s.selectHostedScheduledCandidates(ctx, `
AND NOT EXISTS(SELECT 1 FROM hosted_jobs j WHERE j.project_id=q.project_id AND j.kind='export'
AND j.unit_key='`+hostedPipelineJobPrefix+`'||q.pipeline_id||':'||q.cursor_ms::text AND j.state<>'done')`)
	if err != nil {
		return err
	}
	var scheduleErrors error
	for _, c := range candidates {
		ref := hostedScheduledJobRef(c)
		err = s.scheduleHostedPipelineJob(ctx, enqueue, c.project, ref)
		scheduleErrors = errors.Join(scheduleErrors, err)
		if ctx.Err() != nil {
			return scheduleErrors
		}
	}
	retired, err := s.hostedScheduledRetirementCandidates(ctx)
	if err != nil {
		return errors.Join(scheduleErrors, err)
	}
	for _, c := range retired {
		err = s.scheduleHostedPipelineJob(ctx, enqueue, c.project, hostedPipelineCleanupJobPrefix+c.run)
		scheduleErrors = errors.Join(scheduleErrors, err)
		if ctx.Err() != nil {
			break
		}
	}
	return scheduleErrors
}

func (s *PipelineJobs) scheduleHostedPipelineJob(ctx context.Context, enqueue func(context.Context, *sql.Tx, string, string, string) error, project, ref string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = enqueue(ctx, tx, project, ref, ref); err != nil {
		return err
	}
	return tx.Commit()
}

// hostedScheduledJobCandidate distinguishes an obsolete envelope from a
// runnable or temporarily blocked window. A paused schedule can be enqueued
// again on resume; a retry of a failed run can be enqueued again explicitly.
func (s *PipelineJobs) hostedScheduledJobCandidate(ctx context.Context, c *hostedScheduledCandidate) (terminal, ready bool, err error) {
	err = s.db.QueryRowContext(ctx, `
SELECT COALESCE(r.id,''),
 COALESCE(r.state IN ('succeeded','failed','canceled'),false),
 q.cursor_ms+q.interval_ms <= $4 AND
 (r.id IS NULL OR (r.state='queued' AND r.next_attempt<=clock_timestamp()) OR (r.state='running' AND r.lease_until<=clock_timestamp()))
FROM hosted_s3_pipeline_state q
JOIN pipeline_effect_definitions d ON (d.project_id,d.id)=(q.project_id,q.pipeline_id)
LEFT JOIN hosted_s3_pipeline_runs r ON (r.project_id,r.pipeline_id,r.window_start_ms)=(q.project_id,q.pipeline_id,q.cursor_ms)
WHERE q.project_id=$1 AND q.pipeline_id=$2 AND q.cursor_ms=$3 AND d.state='active'
AND NOT EXISTS(SELECT 1 FROM project_deletions WHERE project_id=q.project_id)
AND NOT EXISTS(SELECT 1 FROM tenant_deletions WHERE tenant_id=d.tenant_id)`,
		c.project, c.pipeline, c.start, s.clock().UnixMilli()).Scan(&c.run, &terminal, &ready)
	if errors.Is(err, sql.ErrNoRows) {
		return true, false, nil
	}
	return terminal, ready, err
}

// RunHostedJob executes only the project's named receipt window (or retired
// artifact cleanup). Completion is based on durable domain state, so loss of
// the queue acknowledgement after publishing does not rerun an old window.
func (s *PipelineJobs) RunHostedJob(ctx context.Context, project, ref string, assertJob func(context.Context, *sql.Tx) error) (bool, error) {
	if !s.Enabled() || s.pg == nil || !s.pg.scheduled.ready() {
		return false, ErrPipelineConflict
	}
	if s.beginActivity != nil {
		work, finish, active := s.beginActivity(ctx, project)
		if !active {
			return false, nil
		}
		defer finish()
		ctx = work
	}
	release, ok := s.acquire(ctx)
	if !ok {
		return false, nil
	}
	defer release()
	if id, ok := strings.CutPrefix(ref, hostedPipelineCleanupJobPrefix); ok {
		if id == "" {
			return false, ErrPipelineConflict
		}
		return s.runHostedScheduledRetirementJob(ctx, project, id, assertJob)
	}
	encoded, ok := strings.CutPrefix(ref, hostedPipelineJobPrefix)
	pipeline, window, found := strings.Cut(encoded, ":")
	start, err := strconv.ParseInt(window, 10, 64)
	if !ok || !found || pipeline == "" || err != nil {
		return false, ErrPipelineConflict
	}
	c := hostedScheduledCandidate{project: project, pipeline: pipeline, start: start}
	terminal, ready, err := s.hostedScheduledJobCandidate(ctx, &c)
	if err != nil || terminal || !ready {
		return terminal, err
	}
	w, err := s.claimHostedScheduled(ctx, c, assertJob)
	if err != nil {
		return false, err
	}
	if w != nil {
		if err = s.runHostedScheduledAttempt(ctx, w); err != nil {
			return false, err
		}
	}
	terminal, _, err = s.hostedScheduledJobCandidate(ctx, &c)
	return terminal, err
}
