package output

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

type exportClaimFence func(context.Context, *sql.Tx) error

func exportUnitKey(id string) string { return "export:" + id }

func (s *ExportJobs) withClaimFence(ctx context.Context, assert exportClaimFence, run func(exportExecer) error) error {
	if assert == nil {
		return run(s.db)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = assert(ctx, tx); err != nil {
		return err
	}
	if err = run(tx); err != nil {
		return err
	}
	return tx.Commit()
}

// ScheduleHostedJobs reconciles existing admissions and retention cleanup with
// the shared queue. It performs no object-store or analytical work.
func (s *ExportJobs) ScheduleHostedJobs(ctx context.Context, enqueue func(context.Context, *sql.Tx, string, string, string) error) error {
	if !s.Enabled() || !s.UsesSharedControl() {
		return nil
	}
	if err := s.expireExports(ctx); err != nil {
		return err
	}
	if err := s.retireExports(ctx); err != nil {
		return err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT e.project_id,e.id FROM export_jobs e
JOIN projects p ON p.id=e.project_id
WHERE (e.state IN ('queued','running') OR e.cleanup_pending=1)
AND NOT EXISTS(SELECT 1 FROM project_deletions d WHERE d.project_id=e.project_id)
AND NOT EXISTS(SELECT 1 FROM tenant_deletions d WHERE d.tenant_id=p.tenant_id)
AND NOT EXISTS(SELECT 1 FROM hosted_jobs j WHERE j.project_id=e.project_id
 AND j.kind='export' AND j.unit_key='export:'||e.id AND j.state<>'done')
ORDER BY e.ordinal LIMIT 32`)
	if err != nil {
		return err
	}
	type candidate struct{ project, id string }
	var candidates []candidate
	for rows.Next() {
		var c candidate
		if err = rows.Scan(&c.project, &c.id); err != nil {
			rows.Close()
			return err
		}
		candidates = append(candidates, c)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	for _, c := range candidates {
		if err := s.enqueueReconciledExport(ctx, c.project, c.id, enqueue); err != nil {
			return err
		}
	}
	return nil
}

func (s *ExportJobs) enqueueReconciledExport(ctx context.Context, project, id string, enqueue func(context.Context, *sql.Tx, string, string, string) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = lockActiveExportProject(ctx, tx, project); errors.Is(err, sql.ErrNoRows) {
		return nil
	} else if err != nil {
		return err
	}
	var eligible bool
	if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM export_jobs
WHERE project_id=$1 AND id=$2 AND (state IN ('queued','running') OR cleanup_pending=1))`, project, id).Scan(&eligible); err != nil {
		return err
	}
	if !eligible {
		return nil
	}
	if err = enqueue(ctx, tx, project, exportUnitKey(id), id); err != nil {
		return err
	}
	return tx.Commit()
}

// RunHostedJob processes only the selected export. The existing domain attempt
// retains its independent artifact fence and shorter lease. The queue fence
// protects domain claim and terminal publication from stale queue attempts.
func (s *ExportJobs) RunHostedJob(ctx context.Context, project, id string, assert func(context.Context, *sql.Tx) error) (bool, error) {
	if !s.Enabled() || !s.UsesSharedControl() {
		return false, errors.New("hosted exports are not configured")
	}
	job, err := s.loadExport(ctx, project, id)
	if errors.Is(err, sql.ErrNoRows) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	if job.State == ExportRunning {
		err = s.withClaimFence(ctx, assert, func(exec exportExecer) error {
			_, err := exec.ExecContext(ctx, `UPDATE export_jobs
SET state='queued',lease_until=NULL,cleanup_pending=1,error='interrupted'
WHERE project_id=$1 AND id=$2 AND state='running' AND lease_until<=clock_timestamp()`, project, id)
			return err
		})
		if err != nil {
			return false, err
		}
		job, err = s.loadExport(ctx, project, id)
		if errors.Is(err, sql.ErrNoRows) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
	}
	if job.State == ExportRunning {
		return false, nil
	}
	if job.CleanupPending {
		if err := s.cleanupHostedExport(ctx, job); err != nil {
			return false, err
		}
		job, err = s.loadExport(ctx, project, id)
		if errors.Is(err, sql.ErrNoRows) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
	}
	if job.State == ExportQueued {
		if job.CleanupPending {
			return false, nil
		}
		if _, err = s.runQueuedExport(ctx, job, assert); err != nil {
			return false, err
		}
		job, err = s.loadExport(ctx, project, id)
		if errors.Is(err, sql.ErrNoRows) {
			return true, nil
		}
		if err != nil {
			return false, err
		}
	}
	if job.State == ExportQueued || job.State == ExportRunning {
		return false, nil
	}
	if job.CleanupPending {
		if err := s.cleanupHostedExport(ctx, job); err != nil {
			return false, err
		}
	}
	return true, nil
}

func (s *ExportJobs) cleanupHostedExport(ctx context.Context, job storedExport) error {
	cleanup, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return s.cleanupExport(cleanup, job)
}
