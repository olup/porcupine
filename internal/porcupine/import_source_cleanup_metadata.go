package porcupine

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/olup/porcupine/internal/apierr"
	"github.com/olup/porcupine/internal/importsource"
)

const importSourceLateWriteWindow = time.Minute

type importSourceCleanup struct {
	ParserAfterFile          string
	ParserComplete           bool
	Scope                    importsource.Scope
	TenantID, StoreID, State string
	Revision                 int64
	After, MarkedAt          time.Time
}

func scanImportSourceCleanup(row interface{ Scan(...any) error }) (importSourceCleanup, error) {
	var c importSourceCleanup
	var after, marked int64
	err := row.Scan(&c.Scope.ProjectID, &c.Scope.JobID, &c.Scope.Generation, &c.TenantID, &c.StoreID, &c.State, &c.Revision, &after, &marked, &c.ParserAfterFile, &c.ParserComplete)
	if after > 0 {
		c.After = time.UnixMilli(after)
	}
	if marked > 0 {
		c.MarkedAt = time.UnixMilli(marked)
	}
	return c, err
}

const importSourceCleanupColumns = `c.project_id,c.job_id,c.source_generation,c.tenant_id,c.store_id,c.state,c.revision,c.after_ms,c.marked_at_ms,c.parser_after_file,c.parser_complete`

// Scopes remain enumerable after either metadata or the project is deleted.
// A restored hold and journal delivery/recovery guards are checked by the
// cleanup orchestrator before fencing or deleting source objects.
func (m *importManager) listImportSourceCleanup(ctx context.Context, project string, limit int) ([]importSourceCleanup, error) {
	if limit < 1 || limit > 256 {
		return nil, apierr.New(400, "invalid source cleanup limit")
	}
	rows, err := m.db.QueryContext(ctx, `SELECT `+importSourceCleanupColumns+` FROM import_source_cleanup c LEFT JOIN import_uploads j ON j.id=c.job_id WHERE ($1='' OR c.project_id=$1) AND c.state<>'purged' AND c.after_ms<=$2 AND (c.state<>'active' OR j.id IS NULL OR j.state IN ('completed','cancelled','failed','expired')) ORDER BY c.after_ms,c.project_id,c.job_id LIMIT $3`, project, m.rules.clock().UnixMilli(), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []importSourceCleanup
	for rows.Next() {
		c, err := scanImportSourceCleanup(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, c)
	}
	return result, rows.Err()
}

func (m *importManager) fenceImportSourceCleanup(ctx context.Context, scope importsource.Scope, revision int64) (importSourceCleanup, error) {
	var empty importSourceCleanup
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return empty, err
	}
	defer tx.Rollback()
	if err := m.writeLock(ctx, tx); err != nil {
		return empty, err
	}
	now := m.rules.clock().UnixMilli()
	result, err := tx.ExecContext(ctx, `UPDATE import_source_cleanup SET state='fenced',revision=revision+1,marked_at_ms=$1,after_ms=CASE WHEN write_deadline_ms>$1 THEN write_deadline_ms+$2 ELSE $1+$2 END WHERE project_id=$3 AND job_id=$4 AND source_generation=$5 AND revision=$6 AND state IN ('active','pending') AND NOT EXISTS(SELECT 1 FROM import_uploads j WHERE j.id=job_id AND j.state IN ('uploading','queued','processing','paused'))`, now, importSourceLateWriteWindow.Milliseconds(), scope.ProjectID, scope.JobID, scope.Generation, revision)
	if err != nil {
		return empty, err
	}
	if n, _ := result.RowsAffected(); n != 1 {
		return empty, apierr.New(409, "import cleanup scope changed or remains active")
	}
	if _, err := tx.ExecContext(ctx, `UPDATE import_source_writes SET state='retired',error_code='cancelled' WHERE project_id=$1 AND job_id=$2 AND source_generation=$3 AND state='writing'`, scope.ProjectID, scope.JobID, scope.Generation); err != nil {
		return empty, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE import_uploads SET cleanup_state='fenced',revision=revision+1 WHERE project_id=$1 AND id=$2 AND source_generation=$3`, scope.ProjectID, scope.JobID, scope.Generation); err != nil {
		return empty, err
	}
	c, err := scanImportSourceCleanup(tx.QueryRowContext(ctx, `SELECT `+importSourceCleanupColumns+` FROM import_source_cleanup c WHERE project_id=$1 AND job_id=$2 AND source_generation=$3`, scope.ProjectID, scope.JobID, scope.Generation))
	if err != nil {
		return empty, err
	}
	return c, tx.Commit()
}

// The first inventory pass always leaves a tombstone and a second provider
// completion window. Callers must inspect another empty inventory before settle.
func (m *importManager) deferImportSourceCleanup(ctx context.Context, scope importsource.Scope, revision int64, until time.Time) error {
	minimum := m.rules.clock().Add(importSourceLateWriteWindow)
	if until.Before(minimum) {
		until = minimum
	}
	result, err := m.db.ExecContext(ctx, `UPDATE import_source_cleanup SET state='scanning',revision=revision+1,after_ms=$1,parser_after_file='',parser_complete=0 WHERE project_id=$2 AND job_id=$3 AND source_generation=$4 AND revision=$5 AND state IN ('fenced','scanning') AND after_ms<=$6`, until.UnixMilli(), scope.ProjectID, scope.JobID, scope.Generation, revision, m.rules.clock().UnixMilli())
	if err != nil {
		return err
	}
	if n, _ := result.RowsAffected(); n != 1 {
		return apierr.New(409, "import cleanup scope changed")
	}
	return nil
}

func (m *importManager) settleImportSourceCleanup(ctx context.Context, scope importsource.Scope, revision int64) error {
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := m.writeLock(ctx, tx); err != nil {
		return err
	}
	var tenant, state string
	var encoded, decoded, metadata, actualRevision, after int64
	var released int
	err = tx.QueryRowContext(ctx, `SELECT tenant_id,state,encoded_bytes,decoded_bytes,metadata_bytes,capacity_released,revision,after_ms FROM import_source_cleanup WHERE project_id=$1 AND job_id=$2 AND source_generation=$3`, scope.ProjectID, scope.JobID, scope.Generation).Scan(&tenant, &state, &encoded, &decoded, &metadata, &released, &actualRevision, &after)
	if err != nil {
		return err
	}
	if state == "purged" && released == 1 {
		return tx.Commit()
	}
	if state != "scanning" || actualRevision != revision || after > m.rules.clock().UnixMilli() {
		return apierr.New(409, "import cleanup requires another completed inventory window")
	}
	if released == 0 {
		for _, name := range []string{"global", "tenant:" + tenant, "project:" + scope.ProjectID} {
			result, err := tx.ExecContext(ctx, `UPDATE import_source_capacity SET encoded_bytes=encoded_bytes-$1,decoded_bytes=decoded_bytes-$2,metadata_bytes=metadata_bytes-$3,reserved_jobs=reserved_jobs-1 WHERE scope=$4 AND encoded_bytes>=$1 AND decoded_bytes>=$2 AND metadata_bytes>=$3 AND reserved_jobs>0`, encoded, decoded, metadata, name)
			if err != nil {
				return err
			}
			if n, _ := result.RowsAffected(); n != 1 {
				return errors.New("import source capacity ledger mismatch")
			}
		}
	}
	if _, err := tx.ExecContext(ctx, `UPDATE import_source_cleanup SET state='purged',revision=revision+1,capacity_released=1 WHERE project_id=$1 AND job_id=$2 AND source_generation=$3 AND revision=$4`, scope.ProjectID, scope.JobID, scope.Generation, revision); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE import_uploads SET cleanup_state='purged',capacity_released=1,revision=revision+1 WHERE project_id=$1 AND id=$2 AND source_generation=$3`, scope.ProjectID, scope.JobID, scope.Generation); err != nil {
		return err
	}
	return tx.Commit()
}

// Called in the same project deletion transaction before job rows are removed.
func stageImportSourceCleanupTx(ctx context.Context, tx *sql.Tx, project string) error {
	if _, err := tx.ExecContext(ctx, `UPDATE import_uploads SET state='cancelled',cleanup_state='pending',revision=revision+1 WHERE project_id=$1 AND source_generation<>'' AND state IN ('uploading','queued','processing','paused')`, project); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `UPDATE import_source_cleanup SET state='pending',revision=revision+1 WHERE project_id=$1 AND state='active'`, project)
	return err
}

type retiredImportSourceWrite struct {
	Scope                    importsource.Scope
	StoreID, IntentID, State string
	After, MarkedAt          time.Time
	Round                    int64
}

func (m *importManager) listRetiredImportWrites(ctx context.Context, limit int) ([]retiredImportSourceWrite, error) {
	if limit < 1 || limit > 256 {
		return nil, apierr.New(400, "invalid source cleanup limit")
	}
	rows, err := m.db.QueryContext(ctx, `SELECT project_id,job_id,source_generation,store_id,id,state,deadline_ms,cleanup_rounds,cleanup_after_ms FROM import_source_writes WHERE state IN ('writing','retired') AND cleanup_complete=0 AND deadline_ms<=$1 AND cleanup_after_ms<=$3 ORDER BY deadline_ms,id LIMIT $2`, m.rules.clock().Add(-importSourceLateWriteWindow).UnixMilli(), limit, m.rules.clock().UnixMilli())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []retiredImportSourceWrite
	for rows.Next() {
		var w retiredImportSourceWrite
		var deadline, after int64
		if err := rows.Scan(&w.Scope.ProjectID, &w.Scope.JobID, &w.Scope.Generation, &w.StoreID, &w.IntentID, &w.State, &deadline, &w.Round, &after); err != nil {
			return nil, err
		}
		w.MarkedAt = time.UnixMilli(deadline)
		w.After = time.UnixMilli(max(deadline+importSourceLateWriteWindow.Milliseconds(), after))
		result = append(result, w)
	}
	return result, rows.Err()
}

func (m *importManager) finishRetiredImportWrite(ctx context.Context, w retiredImportSourceWrite) error {
	_, err := m.db.ExecContext(ctx, `UPDATE import_source_writes SET state='retired',cleanup_complete=1 WHERE id=$1 AND project_id=$2 AND job_id=$3 AND source_generation=$4 AND state IN ('writing','retired') AND deadline_ms<=$5 AND cleanup_rounds=1 AND cleanup_after_ms<=$6`, w.IntentID, w.Scope.ProjectID, w.Scope.JobID, w.Scope.Generation, m.rules.clock().Add(-importSourceLateWriteWindow).UnixMilli(), m.rules.clock().UnixMilli())
	return err
}

func (m *importManager) deferRetiredImportWrite(ctx context.Context, w retiredImportSourceWrite, until time.Time) error {
	minimum := m.rules.clock().Add(importSourceLateWriteWindow)
	if until.Before(minimum) {
		until = minimum
	}
	_, err := m.db.ExecContext(ctx, `UPDATE import_source_writes SET state='retired',cleanup_rounds=1,cleanup_after_ms=$1 WHERE id=$2 AND project_id=$3 AND job_id=$4 AND source_generation=$5 AND state IN ('writing','retired') AND deadline_ms<=$6`, until.UnixMilli(), w.IntentID, w.Scope.ProjectID, w.Scope.JobID, w.Scope.Generation, m.rules.clock().Add(-importSourceLateWriteWindow).UnixMilli())
	return err
}

func (m *importManager) postponeImportSourceCleanup(ctx context.Context, scope importsource.Scope, revision int64, until time.Time) error {
	result, err := m.db.ExecContext(ctx, `UPDATE import_source_cleanup SET after_ms=CASE WHEN after_ms<$1 THEN $1 ELSE after_ms END,revision=revision+1 WHERE project_id=$2 AND job_id=$3 AND source_generation=$4 AND revision=$5 AND state<>'purged'`, until.UnixMilli(), scope.ProjectID, scope.JobID, scope.Generation, revision)
	if err != nil {
		return err
	}
	if n, _ := result.RowsAffected(); n != 1 {
		return apierr.New(409, "import cleanup scope changed")
	}
	return nil
}

func (m *importManager) postponeRetiredImportWrite(ctx context.Context, w retiredImportSourceWrite, until time.Time) error {
	_, err := m.db.ExecContext(ctx, `UPDATE import_source_writes SET cleanup_after_ms=CASE WHEN cleanup_after_ms<$1 THEN $1 ELSE cleanup_after_ms END WHERE id=$2 AND project_id=$3 AND job_id=$4 AND source_generation=$5 AND state IN ('writing','retired') AND cleanup_complete=0`, until.UnixMilli(), w.IntentID, w.Scope.ProjectID, w.Scope.JobID, w.Scope.Generation)
	return err
}

func (m *importManager) advanceImportParserCleanup(ctx context.Context, scope importsource.Scope, revision int64, after string, complete bool) error {
	flag := 0
	if complete {
		flag = 1
	}
	result, err := m.db.ExecContext(ctx, `UPDATE import_source_cleanup SET parser_after_file=$1,parser_complete=$2,revision=revision+1 WHERE project_id=$3 AND job_id=$4 AND source_generation=$5 AND revision=$6 AND state IN ('fenced','scanning') AND parser_after_file<=$1`, after, flag, scope.ProjectID, scope.JobID, scope.Generation, revision)
	if err != nil {
		return err
	}
	if n, _ := result.RowsAffected(); n != 1 {
		return apierr.New(409, "import parser cleanup scope changed")
	}
	return nil
}

// A drained local project has no filesystem operation left that can publish a
// late rename. Keep the durable namespace and two inventory passes, while
// replacing provider deadlines with that stronger local completion evidence.
func (m *importManager) fenceDrainedLocalImportSourceCleanup(ctx context.Context, project string) error {
	if !m.drainedLocalImportSources(ctx, project) {
		return apierr.New(409, "local import source activity has not drained")
	}
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := m.writeLock(ctx, tx); err != nil {
		return err
	}
	var sealed bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM project_deletions WHERE project_id=$1) AND NOT EXISTS(SELECT 1 FROM import_uploads WHERE project_id=$1 AND state IN ('uploading','queued','processing','paused'))`, project).Scan(&sealed); err != nil {
		return err
	}
	if !sealed {
		return apierr.New(409, "local import project is not sealed for deletion")
	}
	now := m.rules.clock().UnixMilli()
	if _, err := tx.ExecContext(ctx, `UPDATE import_source_cleanup SET state=CASE WHEN state IN ('active','pending') THEN 'fenced' ELSE state END,after_ms=$1,write_deadline_ms=$1,marked_at_ms=CASE WHEN marked_at_ms=0 THEN $1 ELSE marked_at_ms END,revision=revision+1 WHERE project_id=$2 AND store_id=$3 AND state<>'purged'`, now, project, m.sourceStore.ID()); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE import_source_writes SET state='retired',error_code='cancelled' WHERE project_id=$1 AND store_id=$2 AND state='writing'`, project, m.sourceStore.ID()); err != nil {
		return err
	}
	return tx.Commit()
}

func (m *importManager) deferDrainedLocalImportSourceCleanup(ctx context.Context, scope importsource.Scope, revision int64) error {
	if !m.drainedLocalImportSources(ctx, scope.ProjectID) {
		return apierr.New(409, "local import source activity has not drained")
	}
	result, err := m.db.ExecContext(ctx, `UPDATE import_source_cleanup SET state='scanning',after_ms=$1,parser_after_file='',parser_complete=0,revision=revision+1 WHERE project_id=$2 AND job_id=$3 AND source_generation=$4 AND revision=$5 AND store_id=$6 AND state IN ('fenced','scanning') AND EXISTS(SELECT 1 FROM project_deletions WHERE project_id=$2) AND NOT EXISTS(SELECT 1 FROM import_uploads WHERE project_id=$2 AND state IN ('uploading','queued','processing','paused'))`, m.rules.clock().UnixMilli(), scope.ProjectID, scope.JobID, scope.Generation, revision, m.sourceStore.ID())
	if err != nil {
		return err
	}
	if n, _ := result.RowsAffected(); n != 1 {
		return apierr.New(409, "local import cleanup scope changed or project remains active")
	}
	return nil
}
