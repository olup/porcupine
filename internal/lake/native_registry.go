package lake

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/olup/porcupine/internal/event"
)

type nativeProjectRecord struct {
	ProjectID, CatalogID string
	Ready, Deleted       bool
}

type nativeCleanupAttempt struct {
	ProjectID, ID string
}

type nativeCleanupSummary struct {
	Registered, Completed, Failed, Running int
	LastAttempt, LastSuccess               int64
	SnapshotsExpired, FilesDeleted         int64
	LastError                              string
	Waiting                                [5]int
}

var cleanupWaitingReasons = [5]string{
	CleanupWaitingReason(ErrCleanupFloorNotConfigured),
	CleanupWaitingReason(ErrCleanupFloorOlderThanInventory),
	CleanupWaitingReason(ErrCleanupGraceNotElapsed),
	CleanupWaitingReason(ErrCleanupFloorInvalid),
	CleanupWaitingReason(ErrCleanupPolicyInvalid),
}

func (s nativeCleanupSummary) waitingCount() (n int) {
	for _, count := range s.Waiting {
		n += count
	}
	return n
}

func (s nativeCleanupSummary) waitingReasons() map[string]int {
	reasons := make(map[string]int)
	for i, reason := range cleanupWaitingReasons {
		if s.Waiting[i] != 0 {
			reasons[reason] = s.Waiting[i]
		}
	}
	return reasons
}

// lookup never creates a catalog: proof recovery must not turn an unknown
// project into a new writable stream. ensure is only for authorized bootstrap.
type nativeRegistry interface {
	sourceID(context.Context) (string, error)
	lookup(context.Context, string) (nativeProjectRecord, error)
	ensure(context.Context, string) (nativeProjectRecord, error)
	markReady(context.Context, string) error
	deleting(context.Context, string) (bool, error)
	claimCleanup(context.Context, time.Time, time.Time) (nativeCleanupAttempt, error)
	finishCleanup(context.Context, nativeCleanupAttempt, string, time.Time, time.Time) error
	cleanupSummary(context.Context) (nativeCleanupSummary, error)
}

type sqliteNativeRegistry struct{ db *sql.DB }

func (r *sqliteNativeRegistry) sourceID(ctx context.Context) (string, error) {
	var id string
	err := r.db.QueryRowContext(ctx, "SELECT id FROM source").Scan(&id)
	return id, err
}
func (r *sqliteNativeRegistry) lookup(ctx context.Context, project string) (nativeProjectRecord, error) {
	p := nativeProjectRecord{ProjectID: project}
	err := r.db.QueryRowContext(ctx, `SELECT id,ready,EXISTS(SELECT 1 FROM deleting_projects WHERE project_id=?) FROM catalogs WHERE project_id=?`, project, project).Scan(&p.CatalogID, &p.Ready, &p.Deleted)
	return p, err
}
func (r *sqliteNativeRegistry) ensure(ctx context.Context, project string) (nativeProjectRecord, error) {
	p, err := r.lookup(ctx, project)
	if errors.Is(err, sql.ErrNoRows) {
		p.CatalogID = event.NewID()
		_, err = r.db.ExecContext(ctx, "INSERT INTO catalogs(project_id,id) VALUES(?,?)", project, p.CatalogID)
	}
	return p, err
}
func (r *sqliteNativeRegistry) markReady(ctx context.Context, project string) error {
	_, err := r.db.ExecContext(ctx, "UPDATE catalogs SET ready=1 WHERE project_id=?", project)
	return err
}
func (r *sqliteNativeRegistry) deleting(ctx context.Context, project string) (bool, error) {
	var deleted bool
	err := r.db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM deleting_projects WHERE project_id=?)", project).Scan(&deleted)
	return deleted, err
}
func (r *sqliteNativeRegistry) claimCleanup(ctx context.Context, at, next time.Time) (nativeCleanupAttempt, error) {
	var a nativeCleanupAttempt
	err := r.db.QueryRowContext(ctx, `SELECT c.project_id FROM catalogs c LEFT JOIN cleanup_progress p ON p.project_id=c.project_id
WHERE c.ready=1 AND NOT EXISTS(SELECT 1 FROM deleting_projects d WHERE d.project_id=c.project_id) AND (p.next_attempt IS NULL OR p.next_attempt<=?)
ORDER BY COALESCE(p.last_attempt,0),c.project_id LIMIT 1`, at.UnixMilli()).Scan(&a.ProjectID)
	if err != nil {
		return a, err
	}
	_, err = r.db.ExecContext(ctx, `INSERT INTO cleanup_progress(project_id,next_attempt,last_attempt,state) VALUES(?,?,?,'running')
ON CONFLICT(project_id) DO UPDATE SET next_attempt=excluded.next_attempt,last_attempt=excluded.last_attempt,state='running'`, a.ProjectID, next.UnixMilli(), at.UnixMilli())
	return a, err
}
func (r *sqliteNativeRegistry) finishCleanup(ctx context.Context, a nativeCleanupAttempt, state string, completed, next time.Time) error {
	if state == "ok" {
		_, err := r.db.ExecContext(ctx, `UPDATE cleanup_progress SET state='ok',failed=0,last_success=?,next_attempt=? WHERE project_id=?`, completed.UnixMilli(), next.UnixMilli(), a.ProjectID)
		return err
	}
	_, err := r.db.ExecContext(ctx, `UPDATE cleanup_progress SET state=?,failed=CASE WHEN ?='failed' THEN 1 ELSE failed END WHERE project_id=?`, state, state, a.ProjectID)
	return err
}
func (r *sqliteNativeRegistry) cleanupSummary(ctx context.Context) (nativeCleanupSummary, error) {
	var s nativeCleanupSummary
	err := r.db.QueryRowContext(ctx, `SELECT count(*),COALESCE(sum(p.last_success>0),0),COALESCE(sum(p.failed),0),COALESCE(sum(p.state='running'),0),COALESCE(max(p.last_attempt),0),COALESCE(max(p.last_success),0)
FROM catalogs c LEFT JOIN cleanup_progress p ON p.project_id=c.project_id WHERE c.ready=1`).Scan(&s.Registered, &s.Completed, &s.Failed, &s.Running, &s.LastAttempt, &s.LastSuccess)
	return s, err
}

type postgresNativeRegistry struct {
	db                  *sql.DB
	source, fingerprint string
	timeout             time.Duration
}

func (r *postgresNativeRegistry) metadataContext(ctx context.Context) (context.Context, context.CancelFunc) {
	timeout := r.timeout
	if timeout == 0 {
		timeout = time.Duration(defaultDuckLakeMetadataTimeoutSeconds) * time.Second
	}
	return context.WithTimeout(ctx, timeout)
}

func (r *postgresNativeRegistry) sourceID(ctx context.Context) (string, error) {
	ctx, cancel := r.metadataContext(ctx)
	defer cancel()
	var fingerprint string
	if err := r.db.QueryRowContext(ctx, `SELECT fingerprint FROM pc_native_sources WHERE source_id=$1`, r.source).Scan(&fingerprint); err != nil {
		return "", err
	}
	if fingerprint != r.fingerprint {
		return "", errors.New("shared analytical storage configuration changed")
	}
	return r.source, nil
}
func (r *postgresNativeRegistry) lookup(ctx context.Context, project string) (nativeProjectRecord, error) {
	ctx, cancel := r.metadataContext(ctx)
	defer cancel()
	p := nativeProjectRecord{ProjectID: project}
	err := r.db.QueryRowContext(ctx, `SELECT catalog_id,ready<>0,deleted<>0 FROM pc_native_projects WHERE source_id=$1 AND project_id=$2`, r.source, project).Scan(&p.CatalogID, &p.Ready, &p.Deleted)
	if err == nil && p.CatalogID != SharedNativeCatalogID(r.source, project) {
		return p, errors.New("shared analytical catalog identity changed")
	}
	return p, err
}
func (r *postgresNativeRegistry) ensure(ctx context.Context, project string) (nativeProjectRecord, error) {
	ctx, cancel := r.metadataContext(ctx)
	defer cancel()
	_, err := r.db.ExecContext(ctx, `INSERT INTO pc_native_projects(source_id,project_id,catalog_id) VALUES($1,$2,$3) ON CONFLICT DO NOTHING`, r.source, project, SharedNativeCatalogID(r.source, project))
	if err != nil {
		return nativeProjectRecord{}, err
	}
	return r.lookup(ctx, project)
}
func (r *postgresNativeRegistry) markReady(ctx context.Context, project string) error {
	ctx, cancel := r.metadataContext(ctx)
	defer cancel()
	// A cancelled client query can return while PostgreSQL is still waiting
	// for the row lock. Publish readiness only after the update succeeds within
	// the metadata deadline.
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var ready bool
	if err := tx.QueryRowContext(ctx, `
WITH ready AS (
 UPDATE pc_native_projects SET ready=1
 WHERE source_id=$1 AND project_id=$2 AND deleted=0 RETURNING source_id,project_id
), scheduled AS (
 INSERT INTO pc_native_compaction(source_id,project_id,attempt_id,next_attempt,last_attempt,state)
 SELECT source_id,project_id,'',0,0,'ok' FROM ready ON CONFLICT DO NOTHING
)
SELECT EXISTS(SELECT 1 FROM ready)`, r.source, project).Scan(&ready); err != nil {
		return err
	}
	if !ready {
		return errSharedNativeDeleted
	}
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return tx.Commit()
}
func (r *postgresNativeRegistry) deleting(ctx context.Context, project string) (bool, error) {
	p, err := r.lookup(ctx, project)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return p.Deleted, err
}
func (r *postgresNativeRegistry) claimCleanup(ctx context.Context, at, next time.Time) (nativeCleanupAttempt, error) {
	return r.claimDue(ctx, "pc_native_cleanup", at, next)
}

// table is one of the registry-owned schedule tables, never a request input.
func nativeDueProjects(table string) string {
	return `FROM pc_native_projects c
LEFT JOIN ` + table + ` p ON p.source_id=c.source_id AND p.project_id=c.project_id
WHERE c.source_id=$1 AND c.ready=1 AND c.deleted=0 AND (p.next_attempt IS NULL OR p.next_attempt<=$2)`
}

func (r *postgresNativeRegistry) claimDue(ctx context.Context, table string, at, next time.Time) (nativeCleanupAttempt, error) {
	ctx, cancel := r.metadataContext(ctx)
	defer cancel()
	a := nativeCleanupAttempt{ID: event.NewID()}
	// A cancelled client query can return while PostgreSQL is still waiting
	// on a schedule row. Commit only after the claim returns within the deadline.
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return a, err
	}
	defer tx.Rollback()
	// The project row may become lockable after a concurrent claim commits.
	// Recheck the actual conflict row even if the candidate snapshot was stale.
	var valid bool
	var project sql.NullString
	err = tx.QueryRowContext(ctx, `WITH source AS MATERIALIZED (
SELECT 1 FROM pc_native_sources WHERE source_id=$1 AND fingerprint=$5 AND source_id<>''
), candidate AS (
SELECT c.source_id,c.project_id `+nativeDueProjects(table)+`
AND EXISTS(SELECT 1 FROM source)
ORDER BY coalesce(p.last_attempt,0),c.project_id FOR UPDATE OF c SKIP LOCKED LIMIT 1
), claimed AS (
INSERT INTO `+table+`(source_id,project_id,attempt_id,next_attempt,last_attempt,state)
SELECT source_id,project_id,$3,$4,$2,'running' FROM candidate
ON CONFLICT(source_id,project_id) DO UPDATE
SET attempt_id=excluded.attempt_id,next_attempt=excluded.next_attempt,last_attempt=excluded.last_attempt,state='running'
WHERE `+table+`.next_attempt<=$2
RETURNING project_id
)
SELECT EXISTS(SELECT 1 FROM source),p.project_id FROM (SELECT 1) v LEFT JOIN claimed p ON true`,
		r.source, at.UnixMilli(), a.ID, next.UnixMilli(), r.fingerprint).Scan(&valid, &project)
	if err != nil {
		return a, err
	}
	if !valid {
		return a, errors.New("DuckLake source unavailable")
	}
	if !project.Valid {
		return a, sql.ErrNoRows
	}
	a.ProjectID = project.String
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return a, context.DeadlineExceeded
	}
	return a, tx.Commit()
}
func (r *postgresNativeRegistry) finishCleanup(ctx context.Context, a nativeCleanupAttempt, state string, completed, next time.Time) error {
	ctx, cancel := r.metadataContext(ctx)
	defer cancel()
	result, err := r.db.ExecContext(ctx, `UPDATE pc_native_cleanup SET state=$1,
failed=CASE WHEN $1='ok' THEN 0 WHEN $1='failed' THEN 1 ELSE failed END,
last_success=CASE WHEN $1='ok' THEN $2 ELSE last_success END,
next_attempt=CASE WHEN $1='ok' THEN $3 ELSE next_attempt END
WHERE source_id=$4 AND project_id=$5 AND attempt_id=$6 AND state='running'`, state, completed.UnixMilli(), next.UnixMilli(), r.source, a.ProjectID, a.ID)
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err == nil && count != 1 {
		return errors.New("native cleanup attempt was superseded")
	}
	return err
}
func (r *postgresNativeRegistry) cleanupSummary(ctx context.Context) (nativeCleanupSummary, error) {
	ctx, cancel := r.metadataContext(ctx)
	defer cancel()
	var s nativeCleanupSummary
	// last_error holds a stable code, never native error text. A later
	// successful pass clears it for that catalog.
	err := r.db.QueryRowContext(ctx, `SELECT count(*),count(*) FILTER(WHERE p.last_success>0),
coalesce(sum(p.failed),0),count(*) FILTER(WHERE p.state='running'),coalesce(max(p.last_attempt),0),coalesce(max(p.last_success),0),
coalesce(sum(p.snapshots_expired),0),coalesce(sum(p.files_deleted),0),
coalesce((array_agg(p.last_error ORDER BY p.last_attempt DESC) FILTER(WHERE p.last_error<>''))[1],''),
count(*) FILTER(WHERE p.state='waiting' AND p.waiting_reason=$2),
count(*) FILTER(WHERE p.state='waiting' AND p.waiting_reason=$3),
count(*) FILTER(WHERE p.state='waiting' AND p.waiting_reason=$4),
count(*) FILTER(WHERE p.state='waiting' AND p.waiting_reason=$5),
count(*) FILTER(WHERE p.state='waiting' AND p.waiting_reason=$6)
FROM pc_native_projects c LEFT JOIN pc_native_cleanup p ON p.source_id=c.source_id AND p.project_id=c.project_id
WHERE c.source_id=$1 AND c.ready=1 AND c.deleted=0`, r.source,
		cleanupWaitingReasons[0], cleanupWaitingReasons[1], cleanupWaitingReasons[2], cleanupWaitingReasons[3], cleanupWaitingReasons[4]).
		Scan(&s.Registered, &s.Completed, &s.Failed, &s.Running, &s.LastAttempt, &s.LastSuccess,
			&s.SnapshotsExpired, &s.FilesDeleted, &s.LastError, &s.Waiting[0], &s.Waiting[1], &s.Waiting[2], &s.Waiting[3], &s.Waiting[4])
	return s, err
}
