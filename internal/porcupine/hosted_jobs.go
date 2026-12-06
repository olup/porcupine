package porcupine

import (
	"context"
	"database/sql"
	"errors"
	"github.com/jackc/pgx/v5"
	"time"

	eventapi "github.com/olup/porcupine/internal/event"
)

type hostedJobKind string

const (
	hostedJobCompact  hostedJobKind = "compact"
	hostedJobSquash   hostedJobKind = "squash"
	hostedJobImport   hostedJobKind = "import"
	hostedJobExport   hostedJobKind = "export"
	hostedJobBackfill hostedJobKind = "backfill"
	hostedJobCleanup  hostedJobKind = "cleanup"
)

type hostedJob struct {
	ID, ProjectID, UnitKey   string
	Kind                     hostedJobKind
	PeriodKey                string
	Attempt                  int64
	LeaseOwner               string
	LeaseExpiresAt           time.Time
	InputRef, OutputManifest string
}

var errHostedJobLeaseLost = errors.New("hosted job attempt lease is no longer current")

type hostedJobQueue struct {
	control *sql.DB
}

func (q hostedJobQueue) enqueue(ctx context.Context, project string, kind hostedJobKind, unitKey, periodKey, inputRef string) error {
	tx, err := q.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := q.enqueueTx(ctx, tx, project, kind, unitKey, periodKey, inputRef); err != nil {
		return err
	}
	return tx.Commit()
}

func (q hostedJobQueue) enqueueTx(ctx context.Context, tx *sql.Tx, project string, kind hostedJobKind, unitKey, periodKey, inputRef string) error {
	if _, err := lockActiveHostedProject(ctx, tx, project); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO hosted_jobs(id,project_id,kind,unit_key,period_key,input_ref)
VALUES($1,$2,$3,$4,NULLIF($5,''),$6)
ON CONFLICT(project_id,kind,unit_key) WHERE state<>'done' DO NOTHING`, eventapi.NewID(), project, kind, unitKey, periodKey, inputRef)
	return err
}

func (q hostedJobQueue) claim(ctx context.Context, kind hostedJobKind, owner string, lease time.Duration) (hostedJob, bool, error) {
	if owner == "" || lease.Milliseconds() <= 0 {
		return hostedJob{}, false, errors.New("hosted job claim requires a worker incarnation and positive lease")
	}
	var job hostedJob
	var period sql.NullString
	err := q.control.QueryRowContext(ctx, `UPDATE hosted_jobs j SET state='running',lease_owner=$2,
 lease_expires_at=clock_timestamp()+$3::bigint*interval '1 millisecond',started_at=clock_timestamp(),
 attempt=j.attempt+1
WHERE j.id=(
 SELECT candidate.id FROM hosted_jobs candidate
 JOIN projects p ON p.id=candidate.project_id
 WHERE candidate.kind=$1 AND ((candidate.state='pending' AND candidate.available_at<=statement_timestamp())
  OR (candidate.state='running' AND candidate.lease_expires_at<=statement_timestamp()))
 AND NOT EXISTS(SELECT 1 FROM project_deletions d WHERE d.project_id=p.id)
 AND NOT EXISTS(SELECT 1 FROM tenant_deletions d WHERE d.tenant_id=p.tenant_id)
 AND EXISTS(SELECT 1 FROM hosted_worker_incarnations w WHERE w.incarnation_id=$2 AND w.expires_at>clock_timestamp())
 ORDER BY candidate.created_at,candidate.id
 FOR UPDATE OF candidate SKIP LOCKED LIMIT 1
)
RETURNING j.id,j.project_id,j.kind,j.unit_key,j.period_key,j.attempt,j.lease_owner,
 j.lease_expires_at,j.input_ref,j.output_manifest`, kind, owner, lease.Milliseconds()).Scan(
		&job.ID, &job.ProjectID, &job.Kind, &job.UnitKey, &period, &job.Attempt, &job.LeaseOwner,
		&job.LeaseExpiresAt, &job.InputRef, &job.OutputManifest)
	if errors.Is(err, sql.ErrNoRows) {
		return hostedJob{}, false, nil
	}
	job.PeriodKey = period.String
	return job, err == nil, err
}

// A row lock protects an attempt through the native catalog transaction. Take
// the active project locks first, in the same order as project deletion.
func (q hostedJobQueue) assertTx(ctx context.Context, tx *sql.Tx, job hostedJob) error {
	if _, err := lockActiveHostedProject(ctx, tx, job.ProjectID); err != nil {
		return err
	}
	var id string
	err := tx.QueryRowContext(ctx, `SELECT id FROM hosted_jobs WHERE `+hostedJobCurrent+` FOR UPDATE`,
		job.ID, job.ProjectID, job.Kind, job.Attempt, job.LeaseOwner).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return errHostedJobLeaseLost
	}
	return err
}

const hostedJobCurrent = `id=$1 AND project_id=$2 AND kind=$3 AND attempt=$4 AND lease_owner=$5
AND state='running' AND lease_expires_at>clock_timestamp()
AND EXISTS(SELECT 1 FROM hosted_worker_incarnations w WHERE w.incarnation_id=$5 AND w.expires_at>clock_timestamp())`

// recordInputTx binds the prepared unit to its immutable input reference
// before the first externally visible write. The caller holds the attempt lock.
func (q hostedJobQueue) recordInputTx(ctx context.Context, tx *sql.Tx, job hostedJob, ref string) error {
	result, err := tx.ExecContext(ctx, `UPDATE hosted_jobs SET input_ref=$6 WHERE `+hostedJobCurrent,
		job.ID, job.ProjectID, job.Kind, job.Attempt, job.LeaseOwner, ref)
	return hostedJobTransition(result, err)
}

func (q hostedJobQueue) renew(ctx context.Context, job hostedJob, lease time.Duration) error {
	if lease.Milliseconds() <= 0 {
		return errors.New("hosted job renewal requires a positive lease")
	}
	result, err := q.control.ExecContext(ctx, `UPDATE hosted_jobs SET lease_expires_at=clock_timestamp()+$6::bigint*interval '1 millisecond'
WHERE `+hostedJobCurrent, pgx.QueryExecModeExec, job.ID, job.ProjectID, job.Kind, job.Attempt, job.LeaseOwner, lease.Milliseconds())
	return hostedJobTransition(result, err)
}

func (q hostedJobQueue) finish(ctx context.Context, job hostedJob, manifest string) error {
	tx, err := q.control.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := q.finishTx(ctx, tx, job, manifest); err != nil {
		return err
	}
	return tx.Commit()
}

func (q hostedJobQueue) finishTx(ctx context.Context, tx *sql.Tx, job hostedJob, manifest string) error {
	if err := q.assertTx(ctx, tx, job); err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, `UPDATE hosted_jobs SET state='done',lease_owner=NULL,lease_expires_at=NULL,
 finished_at=clock_timestamp(),output_manifest=$6 WHERE `+hostedJobCurrent,
		job.ID, job.ProjectID, job.Kind, job.Attempt, job.LeaseOwner, manifest)
	return hostedJobTransition(result, err)
}

func (q hostedJobQueue) requeue(ctx context.Context, job hostedJob, delay time.Duration) error {
	if delay < 0 {
		return errors.New("hosted job retry delay must not be negative")
	}
	result, err := q.control.ExecContext(ctx, `UPDATE hosted_jobs SET state='pending',lease_owner=NULL,lease_expires_at=NULL,
 started_at=NULL,available_at=clock_timestamp()+$6::bigint*interval '1 millisecond'
WHERE `+hostedJobCurrent, job.ID, job.ProjectID, job.Kind, job.Attempt, job.LeaseOwner, delay.Milliseconds())
	return hostedJobTransition(result, err)
}

// Compact jobs carry exact planner-selected input IDs. A conflicting
// inventory is completed as obsolete so the scheduler can choose new inputs.
// A busy writer or transient error instead retries the same immutable unit.
// Activity acknowledgement is independent of lease ownership and deletes
// only the exact ticket after this attempt's I/O returned.
func (q hostedJobQueue) settleClaim(ctx context.Context, job hostedJob, activity, source string, delay time.Duration, obsolete bool) error {
	var changed bool
	err := q.control.QueryRowContext(ctx, `WITH transitioned AS (
 UPDATE hosted_jobs SET state=CASE WHEN $9 THEN 'done' ELSE 'pending' END,
 lease_owner=NULL,lease_expires_at=NULL,started_at=CASE WHEN $9 THEN started_at END,
 available_at=clock_timestamp()+$8::bigint*interval '1 millisecond',
 finished_at=CASE WHEN $9 THEN clock_timestamp() END,
 output_manifest=CASE WHEN $9 THEN '{"stale_input":true}' ELSE '' END
 WHERE `+hostedJobCurrent+` RETURNING project_id
), scheduled AS (
 UPDATE pc_native_compaction c SET next_attempt=(extract(epoch from clock_timestamp())*1000)::bigint
 FROM transitioned t WHERE $9 AND c.source_id=$7 AND c.project_id=t.project_id
 AND c.attempt_id=$1||':'||$4::text
), acknowledged AS (
 DELETE FROM hosted_project_activity WHERE project_id=$2 AND activity_id=$6
)
SELECT EXISTS(SELECT 1 FROM transitioned)`, pgx.QueryExecModeExec,
		job.ID, job.ProjectID, job.Kind, job.Attempt, job.LeaseOwner, activity, source, delay.Milliseconds(), obsolete).Scan(&changed)
	if err != nil {
		return err
	}
	if !changed {
		return errHostedJobLeaseLost
	}
	return nil
}

func hostedJobTransition(result sql.Result, err error) error {
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return errHostedJobLeaseLost
	}
	return nil
}

type hostedJobBacklog struct {
	Kind                 hostedJobKind
	ConfiguredSlots      int64
	Pending              int64
	Running              int64
	OldestPendingAt      time.Time
	ArrivalsPerMinute    float64
	CompletionsPerMinute float64
	MeanDurationSeconds  float64
}

func (q hostedJobQueue) backlog(ctx context.Context) ([]hostedJobBacklog, error) {
	rows, err := q.control.QueryContext(ctx, `WITH units AS (
 SELECT kind,created_at,state='pending' OR lease_expires_at<=statement_timestamp() AS pending
 FROM hosted_jobs WHERE state<>'done'
), totals AS (
 SELECT kind,count(*) FILTER(WHERE pending) AS pending,
 count(*) FILTER(WHERE NOT pending) AS running,min(created_at) FILTER(WHERE pending) AS oldest
 FROM units GROUP BY kind
), slots AS (
 SELECT coalesce(sum(compact_slots),0) AS compact,coalesce(sum(export_slots),0) AS export
 FROM hosted_worker_incarnations WHERE expires_at>statement_timestamp()
), arrivals AS (
 SELECT kind,count(*)::double precision/$1 AS rate FROM hosted_jobs
 WHERE created_at>=statement_timestamp()-$1*interval '1 minute'
 AND created_at<=statement_timestamp()
 GROUP BY kind
), completions AS (
 SELECT kind,count(*)::double precision/$1 AS rate,
 avg(extract(epoch FROM finished_at-started_at)) FILTER (
  WHERE output_manifest<>'{"stale_input":true}' AND finished_at>=started_at
 ) AS mean_duration
 FROM hosted_jobs WHERE state='done'
 AND finished_at>=statement_timestamp()-$1*interval '1 minute'
 AND finished_at<=statement_timestamp()
 GROUP BY kind
)
SELECT kinds.kind,case kinds.kind when 'compact' then slots.compact when 'export' then slots.export else 0 end,coalesce(t.pending,0),coalesce(t.running,0),t.oldest,
 coalesce(a.rate,0),coalesce(c.rate,0),coalesce(c.mean_duration,0)::double precision
FROM (VALUES ('compact'),('squash'),('import'),('export'),('backfill'),('cleanup')) AS kinds(kind)
LEFT JOIN totals t ON t.kind=kinds.kind CROSS JOIN slots
LEFT JOIN arrivals a ON a.kind=kinds.kind
LEFT JOIN completions c ON c.kind=kinds.kind ORDER BY kinds.kind`, hostedJobRateWindowMinutes)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []hostedJobBacklog
	for rows.Next() {
		var entry hostedJobBacklog
		var oldest sql.NullTime
		if err := rows.Scan(&entry.Kind, &entry.ConfiguredSlots, &entry.Pending, &entry.Running, &oldest,
			&entry.ArrivalsPerMinute, &entry.CompletionsPerMinute, &entry.MeanDurationSeconds); err != nil {
			return nil, err
		}
		entry.OldestPendingAt = oldest.Time
		result = append(result, entry)
	}
	return result, rows.Err()
}

// directFilesRetired returns net reduction in active files by project,
// using only successful direct commits with a complete immutable file set.
// Stale, native, older manifest formats and non-compaction jobs are excluded.
func (q hostedJobQueue) directFilesRetired(ctx context.Context, since, until time.Time) (map[string]int64, error) {
	rows, err := q.control.QueryContext(ctx, `WITH completed AS MATERIALIZED (
	SELECT project_id,output_manifest::jsonb AS manifest FROM hosted_jobs
	WHERE kind='compact' AND state='done' AND finished_at>$1 AND finished_at<=$2
	AND output_manifest LIKE '%"input_file_ids":%' AND output_manifest LIKE '%"objects":%'
)
SELECT project_id,coalesce(sum(jsonb_array_length(manifest->'input_file_ids')-
	jsonb_array_length(manifest->'objects')),0)::bigint
FROM completed
WHERE jsonb_typeof(manifest->'input_file_ids')='array' AND jsonb_typeof(manifest->'objects')='array'
GROUP BY project_id`, since, until)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	retired := make(map[string]int64)
	for rows.Next() {
		var project string
		var files int64
		if err := rows.Scan(&project, &files); err != nil {
			return nil, err
		}
		retired[project] = files
	}
	return retired, rows.Err()
}
