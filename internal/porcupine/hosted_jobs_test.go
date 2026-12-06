package porcupine

import (
	"database/sql"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/query"
)

func hostedJobsFixture(t *testing.T) hostedJobQueue {
	t.Helper()
	db, _ := sharedControlFixture(t)
	limits, _ := query.Normalize(nil)
	if err := initializeSharedControl(t.Context(), db, adminToken, limits, false); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(t.Context(), `
INSERT INTO projects(id,tenant_id,name,created_at)
VALUES('one','default','One','now'),('two','default','Two','now');
INSERT INTO hosted_worker_incarnations(incarnation_id,expires_at,reclaim_after,roles)
VALUES('a',clock_timestamp()+interval '10 minutes',clock_timestamp()+interval '11 minutes','jobs'),
      ('b',clock_timestamp()+interval '10 minutes',clock_timestamp()+interval '11 minutes','jobs');`); err != nil {
		t.Fatal(err)
	}
	return hostedJobQueue{control: db}
}

func TestSharedHostedJobLeaseAndRetry(t *testing.T) {
	t.Parallel()
	q := hostedJobsFixture(t)
	ctx := t.Context()
	for range 2 {
		if err := q.enqueue(ctx, "one", hostedJobCompact, "hour-1", "2026-12-05T08", "s3-reference"); err != nil {
			t.Fatal(err)
		}
	}
	if err := q.enqueue(ctx, "two", hostedJobImport, "import-1", "", "source-ref"); err != nil {
		t.Fatal(err)
	}
	claim := func(owner string) hostedJob {
		t.Helper()
		job, ok, err := q.claim(ctx, hostedJobCompact, owner, time.Minute)
		if err != nil || !ok {
			t.Fatalf("claim for %s: %v %v", owner, ok, err)
		}
		return job
	}
	first := claim("a")
	if first.ProjectID != "one" || first.UnitKey != "hour-1" || first.PeriodKey != "2026-12-05T08" ||
		first.InputRef != "s3-reference" || first.Attempt != 1 || first.LeaseOwner != "a" {
		t.Fatalf("unexpected job: %+v", first)
	}
	if _, ok, err := q.claim(ctx, hostedJobCompact, "b", time.Minute); err != nil || ok {
		t.Fatalf("duplicate claim: %v %v", ok, err)
	}
	if err := q.renew(ctx, first, 2*time.Minute); err != nil {
		t.Fatal(err)
	}
	var deadline time.Time
	if err := q.control.QueryRowContext(ctx, `SELECT lease_expires_at FROM hosted_jobs WHERE id=$1`, first.ID).Scan(&deadline); err != nil || !deadline.After(first.LeaseExpiresAt) {
		t.Fatalf("lease did not extend: %s %v", deadline, err)
	}
	if _, err := q.control.ExecContext(ctx, `UPDATE hosted_jobs SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=$1`, first.ID); err != nil {
		t.Fatal(err)
	}
	if err := q.renew(ctx, first, time.Minute); !errors.Is(err, errHostedJobLeaseLost) {
		t.Fatalf("expired renewal: %v", err)
	}
	second := claim("b")
	if second.ID != first.ID || second.Attempt != 2 {
		t.Fatalf("expired lease was not reclaimed: %+v", second)
	}
	for _, err := range []error{
		q.renew(ctx, first, time.Minute), q.finish(ctx, first, "stale"), q.requeue(ctx, first, 0),
	} {
		if !errors.Is(err, errHostedJobLeaseLost) {
			t.Fatalf("stale attempt unexpectedly transitioned: %v", err)
		}
	}
	if err := q.requeue(ctx, second, time.Hour); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := q.claim(ctx, hostedJobCompact, "a", time.Minute); ok || err != nil {
		t.Fatalf("delayed retry was claimed: %v %v", ok, err)
	}
	if _, err := q.control.ExecContext(ctx, `UPDATE hosted_jobs SET available_at=clock_timestamp() WHERE id=$1`, first.ID); err != nil {
		t.Fatal(err)
	}
	third := claim("a")
	if third.ID != first.ID || third.Attempt != 3 {
		t.Fatalf("retry attempt: %+v", third)
	}
	// Finishing in a transaction does not survive rollback of its native work.
	tx, err := q.control.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := q.finishTx(ctx, tx, third, "rolled-back"); err != nil {
		tx.Rollback()
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err := q.finish(ctx, third, "immutable-manifest"); err != nil {
		t.Fatal(err)
	}
	if err := q.finish(ctx, third, "already-done"); !errors.Is(err, errHostedJobLeaseLost) {
		t.Fatalf("repeated finish: %v", err)
	}
	if err := q.enqueue(ctx, "one", hostedJobCompact, "hour-1", "", "new-input"); err != nil {
		t.Fatal(err)
	}
	fourth := claim("b")
	if fourth.ID == first.ID || fourth.Attempt != 1 {
		t.Fatalf("next unit did not get a new ID: %+v", fourth)
	}
	var manifest, state string
	if err := q.control.QueryRowContext(ctx, `SELECT output_manifest,state FROM hosted_jobs WHERE id=$1`, first.ID).Scan(&manifest, &state); err != nil || manifest != "immutable-manifest" || state != "done" {
		t.Fatalf("completed unit evidence changed: %q %q %v", manifest, state, err)
	}
}

func TestSharedHostedJobClaimsAndProjectFence(t *testing.T) {
	t.Parallel()
	q := hostedJobsFixture(t)
	ctx := t.Context()
	for _, p := range []string{"one", "two"} {
		if err := q.enqueue(ctx, p, hostedJobCompact, "compaction", "", ""); err != nil {
			t.Fatal(err)
		}
	}
	var group sync.WaitGroup
	claims := make(chan hostedJob, 2)
	failures := make(chan error, 2)
	for _, owner := range []string{"a", "b"} {
		group.Go(func() {
			job, ok, err := q.claim(ctx, hostedJobCompact, owner, time.Minute)
			if err != nil {
				failures <- err
			} else if !ok {
				failures <- errors.New("eligible job missing")
			} else {
				claims <- job
			}
		})
	}
	group.Wait()
	close(claims)
	close(failures)
	for err := range failures {
		t.Fatal(err)
	}
	byProject := make(map[string]hostedJob)
	for job := range claims {
		byProject[job.ProjectID] = job
	}
	if len(byProject) != 2 {
		t.Fatalf("concurrent claims did not isolate projects: %+v", byProject)
	}
	// The same project row locked by admission is held while the deletion
	// tombstone is written, exactly as in project deletion.
	tx, err := q.control.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `SELECT id FROM projects WHERE id='one' FOR UPDATE;
INSERT INTO project_deletions(project_id,tenant_id,completed) VALUES('one','default',0)`); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := q.renew(ctx, byProject["one"], time.Minute); !errors.Is(err, errHostedJobLeaseLost) {
		t.Fatalf("fenced job still renewable: %v", err)
	}
	if err := q.finish(ctx, byProject["one"], ""); !errors.Is(err, errHostedProjectFenced) {
		t.Fatalf("fenced job still finishable: %v", err)
	}
	if err := q.enqueue(ctx, "one", hostedJobCompact, "new", "", ""); !errors.Is(err, errHostedProjectFenced) {
		t.Fatalf("fenced project accepted new job: %v", err)
	}
	if err := q.finish(ctx, byProject["two"], ""); err != nil {
		t.Fatalf("other project's work fenced: %v", err)
	}
	if _, err := q.control.ExecContext(ctx, `UPDATE hosted_worker_incarnations SET expires_at=clock_timestamp()-interval '1 second' WHERE incarnation_id='a'`); err != nil {
		t.Fatal(err)
	}
	if err := q.enqueue(ctx, "two", hostedJobCompact, "other", "", ""); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := q.claim(ctx, hostedJobCompact, "a", time.Minute); ok || err != nil {
		t.Fatalf("expired worker still claimed: %v %v", ok, err)
	}
}

func TestSharedHostedJobBacklogAndStateConstraints(t *testing.T) {
	t.Parallel()
	q := hostedJobsFixture(t)
	ctx := t.Context()
	for _, unit := range []string{"active", "pending", "expired"} {
		if err := q.enqueue(ctx, "one", hostedJobCompact, unit, "", ""); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 {
		if _, ok, err := q.claim(ctx, hostedJobCompact, "a", time.Minute); err != nil || !ok {
			t.Fatalf("claim: %v %v", ok, err)
		}
	}
	if _, err := q.control.ExecContext(ctx, `UPDATE hosted_jobs SET lease_expires_at=clock_timestamp()-interval '1 second'
WHERE id=(SELECT id FROM hosted_jobs WHERE state='running' LIMIT 1)`); err != nil {
		t.Fatal(err)
	}
	// An expired runner contributes no capacity. A serving parent and a
	// pre-capacity worker register zero; a child contributes its own slots.
	if _, err := q.control.ExecContext(ctx, `UPDATE hosted_worker_incarnations SET compact_slots=3,export_slots=1 WHERE incarnation_id='a';
UPDATE hosted_worker_incarnations SET export_slots=2 WHERE incarnation_id='b';
INSERT INTO hosted_worker_incarnations(incarnation_id,roles,expires_at,reclaim_after,compact_slots,export_slots)
VALUES ('expired','jobs',clock_timestamp()-interval '1 minute',clock_timestamp()+interval '2 minutes',10,10),
 ('parent','capture,query',clock_timestamp()+interval '1 minute',clock_timestamp()+interval '2 minutes',0,0),
 ('legacy','jobs',clock_timestamp()+interval '1 minute',clock_timestamp()+interval '2 minutes',0,0)`); err != nil {
		t.Fatal(err)
	}
	backlog, err := q.backlog(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(backlog) != 6 {
		t.Fatalf("missing kinds: %+v", backlog)
	}
	for _, item := range backlog {
		if item.Kind == hostedJobCompact {
			if item.ConfiguredSlots != 3 || item.Pending != 2 || item.Running != 1 || item.OldestPendingAt.IsZero() {
				t.Fatalf("unexpected compact backlog: %+v", item)
			}
		} else if item.Pending != 0 || item.Running != 0 || !item.OldestPendingAt.IsZero() {
			t.Fatalf("unexpected unused kind backlog: %+v", item)
		} else if item.Kind == hostedJobExport && item.ConfiguredSlots != 3 || item.Kind != hostedJobExport && item.ConfiguredSlots != 0 {
			t.Fatalf("unexpected unused kind capacity: %+v", item)
		}
	}
	for _, stmt := range []string{
		`UPDATE hosted_jobs SET attempt=-1 WHERE state='running'`,
		`UPDATE hosted_jobs SET lease_owner=NULL WHERE state='running'`,
		`UPDATE hosted_jobs SET lease_expires_at=clock_timestamp() WHERE state='pending'`,
		`UPDATE hosted_jobs SET finished_at=clock_timestamp() WHERE state='running'`,
		`UPDATE hosted_jobs SET kind='invalid'`,
	} {
		if _, err := q.control.ExecContext(ctx, stmt); err == nil {
			t.Fatalf("invalid state accepted: %s", stmt)
		}
	}
	var role string
	if err := q.control.QueryRowContext(ctx, `INSERT INTO hosted_worker_incarnations(incarnation_id,expires_at,reclaim_after)
VALUES('legacy-default',clock_timestamp()+interval '1 hour',clock_timestamp()+interval '2 hours') RETURNING roles`).Scan(&role); err != nil || role != "capture,query,jobs" {
		t.Fatalf("legacy worker role default: %s %v", role, err)
	}
	var missing sql.NullString
	if err := q.control.QueryRowContext(ctx, `SELECT period_key FROM hosted_jobs LIMIT 1`).Scan(&missing); err != nil || missing.Valid {
		t.Fatalf("absent period storage: %v %v", missing, err)
	}
}

func TestSharedHostedJobMigration(t *testing.T) {
	t.Parallel()
	fresh := hostedJobsFixture(t).control
	upgraded, _ := sharedControlFixture(t)
	ctx := t.Context()
	for _, step := range sharedControlSteps[:40] {
		if _, err := upgraded.ExecContext(ctx, step); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := upgraded.ExecContext(ctx, `
INSERT INTO metadata(key,value) VALUES('schema_version','40');
INSERT INTO hosted_worker_incarnations(incarnation_id,expires_at,reclaim_after)
VALUES('before-upgrade',clock_timestamp()+interval '1 hour',clock_timestamp()+interval '2 hours');`); err != nil {
		t.Fatal(err)
	}
	limits, _ := query.Normalize(nil)
	if err := initializeSharedControl(ctx, upgraded, adminToken, limits, false); err != nil {
		t.Fatal(err)
	}
	var role string
	var compactSlots, exportSlots int
	if err := upgraded.QueryRowContext(ctx, `SELECT roles,compact_slots,export_slots FROM hosted_worker_incarnations WHERE incarnation_id='before-upgrade'`).Scan(&role, &compactSlots, &exportSlots); role != "capture,query,jobs" || compactSlots != 0 || exportSlots != 0 || err != nil {
		t.Fatalf("migration did not preserve incarnation: %s %d %d %v", role, compactSlots, exportSlots, err)
	}
	shape := func(db *sql.DB) string {
		t.Helper()
		var result string
		err := db.QueryRowContext(ctx, `WITH definitions AS (
 SELECT table_name||':'||column_name||':'||data_type||':'||is_nullable||':'||coalesce(column_default,'') AS def
 FROM information_schema.columns WHERE table_schema=current_schema() AND table_name IN ('hosted_jobs','hosted_worker_incarnations')
 UNION ALL
 SELECT conname||':'||pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid IN ('hosted_jobs'::regclass,'hosted_worker_incarnations'::regclass)
 UNION ALL
 SELECT indexdef FROM pg_indexes WHERE schemaname=current_schema() AND tablename='hosted_jobs'
 UNION ALL
 SELECT pg_get_triggerdef(oid) FROM pg_trigger WHERE tgrelid='project_deletions'::regclass AND tgname='hosted_jobs_project_fence'
)
SELECT string_agg(def,E'\\n' ORDER BY def) FROM definitions`).Scan(&result)
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	if got, want := shape(upgraded), shape(fresh); got != want {
		t.Fatalf("upgraded schema differs from fresh schema\n%s\nwant\n%s", got, want)
	}
}

func TestSharedHostedJobBacklogRecentRates(t *testing.T) {
	t.Parallel()
	q := hostedJobsFixture(t)
	ctx := t.Context()
	// Keep recent and old units in both projects. A recent stale claim
	// counts as a queue departure, but not as a successful unit duration.
	// An expired running lease stays pending, not a completed unit.
	if _, err := q.control.ExecContext(ctx, `INSERT INTO hosted_jobs
 (id,project_id,kind,unit_key,state,attempt,created_at,started_at,finished_at,output_manifest,lease_owner,lease_expires_at,available_at)
VALUES
 ('a','one','compact','a','done',1,statement_timestamp()-interval '2 minutes',statement_timestamp()-interval '62 seconds',statement_timestamp()-interval '60 seconds','manifest',NULL,NULL,statement_timestamp()),
 ('b','two','compact','b','done',2,statement_timestamp()-interval '6 minutes',statement_timestamp()-interval '64 seconds',statement_timestamp()-interval '60 seconds','manifest',NULL,NULL,statement_timestamp()),
 ('stale','one','compact','stale','done',1,statement_timestamp()-interval '1 minute',statement_timestamp()-interval '59 seconds',statement_timestamp()-interval '1 second','{"stale_input":true}',NULL,NULL,statement_timestamp()),
 ('old','two','compact','old','done',1,statement_timestamp()-interval '9 minutes',statement_timestamp()-interval '8 minutes',statement_timestamp()-interval '7 minutes','manifest',NULL,NULL,statement_timestamp()),
 ('waiting','one','compact','waiting','pending',1,statement_timestamp()-interval '2 minutes',NULL,NULL,'',NULL,NULL,statement_timestamp()+interval '1 minute'),
 ('expired','two','compact','expired','running',1,statement_timestamp()-interval '3 minutes',statement_timestamp()-interval '2 minutes',NULL,'','a',statement_timestamp()-interval '1 second',statement_timestamp()),
 ('active','one','compact','active','running',1,statement_timestamp()-interval '6 minutes',statement_timestamp()-interval '1 second',NULL,'','b',statement_timestamp()+interval '1 minute',statement_timestamp()),
 ('import','two','import','import','done',1,statement_timestamp()-interval '3 minutes',statement_timestamp()-interval '1 minute',statement_timestamp()-interval '52 seconds','manifest',NULL,NULL,statement_timestamp())`); err != nil {
		t.Fatal(err)
	}
	backlog, err := q.backlog(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range backlog {
		switch item.Kind {
		case hostedJobCompact:
			if item.Pending != 2 || item.Running != 1 || item.ArrivalsPerMinute != 0.8 ||
				item.CompletionsPerMinute != 0.6 || item.MeanDurationSeconds != 3 {
				t.Fatalf("compact rates and durations: %+v", item)
			}
		case hostedJobImport:
			if item.Pending != 0 || item.Running != 0 || item.ArrivalsPerMinute != 0.2 ||
				item.CompletionsPerMinute != 0.2 || item.MeanDurationSeconds != 8 {
				t.Fatalf("import rates and durations: %+v", item)
			}
		default:
			if item.ArrivalsPerMinute != 0 || item.CompletionsPerMinute != 0 || item.MeanDurationSeconds != 0 {
				t.Fatalf("unused kind rates: %+v", item)
			}
		}
	}
}

func TestSharedHostedJobDirectRetirementWindow(t *testing.T) {
	t.Parallel()
	q := hostedJobsFixture(t)
	ctx := t.Context()
	if _, err := q.control.ExecContext(ctx, `INSERT INTO hosted_jobs
(id,project_id,kind,unit_key,state,attempt,started_at,finished_at,output_manifest)
VALUES
 ('direct-a','one','compact','a','done',1,statement_timestamp()-interval '2 minutes',statement_timestamp()-interval '1 minute','{"snapshot":42,"objects":["a"],"input_file_ids":[1,2,3,4]}'),
 ('direct-b','two','compact','b','done',1,statement_timestamp()-interval '2 minutes',statement_timestamp()-interval '1 minute','{"snapshot":43,"objects":["b","c"],"input_file_ids":[7,8,9]}'),
 ('stale','one','compact','stale','done',1,statement_timestamp()-interval '2 minutes',statement_timestamp()-interval '1 minute','{"stale_input":true}'),
 ('native','one','compact','native','done',1,statement_timestamp()-interval '2 minutes',statement_timestamp()-interval '1 minute','{"native_fallback":true,"files_processed":100,"files_created":1}'),
 ('old-format','one','compact','old-format','done',1,statement_timestamp()-interval '2 minutes',statement_timestamp()-interval '1 minute','{"snapshot":44,"objects":["d"]}'),
 ('other-kind','one','import','other-kind','done',1,statement_timestamp()-interval '2 minutes',statement_timestamp()-interval '1 minute','{"snapshot":45,"objects":["e"],"input_file_ids":[1,2,3,4]}'),
 ('outside','one','compact','outside','done',1,statement_timestamp()-interval '8 minutes',statement_timestamp()-interval '7 minutes','{"snapshot":46,"objects":["f"],"input_file_ids":[1,2,3,4]}')`); err != nil {
		t.Fatal(err)
	}
	at := time.Now()
	retired, err := q.directFilesRetired(ctx, at.Add(-5*time.Minute), at)
	if err != nil || len(retired) != 2 || retired["one"] != 3 || retired["two"] != 1 {
		t.Fatalf("net files retired = %+v, %v", retired, err)
	}
}
