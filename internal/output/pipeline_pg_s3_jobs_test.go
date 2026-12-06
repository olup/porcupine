package output

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	lakeapi "github.com/olup/porcupine/internal/lake"
)

type hostedScheduledJobTestReader struct{}

func (hostedScheduledJobTestReader) CaptureExportSnapshot(context.Context, string) (lakeapi.ExportSnapshot, error) {
	panic("unexpected snapshot capture")
}

func (hostedScheduledJobTestReader) ExportWindowAtSnapshot(context.Context, string, string, map[string]string, lakeapi.AnalyticalWindow, lakeapi.ExportSnapshot, int64, lakeapi.ExportStreamCallbacks) (lakeapi.ExportStreamResult, error) {
	panic("unexpected analytical export")
}

func TestSharedHostedScheduledJobFencesWindowAndCreator(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, effects := pipelineFixture(t)
	_, err := db.Exec(PipelineJobsPostgresSchemaV1 + ScheduledPipelinePostgresSchemaV1 + `
CREATE TABLE hosted_jobs(project_id TEXT,kind TEXT,unit_key TEXT,input_ref TEXT,state TEXT,PRIMARY KEY(project_id,unit_key));
INSERT INTO hosted_pipeline_configs(project_id,id,tenant_id,name,config,secret,created_at_ms,kind)
VALUES ('project','pipeline','tenant','Scheduled export','{}','',0,'s3');
INSERT INTO hosted_s3_pipeline_state(project_id,pipeline_id,cursor_ms,interval_ms)
VALUES ('project','pipeline',0,60000);`)
	if err != nil {
		t.Fatal(err)
	}
	clock := time.UnixMilli(59999)
	jobs, err := NewHostedPipelines(HostedPipelineDependencies{
		PipelineDependencies: PipelineDependencies{Control: db, Clock: func() time.Time { return clock },
			Acquire: func(context.Context) (func(), bool) { return func() {}, true }},
		Effects: effects,
		ProjectTransaction: func(ctx context.Context, _ string, run func(context.Context, *sql.Tx) error) error {
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				return err
			}
			defer tx.Rollback()
			if err = run(ctx, tx); err != nil {
				return err
			}
			return tx.Commit()
		},
		Scheduled: HostedScheduledDependencies{
			Reader: hostedScheduledJobTestReader{},
			SnapshotCut: func(context.Context, string, func(context.Context, ExportControlTx) error) error {
				panic("unexpected snapshot cut")
			},
			BeginAttemptTx: func(context.Context, *sql.Tx, string, string) error { panic("unexpected attempt") },
			EndAttempt:     func(context.Context, string, string) error { panic("unexpected attempt") },
		},
	}, &PipelineConfig{Key: bytes.Repeat([]byte{1}, 32)})
	if err != nil {
		t.Fatal(err)
	}
	var enqueued int
	enqueue := func(ctx context.Context, tx *sql.Tx, project, key, ref string) error {
		enqueued++
		_, err := tx.ExecContext(ctx, `INSERT INTO hosted_jobs VALUES($1,'export',$2,$3,'pending') ON CONFLICT DO NOTHING`, project, key, ref)
		return err
	}
	schedule := func() {
		t.Helper()
		if err := jobs.ScheduleHostedJobs(ctx, enqueue); err != nil {
			t.Fatal(err)
		}
	}
	schedule()
	if n := pipelineCount(t, db, `SELECT count(*) FROM hosted_jobs`); n != 0 {
		t.Fatal("open receipt window was scheduled")
	}
	clock = time.UnixMilli(60000)
	schedule()
	schedule()
	if enqueued != 1 {
		t.Fatal("scheduler re-enqueued an active envelope")
	}
	if n := pipelineCount(t, db, `SELECT count(*) FROM hosted_jobs WHERE project_id='project' AND unit_key='pipeline:pipeline:0' AND input_ref=unit_key`); n != 1 {
		t.Fatal("closed window has no unique envelope")
	}
	// Neither scheduling nor an obsolete or foreign envelope may create a run.
	for _, target := range [][2]string{{"other", "pipeline:pipeline:0"}, {"project", "pipeline:pipeline:-60000"}} {
		if done, err := jobs.RunHostedJob(ctx, target[0], target[1], nil); err != nil || !done {
			t.Fatalf("stale envelope completed=%v err=%v", done, err)
		}
	}
	if n := pipelineCount(t, db, `SELECT count(*) FROM hosted_s3_pipeline_runs`); n != 0 {
		t.Fatal("scheduler captured a snapshot")
	}
	// A due run already has its retained snapshot. Losing the envelope lease
	// before claim must not increment its attempt, read any data or mark it done.
	if _, err := db.Exec(`
INSERT INTO hosted_s3_pipeline_runs(id,project_id,pipeline_id,window_start_ms,window_end_ms,snapshot_catalog_id,snapshot_version,state,created_at_ms,reserved_bytes)
VALUES ('run','project','pipeline',0,60000,'catalog',1,'queued',0,1);
UPDATE access_keys SET revoked_at='revoked' WHERE id='creator';`); err != nil {
		t.Fatal(err)
	}
	leaseLost := errors.New("lease lost")
	if done, err := jobs.RunHostedJob(ctx, "project", "pipeline:pipeline:0", func(context.Context, *sql.Tx) error { return leaseLost }); !errors.Is(err, leaseLost) || done {
		t.Fatalf("lost lease completed=%v err=%v", done, err)
	}
	if n := pipelineCount(t, db, `SELECT count(*) FROM hosted_s3_pipeline_runs WHERE state='queued' AND attempts=0`); n != 1 {
		t.Fatal("stale claim mutated run")
	}
	if done, err := jobs.RunHostedJob(ctx, "project", "pipeline:pipeline:0", nil); err != nil || !done {
		t.Fatalf("revoked creator completed=%v err=%v", done, err)
	}
	if n := pipelineCount(t, db, `SELECT count(*) FROM hosted_s3_pipeline_runs WHERE state='failed' AND error_code='creator_unauthorized' AND attempts=0`); n != 1 {
		t.Fatal("revoked creator was not terminal")
	}
	if _, err := db.Exec(`
INSERT INTO hosted_s3_pipeline_runs(id,project_id,pipeline_id,window_start_ms,window_end_ms,snapshot_catalog_id,snapshot_version,state,attempt_id,created_at_ms,reserved_bytes)
VALUES ('retired','project','pipeline',-60000,0,'catalog',1,'canceled','attempt',0,1);`); err != nil {
		t.Fatal(err)
	}
	schedule()
	schedule()
	if enqueued != 2 || pipelineCount(t, db, `SELECT count(*) FROM hosted_jobs WHERE project_id='project' AND unit_key='pipeline:cleanup:retired' AND input_ref=unit_key`) != 1 {
		t.Fatal("retired attempt was not uniquely scheduled for cleanup")
	}
	if done, err := jobs.RunHostedJob(ctx, "other", "pipeline:cleanup:retired", nil); !done || err != nil {
		t.Fatalf("foreign retirement completed=%v err=%v", done, err)
	}
	if done, err := jobs.RunHostedJob(ctx, "project", "pipeline:cleanup:retired", func(context.Context, *sql.Tx) error { return leaseLost }); !errors.Is(err, leaseLost) || done {
		t.Fatalf("lost cleanup lease completed=%v err=%v", done, err)
	}
}
