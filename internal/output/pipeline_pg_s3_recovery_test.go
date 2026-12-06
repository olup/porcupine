package output

import (
	"bytes"
	"compress/gzip"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	lakeapi "github.com/olup/porcupine/internal/lake"
	"github.com/olup/porcupine/internal/usage"
)

type hostedScheduledRecoveryReader struct {
	cuts, reads int
	project     string
	window      lakeapi.AnalyticalWindow
	snapshot    lakeapi.ExportSnapshot
}

func (r *hostedScheduledRecoveryReader) CaptureExportSnapshot(context.Context, string) (lakeapi.ExportSnapshot, error) {
	r.cuts++
	// A second capture would return a different version.
	return lakeapi.ExportSnapshot{CatalogID: "catalog", Version: int64(r.cuts)}, nil
}

func (r *hostedScheduledRecoveryReader) ExportWindowAtSnapshot(_ context.Context, project, _ string, _ map[string]string, window lakeapi.AnalyticalWindow, snapshot lakeapi.ExportSnapshot, _ int64, cb lakeapi.ExportStreamCallbacks) (lakeapi.ExportStreamResult, error) {
	r.reads++
	r.project, r.window, r.snapshot = project, window, snapshot
	columns := []lakeapi.AnalyticsResultColumn{{Name: "event", Type: "VARCHAR"}}
	if err := cb.Columns(columns); err != nil {
		return lakeapi.ExportStreamResult{}, err
	}
	if err := cb.Row([]json.RawMessage{json.RawMessage(`"retried"`)}); err != nil {
		return lakeapi.ExportStreamResult{}, err
	}
	return lakeapi.ExportStreamResult{Columns: columns, Rows: 1}, nil
}

// Add immutable markers to the existing multipart fixture, which already
// supports listing and deleting exact versions and uploads.
type hostedScheduledRecoveryS3 struct {
	data       exportTestS3
	mu         sync.Mutex
	marker     []byte
	markerPath string
	markerPuts int
}

func (f *hostedScheduledRecoveryS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !strings.HasSuffix(r.URL.Path, "/manifest.json") {
		f.data.ServeHTTP(w, r)
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	w.Header().Set("Content-Type", "application/xml")
	switch r.Method {
	case http.MethodGet:
		if f.marker == nil || f.markerPath != r.URL.Path {
			w.WriteHeader(http.StatusNotFound)
			io.WriteString(w, `<Error><Code>NoSuchKey</Code></Error>`)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write(f.marker)
	case http.MethodPut:
		if r.Header.Get("If-None-Match") != "*" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if f.marker != nil {
			w.WriteHeader(http.StatusPreconditionFailed)
			io.WriteString(w, `<Error><Code>PreconditionFailed</Code></Error>`)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		f.marker, f.markerPath = body, r.URL.Path
		f.markerPuts++
		w.Header().Set("ETag", `"immutable-marker"`)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func TestSharedHostedScheduledJobRecoversPartialAttempt(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, effects := pipelineFixture(t)
	if _, err := db.Exec(PipelineJobsPostgresSchemaV1 + ScheduledPipelinePostgresSchemaV1 + usage.RollupSchema + `
CREATE TABLE test_activity(project_id TEXT,claim_id TEXT PRIMARY KEY);
UPDATE pipeline_capacity SET limit_artifacts=134217728 WHERE scope_id IN ('tenant','project');`); err != nil {
		t.Fatal(err)
	}
	fake := &hostedScheduledRecoveryS3{}
	server := httptest.NewServer(fake)
	t.Cleanup(server.Close)
	reader := &hostedScheduledRecoveryReader{}
	// Two windows are already closed, so replay of the first envelope must
	// not accidentally execute the next due window.
	clock := func() time.Time { return time.UnixMilli(120000).UTC() }
	transaction := func(ctx context.Context, _ string, run func(context.Context, *sql.Tx) error) error {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		if err = run(ctx, tx); err != nil {
			return err
		}
		return tx.Commit()
	}
	openJobs := func() *PipelineJobs {
		t.Helper()
		jobs, err := NewHostedPipelines(HostedPipelineDependencies{
			PipelineDependencies: PipelineDependencies{
				Control: db, Clock: clock, Usage: usage.NewRecorder(db, "scheduled-recovery", clock),
				Acquire: func(context.Context) (func(), bool) { return func() {}, true },
			},
			Effects:            effects,
			ProjectTransaction: transaction,
			Scheduled: HostedScheduledDependencies{
				Reader: reader,
				SnapshotCut: func(ctx context.Context, project string, publish func(context.Context, ExportControlTx) error) error {
					return publish(ctx, func(ctx context.Context, run func(context.Context, *sql.Tx) error) error {
						return transaction(ctx, project, run)
					})
				},
				BeginAttemptTx: func(ctx context.Context, tx *sql.Tx, project, claim string) error {
					_, err := tx.ExecContext(ctx, `INSERT INTO test_activity VALUES($1,$2)`, project, claim)
					return err
				},
				EndAttempt: func(ctx context.Context, project, claim string) error {
					_, err := db.ExecContext(ctx, `DELETE FROM test_activity WHERE project_id=$1 AND claim_id=$2`, project, claim)
					return err
				},
			},
		}, &PipelineConfig{Key: bytes.Repeat([]byte{1}, 32), AllowedS3Endpoints: []string{server.URL},
			ExportLimits: ExportConfig{BandwidthBytesPerSecond: 100 << 20, MaxExecutionSeconds: 10}})
		if err != nil {
			t.Fatal(err)
		}
		return jobs
	}
	first := openJobs()
	spec := S3PipelineSpec{SQL: "SELECT event FROM events", Format: "jsonl", StartAt: "1970-01-01T00:00:00Z",
		IntervalSeconds: 60, Destination: S3PipelineDestination{Bucket: "private-reports", Region: "us-east-1", Prefix: "reports", Endpoint: server.URL, UsePathStyle: true}}
	config, err := json.Marshal(spec)
	if err != nil {
		t.Fatal(err)
	}
	secret, err := json.Marshal(S3PipelineSecret{AccessKeyID: "test-id", SecretAccessKey: "test-secret"})
	if err != nil {
		t.Fatal(err)
	}
	sealed, err := first.SealSecret("project", hostedCredentialBinding("tenant", "pipeline", "incarnation", "destination"), secret)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(`
INSERT INTO hosted_pipeline_configs(project_id,id,tenant_id,name,config,secret,created_at_ms,kind)
VALUES ('project','pipeline','tenant','Report',$1,$2,0,'s3');`, string(config), sealed); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(`INSERT INTO hosted_s3_pipeline_state(project_id,pipeline_id,cursor_ms,interval_ms) VALUES ('project','pipeline',0,60000);`); err != nil {
		t.Fatal(err)
	}
	work, err := first.claimHostedScheduled(ctx, hostedScheduledCandidate{project: "project", pipeline: "pipeline", start: 0}, nil)
	if err != nil || work == nil {
		t.Fatalf("claim failed: claimed=%v err=%v", work != nil, err)
	}
	if err = first.prepareHostedScheduledAttempt(ctx, work); err != nil {
		t.Fatal(err)
	}
	store, err := first.hostedScheduledStore(ctx, work, work.revision, work.pipeline.Secret)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	sink := newPipelineS3Sink(ctx, first, &work.s3PipelineWork, work, store)
	if err = sink.setColumns([]lakeapi.AnalyticsResultColumn{{Name: "event", Type: "VARCHAR"}}); err != nil {
		t.Fatal(err)
	}
	if err = sink.writeRow([]json.RawMessage{json.RawMessage(`"orphan"`)}); err != nil {
		t.Fatal(err)
	}
	if err = sink.completeFile(); err != nil {
		t.Fatal(err)
	}
	if err = sink.writeRow([]json.RawMessage{json.RawMessage(`"unfinished"`)}); err != nil {
		t.Fatal(err)
	}
	// Crash before the manifest checkpoint: one complete object and another
	// live multipart upload, both registered to the original claim.
	if n := pipelineCount(t, db, `SELECT count(*) FROM hosted_s3_pipeline_files`); n != 2 {
		t.Fatalf("expected two orphan checkpoints, got %d", n)
	}
	if n := pipelineCount(t, db, `SELECT count(*) FROM hosted_s3_pipeline_runs WHERE state='running' AND manifest='' AND attempts=1`); n != 1 {
		t.Fatal("crash point did not precede manifest checkpoint")
	}
	second := openJobs()
	if done, err := second.RunHostedJob(ctx, "project", "pipeline:pipeline:0", nil); err != nil || done || reader.reads != 0 || reader.cuts != 1 {
		t.Fatalf("live claim was taken over: completed=%v err=%v reader=%+v", done, err, reader)
	}
	if _, err = db.Exec(`UPDATE hosted_s3_pipeline_runs SET lease_until=clock_timestamp()-interval '1 second' WHERE id=$1`, work.id); err != nil {
		t.Fatal(err)
	}
	if done, err := second.RunHostedJob(ctx, "project", "pipeline:pipeline:0", nil); err != nil || !done {
		t.Fatalf("takeover completed=%v err=%v", done, err)
	}
	if reader.cuts != 1 || reader.reads != 1 || reader.project != "project" || reader.window.StartMS != 0 || reader.window.EndMS != 60000 ||
		reader.snapshot != (lakeapi.ExportSnapshot{CatalogID: "catalog", Version: 1}) {
		t.Fatalf("takeover changed retained cut: %+v", reader)
	}
	if err = first.withHostedScheduledRun(ctx, work, func(*sql.Tx) error {
		t.Fatal("stale attempt crossed the replacement claim fence")
		return nil
	}); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("stale checkpoint returned %v", err)
	}
	var id, state string
	var attempts, cursor, rows, compressed int64
	err = db.QueryRow(`SELECT r.id,r.state,r.attempts,s.cursor_ms,r.row_count,r.byte_count FROM hosted_s3_pipeline_runs r JOIN hosted_s3_pipeline_state s ON (r.project_id,r.pipeline_id)=(s.project_id,s.pipeline_id)`).
		Scan(&id, &state, &attempts, &cursor, &rows, &compressed)
	if err != nil || id != work.id || state != "succeeded" || attempts != 2 || cursor != 60000 || rows != 1 || compressed <= 0 {
		t.Fatalf("recovered run id=%s state=%s attempts=%d cursor=%d rows=%d bytes=%d err=%v", id, state, attempts, cursor, rows, compressed, err)
	}
	// Simulate loss of the queue acknowledgement after the domain commit.
	// The old envelope is terminal even though the next window is now due.
	if done, err := second.RunHostedJob(ctx, "project", "pipeline:pipeline:0", nil); err != nil || !done {
		t.Fatalf("lost acknowledgement replay completed=%v err=%v", done, err)
	}
	if reader.cuts != 1 || reader.reads != 1 || pipelineCount(t, db, `SELECT count(*) FROM hosted_s3_pipeline_runs`) != 1 {
		t.Fatal("old envelope executed a new window")
	}
	if used := pipelineCount(t, db, `SELECT COALESCE(sum(pipeline_bytes),0) FROM usage_rollups`); used != compressed {
		t.Fatalf("wrong usage after replay: %d, want %d", used, compressed)
	}
	if n := pipelineCount(t, db, `SELECT COALESCE(sum(used_artifacts),0) FROM pipeline_capacity`); n != 0 {
		t.Fatal("completed window retained capacity")
	}
	if n := pipelineCount(t, db, `SELECT count(*) FROM hosted_s3_pipeline_files`); n != 0 {
		t.Fatal("completed window retained file checkpoints")
	}
	var activity string
	if err = db.QueryRow(`SELECT claim_id FROM test_activity`).Scan(&activity); err != nil || activity != work.claimID ||
		pipelineCount(t, db, `SELECT count(*) FROM test_activity`) != 1 {
		t.Fatal("takeover failed to acknowledge its own activity only", err)
	}
	fake.mu.Lock()
	markerPuts, marker := fake.markerPuts, append([]byte(nil), fake.marker...)
	fake.mu.Unlock()
	if markerPuts != 1 {
		t.Fatalf("expected one immutable marker, got %d", markerPuts)
	}
	var manifest pipelineS3Manifest
	if err = json.Unmarshal(marker, &manifest); err != nil || manifest.RunID != work.id || len(manifest.Files) != 1 || manifest.Rows != 1 || manifest.WindowEndMS != 60000 {
		t.Fatalf("unexpected manifest: %+v, %v", manifest, err)
	}
	fake.data.mu.Lock()
	objects, uploads, deletes, aborts := len(fake.data.objects), len(fake.data.parts), fake.data.deletes, fake.data.aborts
	body := append([]byte(nil), fake.data.objects["/private-reports/"+manifest.Files[0].Key]...)
	fake.data.mu.Unlock()
	if objects != 1 || uploads != 0 || deletes != 1 || aborts != 1 {
		t.Fatalf("orphan cleanup: objects=%d uploads=%d deletes=%d aborts=%d", objects, uploads, deletes, aborts)
	}
	decoded, err := gzip.NewReader(bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer decoded.Close()
	data, err := io.ReadAll(decoded)
	if err != nil || string(data) != "{\"event\":\"retried\"}\n" {
		t.Fatalf("unexpected retried bytes: %q, %v", data, err)
	}
}
