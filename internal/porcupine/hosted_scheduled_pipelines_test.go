package porcupine

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/acceptance"
	"github.com/olup/porcupine/internal/auth"
	eventapi "github.com/olup/porcupine/internal/event"
	lakeapi "github.com/olup/porcupine/internal/lake"
	"github.com/olup/porcupine/internal/output"
)

func TestDuckLakeS3SharedPostgresHostedScheduledPipeline(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx := t.Context()
	fixture := nativeS3Fixture(t)
	dsn := sharedPostgresDSN(t)
	destination := &pipelineRecoveryS3{markers: map[string][]byte{}}
	remote := httptest.NewServer(destination)
	t.Cleanup(remote.Close)
	openWorker := func(roles RoleSet) *Service {
		cfg := Config{
			Profile: ProfileHosted, AcceptanceMode: AcceptanceModeBuffered, BootstrapToken: adminToken, Roles: roles,
			Shared: &SharedConfig{DatabaseURL: dsn},
			DuckLake: &lakeapi.DuckLakeConfig{
				PostgresURL: dsn, S3: &fixture.storage, MemoryLimitMB: 128, Threads: 1,
				MaxOpenProjects: 2, CleanupGrace: 10 * 24 * time.Hour, MaintenanceInterval: time.Hour,
				RestoreWindow: 24 * time.Hour, RestoreMaxReaderTime: time.Hour, RestoreSafetyMargin: time.Hour,
			},
			Pipelines: &output.PipelineConfig{Key: bytes.Repeat([]byte{2}, 32), AllowedS3Endpoints: []string{remote.URL},
				ExportLimits: output.ExportConfig{MaxExecutionSeconds: 45}},
			OAuth: &OAuthConfig{Issuer: "http://127.0.0.1:42999"},
		}
		s, err := openHostedProfile(cfg, acceptance.DefaultBufferConfig())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := s.Close(); err != nil {
				t.Error(err)
			}
		})
		return s
	}
	a := openWorker(RoleQuery)
	b := openWorker(RoleCapture)
	first := openWorker(RoleJobs)
	second := openWorker(RoleJobs)
	host := httptest.NewServer(a.Handler())
	t.Cleanup(host.Close)
	admin := accountTestToken(t, a)
	scope, _ := sharedJourneyProjectAs(t, host.URL, admin, defaultTenantID, "scheduled report")
	other, _ := sharedJourneyProjectAs(t, host.URL, admin, defaultTenantID, "other project")
	status := sharedJourneyHTTP(t, host.URL, "GET", "/api/v1/status", admin, nil, nil, 200)
	if status["configuration"].(map[string]any)["s3_query_pipelines"] != true {
		t.Fatal("guarded hosted worker did not advertise scheduled S3")
	}
	creatorID, _ := sharedJourneyServiceKey(t, host.URL, admin, defaultTenantID, "scheduled creator", scope, []string{"pipelines:write", "events:read"})
	creator := auth.Principal{ID: creatorID}
	start := time.Now().UTC().Truncate(24 * time.Hour).Add(-24 * time.Hour)
	flush := func(s *Service, project, name string, at time.Time) {
		t.Helper()
		e := eventapi.Event{ProjectID: project, UUID: eventapi.NewID(), Event: name, DistinctID: "person", Properties: json.RawMessage(`{}`),
			Context: json.RawMessage(`{}`), Timestamp: time.Now().UTC().Format(time.RFC3339Nano), ReceivedAt: at.Format(time.RFC3339Nano)}
		err := s.hosted.flusher.FlushLive(ctx, acceptance.FlushBatch{ID: eventapi.NewID(), ProjectID: project,
			Events: []acceptance.BufferedEvent{{Input: acceptance.Input{Event: e}, AdmittedAt: at}}})
		if err != nil {
			t.Fatal(err)
		}
	}
	flush(b, scope, "inside", start)
	flush(b, scope, "exclusive end", start.Add(24*time.Hour))
	flush(b, other, "other project", start)
	request := output.PipelineRequest{Name: "Daily report", Kind: "s3", S3: &output.S3PipelineSpec{
		SQL:     "SELECT event FROM events WHERE received_at_ms >= CAST($window_start AS BIGINT) AND received_at_ms < CAST($window_end AS BIGINT) ORDER BY event",
		StartAt: start.Format(time.RFC3339), IntervalSeconds: 86400,
		Destination: output.S3PipelineDestination{Bucket: "reports", Region: "us-east-1", Endpoint: remote.URL}},
		Credentials: output.PipelineCredentials{AccessKeyID: "key-before", SecretAccessKey: "secret-before"}}
	p, err := a.pipelines.Define(ctx, scope, request, creator)
	if err != nil {
		t.Fatal(err)
	}
	// A live flush after schedule creation must never interpret a SQL rule as a webhook rule.
	flush(b, scope, "inside two", start.Add(time.Second))
	if _, err = b.pipelines.Get(ctx, other, p.ID); err == nil {
		t.Fatal("other project retrieved schedule")
	}
	if _, err = a.control.ExecContext(ctx, `
CREATE FUNCTION test_schedule_commit_failure() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'test failure after immutable marker'; END; $$;
CREATE TRIGGER test_schedule_commit_failure BEFORE UPDATE ON hosted_s3_pipeline_runs
FOR EACH ROW WHEN (new.state='succeeded') EXECUTE FUNCTION test_schedule_commit_failure();`); err != nil {
		t.Fatal(err)
	}
	// The capture/query workers run their normal loops: neither has permission
	// to execute the queued window. The dedicated runner claims it instead.
	for _, s := range []*Service{a, b} {
		if s.hosted.jobWorker != nil || s.RunHostedJobs(ctx, []string{"export"}, 1, 1, true, nil) == nil {
			t.Fatal("non-jobs role allowed scheduled work")
		}
	}
	if err := a.scheduleHostedOutputs(ctx); err != nil {
		t.Fatal(err)
	}
	ref := fmt.Sprintf("pipeline:%s:%d", p.ID, start.UnixMilli())
	// Keep normal capture/query loops running for a full poll cycle. A closed
	// window has an envelope, but no run or output before a jobs claim.
	select {
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	case <-time.After(2200 * time.Millisecond):
	}
	var envelopeState, inputRef string
	var envelopeAttempts int64
	if err := a.control.QueryRowContext(ctx, `SELECT state,attempt,input_ref FROM hosted_jobs WHERE project_id=$1 AND kind='export' AND unit_key=$2`, scope, ref).
		Scan(&envelopeState, &envelopeAttempts, &inputRef); err != nil || envelopeState != "pending" || envelopeAttempts != 0 || inputRef != ref {
		t.Fatalf("closed window not queued: state=%s attempts=%d ref=%q err=%v", envelopeState, envelopeAttempts, inputRef, err)
	}
	beforeRuns, err := a.pipelines.Runs(ctx, scope, p.ID, 10, 0)
	if err != nil || len(beforeRuns.Runs) != 0 {
		t.Fatalf("non-jobs worker started scheduled query: %+v %v", beforeRuns, err)
	}
	if err := first.RunHostedJobs(ctx, []string{"export"}, 1, 1, true, nil); err != nil {
		t.Fatal("first jobs worker", err)
	}
	runs, err := b.pipelines.Runs(ctx, scope, p.ID, 10, 0)
	if err != nil || len(runs.Runs) != 1 || runs.Runs[0].State != "queued" {
		t.Fatalf("queued checkpoint: %+v %v", runs, err)
	}
	id := runs.Runs[0].ID
	var attempt int
	var state string
	if err := a.control.QueryRowContext(ctx, `SELECT attempt,state FROM hosted_jobs WHERE project_id=$1 AND kind='export'`, scope).Scan(&attempt, &state); err != nil || attempt != 1 || state != "pending" {
		t.Fatalf("scheduled retry missing from shared queue: attempt=%d state=%s err=%v", attempt, state, err)
	}
	var checkpoint string
	if err = a.control.QueryRowContext(ctx, `SELECT manifest FROM hosted_s3_pipeline_runs WHERE id=$1`, id).Scan(&checkpoint); err != nil || checkpoint == "" {
		t.Fatalf("durable manifest checkpoint unavailable: %v", err)
	}
	// A late flush into the same receipt window is outside the retained cut.
	flush(b, scope, "late flush", start.Add(2*time.Second))
	if _, err := a.control.ExecContext(ctx, `DROP TRIGGER test_schedule_commit_failure ON hosted_s3_pipeline_runs;
UPDATE hosted_s3_pipeline_runs SET state='running',lease_until=clock_timestamp()-interval '1 second',next_attempt=clock_timestamp()-interval '1 second';
UPDATE hosted_jobs SET available_at=clock_timestamp()-interval '1 second' WHERE kind='export' AND state='pending';`); err != nil {
		t.Fatal(err)
	}
	if _, err := a.pipelines.SetState(ctx, scope, p.ID, "paused"); err != nil {
		t.Fatal(err)
	}
	if err := second.RunHostedJobs(ctx, []string{"export"}, 1, 1, true, nil); err != nil {
		t.Fatal("paused jobs worker", err)
	}
	paused, err := a.pipelines.Run(ctx, scope, p.ID, id)
	if err != nil || paused.Attempts != 1 {
		t.Fatalf("paused window advanced: %+v %v", paused, err)
	}
	if _, err := b.pipelines.Replace(ctx, scope, p.ID, output.PipelineChange{Credentials: output.PipelineCredentials{AccessKeyID: "key-after", SecretAccessKey: "secret-after"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.pipelines.SetState(ctx, scope, p.ID, "active"); err != nil {
		t.Fatal(err)
	}
	if _, err = a.control.ExecContext(ctx, `UPDATE hosted_jobs SET available_at=clock_timestamp()-interval '1 second' WHERE kind='export' AND state='pending'`); err != nil {
		t.Fatal(err)
	}
	if err := second.RunHostedJobs(ctx, []string{"export"}, 1, 1, true, nil); err != nil {
		t.Fatal("cold jobs worker", err)
	}
	run, err := a.pipelines.Run(ctx, scope, p.ID, id)
	if err != nil || run.State != "succeeded" || run.Rows != 2 || run.Bytes <= 0 || run.Attempts != 2 {
		t.Fatalf("wrong retained result: %+v %v", run, err)
	}
	if err := a.control.QueryRowContext(ctx, `SELECT count(*) FROM hosted_jobs WHERE project_id=$1 AND kind='export' AND state='done'`, scope).Scan(&attempt); err != nil || attempt < 1 {
		t.Fatalf("completed scheduled unit missing: count=%d err=%v", attempt, err)
	}
	var usedBytes, activities, reserved int64
	if err = a.control.QueryRowContext(ctx, `
SELECT (SELECT COALESCE(sum(pipeline_bytes),0) FROM usage_rollups WHERE project_id=$1),
(SELECT count(*) FROM hosted_project_activity WHERE project_id=$1),
(SELECT used_artifacts FROM pipeline_capacity WHERE scope_kind='project' AND scope_id=$1)`, scope).
		Scan(&usedBytes, &activities, &reserved); err != nil || usedBytes != run.Bytes || activities != 0 || reserved != 0 {
		t.Fatalf("usage=%d activities=%d reserved=%d err=%v", usedBytes, activities, reserved, err)
	}
	destination.mu.Lock()
	markerPuts := destination.markerPuts
	destination.mu.Unlock()
	if markerPuts != 1 {
		t.Fatal("takeover rewrote the immutable manifest")
	}
	destination.data.mu.Lock()
	var compressed []byte
	for _, object := range destination.data.objects {
		compressed = object
	}
	objectCount := len(destination.data.objects)
	destination.data.mu.Unlock()
	decoded, err := gzip.NewReader(bytes.NewReader(compressed))
	if err != nil || objectCount != 1 {
		t.Fatalf("destination objects=%d, gzip error=%v", objectCount, err)
	}
	body, err := io.ReadAll(decoded)
	decoded.Close()
	if err != nil || string(body) != `{"event":"inside"}`+"\n"+`{"event":"inside two"}`+"\n" {
		t.Fatalf("unexpected published rows %q: %v", body, err)
	}

}
