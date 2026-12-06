package porcupine

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/exportstore"
	"github.com/olup/porcupine/internal/output"
	queryapi "github.com/olup/porcupine/internal/query"
)

func TestDuckLakeS3SharedPostgresHostedExportJobRoles(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx := t.Context()
	fixture := nativeS3Fixture(t)
	dsn := sharedPostgresDSN(t)
	destination := &exportTestS3{}
	remote := httptest.NewServer(destination)
	t.Cleanup(remote.Close)
	config := func(roles RoleSet) Config {
		cfg := hostedJourneyConfig(t, dsn, fixture)
		cfg.Roles = roles
		cfg.InteractiveQueries = &queryapi.InteractiveQueryConfig{MaxConcurrent: 2, TimeoutMS: 10000}
		// Read committed capture without depending on asynchronous manifest
		// polling; retained owned-reader parity is covered by the lake suite.
		if roles == RoleQuery {
			cfg.DuckLake.QueryOwnedMetadata = new(false)
		}
		cfg.Exports = &output.ExportConfig{
			S3: exportstore.Config{Bucket: "export-jobs", Prefix: "private", Region: "us-east-1",
				Endpoint: remote.URL, AccessKeyID: "key", SecretAccessKey: "secret", UsePathStyle: true},
			MaxExecutionSeconds: 45, BandwidthBytesPerSecond: 100 << 20,
		}
		return cfg
	}
	capture, captureHTTP, _ := hostedCleanupWorker(t, config(RoleCapture))
	if _, err := capture.control.ExecContext(ctx, `UPDATE tenants SET hot_query_max_concurrent=1 WHERE id=$1`, defaultTenantID); err != nil {
		t.Fatal(err)
	}
	query, queryHTTP, _ := hostedCleanupWorker(t, config(RoleQuery))
	p1, _ := sharedJourneyProject(t, captureHTTP.URL, defaultTenantID, "export one")
	p2, _ := sharedJourneyProject(t, captureHTTP.URL, defaultTenantID, "export two")
	hostedCleanupWrite(t, capture, p1, "one")
	hostedCleanupWrite(t, capture, p2, "two")

	_, reader1 := sharedJourneyKey(t, queryHTTP.URL, p1, []string{"events:read"})
	_, reader2 := sharedJourneyKey(t, queryHTTP.URL, p2, []string{"events:read"})
	revokedID, revoked := sharedJourneyKey(t, queryHTTP.URL, p2, []string{"events:read"})
	midRevokedID, midRevoked := sharedJourneyKey(t, queryHTTP.URL, p2, []string{"events:read"})
	_, peer := sharedJourneyKey(t, queryHTTP.URL, p2, []string{"events:read"})

	base := func(project string) string { return "/api/v1/projects/" + project + "/exports" }
	submit := func(project, token, key string) string {
		t.Helper()
		body, _ := json.Marshal(ExportCreateBody{IdempotencyKey: key, SQL: "SELECT event FROM events ORDER BY event"})
		got := sharedJourneyHTTP(t, queryHTTP.URL, "POST", base(project), token, body, nil, 202)
		return got["id"].(string)
	}
	assertDomain := func(project, id string, state output.ExportState, rows int64) output.ExportJob {
		t.Helper()
		got, err := query.exports.Get(ctx, project, id)
		if err != nil || got.State != state || (rows >= 0 && got.Rows != rows) {
			t.Fatalf("export %s: got %+v, err=%v; want %s rows=%d", id, got, err, state, rows)
		}
		return got
	}
	assertQueue := func(project, id, state string, attempts int64) {
		t.Helper()
		var gotState, ref string
		var gotAttempts int64
		err := capture.control.QueryRowContext(ctx, `SELECT state,attempt,input_ref FROM hosted_jobs WHERE kind='export' AND project_id=$1 AND unit_key=$2`,
			project, "export:"+id).Scan(&gotState, &gotAttempts, &ref)
		if err != nil || gotState != state || gotAttempts != attempts || ref != id {
			t.Fatalf("shared export queue state=%s attempt=%d input=%q err=%v; want %s/%d/%s", gotState, gotAttempts, ref, err, state, attempts, id)
		}
	}
	success1 := submit(p1, reader1, "same-key")
	if retry := submit(p1, reader1, "same-key"); retry != success1 {
		t.Fatal("idempotent submission did not retain its original output unit")
	}
	// Simulate a jobs runner that claimed the envelope but died before
	// creating the domain attempt. Neither of the HTTP workers owns a lease.
	queue := hostedJobQueue{control: capture.control}
	if _, err := capture.control.ExecContext(ctx, `INSERT INTO hosted_worker_incarnations(incarnation_id,roles,expires_at,reclaim_after)
VALUES ('interrupted-export-runner','jobs',clock_timestamp()+interval '1 minute',clock_timestamp()+interval '2 minutes')`); err != nil {
		t.Fatal(err)
	}
	first, claimed, err := queue.claim(ctx, hostedJobExport, "interrupted-export-runner", time.Minute)
	if err != nil || !claimed || first.ProjectID != p1 || first.UnitKey != "export:"+success1 || first.Attempt != 1 {
		t.Fatalf("submitted export not claimed: %+v %v %v", first, claimed, err)
	}
	if _, err := capture.control.ExecContext(ctx, `UPDATE hosted_jobs SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=$1`, first.ID); err != nil {
		t.Fatal(err)
	}

	// The retained snapshot must exclude a later flush in the same project.
	hostedCleanupWrite(t, capture, p1, "late")
	success2 := submit(p2, reader2, "same-key")
	revokedJob := submit(p2, revoked, "revoke")
	midRevokedJob := submit(p2, midRevoked, "revoke-during-upload")
	cancelled := submit(p2, reader2, "cancel")
	sharedJourneyHTTP(t, queryHTTP.URL, "GET", base(p1)+"/"+success1, reader2, nil, nil, 403)
	sharedJourneyHTTP(t, queryHTTP.URL, "DELETE", base(p2)+"/"+cancelled, peer, nil, nil, 403)
	sharedJourneyHTTP(t, queryHTTP.URL, "DELETE", base(p2)+"/"+cancelled, reader2, nil, nil, 202)
	if _, err := capture.control.ExecContext(ctx, `UPDATE access_keys SET revoked_at=$1 WHERE id=$2`, now(), revokedID); err != nil {
		t.Fatal(err)
	}
	for _, s := range []*Service{capture, query} {
		if s.hosted.jobWorker != nil || s.RunHostedJobs(ctx, []string{"export"}, 1, 1, true, nil) == nil {
			t.Fatal("capture/query-only service could run export jobs")
		}
	}
	// Let the legacy export polling interval pass without stopping either
	// HTTP service: the waiting jobs must not execute on those workers.
	select {
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	case <-time.After(2200 * time.Millisecond):
	}
	assertQueue(p1, success1, "running", 1)
	assertQueue(p2, success2, "pending", 0)
	assertQueue(p2, revokedJob, "pending", 0)
	assertQueue(p2, midRevokedJob, "pending", 0)
	assertDomain(p1, success1, output.ExportQueued, 0)
	assertDomain(p2, success2, output.ExportQueued, 0)
	assertDomain(p2, revokedJob, output.ExportQueued, 0)
	assertDomain(p2, midRevokedJob, output.ExportQueued, 0)
	assertDomain(p2, cancelled, output.ExportCanceled, 0)

	jobs, err := Open(config(RoleJobs))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := jobs.Close(); err != nil {
			t.Error(err)
		}
	})
	if jobs.hosted.buffer != nil || jobs.hosted.capture != nil {
		t.Fatal("jobs-only export worker opened capture runtime")
	}
	incarnation, err := jobs.hosted.incarnation.current()
	if err != nil {
		t.Fatal(err)
	}
	// Revoke this creator after its data object has reached S3, but before
	// the publication transaction authorizes the manifest/usage. The HTTP
	// fixture invokes the hook synchronously before acknowledging completion.
	var midRevokedObserved, pausedObserved atomic.Bool
	runnerCtx, stopRunner := context.WithCancel(ctx)
	paused, resume := make(chan struct{}), make(chan struct{})
	destination.mu.Lock()
	destination.onComplete = func() {
		destination.mu.Lock()
		found, first := false, false
		for key := range destination.objects {
			found = found || strings.Contains(key, "/"+midRevokedJob+"/")
			first = first || strings.Contains(key, "/"+success1+"/")
		}
		destination.mu.Unlock()
		if first && pausedObserved.CompareAndSwap(false, true) {
			close(paused)
			select {
			case <-resume:
			case <-runnerCtx.Done():
			}
		}
		if !found || !midRevokedObserved.CompareAndSwap(false, true) {
			return
		}
		revokeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		if _, err := capture.control.ExecContext(revokeCtx, `UPDATE access_keys SET revoked_at=$1 WHERE id=$2`, now(), midRevokedID); err != nil {
			t.Error(err)
		}
	}
	destination.mu.Unlock()
	done := make(chan struct{})
	var runErr error
	go func() {
		defer close(done)
		runErr = jobs.RunHostedJobs(runnerCtx, []string{"export"}, 1, 1, true, nil)
	}()
	defer func() {
		stopRunner()
		<-done
	}()
	select {
	case <-paused:
	case <-done:
		t.Fatalf("export runner returned before upload: %v", runErr)
	case <-time.After(30 * time.Second):
		t.Fatal("export did not reach its pause point")
	}

	// The attempt is still active, but must not occupy the tenant's sole
	// interactive slot or prevent another project from committing capture.
	assertDomain(p1, success1, output.ExportRunning, -1)
	var runningAttempt bool
	if err := capture.control.QueryRowContext(ctx, `SELECT EXISTS(
SELECT 1 FROM hosted_project_activity a JOIN export_jobs e
 ON e.project_id=a.project_id AND e.attempt_id=a.activity_id
WHERE e.id=$1 AND a.incarnation_id=$2)`, success1, incarnation).Scan(&runningAttempt); err != nil || !runningAttempt {
		t.Fatalf("paused export lacks its runner activity: active=%t err=%v", runningAttempt, err)
	}
	sharedJourneyHTTP(t, queryHTTP.URL, "GET", base(p1)+"/"+success1+"/files", reader1, nil, nil, 409)
	hostedCleanupWrite(t, capture, p2, "during-export")
	assertInteractiveCount := func(project, token, want string) {
		t.Helper()
		result := sharedJourneyQuery(t, queryHTTP.URL, project, token, "SELECT count(*) AS total FROM events", 200)
		rows := result["result"].(map[string]any)["data"].([]any)
		if len(rows) != 1 || rows[0].(map[string]any)["total"] != want {
			t.Fatalf("interactive count during paused export for %s: %v, want %s", project, rows, want)
		}
	}
	assertInteractiveCount(p1, reader1, "2")
	assertInteractiveCount(p2, reader2, "2")
	close(resume)
	select {
	case <-done:
		if runErr != nil {
			t.Fatal(runErr)
		}
	case <-time.After(time.Minute):
		t.Fatal("export runner did not finish after resume")
	}
	one := assertDomain(p1, success1, output.ExportSucceeded, 1)
	two := assertDomain(p2, success2, output.ExportSucceeded, 1)
	assertDomain(p2, revokedJob, output.ExportCanceled, 0)
	if got := assertDomain(p2, midRevokedJob, output.ExportCanceled, -1); !midRevokedObserved.Load() || got.Error != "creator_revoked" || got.Attempts != 1 {
		t.Fatalf("revocation at upload completion not enforced: observed=%t job=%+v", midRevokedObserved.Load(), got)
	}
	assertDomain(p2, cancelled, output.ExportCanceled, 0)
	assertQueue(p1, success1, "done", 2)
	assertQueue(p2, success2, "done", 1)
	assertQueue(p2, revokedJob, "done", 1)
	assertQueue(p2, midRevokedJob, "done", 1)
	assertQueue(p2, cancelled, "done", 1)
	// Interactive admission may retain reusable project activities after
	// the requests return. Only the jobs-only runner's activities belong
	// to the export attempts whose cleanup is under test here.
	for _, job := range []output.ExportJob{one, two} {
		var publishedBytes, activeAttempts int64
		if err := capture.control.QueryRowContext(ctx, `SELECT
(SELECT coalesce(sum(export_bytes),0) FROM usage_rollups WHERE project_id=$1),
(SELECT count(*) FROM hosted_project_activity WHERE project_id=$1 AND incarnation_id=$2)`, job.ProjectID, incarnation).Scan(&publishedBytes, &activeAttempts); err != nil ||
			job.Bytes <= 0 || publishedBytes != job.Bytes || activeAttempts != 0 {
			t.Fatalf("wrong usage or activity for project %s: successful bytes=%d, billed=%d, active=%d, err=%v",
				job.ProjectID, job.Bytes, publishedBytes, activeAttempts, err)
		}
	}
	if err := queue.finish(ctx, first, "stale publication"); !errors.Is(err, errHostedJobLeaseLost) {
		t.Fatalf("expired owner could settle the reclaimed export: %v", err)
	}

	// Only successful jobs can obtain a file manifest and download URLs.
	// Retired but physically retained objects must not appear in a manifest.
	publishedPath := func(project, id, reader string) string {
		t.Helper()
		page := sharedJourneyHTTP(t, queryHTTP.URL, "GET", base(project)+"/"+id+"/files", reader, nil, nil, 200)
		files := page["files"].([]any)
		if len(files) != 1 {
			t.Fatalf("published export %s has %d files", id, len(files))
		}
		file := files[0].(map[string]any)
		link, err := url.Parse(file["url"].(string))
		if err != nil || !strings.Contains(link.Path, "/"+id+"/") {
			t.Fatalf("published export %s has an invalid object binding", id)
		}
		if file["rows"] != float64(1) {
			t.Fatalf("wrong row count for published export %s", id)
		}
		return link.Path
	}
	expected := map[string]string{
		publishedPath(p1, success1, reader1): "{\"event\":\"one\"}\n",
		publishedPath(p2, success2, reader2): "{\"event\":\"two\"}\n",
	}
	for _, id := range []string{revokedJob, midRevokedJob, cancelled} {
		sharedJourneyHTTP(t, queryHTTP.URL, "GET", base(p2)+"/"+id+"/files", reader2, nil, nil, 409)
		var checkpoints, cleanupPending int
		if err := capture.control.QueryRowContext(ctx, `SELECT
(SELECT count(*) FROM export_files WHERE job_id=$1),cleanup_pending
FROM export_jobs WHERE id=$1 AND project_id=$2`, id, p2).Scan(&checkpoints, &cleanupPending); err != nil ||
			checkpoints != 0 || cleanupPending != 0 {
			t.Fatalf("failed export %s retains a live checkpoint or unsettled cleanup: files=%d pending=%d err=%v", id, checkpoints, cleanupPending, err)
		}
	}
	// Hosted recovery's restore floor intentionally keeps completed object
	// contents readable after transferring ownership to durable inventory.
	// The revoked upload must therefore be tracked by exactly one inventory
	// record, never a live export checkpoint, and never billed/published.
	var inventoryCount int
	if err := capture.control.QueryRowContext(ctx, `SELECT count(*) FROM managed_artifact_ownership WHERE kind='export'`).Scan(&inventoryCount); err != nil || inventoryCount != 1 {
		t.Fatalf("unexpected retired export inventory: count=%d err=%v", inventoryCount, err)
	}
	var tenant, project, storage, object, upload string
	if err := capture.control.QueryRowContext(ctx, `SELECT tenant_id,project_id,storage_id,object_key,upload_id FROM managed_artifact_ownership WHERE kind='export'`).
		Scan(&tenant, &project, &storage, &object, &upload); err != nil || tenant != defaultTenantID || project != p2 ||
		storage != exportstore.NamespaceOwnershipID(query.exports.Config().S3) || !strings.HasPrefix(object, midRevokedJob+"/") || upload == "" {
		t.Fatalf("revoked object lacks exact durable ownership: tenant=%s project=%s object=%q err=%v", tenant, project, object, err)
	}
	retiredPath := "/export-jobs/private/" + object

	destination.mu.Lock()
	defer destination.mu.Unlock()
	if len(destination.objects) != 3 || len(destination.parts) != 0 {
		t.Fatalf("wrong published/retired object count: complete=%d multipart=%d", len(destination.objects), len(destination.parts))
	}
	for key, data := range destination.objects {
		if key == retiredPath {
			continue
		}
		gz, err := gzip.NewReader(bytes.NewReader(data))
		if err != nil {
			t.Fatal(err)
		}
		row, err := io.ReadAll(gz)
		gz.Close()
		if err != nil {
			t.Fatal(err)
		}
		want, found := expected[key]
		if !found || string(row) != want {
			t.Fatalf("unexpected published export object %q: %q", key, row)
		}
		delete(expected, key)
	}
	if _, found := destination.objects[retiredPath]; !found {
		t.Fatal("durable ownership does not identify the retired object")
	}
	if len(expected) != 0 {
		t.Fatalf("missing expected exports: %v", expected)
	}
}
