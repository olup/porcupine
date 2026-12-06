package porcupine

import (
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/observability"
	"github.com/olup/porcupine/internal/query"
)

func TestJobBacklogOperatorPermission(t *testing.T) {
	t.Parallel()
	s := service(t, 20)
	a, _ := project(t, s)
	b, _ := project(t, s)
	_, scoped := key(t, s, []string{"management:read", "management:write", "events:read"}, []string{a, b})
	const path = "/api/v1/jobs/backlog"
	request(t, s, "GET", path, "", "", 401)
	request(t, s, "GET", path, scoped, "", 403)
	request(t, s, "GET", path, adminToken, "", 503)

	host := httptest.NewServer(s.Handler())
	t.Cleanup(host.Close)
	ctx, reader := mcpTestSession(t, host.URL, scoped, "")
	mcpTestTool(t, ctx, reader, "porcupine_docs", mcpDocsInput{OperationID: "get-job-backlog"}, true)
	mcpTestCall(t, ctx, reader, mcpCallInput{OperationID: "get-job-backlog"}, 403)
	ctx, operator := mcpTestSession(t, host.URL, adminToken, "")
	if got := mcpTestTool(t, ctx, operator, "porcupine_docs", mcpDocsInput{OperationID: "get-job-backlog"}, false); got["contract"] == nil {
		t.Fatal("operator could not discover the job backlog contract")
	}
	mcpTestCall(t, ctx, operator, mcpCallInput{OperationID: "get-job-backlog"}, 503)
}

func TestJobBacklogMetricSamples(t *testing.T) {
	t.Parallel()
	at := time.Unix(1800000000, 0)
	s := &operationalMetrics{Registry: observability.NewRegistry("hosted")}
	s.jobs.Store(&hostedJobBacklogSample{at: at, kinds: describeJobBacklog([]hostedJobBacklog{
		{Kind: hostedJobCompact, Pending: 3, Running: 2, ConfiguredSlots: 4, OldestPendingAt: at.Add(-75 * time.Second)},
		{Kind: hostedJobImport},
		{Kind: hostedJobExport, ConfiguredSlots: 2},
	}, at)})
	s.activeFiles.Store(&hostedActiveFileSample{at: at, counts: map[string]int64{"project-a": 22, "project-b": 0}})
	scrape := func() string {
		var out strings.Builder
		s.Write(&out, s.appendHostedJobGauges(nil))
		return out.String()
	}
	metrics := scrape()
	for _, expected := range []string{
		`porcupine_jobs_configured_slots{profile="hosted",kind="compact"} 4`,
		`porcupine_jobs_configured_slots{profile="hosted",kind="export"} 2`,
		`porcupine_jobs_configured_slots{profile="hosted",kind="import"} 0`,
		`porcupine_jobs_pending{profile="hosted",kind="compact"} 3`,
		`porcupine_jobs_running{profile="hosted",kind="compact"} 2`,
		`porcupine_jobs_oldest_pending_seconds{profile="hosted",kind="compact"} 75`,
		`porcupine_jobs_pending{profile="hosted",kind="import"} 0`,
		`porcupine_jobs_oldest_pending_seconds{profile="hosted",kind="import"} 0`,
		`porcupine_jobs_active_files{profile="hosted",project_id="project-a"} 22`,
		`porcupine_jobs_active_files{profile="hosted",project_id="project-b"} 0`,
		`porcupine_jobs_sample_timestamp_seconds{profile="hosted"} 1.8e+09`,
		`porcupine_jobs_active_files_sample_timestamp_seconds{profile="hosted"} 1.8e+09`,
	} {
		requireMetric(t, metrics, expected)
	}
	s.activeFiles.Store(&hostedActiveFileSample{at: at.Add(time.Minute), counts: map[string]int64{"project-a": 10}})
	metrics = scrape()
	if strings.Contains(metrics, "project-b") {
		t.Fatal("deleted project's active-file series was retained")
	}
	requireMetric(t, metrics, `porcupine_jobs_active_files{profile="hosted",project_id="project-a"} 10`)
}

func TestSharedPostgresHostedJobBacklogWorkerRoles(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, _ := sharedControlFixture(t)
	config, _ := query.Normalize(nil)
	if err := initializeSharedControl(ctx, db, adminToken, config, false); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO hosted_worker_incarnations(incarnation_id,roles,expires_at,reclaim_after)
VALUES ('worker','capture,query',clock_timestamp()+interval '1 minute',clock_timestamp()+interval '2 minute'),
 ('runner','jobs',clock_timestamp()+interval '1 minute',clock_timestamp()+interval '2 minute'),
 ('expired','jobs',clock_timestamp()-interval '1 minute',clock_timestamp()+interval '2 minute')`); err != nil {
		t.Fatal(err)
	}
	s := &Service{control: db}
	workers, err := s.hostedWorkerRoles(ctx)
	if err != nil || len(workers) != 2 || workers[0].IncarnationID != "runner" || !slices.Equal(workers[0].Roles, []string{"jobs"}) ||
		workers[1].IncarnationID != "worker" || !slices.Equal(workers[1].Roles, []string{"capture", "query"}) {
		t.Fatalf("active roles = %+v, %v", workers, err)
	}
	if expiry, err := time.Parse(time.RFC3339Nano, workers[0].ExpiresAt); err != nil || !expiry.After(time.Now()) {
		t.Fatalf("invalid worker expiry: %s %v", workers[0].ExpiresAt, err)
	}
}
