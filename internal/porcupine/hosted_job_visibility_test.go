package porcupine

import (
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	lakeapi "github.com/olup/porcupine/internal/lake"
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
	s := &operationalMetrics{Registry: observability.NewRegistry("hosted"), hostedJobs: &hostedJobSampling{}}
	scaling := JobScalingConfig{SlotsPerRunner: 2, ExportSlotsPerRunner: 1, MaxRunners: 16, PostgresStatementsPerSecond: 20}
	backlog := []hostedJobBacklog{
		{Kind: hostedJobCompact, Pending: 3, Running: 2, ConfiguredSlots: 4, OldestPendingAt: at.Add(-75 * time.Second), ArrivalsPerMinute: 120, CompletionsPerMinute: 60, MeanDurationSeconds: 2},
		{Kind: hostedJobImport},
		{Kind: hostedJobExport, ConfiguredSlots: 2},
	}
	s.hostedJobs.jobs.Store(&hostedJobBacklogSample{at: at, scaling: scaling, kinds: describeJobBacklog(backlog, at, nil)})
	s.hostedJobs.recommendation.Store(&hostedJobRecommendationSample{at: at, kinds: recommendHostedJobRunners(backlog, 2, 1, 16, 20, 3), signals: CompactionSignals{CurrentRunners: 2, FilesRetiredPerRunnerMinute: 100}})
	files := describeFileInventory(map[string]lakeapi.HostedFileInventory{
		"project-a": {ActiveFiles: 22, DebtFiles: 6, DebtBytes: 800},
		"project-b": {ActiveFiles: 2, DebtFiles: 1, DebtBytes: 100},
	}, at)
	s.hostedJobs.activeFiles.Store(&files)
	scrape := func() string {
		var out strings.Builder
		s.Write(&out, s.appendHostedJobGauges(nil))
		return out.String()
	}
	metrics := scrape()
	for _, expected := range []string{
		`porcupine_jobs_export_slots_per_runner{profile="hosted"} 1`,
		`porcupine_jobs_configured_slots{profile="hosted",kind="compact"} 4`,
		`porcupine_jobs_configured_slots{profile="hosted",kind="export"} 2`,
		`porcupine_jobs_configured_slots{profile="hosted",kind="import"} 0`,
		`porcupine_jobs_pending{profile="hosted",kind="compact"} 3`,
		`porcupine_jobs_running{profile="hosted",kind="compact"} 2`,
		`porcupine_jobs_arrivals_per_minute{profile="hosted",kind="compact"} 120`,
		`porcupine_jobs_completions_per_minute{profile="hosted",kind="compact"} 60`,
		`porcupine_jobs_mean_unit_duration_seconds{profile="hosted",kind="compact"} 2`,
		`porcupine_jobs_recommended_runners{profile="hosted",kind="compact"} 3`,
		`porcupine_jobs_recommended_runners{profile="hosted",kind="import"} 0`,
		`porcupine_jobs_postgres_runner_cap{profile="hosted",kind="compact"} 10`,
		`porcupine_jobs_runner_cap_reason{profile="hosted",kind="compact",reason="none"} 1`,
		`porcupine_jobs_compaction_debt_files{profile="hosted",project_id="project-a"} 6`,
		`porcupine_jobs_compaction_debt_files{profile="hosted",project_id="project-b"} 1`,
		`porcupine_jobs_compaction_debt_files{profile="hosted",scope="total"} 7`,
		`porcupine_jobs_compaction_debt_bytes{profile="hosted",scope="total"} 900`,
		`porcupine_jobs_oldest_pending_seconds{profile="hosted",kind="compact"} 75`,
		`porcupine_jobs_pending{profile="hosted",kind="import"} 0`,
		`porcupine_jobs_oldest_pending_seconds{profile="hosted",kind="import"} 0`,
		`porcupine_jobs_active_files{profile="hosted",project_id="project-a"} 22`,
		`porcupine_jobs_active_files{profile="hosted",project_id="project-b"} 2`,
		`porcupine_jobs_sample_timestamp_seconds{profile="hosted"} 1.8e+09`,
		`porcupine_jobs_recommendation_sample_timestamp_seconds{profile="hosted"} 1.8e+09`,
		`porcupine_jobs_current_runners{profile="hosted"} 2`,
		`porcupine_jobs_compaction_files_retired_per_runner_minute{profile="hosted"} 100`,
		`porcupine_jobs_active_files_sample_timestamp_seconds{profile="hosted"} 1.8e+09`,
	} {
		requireMetric(t, metrics, expected)
	}
	files = describeFileInventory(map[string]lakeapi.HostedFileInventory{"project-a": {ActiveFiles: 10}}, at.Add(time.Minute))
	s.hostedJobs.activeFiles.Store(&files)
	metrics = scrape()
	if strings.Contains(metrics, "project-b") {
		t.Fatal("deleted project's active-file series was retained")
	}
	requireMetric(t, metrics, `porcupine_jobs_active_files{profile="hosted",project_id="project-a"} 10`)
	requireMetric(t, metrics, `porcupine_jobs_compaction_debt_bytes{profile="hosted",scope="total"} 0`)
}

func TestSharedPostgresHostedJobBacklogWorkerRoles(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, _ := sharedControlFixture(t)
	config, _ := query.Normalize(nil)
	if err := initializeSharedControl(ctx, db, adminToken, config, false); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO hosted_worker_incarnations(incarnation_id,roles,expires_at,reclaim_after,compact_slots,export_slots)
VALUES ('worker','capture,query',clock_timestamp()+interval '1 minute',clock_timestamp()+interval '2 minute',0,0),
 ('runner','jobs',clock_timestamp()+interval '1 minute',clock_timestamp()+interval '2 minute',2,1),
 ('expired','jobs',clock_timestamp()-interval '1 minute',clock_timestamp()+interval '2 minute',1,0),
 ('expired-query','query',clock_timestamp()-interval '1 minute',clock_timestamp()+interval '2 minute',0,0)`); err != nil {
		t.Fatal(err)
	}
	s := &Service{control: db}
	workers, err := s.hostedWorkerRoles(ctx)
	if err != nil || len(workers) != 2 || workers[0].IncarnationID != "runner" || workers[0].CompactSlots != 2 || workers[0].ExportSlots != 1 || !slices.Equal(workers[0].Roles, []string{"jobs"}) ||
		workers[1].IncarnationID != "worker" || !slices.Equal(workers[1].Roles, []string{"capture", "query"}) {
		t.Fatalf("active roles = %+v, %v", workers, err)
	}
	if got := countHostedCompactionRunners(workers); got != 1 {
		t.Fatalf("runner count %d", got)
	}
	if expiry, err := time.Parse(time.RFC3339Nano, workers[0].ExpiresAt); err != nil || !expiry.After(time.Now()) {
		t.Fatalf("invalid worker expiry: %s %v", workers[0].ExpiresAt, err)
	}
	members, err := s.queryWorkerMembership(ctx)
	if err != nil || len(members) != 1 || members[0].Incarnation != "worker" || !members[0].Expires.After(time.Now()) {
		t.Fatalf("query-prefetch membership included an expired or jobs-only worker: %+v, %v", members, err)
	}
}
