package porcupine

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	lakeapi "github.com/olup/porcupine/internal/lake"
)

func TestServerRoleSet(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		raw   string
		want  RoleSet
		valid bool
	}{
		{"", AllRoles, true},
		{"jobs", RoleJobs, true},
		{"query, capture", RoleCapture | RoleQuery, true},
		{"jobs,capture", RoleJobs | RoleCapture, true},
		{"capture,capture", 0, false},
		{"capture,", 0, false},
		{"unknown", 0, false},
	} {
		got, err := ParseRoles(tc.raw)
		if got != tc.want || (err == nil) != tc.valid {
			t.Fatalf("ParseRoles(%q)=(%v,%v), want %v valid=%v", tc.raw, got, err, tc.want, tc.valid)
		}
	}
	if got := (RoleJobs | RoleCapture).String(); got != "capture,jobs" {
		t.Fatal(got)
	}
	if !RoleSet(0).Has(AllRoles) {
		t.Fatal("zero configuration must preserve default roles")
	}
}

func TestStandaloneSplitRoleValidation(t *testing.T) {
	t.Parallel()
	for _, roles := range []RoleSet{RoleJobs, RoleQuery, RoleCapture, RoleQuery | RoleCapture} {
		config := Config{Roles: roles}
		if err := config.validateRoles(); err == nil {
			t.Fatalf("standalone split roles %s accepted", roles)
		}
	}
	config := Config{}
	if err := config.validateRoles(); err != nil || config.Roles != AllRoles || config.JobConcurrency != 1 || config.JobExportConcurrency != 1 {
		t.Fatalf("default config: %+v, %v", config, err)
	}
}

func TestJobsOnlyDoesNotExposeHTTP(t *testing.T) {
	t.Parallel()
	s := &Service{roles: RoleJobs}
	// Handler construction must not require any capture/query runtime on a
	// dedicated runner.
	if s.Handler() == nil {
		t.Fatal("missing disabled handler")
	}
}

func TestCaptureRoleRejectsQueryOperationsHTTPAndMCP(t *testing.T) {
	t.Parallel()
	s := service(t, 20)
	projectID, _ := project(t, s)
	// Use an initialized local fixture to exercise the shared HTTP and MCP
	// dispatch gate without requiring a hosted database.
	s.roles = RoleCapture
	handler := s.Handler()
	base := "/api/v1/projects/" + projectID
	for _, route := range []struct{ method, path string }{
		{"GET", "/events"},
		{"GET", "/events/test-event"},
		{"GET", "/schema"},
		{"POST", "/query"},
		{"GET", "/catalog"},
		{"POST", "/catalog/refresh"},
		{"GET", "/catalog/refresh"},
		{"GET", "/event-profile"},
		{"GET", "/error-groups"},
		{"GET", "/error-groups/test-group"},
		{"GET", "/error-issues/test-issue"},
		{"GET", "/errors/1/stack"},
		{"POST", "/error-groups/test-group/triage"},
		{"POST", "/event-deletions"},
		{"POST", "/event-corrections"},
	} {
		req := httptest.NewRequest(route.method, base+route.path, strings.NewReader("{}"))
		req.Header.Set("Authorization", "Bearer "+adminToken)
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != http.StatusServiceUnavailable || !strings.Contains(w.Body.String(), "query role disabled") {
			t.Errorf("%s %s: status %d body %s", route.method, route.path, w.Code, w.Body.String())
		}
	}
	request(t, s, "GET", "/api/v1/projects", adminToken, "", 200)
	host := httptest.NewServer(handler)
	defer host.Close()
	ctx, session := mcpTestSession(t, host.URL, adminToken, "2025-11-25")
	mcpTestCall(t, ctx, session, mcpCallInput{OperationID: "list-project-events", Path: map[string]string{"id": projectID}}, 503)
	mcpTestCall(t, ctx, session, mcpCallInput{OperationID: "list-projects"}, 200)
}

func TestDuckLakeS3SharedPostgresHostedSplitRoles(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	fixture := nativeS3Fixture(t)
	config := hostedJourneyConfig(t, sharedPostgresDSN(t), fixture)
	config.Roles = RoleCapture
	config.AcceptanceMode = AcceptanceModeDurable
	config.DBPath = filepath.Join(t.TempDir(), "acceptance.db")
	config.DuckLake.MaintenanceInterval = time.Second
	capture, host, _ := hostedCleanupWorker(t, config)
	project, _ := sharedJourneyProject(t, host.URL, defaultTenantID, "capture role")
	// A ready native project with queued work must not acquire an attempt
	// on the capture role even through the old maintenance cadence.
	for range 3 {
		hostedCleanupWrite(t, capture, project, "event")
	}
	other, _ := sharedJourneyProject(t, host.URL, defaultTenantID, "unaffected role project")
	hostedCleanupWrite(t, capture, other, "other event")
	source := capture.lake.Config.SharedSourceID
	schema := lakeapi.SharedNativeSchema(lakeapi.SharedNativeCatalogID(source, project))
	if _, err := capture.control.ExecContext(t.Context(), "UPDATE "+schema+".ducklake_snapshot SET snapshot_time=clock_timestamp()-interval '20 minutes'"); err != nil {
		t.Fatal(err)
	}
	// Cross the scheduler threshold in the target project only. Retain
	// the same age-based planner as production and force the queue due.
	now := time.Now()
	if _, err := capture.control.ExecContext(t.Context(), `UPDATE pc_native_compaction SET pending_files=16,next_attempt=$3,sweep_after=$4 WHERE source_id=$1 AND project_id=$2`, source, project, now.Add(-time.Second).UnixMilli(), now.Add(time.Hour).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	// A threshold hint alone is not a plan: this other project has just
	// one publication, so neither of its table inventories can form a merge.
	if _, err := capture.control.ExecContext(t.Context(), `UPDATE pc_native_compaction
SET pending_files=16,next_attempt=$3,sweep_after=$4 WHERE source_id=$1 AND project_id=$2`, source, other, now.UnixMilli(), now.Add(time.Hour).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	if err := capture.enqueueDueHostedCompactions(t.Context(), now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	var idleJobs int
	if err := capture.control.QueryRowContext(t.Context(), `SELECT count(*) FROM hosted_jobs WHERE project_id=$1 AND kind='compact'`, other).Scan(&idleJobs); err != nil || idleJobs != 0 {
		t.Fatalf("non-mergeable singleton threshold queued a job: %d %v", idleJobs, err)
	}
	before, err := capture.lake.HostedActiveFileCounts(t.Context())
	if err != nil || before[project] < 3 || before[other] == 0 {
		t.Fatalf("expected multiple target files and other project data: %v %v", before, err)
	}
	if capture.hosted.jobWorker != nil {
		t.Fatal("capture-only started a runner")
	}
	if err := capture.RunHostedJobs(t.Context(), nil, 1, 1, true, nil); err == nil {
		t.Fatal("capture role permitted job execution")
	}
	select {
	case <-t.Context().Done():
		t.Fatal(t.Context().Err())
	case <-time.After(6 * time.Second):
	}
	var attempt int
	var state string
	if err := capture.control.QueryRowContext(t.Context(), "SELECT attempt,state FROM hosted_jobs WHERE project_id=$1 AND unit_key='native-compaction'", project).Scan(&attempt, &state); err != nil || attempt != 0 || state != "pending" {
		t.Fatalf("capture attempted queued work: %d %s %v", attempt, state, err)
	}

	// Leave the worker's durable journal locked while opening the jobs-only
	// configuration. It must share PostgreSQL and S3, not touch that journal
	// or the worker's scratch directory.
	config.Roles = RoleJobs
	config.JobKinds = []string{"compact"}
	jobs, err := Open(config)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := jobs.Close(); err != nil {
			t.Error(err)
		}
	}()
	if jobs.hosted.buffer != nil || jobs.hosted.capture != nil || jobs.hosted.scratch == "" || jobs.hosted.scratch == config.DuckLake.Directory {
		t.Fatal("jobs-only runner opened the capture or shared local runtime")
	}
	response := httptest.NewRecorder()
	jobs.Handler().ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/capture/", nil))
	if response.Code != http.StatusNotFound {
		t.Fatalf("jobs-only HTTP status %d", response.Code)
	}
	for _, service := range []*Service{capture, jobs} {
		id, err := service.hosted.incarnation.current()
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		var roles string
		var compactSlots, exportSlots int
		err = service.control.QueryRowContext(ctx, "SELECT roles,compact_slots,export_slots FROM hosted_worker_incarnations WHERE incarnation_id=$1", id).Scan(&roles, &compactSlots, &exportSlots)
		cancel()
		wantCompact := 0
		if service == jobs {
			wantCompact = 1
		}
		if err != nil || roles != service.roles.String() || compactSlots != wantCompact || exportSlots != 0 {
			t.Fatalf("registered %s compact=%d export=%d want %s compact=%d export=0: %v", roles, compactSlots, exportSlots, service.roles, wantCompact, err)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	backlog, err := (hostedJobQueue{control: capture.control}).backlog(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range backlog {
		want := int64(0)
		if item.Kind == hostedJobCompact {
			want = 1
		}
		if item.ConfiguredSlots != want {
			t.Fatalf("advertised fleet capacity disagrees with jobs-only runner: %+v", backlog)
		}
	}
	if err := jobs.RunHostedJobs(ctx, []string{"compact"}, 1, 1, true, nil); err != nil {
		t.Fatal(err)
	}
	after, err := jobs.lake.HostedActiveFileCounts(ctx)
	if err != nil || after[project] >= before[project] || after[other] != before[other] {
		t.Fatalf("compaction did not reduce only target files: before=%v after=%v err=%v", before, after, err)
	}
	var manifest string
	var inputRef string
	if err := capture.control.QueryRowContext(ctx, `SELECT input_ref,output_manifest FROM hosted_jobs
WHERE project_id=$1 AND kind='compact' AND state='done' AND output_manifest<>'' ORDER BY created_at LIMIT 1`, project).Scan(&inputRef, &manifest); err != nil {
		t.Fatal("completed queue record unavailable:", err)
	}
	var result struct {
		Snapshot int64    `json:"snapshot"`
		Objects  []string `json:"objects"`
	}
	var input struct {
		Snapshot int64   `json:"snapshot"`
		FileIDs  []int64 `json:"file_ids"`
	}
	if err := json.Unmarshal([]byte(manifest), &result); err != nil || result.Snapshot <= 0 || len(result.Objects) != 1 {
		t.Fatalf("completed queue did not record committed output: %s %v", manifest, err)
	}
	if err := json.Unmarshal([]byte(inputRef), &input); err != nil || input.Snapshot <= 0 || len(input.FileIDs) < 2 {
		t.Fatalf("completed queue did not record selected input files: %s %v", inputRef, err)
	}

	config.Roles = RoleQuery
	queryLake := *config.DuckLake
	queryLake.Directory = t.TempDir()
	config.DuckLake = &queryLake
	query, queryHost, _ := hostedCleanupWorker(t, config)
	if query.hosted.buffer != nil {
		t.Fatal("query-only opened capture journal")
	}
	if _, err := capture.control.ExecContext(t.Context(), `INSERT INTO hosted_recovery_pending(project_id,quarantine_code)
VALUES($1,'native_evidence_gap') ON CONFLICT(project_id) DO UPDATE SET quarantine_code=excluded.quarantine_code`, other); err != nil {
		t.Fatal(err)
	}
	status := sharedJourneyHTTP(t, queryHost.URL, "GET", "/api/v1/status", adminToken, nil, nil, 200)
	ingestion, ok := status["hosted_ingestion"].(map[string]any)
	if !ok {
		t.Fatalf("query-only status lacks shared ingestion information: %v", status)
	}
	quarantines, ok := ingestion["quarantined_projects"].(map[string]any)
	if !ok || quarantines[other] != "native_evidence_gap" || status["status"] != "degraded" {
		t.Fatalf("query-only status lost shared quarantine: %v", status)
	}
}

func TestHostedExecutableKinds(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		kinds                          []string
		compact, squash, export, valid bool
	}{
		{nil, true, true, true, true},
		{[]string{"export"}, false, false, true, true},
		{[]string{"compact"}, true, false, false, true},
		{[]string{"squash"}, false, true, false, true},
		{[]string{"compact", "squash"}, true, true, false, true},
		{[]string{"export", "compact"}, true, false, true, true},
		{[]string{"export", "export"}, false, false, false, false},
		{[]string{"squash", "squash"}, false, false, false, false},
		{[]string{"import"}, false, false, false, false},
	} {
		selected, err := hostedExecutableKinds(tc.kinds)
		if (err == nil) != tc.valid || selected[hostedJobCompact] != tc.compact || selected[hostedJobSquash] != tc.squash || selected[hostedJobExport] != tc.export {
			t.Fatalf("kinds %v: selected=%v err=%v", tc.kinds, selected, err)
		}
	}
}

func TestPlanHostedJobSlots(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		kinds                   []string
		compact, export         int
		wantCompact, wantExport int
		valid                   bool
	}{
		{nil, 1, 1, 1, 1, true},
		{nil, 4, 2, 4, 2, true},
		{[]string{"export"}, 4, 2, 0, 2, true},
		{[]string{"compact"}, 4, 2, 4, 0, true},
		{[]string{"squash"}, 4, 2, 4, 0, true},
		{[]string{"compact", "squash"}, 4, 2, 4, 0, true},
		{nil, 16, 16, 16, 16, true},
		{nil, 0, 1, 0, 0, false},
		{nil, 17, 1, 0, 0, false},
		{nil, 1, 0, 0, 0, false},
		{nil, 1, 17, 0, 0, false},
		{[]string{"compact", "import"}, 4, 1, 0, 0, false},
	} {
		plan, err := planHostedJobSlots(tc.kinds, tc.compact, tc.export)
		if (err == nil) != tc.valid || plan[hostedJobCompact] != tc.wantCompact || plan[hostedJobExport] != tc.wantExport || plan[hostedJobImport] != 0 || plan[hostedJobSquash] != 0 {
			t.Fatalf("plan kinds=%v compact=%d export=%d: %v %v", tc.kinds, tc.compact, tc.export, plan, err)
		}
	}
}
