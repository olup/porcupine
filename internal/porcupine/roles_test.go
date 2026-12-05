package porcupine

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"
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
	if err := config.validateRoles(); err != nil || config.Roles != AllRoles || config.JobConcurrency != 1 {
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
	hostedCleanupWrite(t, capture, project, "event")
	queue := hostedJobQueue{control: capture.control}
	if err := queue.enqueue(t.Context(), project, hostedJobCompact, "test-unit", "test-period", ""); err != nil {
		t.Fatal(err)
	}
	if capture.hosted.jobWorker != nil {
		t.Fatal("capture-only started a runner")
	}
	if err := capture.RunHostedJobs(t.Context(), nil, 1, true, nil); err == nil {
		t.Fatal("capture role permitted job execution")
	}
	select {
	case <-t.Context().Done():
		t.Fatal(t.Context().Err())
	case <-time.After(6 * time.Second):
	}
	var attempt int
	var state string
	if err := capture.control.QueryRowContext(t.Context(), "SELECT attempt,state FROM hosted_jobs WHERE project_id=$1 AND unit_key='test-unit'", project).Scan(&attempt, &state); err != nil || attempt != 0 || state != "pending" {
		t.Fatalf("capture attempted queued work: %d %s %v", attempt, state, err)
	}

	// Leave the worker's durable journal locked while opening the jobs-only
	// configuration. It must share PostgreSQL and S3, not touch that journal
	// or the worker's scratch directory.
	config.Roles = RoleJobs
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
		err = service.control.QueryRowContext(ctx, "SELECT roles FROM hosted_worker_incarnations WHERE incarnation_id=$1", id).Scan(&roles)
		cancel()
		if err != nil || roles != service.roles.String() {
			t.Fatalf("registered %s want %s: %v", roles, service.roles, err)
		}
	}
}
