package porcupine

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/apierr"
	lakeapi "github.com/olup/porcupine/internal/lake"
	"github.com/olup/porcupine/internal/query"
)

type cancellationIgnoringQuery struct {
	query.HostedReader
	project         string
	entered         chan struct{}
	resume          chan struct{}
	shouldBlock     atomic.Bool
	engineID        atomic.Uint64
	openingEngineID atomic.Uint64
}

func (s *cancellationIgnoringQuery) Query(ctx context.Context, project, sql string, parameters map[string]string, limits lakeapi.QueryExecutionLimits) (lakeapi.AnalyticsResult, error) {
	if project != s.project {
		return s.HostedReader.Query(ctx, project, sql, parameters, limits)
	}
	if !s.shouldBlock.CompareAndSwap(true, false) {
		ctx = lakeapi.WithHostedQueryTrace(ctx, func(phase string, engineID uint64) {
			if phase == "engine_open" {
				if s.engineID.Load() == 0 {
					s.openingEngineID.Store(engineID)
				}
				return
			}
			if engineID != 0 {
				s.engineID.Store(engineID)
			}
		})
		return s.HostedReader.Query(ctx, project, sql, parameters, limits)
	}
	close(s.entered)
	<-s.resume // Simulate native I/O which has not returned after interruption.
	return lakeapi.AnalyticsResult{}, lakeapi.DuckLakeQueryError(ctx, ctx.Err())
}

func TestSharedQueryExecutionRetainsRenewalUntilNativeReturns(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	a, b := sharedNativeJourneyPair(t, nativeS3Fixture(t), func(c *Config) { c.MetricsEnabled = true })
	stopHostedUsageLoops(a)
	tenant := sharedJourneyHTTP(t, a.host.URL, "POST", "/api/v1/tenants", adminToken, []byte(`{"name":"Hung query tenant"}`), nil, 201)["tenant"].(map[string]any)["id"].(string)
	if _, err := a.service.control.Exec(`UPDATE tenants SET hot_query_max_concurrent=1,hot_query_timeout_ms=5000 WHERE id=$1`, tenant); err != nil {
		t.Fatal(err)
	}
	project, _ := sharedJourneyProject(t, a.host.URL, tenant, "Blocked native query")
	healthy, ingest := sharedJourneyProject(t, a.host.URL, defaultTenantID, "Healthy native query")
	_, reader := sharedJourneyKey(t, a.host.URL, healthy, []string{"management:read", "events:read"})
	hostedCleanupWrite(t, a.service, project, "recovered")
	hostedCleanupWrite(t, a.service, healthy, "healthy")
	blocked := &cancellationIgnoringQuery{HostedReader: a.service.hostedReader, project: project, entered: make(chan struct{}), resume: make(chan struct{})}
	a.service.hostedReader = blocked
	pitrAssertEvent(t, a.host.URL, project, adminToken, "recovered")
	warmEngine := blocked.engineID.Load()
	if warmEngine == 0 {
		t.Fatal("pre-quarantine query did not report its engine")
	}
	blocked.shouldBlock.Store(true)
	var unblock sync.Once
	t.Cleanup(func() { unblock.Do(func() { close(blocked.resume) }) })
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	response := httptest.NewRecorder()
	path := "/api/v1/projects/" + project + "/query"
	queryBody := `{"sql":"SELECT count(*) FROM events"}`
	request := httptest.NewRequest("POST", path, strings.NewReader(queryBody)).WithContext(ctx)
	request.Header.Set("Authorization", "Bearer "+adminToken)
	request.Header.Set("Content-Type", "application/json")
	done := make(chan struct{})
	go func() {
		defer close(done)
		a.service.Handler().ServeHTTP(response, request)
	}()
	select {
	case <-blocked.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("query did not enter the simulated native call")
	}
	permitID, err := hostedTenantPermitID(t.Context(), a.service, tenant)
	if err != nil {
		t.Fatalf("blocked native call had no tenant permit: %v", err)
	}
	cancel()
	// Keep the native call blocked past the production permit TTL.
	select {
	case <-done:
		t.Fatal("canceled HTTP context freed a still-running native scope")
	case <-time.After(31 * time.Second):
	}
	// The quarantine timer callback runs asynchronously.
	hung, stopHung := context.WithTimeout(t.Context(), 10*time.Second)
	defer stopHung()
	if err := waitQueryStatus(hung, a.service.queries, func(status query.QueryExecutionStatus) bool {
		return len(status.UnhealthyProjects) > 0
	}); err != nil {
		t.Fatalf("hung query was not quarantined: %+v (%v)", a.service.queries.Status(), err)
	}
	select {
	case <-done:
		t.Fatal("HTTP request returned while the native call was blocked")
	default:
	}
	status := a.service.queries.Status()
	failure := query.QueryExecutionFailure{ProjectID: project, Reason: "native_query_unresponsive"}
	if status.Active != 1 || status.UncertainPermits != 0 || a.service.queries.UsedSlots() != 1 || len(status.UnhealthyProjects) != 1 || status.UnhealthyProjects[0] != failure {
		t.Fatalf("hung query state incorrect: %+v", status)
	}
	metrics := scrape(t, a.service)
	requireMetric(t, metrics, `porcupine_query_watchdog_firings_total{profile="hosted",operation="sql"} 1`)
	requireMetric(t, metrics, `porcupine_query_unhealthy_projects{profile="hosted"} 1`)
	requireMetric(t, metrics, `porcupine_query_slots_used{profile="hosted"} 1`)
	var remaining float64
	if err := a.service.control.QueryRow(`SELECT extract(epoch FROM expires_at-clock_timestamp()) FROM shared_query_permits WHERE permit_id=$1`, permitID).Scan(&remaining); err != nil || remaining <= 0 {
		t.Fatal("active native scope lost its renewable permit", remaining, err)
	}
	if _, permit, err := b.service.holdSharedQuery(t.Context(), project); err == nil {
		permit()
		t.Fatal("another worker reused a healthy-renewed slot")
	} else if queryStatus(err) != 429 {
		t.Fatal(err)
	}
	sharedJourneyQuery(t, a.host.URL, healthy, reader, "SELECT count(*) FROM events", 200)
	sharedJourneyNative(t, a.host.URL, ingest, `{"type":"track","message_id":"during-query-quarantine","name":"captured","actor_id":"test","timestamp":"2020-01-01T12:00:00Z"}`, 200)
	quarantined := httptest.NewRequest("POST", path, strings.NewReader(queryBody)).WithContext(t.Context())
	quarantined.Header.Set("Authorization", "Bearer "+adminToken)
	quarantined.Header.Set("Content-Type", "application/json")
	denied := httptest.NewRecorder()
	a.service.Handler().ServeHTTP(denied, quarantined)
	if denied.Code != 503 || denied.Header().Get("Retry-After") != "1" || !strings.Contains(denied.Body.String(), `"code":"analytics_engine_unhealthy"`) {
		t.Fatal("quarantined project received no actionable retry response", denied.Code, denied.Header(), denied.Body.String())
	}
	sharedJourneyHTTP(t, a.host.URL, "GET", "/healthz", "", nil, nil, 200)
	sharedJourneyHTTP(t, a.host.URL, "GET", "/readyz", "", nil, nil, 200)
	admin := sharedJourneyHTTP(t, a.host.URL, "GET", "/api/v1/status", adminToken, nil, nil, 200)
	if admin["checks"].(map[string]any)["query_execution"] != "unavailable" || admin["query_execution"] == nil {
		t.Fatal("operator status omitted unhealthy execution", admin)
	}
	private := sharedJourneyHTTP(t, a.host.URL, "GET", "/api/v1/status", reader, nil, nil, 200)
	raw, _ := json.Marshal(private)
	if private["query_execution"] != nil || bytes.Contains(raw, []byte(project)) {
		t.Fatal("project reader saw another project's execution identity", private)
	}
	unblock.Do(func() { close(blocked.resume) })
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("returned native call retained its HTTP scope")
	}
	if response.Code != 429 || a.service.queries.UsedSlots() != 0 || a.service.queries.Status().Active != 0 {
		t.Fatal("native return did not release the scope", response.Code, response.Body.String())
	}
	recovery, stopRecovery := context.WithTimeout(t.Context(), 8*time.Second)
	defer stopRecovery()
	if err := waitQueryStatus(recovery, a.service.queries, func(status query.QueryExecutionStatus) bool { return !status.Unavailable() }); err != nil {
		t.Fatal("native return did not clear quarantine", a.service.queries.Status(), err)
	}
	var count int
	if err := a.service.control.QueryRow(`SELECT count(*) FROM shared_query_permits WHERE permit_id=$1`, permitID).Scan(&count); err != nil || count != 0 {
		t.Fatal("finished native scope retained its permit", count, err)
	}
	blocked.engineID.Store(0)
	blocked.openingEngineID.Store(0)
	pitrAssertEvent(t, a.host.URL, project, adminToken, "recovered")
	recoveredEngine := blocked.engineID.Load()
	if recoveredEngine == 0 || recoveredEngine == warmEngine {
		t.Fatal("recovered query did not open a fresh engine", warmEngine, recoveredEngine)
	}
	if openingEngine := blocked.openingEngineID.Load(); openingEngine != recoveredEngine {
		t.Fatal("recovered query did not report its engine ID during cold open", openingEngine, recoveredEngine)
	}
	admin = sharedJourneyHTTP(t, a.host.URL, "GET", "/api/v1/status", adminToken, nil, nil, 200)
	execution := admin["query_execution"].(map[string]any)
	if admin["checks"].(map[string]any)["query_execution"] != "ok" || execution["active"] != float64(0) || execution["uncertain_permits"] != float64(0) || len(execution["unhealthy_projects"].([]any)) != 0 || a.service.queries.UsedSlots() != 0 {
		t.Fatal("recovered project retained execution failure or capacity", admin)
	}
	metrics = scrape(t, a.service)
	requireMetric(t, metrics, `porcupine_query_project_recoveries_total{profile="hosted"} 1`)
	requireMetric(t, metrics, `porcupine_query_unhealthy_projects{profile="hosted"} 0`)
	requireMetric(t, metrics, `porcupine_query_slots_used{profile="hosted"} 0`)
}

func TestSharedQueryExecutionLostLeaseDoesNotTouchReplacement(t *testing.T) {
	t.Parallel()
	_, a, b := sharedQueryTestFixture(t)
	ctx, _, finish, err := a.holdQuery(t.Context(), "a")
	if err != nil {
		t.Fatal(err)
	}
	defer finish()
	if _, err := a.control.Exec(`UPDATE shared_query_permits SET expires_at=clock_timestamp()-interval '1 second'`); err != nil {
		t.Fatal(err)
	}
	replacementID, replacement, err := b.holdSharedQuery(t.Context(), "b")
	if err != nil {
		t.Fatal(err)
	}
	defer replacement()
	wait, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	if err := waitQueryStatus(wait, a.queries, func(status query.QueryExecutionStatus) bool { return status.UncertainPermits == 1 }); err != nil {
		t.Fatal("permit was not marked uncertain", err)
	}
	if ctx.Err() == nil || a.queries.Status().UncertainPermits != 1 || a.queries.UsedSlots() != 1 {
		t.Fatal("lease loss did not cancel/quarantine while retaining the native slot")
	}
	if _, _, _, err := a.holdQuery(t.Context(), "a"); queryStatus(err) != 503 {
		t.Fatal("lost-permit project admitted another query", err)
	}
	finish()
	finish()
	recovery, stop := context.WithTimeout(t.Context(), 8*time.Second)
	defer stop()
	if err := waitQueryStatus(recovery, a.queries, func(status query.QueryExecutionStatus) bool { return !status.Unavailable() }); err != nil {
		t.Fatal("authoritatively absent permit kept the returned project quarantined", a.queries.Status(), err)
	}
	var id string
	if err := a.control.QueryRow(`SELECT permit_id FROM shared_query_permits`).Scan(&id); err != nil || id != replacementID {
		t.Fatal("stale renewal or release changed another worker's replacement", id, err)
	}
}

func TestSharedQueryExecutionRetainsQuarantineUntilPermitResolves(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	_, a, b := sharedQueryTestFixture(t)
	permit, finish, err := a.holdSharedQuery(t.Context(), "a")
	if err != nil {
		t.Fatal(err)
	}
	defer finish()
	locker, err := b.control.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer locker.Rollback()
	// PostgreSQL can still see this unexpired row, but renewal and release
	// cannot modify it until the transaction holding the row lock ends.
	var locked string
	if err := locker.QueryRowContext(t.Context(), `SELECT permit_id FROM shared_query_permits WHERE permit_id=$1 FOR UPDATE`, permit).Scan(&locked); err != nil {
		t.Fatal(err)
	}
	wait, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	if err := waitQueryStatus(wait, a.queries, func(status query.QueryExecutionStatus) bool { return status.UncertainPermits == 1 }); err != nil {
		t.Fatal("blocked heartbeat did not mark the permit uncertain", a.queries.Status(), err)
	}
	returnedErr := finish()
	if failure, ok := returnedErr.(*apierr.Error); !ok || failure.GetStatus() != 503 || failure.Code != "query_permit_uncertain" {
		t.Fatal("native return hid permit uncertainty", returnedErr)
	}
	failure := query.QueryExecutionFailure{ProjectID: "a", Reason: "query_permit_uncertain"}
	if status := a.queries.Status(); status.Active != 0 || status.UncertainPermits != 0 || a.queries.UsedSlots() != 0 || len(status.UnhealthyProjects) != 1 || status.UnhealthyProjects[0] != failure || !status.Unavailable() {
		t.Fatal("returned native query did not release capacity and retain quarantine", status)
	}
	_, _, release, err := a.holdQuery(t.Context(), "a")
	if denied, ok := err.(*apierr.Error); !ok || denied.GetStatus() != 503 || denied.Code != "analytics_engine_unhealthy" {
		if release != nil {
			release()
		}
		t.Fatal("project bypassed quarantine while its permit was unresolved", err)
	}
	_, _, other, err := a.holdQuery(t.Context(), "c")
	if err != nil {
		t.Fatal("unresolved permit blocked another project", err)
	}
	defer other()
	var exists bool
	if err := b.control.QueryRow(`SELECT EXISTS(SELECT 1 FROM shared_query_permits WHERE permit_id=$1 AND expires_at>clock_timestamp())`, permit).Scan(&exists); err != nil || !exists {
		t.Fatal("locked permit disappeared before PostgreSQL recovered", exists, err)
	}
	if err := locker.Rollback(); err != nil {
		t.Fatal(err)
	}
	recovery, stop := context.WithTimeout(t.Context(), 8*time.Second)
	defer stop()
	if err := waitQueryStatus(recovery, a.queries, func(status query.QueryExecutionStatus) bool { return !status.Unavailable() }); err != nil {
		t.Fatal("project stayed quarantined after PostgreSQL recovered", a.queries.Status(), err)
	}
	if err := b.control.QueryRowContext(recovery, `SELECT EXISTS(SELECT 1 FROM shared_query_permits WHERE permit_id=$1)`, permit).Scan(&exists); err != nil || exists {
		t.Fatal("project recovered without resolving its original permit", exists, err)
	}
	_, _, resumed, err := a.holdQuery(recovery, "a")
	if err != nil {
		t.Fatal("recovered project was refused", err)
	}
	resumed()
}

func TestSharedQueryExecutionControlFailureRetainsLocalCapacity(t *testing.T) {
	t.Parallel()
	_, a, b := sharedQueryTestFixture(t)
	t.Cleanup(a.queries.Drain)
	ctx, _, finish, err := a.holdQuery(t.Context(), "a")
	if err != nil {
		t.Fatal(err)
	}
	defer finish()
	if err := a.control.Close(); err != nil {
		t.Fatal(err)
	}
	wait, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	if err := waitQueryStatus(wait, a.queries, func(status query.QueryExecutionStatus) bool { return status.UncertainPermits == 1 }); err != nil {
		t.Fatal("permit was not marked uncertain", err)
	}
	if status := a.queries.Status(); ctx.Err() == nil || status.UncertainPermits != 1 || status.Active != 1 || a.queries.UsedSlots() != 1 {
		t.Fatal("failed heartbeat freed local execution or hid uncertainty", status)
	}
	if _, _, _, err := a.holdQuery(t.Context(), "a"); queryStatus(err) != 503 {
		t.Fatal("unhealthy project reached the unavailable control store", err)
	}
	if _, err := b.control.Exec(`UPDATE shared_query_permits SET expires_at=clock_timestamp()-interval '1 second'`); err != nil {
		t.Fatal(err)
	}
	_, replacement, err := b.holdSharedQuery(t.Context(), "b")
	if err != nil {
		t.Fatal("automatic expiry did not recover shared capacity", err)
	}
	defer replacement()
	if a.queries.UsedSlots() != 1 {
		t.Fatal("automatic shared expiry freed the still-live local call")
	}
	finish()
	if a.queries.UsedSlots() != 0 {
		t.Fatal("actual return retained local capacity")
	}
}

func TestSharedQueryExecutionDrainKeepsAllPermitsRenewable(t *testing.T) {
	t.Parallel()
	_, a, b := sharedQueryTestFixture(t)
	first, _, finishFirst, err := a.holdQuery(t.Context(), "a")
	if err != nil {
		t.Fatal(err)
	}
	defer finishFirst()
	second, _, finishSecond, err := a.holdQuery(t.Context(), "c")
	if err != nil {
		t.Fatal(err)
	}
	defer finishSecond()
	if _, err := a.control.Exec(`UPDATE shared_query_permits SET expires_at=clock_timestamp()+interval '10 seconds'`); err != nil {
		t.Fatal(err)
	}
	a.queries.Drain()
	a.queries.Drain()
	if first.Err() == nil || second.Err() == nil || a.queries.Status().Active != 2 {
		t.Fatal("draining did not cancel both requests while retaining executions")
	}
	wait, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	if err := waitForRenewedPermits(wait, a.control, 2); err != nil {
		t.Fatal("draining stopped renewal before actual return", err)
	}
	if _, _, _, err := a.holdQuery(t.Context(), "b"); queryStatus(err) != 503 {
		t.Fatal("draining admitted new execution", err)
	}
	finishFirst()
	finishSecond()
	_, _, release, err := b.holdQuery(t.Context(), "b")
	if err != nil {
		t.Fatal("returned calls retained shared capacity", err)
	}
	release()
}

type blockedQueryExecutionLog struct{ entered chan struct{} }

func (w blockedQueryExecutionLog) Write([]byte) (int, error) {
	close(w.entered)
	select {}
}

func TestSharedQueryExecutionLoggerHelper(t *testing.T) {
	t.Parallel()
	dsn := os.Getenv("PORCUPINE_SHARED_QUERY_LOG_HELPER_DSN")
	if dsn == "" {
		t.Skip("subprocess helper")
	}
	s := sharedQueryTestService(t, dsn, "blocked-logger")
	if _, err := s.control.Exec(`UPDATE tenants SET hot_query_timeout_ms=100 WHERE id='one'`); err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{})
	slog.SetDefault(slog.New(slog.NewTextHandler(blockedQueryExecutionLog{entered}, nil)))
	ctx, _, finish, err := s.holdQuery(t.Context(), "a")
	if err != nil {
		t.Fatal(err)
	}
	defer finish()
	<-entered
	if status := s.queries.Status(); ctx.Err() == nil || status.Active != 1 || status.UncertainPermits != 0 || !status.Unavailable() {
		t.Fatal("blocked log prevented quarantine", status)
	}
	if _, err := s.control.Exec(`UPDATE shared_query_permits SET expires_at=clock_timestamp()+interval '10 seconds'`); err != nil {
		t.Fatal(err)
	}
	wait, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	if err := waitForRenewedPermits(wait, s.control, 1); err != nil {
		t.Fatal("blocked log prevented renewal", err)
	}
	_, _, other, err := s.holdQuery(t.Context(), "c")
	if err != nil {
		t.Fatal("blocked log prevented another project's query", err)
	}
	other()
	finish()
	fmt.Println("blocked-log-query-scopes-released")
}

func TestSharedQueryExecutionBlockedLoggerDoesNotStopWorker(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	dsn, _, _ := sharedQueryTestFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestSharedQueryExecutionLoggerHelper$", "-test.v=false")
	child.Env = append(os.Environ(), "PORCUPINE_SHARED_QUERY_LOG_HELPER_DSN="+dsn)
	output, err := child.CombinedOutput()
	if err != nil || !bytes.Contains(output, []byte("blocked-log-query-scopes-released")) {
		t.Fatalf("blocked log stalled or terminated the worker: %v %s", err, output)
	}
}

func TestSharedQueryExecutionFinishedAndLocalScopesStayHealthy(t *testing.T) {
	t.Parallel()
	_, a, _ := sharedQueryTestFixture(t)
	_, _, finish, err := a.holdQuery(t.Context(), "a")
	if err != nil {
		t.Fatal(err)
	}
	finish()
	finish()
	if status := a.queries.Status(); status.Active != 0 || status.Unavailable() || a.queries.UsedSlots() != 0 {
		t.Fatal("late timer quarantined a finished scope", status)
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, _, err := a.holdQuery(canceled, "a"); queryStatus(err) != 429 || a.queries.UsedSlots() != 0 {
		t.Fatal("already-canceled request leaked a permit", err)
	}
	local := service(t, 20)
	project, _ := project(t, local)
	_, _, release, err := local.holdQuery(t.Context(), project)
	if err != nil {
		t.Fatal(err)
	}
	local.queries.Drain()
	release()
	if status := local.queries.Status(); status.Active != 0 || status.Unavailable() || status.Draining {
		t.Fatal("local mode inherited shared keeper/quarantine behavior", status)
	}
}
