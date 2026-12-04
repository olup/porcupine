package porcupine

import (
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"testing"

	"github.com/olup/porcupine/internal/query"
)

func TestSharedHostedQueryMetrics(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	writer, reader := sharedNativeJourneyPair(t, nativeS3Fixture(t), func(c *Config) {
		c.MetricsEnabled = true
		c.InteractiveQueries = &query.InteractiveQueryConfig{MaxConcurrent: 2, TimeoutMS: 8000}
	})
	for _, worker := range []*sharedJourneyNode{writer, reader} {
		worker.service.eventCatalogRefresh.Stop()
		<-worker.service.eventCatalogRefresh.Done()
	}

	const eventName = "private-query-metrics-event"
	project, ingest := sharedJourneyProject(t, writer.host.URL, defaultTenantID, "private-query-metrics-project")
	keyID, credential := sharedJourneyKey(t, writer.host.URL, project, []string{"events:read"})
	otherKeyID, otherCredential := sharedJourneyKey(t, writer.host.URL, project, []string{"events:read"})
	hostedCleanupWrite(t, writer.service, project, eventName)

	const column = "private_query_metrics_total"
	const sql = "SELECT count(*) AS " + column + " FROM events"
	const operationHeader = "X-Porcupine-Query-Operation"
	const unknownOperation = "private-query-metrics-operation"
	base := "/api/v1/projects/" + project
	readCount := func(credential, sql, want string, headers map[string]string) {
		t.Helper()
		body, _ := json.Marshal(map[string]string{"sql": sql})
		reply := sharedJourneyHTTP(t, reader.host.URL, http.MethodPost, base+"/query", credential, body, headers, http.StatusOK)
		rows := reply["result"].(map[string]any)["data"].([]any)
		if len(rows) != 1 || rows[0].(map[string]any)[column] != want {
			t.Fatalf("hosted query count = %v, want %s", rows, want)
		}
	}
	readCount(credential, sql, "1", nil)
	readCount(credential, "  "+sql+";\n", "1", map[string]string{operationHeader: "visibility"})
	readCount(otherCredential, sql, "1", map[string]string{operationHeader: unknownOperation})
	hostedCleanupWrite(t, writer.service, project, eventName)
	readCount(credential, sql, "2", nil)

	schema := sharedJourneyHTTP(t, reader.host.URL, http.MethodGet, base+"/schema", credential, nil, nil, http.StatusOK)
	if schema["enabled"] != true {
		t.Fatal("hosted analytical schema is disabled")
	}
	path := base + "/events?limit=1"
	reply := sharedJourneyHTTP(t, reader.host.URL, http.MethodGet, path, credential, nil, nil, http.StatusOK)
	events := reply["events"].([]any)
	if len(events) != 1 || events[0].(map[string]any)["event"] != eventName {
		t.Fatalf("recent hosted events = %v, want one %q event", events, eventName)
	}
	waiters := reader.service.capturePressure.waiters
	waiters <- struct{}{}
	defer func() { <-waiters }()
	sharedJourneyHTTP(t, reader.host.URL, http.MethodGet, path, credential, nil, nil, http.StatusTooManyRequests)

	metrics := scrape(t, reader.service)
	for _, line := range []string{
		"# TYPE porcupine_query_phase_duration_seconds histogram",
		"# TYPE porcupine_query_snapshot_reads_total counter",
		`porcupine_query_admissions_total{profile="hosted",operation="sql",outcome="admitted"} 4`,
		`porcupine_query_admission_duration_seconds_count{profile="hosted",operation="sql"} 4`,
		`porcupine_query_backend_duration_seconds_count{profile="hosted",operation="sql",outcome="ok"} 4`,
		`porcupine_query_admissions_total{profile="hosted",operation="catalog",outcome="worker_limited"} 1`,
		`porcupine_query_admission_refusals_total{profile="hosted",operation="recent_events",reason="capture_pressure"} 1`,
		`porcupine_query_refused_total{profile="hosted",reason="capture_pressure"} 1`,
		`porcupine_query_phase_duration_seconds_bucket{profile="hosted",operation="sql",phase="total",engine="cold",le="+Inf"} 1`,
		`porcupine_query_snapshot_reads_total{profile="hosted",snapshot="first"} 2`,
		`porcupine_query_snapshot_reads_total{profile="hosted",snapshot="same"} 1`,
		`porcupine_query_snapshot_reads_total{profile="hosted",snapshot="changed"} 1`,
	} {
		requireMetric(t, metrics, line)
	}
	for _, phase := range []string{"admission", "project_scope_lookup", "prepare_sql", "bind_result_columns", "pin_native_snapshot", "native_execute", "native_result_read", "release", "total"} {
		assertHostedQueryPhase(t, metrics, "sql", phase, "cold", 1)
		assertHostedQueryPhase(t, metrics, "sql", phase, "warm", 2)
		assertHostedQueryPhase(t, metrics, "visibility", phase, "warm", 1)
	}
	assertHostedQueryPhase(t, metrics, "sql", "engine_open", "cold", 1)
	assertHostedQueryPhase(t, metrics, "sql", "engine_reservation", "warm", 2)
	assertHostedQueryPhase(t, metrics, "recent_events", "native_result_read", "warm", 1)
	assertHostedQueryPhase(t, metrics, "recent_events", "total", "warm", 1)
	assertHostedQueryPhase(t, metrics, "recent_events", "admission", "none", 1)
	assertHostedQueryPhase(t, metrics, "recent_events", "total", "none", 1)
	assertHostedQueryPhase(t, metrics, "schema", "total", "none", 1)
	if strings.Contains(metrics, `porcupine_query_phase_duration_seconds_count{profile="hosted",operation="recent_events",phase="admission_queue_wait",engine="none"}`) {
		t.Error("fast capture-pressure refusal recorded queue wait")
	}

	phaseLabels := regexp.MustCompile(`^porcupine_query_phase_duration_seconds_count\{profile="hosted",operation="(sql|visibility|recent_events|schema)",phase="[a-z_]+",engine="(cold|warm|none)"\} [0-9]+$`)
	snapshotLabels := regexp.MustCompile(`^porcupine_query_snapshot_reads_total\{profile="hosted",snapshot="(first|same|changed)"\} [0-9]+$`)
	for line := range strings.SplitSeq(metrics, "\n") {
		if strings.HasPrefix(line, "porcupine_query_phase_duration_seconds_count") && !phaseLabels.MatchString(line) {
			t.Error("query phase metric used unexpected labels")
		}
		if strings.HasPrefix(line, "porcupine_query_snapshot_reads_total") && !snapshotLabels.MatchString(line) {
			t.Error("query snapshot metric used unexpected labels")
		}
	}
	for _, private := range []string{project, ingest, keyID, credential, otherKeyID, otherCredential, eventName, column, unknownOperation, "private-query-metrics-project"} {
		if strings.Contains(metrics, private) {
			t.Error("private data appeared in query metrics")
		}
	}
}

func assertHostedQueryPhase(t *testing.T, metrics, operation, phase, engine string, count int) {
	t.Helper()
	requireMetric(t, metrics, fmt.Sprintf(`porcupine_query_phase_duration_seconds_count{profile="hosted",operation="%s",phase="%s",engine="%s"} %d`,
		operation, phase, engine, count))
}
