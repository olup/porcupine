package porcupine

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/lake"
	"github.com/olup/porcupine/internal/observability"
	"github.com/olup/porcupine/internal/query"
)

type phaseQueryReader struct{ query.Reader }

func (phaseQueryReader) Query(ctx context.Context, _, _ string, _ map[string]string, _ lake.QueryExecutionLimits) (lake.AnalyticsResult, error) {
	lake.HostedQueryPhase(ctx, "catalog_cache_hit", 123)
	lake.HostedQueryPhase(ctx, "native_execute", 123)
	return lake.AnalyticsResult{}, nil
}

func TestHostedQueryRequestTiming(t *testing.T) {
	t.Parallel()
	fixture := operationalService(t)
	projectID, _ := project(t, fixture)
	_, reader := key(t, fixture, []string{"events:read"}, []string{projectID})

	// Use SQLite for the management path and a reader stub for the native marks.
	registry := observability.NewRegistry("hosted")
	runtime := query.New(fixture.queries.Limits(), time.Now, registry)
	runtime.Bind(fixture.control, "test-worker", 0)
	if err := runtime.UseHostedActivity(func(context.Context, *sql.Tx, string, string) error { return nil },
		func(context.Context, *sql.DB, string, string) error { return nil }, func(context.Context, string) bool { return true }); err != nil {
		t.Fatal(err)
	}
	runtime.Bind(fixture.control, "", 0)
	runtime.SetLocalRecorder(nil)
	s := &Service{
		db: fixture.db, control: fixture.control, eventRules: fixture.eventRules,
		queries: runtime, standaloneReader: phaseQueryReader{}, hosted: &hostedRuntime{},
		metrics: &operationalMetrics{Registry: registry},
	}

	mux := http.NewServeMux()
	s.registerManagement(mux)
	post := func(credential string, status int, labels ...string) {
		t.Helper()
		r := httptest.NewRequest(http.MethodPost, "/api/v1/projects/"+projectID+"/query", strings.NewReader(`{"sql":"SELECT event FROM events"}`))
		r.Header.Set("Content-Type", "application/json")
		if credential != "" {
			r.Header.Set("Authorization", "Bearer "+credential)
		}
		for _, label := range labels {
			r.Header.Add(queryOperationHeader, label)
		}
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		if w.Code != status {
			t.Fatalf("query returned %d, want %d: %s", w.Code, status, w.Body)
		}
	}
	post("", http.StatusUnauthorized, "visibility")
	post(reader, http.StatusOK, "trends")
	post(reader, http.StatusOK, "custom-label")
	post(reader, http.StatusOK, "funnel", "retention")

	var output strings.Builder
	registry.Write(&output, nil)
	for _, phase := range []string{"control_auth", "request_decode", "control", "admission_queue_wait", "catalog_cache_hit", "native_execute", "result_encoding", "total"} {
		requireMetric(t, output.String(), fmt.Sprintf(`porcupine_query_phase_duration_seconds_count{profile="hosted",operation="trends",phase="%s",engine="warm"} 1`, phase))
	}
	requireMetric(t, output.String(), `porcupine_query_phase_duration_seconds_count{profile="hosted",operation="sql",phase="total",engine="warm"} 2`)
	requireMetric(t, output.String(), `porcupine_query_phase_duration_seconds_count{profile="hosted",operation="visibility",phase="control_auth",engine="none"} 1`)
	if strings.Contains(output.String(), "custom-label") {
		t.Error("an unbounded workload label was exposed")
	}
}
