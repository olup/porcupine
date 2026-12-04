package porcupine

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/lake"
	"github.com/olup/porcupine/internal/query"
)

type hostedCoalescingProbe struct {
	*lake.HostedReader
	pinned   atomic.Int32
	ordinary atomic.Int32
	entered  chan context.Context
	observed chan lake.InteractiveSnapshot
	resume   chan struct{}
}

func (p *hostedCoalescingProbe) QueryWithInteractiveSnapshot(ctx context.Context, project, raw string, params map[string]string, limits lake.QueryExecutionLimits) (lake.AnalyticsResult, lake.InteractiveSnapshot, error) {
	first := p.pinned.Add(1) == 1
	result, snapshot, err := p.HostedReader.QueryWithInteractiveSnapshot(ctx, project, raw, params, limits)
	if first {
		p.entered <- ctx
		<-p.resume
	}
	return result, snapshot, err
}

func (p *hostedCoalescingProbe) CurrentInteractiveSnapshot(ctx context.Context, project string) (lake.InteractiveSnapshot, error) {
	snapshot, err := p.HostedReader.CurrentInteractiveSnapshot(ctx, project)
	p.observed <- snapshot
	return snapshot, err
}

func (p *hostedCoalescingProbe) Query(ctx context.Context, project, raw string, params map[string]string, limits lake.QueryExecutionLimits) (lake.AnalyticsResult, error) {
	p.ordinary.Add(1)
	return p.HostedReader.Query(ctx, project, raw, params, limits)
}

func TestSharedHostedQueryCoalescesOnlyAuthorizedMatchingSnapshots(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	a, b := sharedNativeJourneyPair(t, nativeS3Fixture(t), func(config *Config) {
		config.InteractiveQueries = &query.InteractiveQueryConfig{MaxConcurrent: 8, TimeoutMS: 20000}
		config.MetricsEnabled = true
	})
	if _, err := a.service.control.ExecContext(t.Context(), `UPDATE tenants SET hot_query_max_concurrent=8,hot_query_timeout_ms=20000 WHERE id=$1`, defaultTenantID); err != nil {
		t.Fatal(err)
	}
	project, _ := sharedJourneyProject(t, a.host.URL, defaultTenantID, "Shared count")
	other, _ := sharedJourneyProject(t, a.host.URL, defaultTenantID, "Isolated count")
	_, scoped := sharedJourneyKey(t, a.host.URL, project, []string{"events:read"})
	hostedCleanupWrite(t, b.service, project, "before pin")
	for i := 0; i < 3; i++ {
		hostedCleanupWrite(t, b.service, other, "other project")
	}
	probe := &hostedCoalescingProbe{HostedReader: a.service.hostedReader.(*lake.HostedReader),
		entered: make(chan context.Context, 1), observed: make(chan lake.InteractiveSnapshot, 8), resume: make(chan struct{})}
	a.service.hostedReader = probe
	resume := sync.OnceFunc(func() { close(probe.resume) })
	t.Cleanup(resume)
	const sql = "SELECT count(*) AS total FROM events"
	handler := a.service.Handler()
	query := func(ctx context.Context, project, credential, sql string) <-chan *httptest.ResponseRecorder {
		done := make(chan *httptest.ResponseRecorder, 1)
		go func() {
			body, _ := json.Marshal(map[string]string{"sql": sql})
			request := httptest.NewRequestWithContext(ctx, http.MethodPost, "/api/v1/projects/"+project+"/query", strings.NewReader(string(body)))
			request.Header.Set("Authorization", "Bearer "+credential)
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)
			done <- response
		}()
		return done
	}
	ownerContext, cancelOwner := context.WithCancel(t.Context())
	defer cancelOwner()
	owner := query(ownerContext, project, adminToken, sql)
	native := waitCoalescingStep(t, probe.entered)
	matched := query(t.Context(), project, adminToken, "  "+sql+";\n")
	older := waitCoalescingStep(t, probe.observed)
	if !older.Valid() {
		t.Fatal("same-snapshot follower could not observe the pinned catalog version")
	}
	cancelOwner()
	if response := waitCoalescingStep(t, owner); response.Code != http.StatusTooManyRequests || native.Err() != nil {
		t.Fatalf("canceled owner interrupted its active follower: HTTP %d, native %v", response.Code, native.Err())
	}
	assertCoalescedCount(t, waitCoalescingStep(t, query(t.Context(), project, scoped, sql)), `"1"`)
	assertCoalescedCount(t, waitCoalescingStep(t, query(t.Context(), other, adminToken, sql)), `"3"`)
	if response := waitCoalescingStep(t, query(t.Context(), other, scoped, sql)); response.Code != http.StatusForbidden {
		t.Fatalf("request without access to the project returned HTTP %d", response.Code)
	}
	if _, err := a.service.control.ExecContext(t.Context(), `UPDATE tenants SET hot_query_max_result_bytes=4096 WHERE id=$1`, defaultTenantID); err != nil {
		t.Fatal(err)
	}
	policy := query(t.Context(), project, adminToken, sql)
	if same := waitCoalescingStep(t, probe.observed); same != older {
		t.Fatal("result policy change unexpectedly changed the data snapshot")
	}
	if _, err := a.service.control.ExecContext(t.Context(), `UPDATE tenants SET hot_query_max_result_bytes=$2 WHERE id=$1`, defaultTenantID, lake.AnalyticsMaxBytes); err != nil {
		t.Fatal(err)
	}
	hostedCleanupWrite(t, b.service, project, "after pin")
	moved := query(t.Context(), project, adminToken, sql)
	newer := waitCoalescingStep(t, probe.observed)
	if !newer.Valid() || older == newer {
		t.Fatal("same-project commit did not advance the version seen by the next request")
	}
	resume()
	assertCoalescedCount(t, waitCoalescingStep(t, matched), `"1"`)
	assertCoalescedCount(t, waitCoalescingStep(t, policy), `"2"`)
	assertCoalescedCount(t, waitCoalescingStep(t, moved), `"2"`)
	if pinned, ordinary := probe.pinned.Load(), probe.ordinary.Load(); pinned != 3 || ordinary != 2 {
		t.Fatalf("wanted three separate pinned executions and two retries for mismatched proofs, got %d and %d", pinned, ordinary)
	}
	var metrics strings.Builder
	a.service.metrics.Write(&metrics, nil)
	if !strings.Contains(metrics.String(), "porcupine_query_coalesced_total{profile=\"hosted\"} 1\n") {
		t.Fatal("one successful follower was not recorded")
	}
	assertCoalescedCount(t, waitCoalescingStep(t, query(t.Context(), project, adminToken, sql)), `"2"`)
	if probe.pinned.Load() != 4 {
		t.Fatal("a later request reused the completed result")
	}
}

func waitCoalescingStep[T any](t *testing.T, value <-chan T) T {
	t.Helper()
	select {
	case outcome := <-value:
		return outcome
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for coalescing test step")
		var zero T
		return zero
	}
}

func assertCoalescedCount(t *testing.T, response *httptest.ResponseRecorder, want string) {
	t.Helper()
	var result AnalyticsQuery
	if response.Code != http.StatusOK || json.Unmarshal(response.Body.Bytes(), &result) != nil ||
		result.Result.Rows != 1 || string(result.Result.Data[0]["total"]) != want {
		t.Fatalf("wanted count %s, got HTTP %d %s", want, response.Code, response.Body.String())
	}
}
