package porcupine

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/acceptance"
	"github.com/olup/porcupine/internal/lake"
	"github.com/olup/porcupine/internal/query"
)

func TestDuckLakeS3SharedPostgresHostedQueryResultSharing(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx := t.Context()
	fixture := nativeS3Fixture(t)
	dsn := sharedPostgresDSN(t)

	// A cold reader must download the actual event Parquet file before it can
	// execute SQL. Pause that GET so overlap does not depend on query speed
	// or the Go scheduler. Catalog identity/schema downloads remain available.
	upstream, err := url.Parse(fixture.storage.Endpoint)
	if err != nil {
		t.Fatal(err)
	}
	forward := httputil.NewSingleHostReverseProxy(upstream)
	forward.Transport = fixture.client.Options().HTTPClient.(*http.Client).Transport
	var paused atomic.Bool
	entered, resume := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := sync.OnceFunc(func() { close(resume) })
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if paused.Load() && r.Method == http.MethodGet &&
			strings.Contains(r.URL.Path, "/current_events/") && strings.HasSuffix(r.URL.Path, ".parquet") {
			once.Do(func() { close(entered) })
			select {
			case <-resume:
			case <-r.Context().Done():
				return
			}
		}
		forward.ServeHTTP(w, r)
	}))
	t.Cleanup(proxy.Close)
	defer unblock()
	fixture.storage.Endpoint, fixture.storage.CACertFile = proxy.URL, ""
	fixture.storage.RequestTimeoutSeconds = 30

	configure := func() Config {
		c := hostedJourneyConfig(t, dsn, fixture)
		c.HostedLiveWriter = HostedLiveWriterDirect
		c.DuckLake.QueryOwnedMetadata = new(true)
		c.DuckLake.QueryParquetCacheMB = 8
		c.MetricsEnabled = true
		c.InteractiveQueries = &query.InteractiveQueryConfig{MaxConcurrent: 3, TimeoutMS: 30000}
		c.HostedQueryResults = query.HostedResultSettings{Coalesce: new(true), CacheMB: new(8)}
		return c
	}
	buffer := acceptance.DefaultBufferConfig()
	// All writes are explicitly committed; a long poll keeps the initial
	// manifest stable while the coalesced GET is paused.
	buffer.FlushInterval = time.Minute
	writer, writerHTTP, stopWriter := hostedCleanupWorkerWithBuffer(t, configure(), buffer)
	project, _ := sharedJourneyProject(t, writerHTTP.URL, defaultTenantID, "shared dashboard")
	other, _ := sharedJourneyProject(t, writerHTTP.URL, defaultTenantID, "isolated dashboard")
	keyBody, err := json.Marshal(map[string]any{"name": "both dashboards", "permissions": []string{"events:read"}, "projects": []string{project, other}})
	if err != nil {
		t.Fatal(err)
	}
	both := sharedJourneyHTTP(t, writerHTTP.URL, http.MethodPost, "/api/v1/access-keys", adminToken, keyBody, nil, http.StatusCreated)["token"].(string)
	alternateID, alternate := sharedJourneyKey(t, writerHTTP.URL, project, []string{"events:read", "management:read"})
	hostedCleanupWrite(t, writer, project, "first")
	hostedCleanupWrite(t, writer, project, "second")
	hostedCleanupWrite(t, writer, other, "neighbor")
	stopWriter()

	reader, readerHTTP, _ := hostedCleanupWorkerWithBuffer(t, configure(), buffer)
	reader.usage.cancel()
	<-reader.usage.done
	if err := reader.hosted.capture.refresh(ctx); err != nil {
		t.Fatal(err)
	}
	pinner := reader.hostedReader.(*lake.HostedReader)
	pin, err := pinner.PinQuery(ctx, project)
	if err != nil || pin == nil || !pin.Current() {
		t.Fatalf("fixture did not publish a query-owned snapshot: %v", err)
	}

	const countSQL = "SELECT count(*) AS total FROM events"
	metric := func(outcome string, n int) string {
		return fmt.Sprintf("porcupine_hosted_query_result_cache_total{profile=\"hosted\",outcome=%q} %d\n", outcome, n)
	}
	waitMetric := func(outcome string, n int) {
		t.Helper()
		timer := time.NewTimer(10 * time.Second)
		defer timer.Stop()
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		for {
			if strings.Contains(scrape(t, reader), metric(outcome, n)) {
				return
			}
			select {
			case <-ticker.C:
			case <-timer.C:
				t.Fatalf("result sharing did not record %s=%d", outcome, n)
			}
		}
	}
	assertCount := func(response map[string]any, want string) {
		t.Helper()
		result := response["result"].(map[string]any)
		rows := result["data"].([]any)
		if len(rows) != 1 || rows[0].(map[string]any)["total"] != want {
			t.Fatalf("query returned %v, want count %s", rows, want)
		}
	}

	body, err := json.Marshal(map[string]any{"sql": countSQL})
	if err != nil {
		t.Fatal(err)
	}
	type queryResponse struct {
		status int
		body   map[string]any
		err    error
	}
	start := func(work context.Context) <-chan queryResponse {
		done := make(chan queryResponse, 1)
		go func() {
			var output queryResponse
			defer func() { done <- output }()
			req, err := http.NewRequestWithContext(work, http.MethodPost,
				readerHTTP.URL+"/api/v1/projects/"+project+"/query", strings.NewReader(string(body)))
			if err != nil {
				output.err = err
				return
			}
			req.Header.Set("Authorization", "Bearer "+both)
			req.Header.Set("Content-Type", "application/json")
			response, err := http.DefaultClient.Do(req)
			if err != nil {
				output.err = err
				return
			}
			defer response.Body.Close()
			output.status = response.StatusCode
			output.err = json.NewDecoder(response.Body).Decode(&output.body)
		}()
		return done
	}
	await := func(done <-chan queryResponse, wantStatus int) queryResponse {
		t.Helper()
		select {
		case result := <-done:
			if wantStatus != 0 && (result.err != nil || result.status != wantStatus) {
				t.Fatalf("query returned %d, want %d: %v %v", result.status, wantStatus, result.err, result.body)
			}
			return result
		case <-time.After(15 * time.Second):
			t.Fatal("query did not return")
			return queryResponse{}
		}
	}

	paused.Store(true)
	leaderCtx, cancelLeader := context.WithCancel(ctx)
	defer cancelLeader()
	leader := start(leaderCtx)
	select {
	case <-entered:
	case result := <-leader:
		t.Fatalf("cold query returned before reading event Parquet: %v", result)
	case <-time.After(15 * time.Second):
		t.Fatal("cold query never started its Parquet download")
	}
	follower := start(ctx)
	waitMetric("coalesced", 1)
	secondFollower := start(ctx)
	waitMetric("coalesced", 2)
	cancelLeader()
	if result := await(leader, 0); result.err == nil {
		t.Fatal("canceled waiter received a response")
	}
	waitMetric("cancelled", 1)
	unblock()
	paused.Store(false)
	firstResult := await(follower, http.StatusOK)
	secondResult := await(secondFollower, http.StatusOK)
	assertCount(firstResult.body, "2")
	assertCount(secondResult.body, "2")
	cached := sharedJourneyQuery(t, readerHTTP.URL, project, both, " \t"+countSQL+"\n", http.StatusOK)
	assertCount(cached, "2")
	if !reflect.DeepEqual(firstResult.body["result"], secondResult.body["result"]) ||
		!reflect.DeepEqual(firstResult.body["result"], cached["result"]) {
		t.Fatal("coalesced responses or cache hit differed from the executed result")
	}
	metrics := scrape(t, reader)
	for _, sample := range []string{metric("miss", 1), metric("coalesced", 2), metric("hit", 1),
		"porcupine_query_backend_duration_seconds_count{profile=\"hosted\",operation=\"sql\",outcome=\"ok\"} 1\n"} {
		if !strings.Contains(metrics, sample) {
			t.Errorf("expected one shared backend execution and one later cache hit; missing %q", sample)
		}
	}

	// The canceled leader and both followers were independently admitted,
	// as was the cache hit. Persisted usage must not collapse these into one.
	usageDeadline := time.Now().Add(5 * time.Second)
	for {
		if err := reader.synchronizeUsage(ctx); err != nil {
			t.Fatal(err)
		}
		var admitted, unresolved int64
		err := reader.control.QueryRowContext(ctx, `SELECT coalesce(sum(query_count),0),coalesce(sum(unresolved_queries),0)
			FROM usage_rollups WHERE source_id=$1 AND project_id=$2`, query.HostedUsageSource, project).Scan(&admitted, &unresolved)
		if err != nil {
			t.Fatal(err)
		}
		if admitted == 4 && unresolved == 0 {
			break
		}
		if admitted > 4 || time.Now().After(usageDeadline) {
			t.Fatalf("query accounting = %d admitted, %d unresolved, want 4 and 0", admitted, unresolved)
		}
		// Client cancellation can return before the server's deferred
		// usage completion. Let the next observation pick up that record.
		time.Sleep(20 * time.Millisecond)
	}

	// The same SQL and credential are not a license to cross a project.
	assertCount(sharedJourneyQuery(t, readerHTTP.URL, other, both, countSQL, http.StatusOK), "1")
	sharedJourneyQuery(t, readerHTTP.URL, other, alternate, countSQL, http.StatusForbidden)
	// Nor can a different, valid credential share the cached result.
	assertCount(sharedJourneyQuery(t, readerHTTP.URL, project, alternate, countSQL, http.StatusOK), "2")
	requireMetric(t, scrape(t, reader), strings.TrimSpace(metric("miss", 3)))

	// A revoked key may have populated a cache entry, but cannot retrieve it.
	sharedJourneyHTTP(t, readerHTTP.URL, http.MethodDelete, "/api/v1/access-keys/"+alternateID, adminToken, nil, nil, http.StatusNoContent)
	if err := reader.hosted.capture.refresh(ctx); err != nil {
		t.Fatal(err)
	}
	sharedJourneyQuery(t, readerHTTP.URL, project, alternate, countSQL, http.StatusUnauthorized)
	requireMetric(t, scrape(t, reader), strings.TrimSpace(metric("hit", 1)))

	// A new effective policy must not reuse the prior successful result.
	const rowsSQL = "SELECT uuid FROM events ORDER BY uuid"
	sharedJourneyQuery(t, readerHTTP.URL, project, both, rowsSQL, http.StatusOK)
	sharedJourneyQuery(t, readerHTTP.URL, project, both, rowsSQL, http.StatusOK)
	if _, err := reader.control.ExecContext(ctx, `UPDATE tenants SET hot_query_max_rows=1 WHERE id=$1`, defaultTenantID); err != nil {
		t.Fatal(err)
	}
	reader.invalidateHostedCapture()
	if err := reader.hosted.capture.refresh(ctx); err != nil {
		t.Fatal(err)
	}
	sharedJourneyQuery(t, readerHTTP.URL, project, both, rowsSQL, http.StatusTooManyRequests)

	// The count still fits the new row cap. Seed a new cached answer with
	// this policy, then commit a train on the same worker and query again.
	assertCount(sharedJourneyQuery(t, readerHTTP.URL, project, both, countSQL, http.StatusOK), "2")
	assertCount(sharedJourneyQuery(t, readerHTTP.URL, project, both, countSQL, http.StatusOK), "2")
	hostedCleanupWrite(t, reader, project, "third")
	assertCount(sharedJourneyQuery(t, readerHTTP.URL, project, both, countSQL, http.StatusOK), "3")
	assertCount(sharedJourneyQuery(t, readerHTTP.URL, project, both, countSQL, http.StatusOK), "3")

	// A project deletion fence is authoritative even before the asynchronous
	// physical cleanup completes. The neighboring project remains readable.
	sharedJourneyHTTP(t, readerHTTP.URL, http.MethodDelete, "/api/v1/projects/"+project, adminToken, nil, nil, http.StatusServiceUnavailable)
	if err := reader.hosted.capture.refresh(ctx); err != nil {
		t.Fatal(err)
	}
	sharedJourneyQuery(t, readerHTTP.URL, project, both, countSQL, http.StatusForbidden)
	assertCount(sharedJourneyQuery(t, readerHTTP.URL, other, both, countSQL, http.StatusOK), "1")
}
