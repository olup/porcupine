package porcupine

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/auth"
	"github.com/olup/porcupine/internal/lake"
	"github.com/olup/porcupine/internal/query"
)

type hostedAuthorityTestReader struct {
	query.HostedReader
	queryReadHook
}

func (r hostedAuthorityTestReader) Query(ctx context.Context, project, sql string, parameters map[string]string, limits lake.QueryExecutionLimits) (lake.AnalyticsResult, error) {
	return r.queryReadHook.Query(ctx, project, sql, parameters, limits)
}

func TestSharedHostedQueryAuthorityCache(t *testing.T) {
	t.Parallel()
	_, a, b := sharedQueryTestFixture(t)
	ctx := t.Context()
	b.eventRules = &eventRules{clock: time.Now}
	b.resources = &resourceRuntime{apiResource: "https://example.test/api/v1", mcpResource: "https://example.test/mcp"}
	b.oauth = &oauthRuntime{}
	cache := &hostedCaptureCache{db: b.control, clock: b.clock}
	b.hosted = &hostedRuntime{capture: cache}
	mcpToken := "pc_at_" + strings.Repeat("m", 43)
	var inc *hostedIncarnation
	var onRegister func(context.Context, *sql.Tx) error
	register := func(ctx context.Context, tx *sql.Tx, project, id string) error {
		if err := inc.registerTx(ctx, tx, project, id); err != nil {
			return err
		}
		if onRegister != nil {
			return onRegister(ctx, tx)
		}
		return nil
	}
	if err := b.queries.UseHostedActivity(register, finishHostedProjectActivity, func(context.Context, string) bool { return true }); err != nil {
		t.Fatal(err)
	}
	var limits lake.QueryExecutionLimits
	var reads int
	b.hostedReader = hostedAuthorityTestReader{queryReadHook: queryReadHook{read: func(_ context.Context, allowed lake.QueryExecutionLimits) error {
		limits = allowed
		reads++
		return nil
	}}}
	apiToken := "pc_at_" + strings.Repeat("a", 43)
	exec := func(statement string, args ...any) {
		t.Helper()
		if _, err := a.control.ExecContext(ctx, statement, args...); err != nil {
			t.Fatal(err)
		}
	}
	refresh := func() {
		t.Helper()
		if err := cache.refresh(ctx); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO projects(id,tenant_id,name,created_at) VALUES('d','one','D','now')`)
	exec(`INSERT INTO access_keys(id,name,token_hash,permissions,projects,created_at)
VALUES('query-reader','reader','query-client-hash','["events:read"]','["a","b","d"]','now')`)
	exec(`INSERT INTO oauth_tokens(token_hash,client_id,resource,scope,projects_json,issued_at_ms,expires_at_ms)
VALUES($1,'query-reader',$2,'events:read','["a","b","d"]',$5,$6),($3,'query-reader',$4,'events:read','["a","b","d"]',$5,$6)`,
		hash(apiToken), b.resources.apiResource, hash(mcpToken), b.resources.mcpResource, time.Now().UnixMilli(), time.Now().Add(time.Hour).UnixMilli())
	refresh()
	mux := http.NewServeMux()
	b.registerManagement(mux)
	call := func(method, path, token string, internal bool, status int) *httptest.ResponseRecorder {
		t.Helper()
		work, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		r := httptest.NewRequestWithContext(work, method, path, strings.NewReader(`{"sql":"SELECT count(*) FROM events"}`))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Authorization", "Bearer "+token)
		if internal {
			r = r.WithContext(context.WithValue(r.Context(), mcpDispatchKey{}, true))
		}
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		if w.Code != status {
			t.Fatalf("%s %s returned %d, want %d: %s", method, path, w.Code, status, w.Body)
		}
		return w
	}
	const schema = "/api/v1/projects/a/schema"
	const queryPath = "/api/v1/projects/a/query"
	schemaRows := func(want int) {
		t.Helper()
		w := call(http.MethodGet, schema, apiToken, false, 200)
		var body AnalyticsSchema
		if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil || body.Limits.MaxRows != want {
			t.Fatalf("schema row budget=%d, want %d, decoded with %v", body.Limits.MaxRows, want, err)
		}
	}
	schemaRows(1000)
	call(http.MethodPost, queryPath, apiToken, false, 200)
	// Hold the worker's only control connection after warming authority and
	// admission. The HTTP handler must complete without using the pool.
	func() {
		b.control.SetMaxOpenConns(1)
		defer b.control.SetMaxOpenConns(0)
		conn, err := b.control.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		call(http.MethodPost, queryPath, apiToken, false, 200)
	}()
	call(http.MethodPost, queryPath, apiToken, true, 401)
	call(http.MethodPost, queryPath, mcpToken, true, 200)
	call(http.MethodPost, queryPath, mcpToken, false, 401)
	call(http.MethodPost, "/api/v1/projects/c/query", apiToken, false, 403)
	exec(`UPDATE tenants SET hot_query_max_rows=7 WHERE id='one'`)
	schemaRows(1000)
	refresh()
	call(http.MethodPost, queryPath, apiToken, false, 200)
	if limits.MaxRows != 7 {
		t.Fatalf("the lease used the previous row budget after refresh: %+v", limits)
	}
	schemaRows(7)
	onRegister = func(ctx context.Context, _ *sql.Tx) error {
		if _, err := a.control.ExecContext(ctx, `UPDATE tenants SET hot_query_max_rows=12 WHERE id='two'`); err != nil {
			return err
		}
		return cache.refresh(ctx)
	}
	call(http.MethodPost, "/api/v1/projects/b/query", apiToken, false, 200)
	onRegister = func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `DELETE FROM oauth_tokens WHERE token_hash=$1`, hash(mcpToken))
		b.invalidateHostedCapture()
		return err
	}
	call(http.MethodPost, "/api/v1/projects/d/query", mcpToken, true, 401)
	onRegister = nil
	var permits, activities int
	err := a.control.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM shared_query_permits), (SELECT count(*) FROM hosted_project_activity WHERE project_id='d')`).Scan(&permits, &activities)
	if err != nil || permits != 0 || activities != 0 {
		t.Fatalf("canceled dispatch left permits=%d activities=%d: %v", permits, activities, err)
	}
	schemaRows(7)

	// A refreshed deletion fence overrides a retained lifetime ticket.
	exec(`INSERT INTO project_deletions(project_id,tenant_id,completed) VALUES('a','one',0)`)
	refresh()
	call(http.MethodPost, queryPath, apiToken, false, 404)
	if reads != 5 {
		t.Fatalf("a denied request executed native work: reads=%d", reads)
	}
	refresh()
	call(http.MethodGet, schema, apiToken, false, 404)
	exec(`UPDATE access_keys SET revoked_at='now' WHERE id='query-reader'`)
	refresh()
	call(http.MethodPost, queryPath, apiToken, false, 401)
	call(http.MethodPost, queryPath, mcpToken, true, 401)
	cache.checked = time.Now().Add(-hostedCaptureFreshness)
	call(http.MethodPost, queryPath, apiToken, false, 503)
	b.queries.Drain()
	if err := b.queries.ObserveHostedUsage(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestSharedHostedQueryAuthorityExternalBinding(t *testing.T) {
	t.Parallel()
	_, a, b := sharedQueryTestFixture(t)
	ctx := t.Context()
	f := newExternalAuthFixture(t)
	b.eventRules = &eventRules{clock: f.s.clock}
	b.resources = f.s.resources
	cache := &hostedCaptureCache{db: b.control, clock: b.clock}
	if err := cache.refresh(ctx); err != nil {
		t.Fatal(err)
	}
	resource := b.resources.apiResource
	token := f.token(t, "reader", "one", "events:read", resource, "a")
	v, err := b.authenticateHostedQuery(ctx, cache, token, resource)
	if err != nil || !auth.Authorize(v.actor, "events:read", "a") || auth.Authorize(v.actor, "events:read", "c") {
		t.Fatalf("unexpected signed authority: %+v, %v", v.actor, err)
	}
	access := auth.OperationAccess{Permission: "events:read", ProjectParameter: "id"}
	work, err := b.hostedQueryContext(ctx, cache, "a", v, access)
	if err != nil {
		t.Fatal(err)
	}
	policy, _ := cachedHostedQueryPolicy(work, "a")
	if _, err = b.authenticateHostedQuery(ctx, cache, token, b.resources.mcpResource); err == nil {
		t.Fatal("an API grant authenticated the MCP resource")
	}
	if _, err = a.control.ExecContext(ctx, `UPDATE projects SET tenant_id='two' WHERE id='a'`); err != nil {
		t.Fatal(err)
	}
	if err = cache.refresh(ctx); err != nil {
		t.Fatal(err)
	}
	if err = policy.check(work); queryStatus(err) != 401 {
		t.Fatalf("queued authority survived a change of ownership: %v", err)
	}
	if _, err = b.authenticateHostedQuery(ctx, cache, token, resource); queryStatus(err) != 403 {
		t.Fatalf("the signed grant followed a project into another tenant: %v", err)
	}
	f.broken.Store(true)
	f.now.Store(f.clock.Add(2 * time.Hour).UnixMilli())
	fresh := f.token(t, "reader", "two", "events:read", resource, "a")
	if _, err = b.authenticateHostedQuery(ctx, cache, fresh, resource); !errors.Is(err, auth.ErrExternalKeysUnavailable) {
		t.Fatalf("expected the issuer key error, got %v", err)
	}
}
