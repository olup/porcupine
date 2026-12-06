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

func TestHostedQueryCredentialCacheScope(t *testing.T) {
	t.Parallel()
	credential := hostedQueryCredential{raw: "opaque-test-credential", resource: "https://example.test/api/v1", generation: 7}
	scope := credential.cacheScope()
	if scope == "" || strings.Contains(scope, credential.raw) || strings.Contains(scope, credential.resource) || scope != credential.cacheScope() {
		t.Fatal("credential cache scope must be deterministic and contain only digests and generation")
	}
	for _, other := range []hostedQueryCredential{
		{raw: "another-test-credential", resource: credential.resource, generation: credential.generation},
		{raw: credential.raw, resource: "https://example.test/mcp", generation: credential.generation},
		{raw: credential.raw, resource: credential.resource, generation: 8},
	} {
		if scope == other.cacheScope() {
			t.Fatal("distinct credentials, audiences or generations shared a cache scope")
		}
	}
}

func TestHostedPartialCacheScopeAcrossWorkers(t *testing.T) {
	t.Parallel()
	credential := hostedQueryCredential{
		raw: "opaque-test-credential", resource: "api-resource", generation: 7,
		actor: auth.Principal{ID: "reader", Permissions: []string{"events:read"}, Projects: []string{"a", "b"}},
	}
	scope := credential.partialCacheScope("a", "tenant", 18)
	otherWorker := credential
	otherWorker.generation = 42
	otherWorker.actor.Projects = []string{"b", "a"}
	if scope == "" || strings.Contains(scope, credential.raw) || scope != otherWorker.partialCacheScope("a", "tenant", 18) {
		t.Fatal("shared partial scope depends on local authority generation or exposes credential")
	}
	changedGrant, changedAudience, changedCredential := credential, credential, credential
	changedGrant.actor.Projects = []string{"a"}
	changedAudience.resource = "mcp-resource"
	changedCredential.raw = "another-test-credential"
	for _, other := range []string{
		changedGrant.partialCacheScope("a", "tenant", 18),
		changedAudience.partialCacheScope("a", "tenant", 18),
		changedCredential.partialCacheScope("a", "tenant", 18),
		credential.partialCacheScope("b", "tenant", 18),
		credential.partialCacheScope("a", "other-tenant", 18),
		credential.partialCacheScope("a", "tenant", 19),
	} {
		if scope == other {
			t.Fatal("changed authorization scope reused durable result key")
		}
	}
}

func TestHostedQueryPolicyRechecksEveryRequest(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := &Service{}
	now := time.Now()
	clock := func() time.Time { return now }
	actor := auth.Principal{ID: "reader", Permissions: []string{"events:read"}, Projects: []string{"a"}}
	const raw, audience = "test-credential", "api-resource"
	credentialKey := hostedAuthorityKey(hostedQueryCredentialKind, raw, audience)
	cache := &hostedCaptureCache{clock: clock, checked: now, entries: map[hostedCaptureKey]hostedCaptureAuthority{
		credentialKey: {actor: actor, expires: now.Add(time.Minute)},
		hostedAuthorityKey(hostedQueryProjectKind, "a", ""): {queryTenant: Tenant{ID: "one"}},
	}}
	access := auth.OperationAccess{Permission: "events:read", ProjectParameter: "id"}
	var policies [2]*hostedQueryPolicy
	for i := range policies {
		credential, err := s.authenticateHostedQuery(ctx, cache, raw, audience)
		if err != nil || !access.Allows(credential.actor, "a") {
			t.Fatalf("request %d failed authentication: %v", i, err)
		}
		work, err := s.hostedQueryContext(ctx, cache, "a", credential, access)
		if err != nil {
			t.Fatal(err)
		}
		policies[i], _ = cachedHostedQueryPolicy(work, "a")
	}
	// An authority change can arrive after both requests authenticate but
	// before either receives a result. Each guard must revalidate itself.
	cache.mu.Lock()
	cache.generation++
	cache.entries[credentialKey] = hostedCaptureAuthority{actor: auth.Principal{ID: "reader", Permissions: []string{"events:read"}, Projects: []string{"b"}}, expires: now.Add(time.Minute)}
	cache.mu.Unlock()
	for i, policy := range policies {
		if err := policy.check(ctx); queryStatus(err) != 403 {
			t.Fatalf("request %d retained a removed project grant: %v", i, err)
		}
	}
}

func TestSharedHostedQueryAuthorityPrefill(t *testing.T) {
	t.Parallel()
	_, writer, reader := sharedQueryTestFixture(t)
	ctx := t.Context()
	reader.eventRules = &eventRules{clock: time.Now}
	reader.hostedReader = hostedAuthorityTestReader{}
	cache := &hostedCaptureCache{db: reader.control, clock: reader.clock, prefillLegacyKeys: true}
	reader.hosted = &hostedRuntime{capture: cache}
	const key, sibling, serviceKey = "query-prefill-test", "sibling-prefill-test", serviceKeyPrefix + "prefill-test"
	exec := func(statement string, args ...any) {
		t.Helper()
		if _, err := writer.control.ExecContext(ctx, statement, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO access_keys(id,name,token_hash,permissions,projects,created_at)
VALUES('prefill-key','reader',$1,'["events:read"]','["a"]','now'),
	  ('prefill-uppercase','invalid digest',$2,'["events:read"]','["c"]','now'),
	  ('prefill-sibling','reader',$3,'["events:read"]','["c"]','now'),
	  ('prefill-service','invalid native key',$4,'["events:read"]','["a"]','now')`,
		hash(key), strings.ToUpper(hash(key)), hash(sibling), hash(serviceKey))
	exec(`UPDATE tenants SET ingestion_monthly_events=90 WHERE id='one'`)
	refresh := func() {
		t.Helper()
		if err := cache.refresh(ctx); err != nil {
			t.Fatal(err)
		}
	}
	refresh()
	mux := http.NewServeMux()
	reader.registerManagement(mux)
	call := func(project, token string, status int) *httptest.ResponseRecorder {
		t.Helper()
		work, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		req := httptest.NewRequestWithContext(work, http.MethodGet, "/api/v1/projects/"+project+"/schema", nil)
		req.Header.Set("Authorization", "Bearer "+token)
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, req)
		if w.Code != status {
			t.Fatalf("schema for %s returned %d, want %d: %s", project, w.Code, status, w.Body)
		}
		return w
	}
	withoutControl := func(run func()) {
		t.Helper()
		reader.control.SetMaxOpenConns(1)
		defer reader.control.SetMaxOpenConns(0)
		conn, err := reader.control.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		run()
	}
	schemaRows := func(want int) {
		t.Helper()
		var schema AnalyticsSchema
		w := call("a", key, http.StatusOK)
		if err := json.Unmarshal(w.Body.Bytes(), &schema); err != nil || schema.Limits.MaxRows != want ||
			schema.TenantBudgets.IngestionMonthlyEvents == nil || *schema.TenantBudgets.IngestionMonthlyEvents != 90 {
			t.Fatalf("unexpected prefetched schema budgets: %+v, %v", schema.TenantBudgets, err)
		}
	}
	withoutControl(func() {
		schemaRows(1000)
		call("c", key, http.StatusForbidden)
		call("a", serviceKey, http.StatusUnauthorized)
		call("c", sibling, http.StatusOK)
	})
	exec(`UPDATE tenants SET hot_query_max_rows=7 WHERE id='one'`)
	refresh()
	withoutControl(func() { schemaRows(7) })
	exec(`UPDATE access_keys SET revoked_at='now' WHERE id='prefill-key'`)
	exec(`INSERT INTO project_deletions(project_id,tenant_id,completed) VALUES('c','two',0)`)
	refresh()
	call("a", key, http.StatusUnauthorized)
	call("c", sibling, http.StatusNotFound)
}

func TestSharedHostedQueryAuthorityServiceKeyPrefill(t *testing.T) {
	t.Parallel()
	dsn, writer, reader := sharedQueryTestFixture(t)
	ctx := t.Context()
	db, err := openSharedControl(ctx, SharedConfig{DatabaseURL: dsn})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	reader.control = db
	reader.eventRules = &eventRules{clock: time.Now}
	const api, mcp = "https://example.test/api/v1", "https://example.test/mcp"
	reader.resources = &resourceRuntime{apiResource: api, mcpResource: mcp}
	cache := &hostedCaptureCache{db: db, clock: reader.clock, queryAPIResource: api, queryMCPResource: mcp}
	apiKey, mcpKey := serviceKeyPrefix+strings.Repeat("a", 43), serviceKeyPrefix+strings.Repeat("m", 43)
	exec := func(statement string, args ...any) {
		t.Helper()
		if _, err := writer.control.ExecContext(ctx, statement, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO access_keys(id,name,token_hash,permissions,projects,created_at)
VALUES('prefill-parent','team reader','parent-hash','["events:read","management:read"]','["a"]','now'),
	  ('prefill-api','team reader API',$1,'["events:read","management:read"]','["a"]','now'),
	  ('prefill-mcp','team reader MCP',$2,'["events:read"]','["a"]','now'),
	  ('prefill-short','wrong token length',$3,'["events:read"]','["a"]','now')`,
		hash(apiKey), hash(mcpKey), hash(serviceKeyPrefix+"short"))
	exec(`INSERT INTO oauth_clients(client_id,secret_hash,grant_types,redirect_uris,token_endpoint_auth_method)
VALUES('prefill-parent','secret-hash','["client_credentials"]','[]','client_secret_basic');
INSERT INTO service_api_keys(principal_id,client_id,audience) VALUES
('prefill-api','prefill-parent','api'),('prefill-mcp','prefill-parent','mcp'),('prefill-short','prefill-parent','api');
INSERT INTO tenant_credentials(principal_id,tenant_id) VALUES
('prefill-api','one'),('prefill-mcp','one'),('prefill-short','one'),('prefill-parent','one')`)
	refresh := func() {
		t.Helper()
		if err := cache.refresh(ctx); err != nil {
			t.Fatal(err)
		}
	}
	refresh()
	check := func(token, resource, wantID string, management bool) {
		t.Helper()
		work, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		credential, err := reader.authenticateHostedQuery(work, cache, token, resource)
		if wantID == "" {
			if err == nil {
				t.Fatalf("unexpected grant for %s", resource)
			}
			return
		}
		actor := credential.actor
		if err != nil || actor.ID != wantID || !actor.ServiceKey || !actor.CanAccessTenant("one") ||
			!auth.Authorize(actor, "events:read", "a") || auth.Authorize(actor, "events:read", "c") ||
			auth.Authorize(actor, "management:read", "a") != management {
			t.Fatalf("unexpected prefetched grant for %s: %+v, %v", resource, actor, err)
		}
	}
	func() {
		// First uses must succeed with all control connections occupied.
		db.SetMaxOpenConns(1)
		defer db.SetMaxOpenConns(sharedControlMaxOpenConns)
		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		check(apiKey, api, "prefill-api", true)
		check(mcpKey, mcp, "prefill-mcp", false)
		check(serviceKeyPrefix+"short", api, "", false)
	}()
	check(mcpKey, api, "", false)
	check(apiKey, mcp, "", false)
	exec(`UPDATE tenant_credentials SET tenant_id='two' WHERE principal_id='prefill-mcp'`)
	refresh()
	check(mcpKey, mcp, "", false)
	check(apiKey, api, "prefill-api", true)
	exec(`UPDATE tenant_credentials SET tenant_id='one' WHERE principal_id='prefill-mcp'`)
	refresh()
	check(mcpKey, mcp, "prefill-mcp", false)
	// A parent's permission change revokes all of its current keys.
	exec(`UPDATE access_keys SET permissions='["events:read"]' WHERE id='prefill-parent'`)
	refresh()
	check(apiKey, api, "", false)
	check(mcpKey, mcp, "", false)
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
	apiScope := limits.PartialCacheScope
	if apiScope == "" {
		t.Fatal("admitted authenticated query has no partial cache scope")
	}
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
		if limits.PartialCacheScope != apiScope {
			t.Fatal("same authorized scope changed with unavailable control connection")
		}
	}()
	call(http.MethodPost, queryPath, apiToken, true, 401)
	call(http.MethodPost, queryPath, mcpToken, true, 200)
	if limits.PartialCacheScope == "" || limits.PartialCacheScope == apiScope {
		t.Fatal("MCP credential reused API credential scope")
	}
	call(http.MethodPost, queryPath, mcpToken, false, 401)
	call(http.MethodPost, "/api/v1/projects/c/query", apiToken, false, 403)
	exec(`UPDATE tenants SET hot_query_max_rows=7 WHERE id='one'`)
	schemaRows(1000)
	refresh()
	call(http.MethodPost, queryPath, apiToken, false, 200)
	if limits.PartialCacheScope == "" || limits.PartialCacheScope == apiScope {
		t.Fatal("new control version reused old scope")
	}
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
