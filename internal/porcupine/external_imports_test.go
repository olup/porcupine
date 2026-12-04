package porcupine

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/auth"
)

func TestExternalImportsFiniteDelegationAndFreshRenewal(t *testing.T) {
	t.Parallel()
	f := newExternalAuthFixture(t)
	s := f.s
	stopImportTestWorker(t, s)
	p := request(t, s, "POST", "/api/v1/projects", f.operator(t), `{"name":"history"}`, 201)
	id := p["project"].(map[string]any)["id"].(string)
	token := func(subject, scope string) string {
		return f.token(t, subject, defaultTenantID, scope, s.resources.apiResource, id)
	}
	original := token("person", "imports:write events:write")
	data := importTestRow("historical-event")
	manifest, block := importTestSource(t, "posthog", "events.jsonl", "events", data)
	raw, _ := json.Marshal(map[string]any{"manifest": manifest, "idempotency_key": "missing-ttl"})
	importTestRequest(t, s, "POST", "/api/v1/projects/"+id+"/imports", original, raw, nil, 400)
	job := importTestCreate(t, s, id, original, "stable", manifest)
	if job.Authority.ExpiresAt == nil || job.Authority.Kind != "external_delegation" {
		t.Fatal("missing finite delegation", job.Authority)
	}
	importTestPut(t, s, id, job, job.Files[0], original, block, data, 200)
	importTestSubmit(t, s, id, original, job)
	stored, err := s.imports.loadJob(t.Context(), id, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	f.now.Store(f.clock.Add(6 * time.Minute).UnixMilli())
	if err := s.imports.checkImportExecution(t.Context(), stored); err != nil {
		t.Fatal("explicit delegation failed with expired submitting JWT", err)
	}
	importTestRequest(t, s, "GET", importTestBase(id, job.ID), original, nil, nil, 401)
	f.now.Store(f.clock.Add(61 * time.Minute).UnixMilli())
	if err := s.imports.checkImportExecution(t.Context(), stored); err == nil {
		t.Fatal("expired delegation still authorizes acceptance")
	}
	renewal := []byte(`{"execution_ttl_seconds":1800}`)
	importTestRequest(t, s, "POST", importTestBase(id, job.ID)+"/authorize", token("other-person", "imports:write events:write"), renewal, nil, 403)
	importTestRequest(t, s, "POST", importTestBase(id, job.ID)+"/authorize", token("person", "events:write"), renewal, nil, 403)
	refreshed := token("person", "imports:write events:write")
	renewed := importTestJob(t, importTestRequest(t, s, "POST", importTestBase(id, job.ID)+"/authorize", refreshed, renewal, nil, 200))
	if renewed.Authority.Revision <= job.Authority.Revision || renewed.ManifestSHA256 != job.ManifestSHA256 || renewed.Source.UploadedBlocks != 1 {
		t.Fatal("renewal changed source or failed revision", renewed)
	}
	if err := s.imports.checkImportExecution(t.Context(), stored); err != nil {
		t.Fatal("renewed authority unavailable", err)
	}
	importTestRequest(t, s, "POST", importTestBase(id, job.ID)+"/authorize", refreshed, []byte(`{"execution_ttl_seconds":86401}`), nil, 422)
	if _, err := s.control.Exec(`UPDATE tenants SET ingestion_allowed=0 WHERE id=$1`, defaultTenantID); err != nil {
		t.Fatal(err)
	}
	if err := s.imports.checkImportExecution(t.Context(), stored); err == nil {
		t.Fatal("disabled tenant retained delegated execution")
	}
	if _, err := s.control.Exec(`UPDATE tenants SET ingestion_allowed=1 WHERE id=$1`, defaultTenantID); err != nil {
		t.Fatal(err)
	}
	config := s.resources.external.Config()
	config.JWKSURL += "/rotated"
	rotated, err := auth.NewExternalVerifier(config)
	if err != nil {
		t.Fatal(err)
	}
	s.resources.external = rotated
	if err := s.imports.checkImportExecution(t.Context(), stored); err == nil {
		t.Fatal("changed issuer policy retained an old delegation")
	}
	importTestRequest(t, s, "POST", importTestBase(id, job.ID)+"/authorize", refreshed, renewal, nil, 200)
	if err := s.imports.checkImportExecution(t.Context(), stored); err != nil {
		t.Fatal("fresh same-issuer token could not renew under current policy", err)
	}
	config.Issuer += "/changed"
	replacement, err := auth.NewExternalVerifier(config)
	if err != nil {
		t.Fatal(err)
	}
	s.resources.external = replacement
	if err := s.imports.checkImportExecution(t.Context(), stored); err == nil {
		t.Fatal("changed issuer configuration retained delegated execution")
	}
	var count int
	if err := s.control.QueryRow(`SELECT count(*) FROM access_keys WHERE id=$1`, stored.Authority.ActorID).Scan(&count); err != nil || count != 0 {
		t.Fatal("delegation created durable human authority", count, err)
	}
}

func TestExternalImportsMCPGrantUsesItsAuthenticatedAudience(t *testing.T) {
	t.Parallel()
	f := newExternalAuthFixture(t)
	s := f.s
	stopImportTestWorker(t, s)
	p := request(t, s, "POST", "/api/v1/projects", f.operator(t), `{"name":"mcp-import"}`, 201)
	id := p["project"].(map[string]any)["id"].(string)
	data := importTestRow("mcp")
	manifest, _ := importTestSource(t, "posthog", "events.jsonl", "events", data)
	mcpToken := f.token(t, "person", defaultTenantID, "imports:write events:write", s.resources.mcpResource, id)
	apiToken := f.token(t, "person", defaultTenantID, "imports:write events:write", s.resources.apiResource, id)
	body := map[string]any{"manifest": manifest, "idempotency_key": "mcp-create", "execution_ttl_seconds": 600}
	raw, _ := json.Marshal(body)
	importTestRequest(t, s, "POST", "/api/v1/projects/"+id+"/imports", mcpToken, raw, nil, 401)
	host := httptest.NewServer(s.Handler())
	defer host.Close()
	ctx, session := mcpTestSession(t, host.URL, mcpToken, "")
	result := mcpTestCall(t, ctx, session, mcpCallInput{OperationID: "create-import", Path: map[string]string{"id": id}, Body: body}, 201)
	jobID := result["id"].(string)
	mcpTestCall(t, ctx, session, mcpCallInput{OperationID: "authorize-import", Path: map[string]string{"id": id, "import_id": jobID}, Body: map[string]any{"execution_ttl_seconds": 1200}}, 200)
	request := httptest.NewRequest("POST", "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"cross-audience","version":"1"}}}`))
	request.Header.Set("Authorization", "Bearer "+apiToken)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Accept", "application/json, text/event-stream")
	response := httptest.NewRecorder()
	s.Handler().ServeHTTP(response, request)
	if response.Code != 401 {
		t.Fatal("API token accepted by MCP", response.Code, response.Body.String())
	}
}

func TestImportExecutionRechecksNativeRevocationAndProjectBinding(t *testing.T) {
	t.Parallel()
	s := importTestService(t)
	a, _ := project(t, s)
	b, _ := project(t, s)
	actor, token := key(t, s, []string{"imports:write", "events:write"}, []string{a})
	data := importTestRow("authority")
	manifest, block := importTestSource(t, "posthog", "events.jsonl", "events", data)
	job := importTestCreate(t, s, a, token, "authority", manifest)
	importTestPut(t, s, a, job, job.Files[0], token, block, data, 200)
	importTestSubmit(t, s, a, token, job)
	stored, err := s.imports.loadJob(t.Context(), a, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.imports.checkImportExecution(t.Context(), stored); err != nil {
		t.Fatal(err)
	}
	projects, _ := json.Marshal([]string{b})
	if _, err := s.control.Exec(`UPDATE access_keys SET projects=$1 WHERE id=$2`, string(projects), actor); err != nil {
		t.Fatal(err)
	}
	if err := s.imports.checkImportExecution(t.Context(), stored); err == nil {
		t.Fatal("changed key scope retained execution authority")
	}
	projects, _ = json.Marshal([]string{a})
	if _, err := s.control.Exec(`UPDATE access_keys SET projects=$1,revoked_at=$2 WHERE id=$3`, string(projects), time.Now().UTC().Format(time.RFC3339Nano), actor); err != nil {
		t.Fatal(err)
	}
	if err := s.imports.checkImportExecution(t.Context(), stored); err == nil {
		t.Fatal("revoked native key retained execution authority")
	}
}

func TestImportExecutionRechecksBuiltinInteractiveGrantExpiry(t *testing.T) {
	t.Parallel()
	f := newOIDCFixture(t)
	s := f.s
	stopImportTestWorker(t, s)
	scopes := `["imports:write","events:write"]`
	if _, err := s.control.Exec(`UPDATE access_keys SET permissions=$1 WHERE id IN ($2,$3)`, scopes, f.clientID, f.humanID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.control.Exec(`UPDATE email_humans SET project_grants=$1 WHERE principal_id=$2`, `[{"project_id":"project-a","permissions":["imports:write","events:write"]}]`, f.humanID); err != nil {
		t.Fatal(err)
	}
	f.scope = "imports:write events:write"
	tokens := interactiveEndpoint(t, s, "/oauth/token", interactiveTokenForm(f, interactiveCode(t, f)), "", "", 200)
	actor, err := s.authenticateOAuthToken(t.Context(), tokens["access_token"].(string), s.resources.mcpResource)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.ensureProjectLocal(t.Context(), "project-a", actor); err != nil {
		t.Fatal(err)
	}
	manifest, _ := importTestSource(t, "posthog", "events.jsonl", "events", nil)
	job, err := s.imports.createJob(t.Context(), "project-a", actor, importCreateRequest{Manifest: manifest, IdempotencyKey: "interactive"})
	if err != nil {
		t.Fatal(err)
	}
	if job.Authority.Kind != "builtin_interactive" {
		t.Fatal("wrong authority kind", job.Authority.Kind)
	}
	if err := s.imports.submitJob(t.Context(), "project-a", job.ID, actor); err != nil {
		t.Fatal(err)
	}
	if err := s.imports.checkImportExecution(t.Context(), job); err != nil {
		t.Fatal("new interactive authority denied", err)
	}
	if _, err := s.control.Exec(`UPDATE oauth_interactive_grants SET expires_at_ms=$1 WHERE principal_id=$2`, s.clock().Add(-time.Second).UnixMilli(), actor.ID); err != nil {
		t.Fatal(err)
	}
	if err := s.imports.checkImportExecution(t.Context(), job); err == nil {
		t.Fatal("expired interactive grant retained background authority")
	}
	var revoked bool
	if err := s.control.QueryRow(`SELECT revoked_at IS NOT NULL FROM access_keys WHERE id=$1`, actor.ID).Scan(&revoked); err != nil || revoked {
		t.Fatal("test must isolate grant expiry from raw key revocation", revoked, err)
	}
}

func TestImportExecutionOwnerRejectsDemotedAdministrator(t *testing.T) {
	t.Parallel()
	s := importTestService(t)
	project, _ := project(t, s)
	stale, err := s.authenticate(t.Context(), adminToken)
	if err != nil {
		t.Fatal(err)
	}
	projects, _ := json.Marshal([]string{project})
	if _, err := s.control.Exec(`UPDATE access_keys SET permissions='["imports:write","events:write"]',projects=$1 WHERE id=$2`, string(projects), stale.ID); err != nil {
		t.Fatal(err)
	}
	if err := s.imports.checkImportJobOwner(t.Context(), s.control, stale, "another-owner"); err == nil {
		t.Fatal("stale administrator privileges bypassed import ownership")
	}
	if err := s.imports.checkImportRequestAuthority(t.Context(), s.control, stale, project); err == nil {
		t.Fatal("demoted administrator retained request authority snapshot")
	}
}
