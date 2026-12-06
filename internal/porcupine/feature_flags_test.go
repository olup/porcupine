package porcupine

import (
	"bytes"
	"compress/gzip"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/featureflags"
	"github.com/olup/porcupine/internal/query"
)

func TestFeatureFlagHTTPContractAndLifecycle(t *testing.T) {
	t.Parallel()
	s := service(t, 20)
	a, public := project(t, s)
	b, otherPublic := project(t, s)
	path := "/api/v1/projects/" + a + "/feature-flags"
	_, reader := key(t, s, []string{"management:read"}, []string{a})
	_, writer := key(t, s, []string{"management:write"}, []string{a})
	_, private := key(t, s, []string{"events:write"}, []string{a})
	evaluate := func(token, distinctID string, status int) map[string]any {
		t.Helper()
		body, _ := json.Marshal(map[string]any{
			"token": token, "distinct_id": distinctID, "person_properties": map[string]any{"plan": "pro"},
		})
		result := request(t, s, http.MethodPost, "/flags/?v=2", "", string(body), status)
		if status != http.StatusOK {
			return nil
		}
		if result["requestId"] == "" || result["errorsWhileComputingFlags"] != false {
			t.Fatalf("invalid flags response: %v", result)
		}
		return result["flags"].(map[string]any)
	}

	flag := `{"active":true,"groups":[{"rollout_percentage":100,"properties":[{"key":"plan","operator":"exact","value":"pro"}]}],"variants":[{"key":"compact","rollout_percentage":100}],"payloads":{"compact":{"version":2}}}`
	if len(evaluate(public, "alice", 200)) != 0 {
		t.Fatal("new project has flags")
	}
	request(t, s, http.MethodPut, path+"/checkout", reader, flag, 403)
	request(t, s, http.MethodPut, "/api/v1/projects/"+b+"/feature-flags/checkout", writer, flag, 403)
	request(t, s, http.MethodGet, path, public, "", 401)
	evaluate(private, "alice", 401)
	evaluate(public, "$posthog_cookieless", 400)
	request(t, s, http.MethodPut, path+"/checkout", writer, flag, 200)
	request(t, s, http.MethodGet, path, reader, "", 200)
	active := evaluate(public, "alice", 200)["checkout"].(map[string]any)
	if active["enabled"] != true || active["variant"] != "compact" || active["metadata"].(map[string]any)["payload"] != `{"version":2}` {
		t.Fatalf("unexpected flag decision: %v", active)
	}
	if len(evaluate(otherPublic, "alice", 200)) != 0 {
		t.Fatal("flag crossed project boundary")
	}
	baseRequest := `{"api_key":"` + public + `","distinct_id":"alice"`
	request(t, s, http.MethodPost, "/flags?v=1", "", baseRequest+`}`, 400)
	filtered := request(t, s, http.MethodPost, "/flags?v=2", "", baseRequest+`,"flag_keys":["missing"]}`, 200)
	if len(filtered["flags"].(map[string]any)) != 0 {
		t.Fatal("evaluation returned unrequested flags")
	}
	if _, err := s.control.Exec(`UPDATE access_keys SET projects=$1 WHERE token_hash=$2`, `["`+a+`","`+b+`"]`, hash(public)); err != nil {
		t.Fatal(err)
	}
	evaluate(public, "alice", 401)
	if _, err := s.control.Exec(`UPDATE access_keys SET projects=$1 WHERE token_hash=$2`, `["`+a+`"]`, hash(public)); err != nil {
		t.Fatal(err)
	}
	noMatch := request(t, s, http.MethodPost, "/flags?v=2", "", baseRequest+`}`, 200)
	if noMatch["flags"].(map[string]any)["checkout"].(map[string]any)["enabled"] != false {
		t.Fatalf("missing targeting property enabled a flag: %v", noMatch)
	}
	request(t, s, http.MethodPut, path+"/checkout", writer, `{"active":false}`, 200)
	if len(evaluate(public, "alice", 200)) != 0 {
		t.Fatal("disabled flag survived local invalidation")
	}
	request(t, s, http.MethodPut, path+"/checkout", writer, flag, 200)
	request(t, s, http.MethodDelete, path+"/checkout", writer, "", 204)
	if len(evaluate(public, "alice", 200)) != 0 {
		t.Fatal("deleted flag survived local invalidation")
	}
	request(t, s, http.MethodPut, path+"/checkout", writer, flag, 200)
	evaluate(public, "alice", 200)
	request(t, s, http.MethodDelete, "/api/v1/projects/"+a, adminToken, "", 204)
	evaluate(public, "alice", 401)
	if len(evaluate(otherPublic, "alice", 200)) != 0 {
		t.Fatal("deletion changed the other project")
	}
	var count int
	if err := s.control.QueryRow(`SELECT count(*) FROM project_feature_flags WHERE project_id=$1`, a).Scan(&count); err != nil || count != 0 {
		t.Fatalf("project deletion left %d flag snapshots: %v", count, err)
	}
}

func TestFeatureFlagCORSAndNumberPreservation(t *testing.T) {
	t.Parallel()
	s := service(t, 20)
	p, token := project(t, s)
	request(t, s, http.MethodPut, "/api/v1/projects/"+p+"/feature-flags/decimal", adminToken,
		`{"active":true,"groups":[{"properties":[{"key":"p","operator":"exact","value":1.0}]}]}`, 200)
	for _, tc := range []struct {
		method, path string
		status       int
	}{
		{http.MethodOptions, "/flags/?v=2", 204},
		{http.MethodGet, "/array/" + token + "/config", 200},
		{http.MethodPost, "/flags/?v=2", 200},
	} {
		r := httptest.NewRequest(tc.method, tc.path, strings.NewReader(`{"api_key":"`+token+`","distinct_id":"alice","person_properties":{"p":1.0}}`))
		r.Header.Set("Origin", "https://app.example")
		if tc.method == http.MethodOptions {
			r.Header.Set("Access-Control-Request-Method", "POST")
			r.Header.Set("Access-Control-Request-Headers", "content-type")
		}
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, r)
		if w.Code != tc.status || w.Header().Get("Access-Control-Allow-Origin") != "*" {
			t.Fatalf("%s %s: status %d, headers %v, body %s", tc.method, tc.path, w.Code, w.Header(), w.Body.String())
		}
		if tc.method == http.MethodPost {
			var result flagEvaluationResponse
			if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil || !result.Flags["decimal"].Enabled {
				t.Fatalf("decimal value changed during management decoding or storage: %s (%v)", w.Body, err)
			}
		}
	}
}

func TestFeatureFlagBodyLimitAndOrigin(t *testing.T) {
	t.Parallel()
	s := service(t, 20)
	_, token := project(t, s)
	s.allowedOrigins = map[string]bool{"https://allowed.example": true}
	handler := s.Handler()
	for _, endpoint := range []struct{ method, path string }{
		{http.MethodPost, "/flags/"},
		{http.MethodGet, "/array/" + token + "/config"},
	} {
		r := httptest.NewRequest(endpoint.method, endpoint.path, nil)
		r.Header.Set("Origin", "https://blocked.example")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != 403 || w.Header().Get("Access-Control-Allow-Origin") != "" {
			t.Fatalf("%s %s accepted a blocked origin: %s", endpoint.method, endpoint.path, w.Body)
		}
	}

	body := []byte(strings.Repeat(" ", 64<<10) + "0")
	var compressed bytes.Buffer
	zip := gzip.NewWriter(&compressed)
	if _, err := zip.Write(body); err != nil {
		t.Fatal(err)
	}
	if err := zip.Close(); err != nil {
		t.Fatal(err)
	}
	for _, input := range []struct {
		encoding string
		body     []byte
	}{{"", body}, {"gzip", compressed.Bytes()}} {
		r := httptest.NewRequest(http.MethodPost, "/flags/?v=2", bytes.NewReader(input.body))
		r.Header.Set("Content-Encoding", input.encoding)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != 413 {
			t.Fatalf("oversized %q body returned %d: %s", input.encoding, w.Code, w.Body)
		}
	}
}

func TestSharedFeatureFlagRevisionAndRevocation(t *testing.T) {
	t.Parallel()
	control, dsn := sharedControlFixture(t)
	const prior = 32
	for _, step := range sharedControlSteps[:prior] {
		if _, err := control.Exec(step); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := control.Exec(`INSERT INTO metadata(key,value) VALUES('schema_version','32')`); err != nil {
		t.Fatal(err)
	}
	limits, _ := query.Normalize(nil)
	if err := initializeSharedControl(t.Context(), control, adminToken, limits, false); err != nil {
		t.Fatal(err)
	}
	replicaDSN, wire := recordHostedPostgresWire(t, dsn)
	replicaControl, err := openSharedControl(t.Context(), SharedConfig{DatabaseURL: replicaDSN})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { replicaControl.Close() })
	newWorker := func(db *sql.DB) *Service {
		return &Service{
			control: db, shared: &sharedRuntime{}, flagSlots: make(chan struct{}, 2),
			eventRules: &eventRules{clock: time.Now},
		}
	}
	writer, reader := newWorker(control), newWorker(replicaControl)
	reader.resources = &resourceRuntime{apiResource: "https://example.test/api/v1"}
	reader.oauth = &oauthRuntime{}
	const a, b = "flag-project", "other-project"
	tx, err := control.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`INSERT INTO projects(id,tenant_id,name,created_at) VALUES($1,'default',$1,$3),($2,'default',$2,$3)`, a, b, now()); err != nil {
		t.Fatal(err)
	}
	public, err := createClientIngestionKey(t.Context(), tx, a, "default", "browser key", now())
	if err != nil {
		t.Fatal(err)
	}
	other, err := createClientIngestionKey(t.Context(), tx, b, "default", "other key", now())
	if err != nil {
		t.Fatal(err)
	}
	const server = "flag-server-key"
	const readOnly = "flag-read-only-key"
	const multi = "flag-multiple-projects-key"
	const wildcard = "flag-wildcard-key"
	serviceKey := serviceKeyPrefix + strings.Repeat("a", 43)
	if _, err := tx.Exec(`INSERT INTO access_keys(id,name,token_hash,permissions,projects,created_at)
VALUES('flag-server','server',$1,'["events:write"]',$6,'now'),
('flag-read-only','read',$2,'["events:read"]',$6,'now'),
('flag-multi','multi',$3,'["events:write"]',$7,'now'),
('flag-wildcard','wildcard',$4,'["events:write"]','["*"]','now'),
('flag-service','service',$5,'["events:write"]',$6,'now'),
('flag-parent','parent','unused-parent-hash','["events:write"]',$6,'now')`,
		hash(server), hash(readOnly), hash(multi), hash(wildcard), hash(serviceKey),
		`["`+a+`"]`, `["`+a+`","`+b+`"]`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`INSERT INTO oauth_clients(client_id,secret_hash) VALUES('flag-parent','hash');
INSERT INTO service_api_keys(principal_id,client_id,audience) VALUES('flag-service','flag-parent','api')`); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	cache := &hostedCaptureCache{db: replicaControl, clock: time.Now, dsn: replicaDSN}
	reader.hosted = &hostedRuntime{capture: cache}
	watch, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		cache.run(watch)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	waitHostedLeaseCondition(t, "initial flag authority snapshot", 5*time.Second, func(context.Context) bool {
		return cache.fresh()
	})
	version := func() int64 {
		t.Helper()
		var v int64
		if err := control.QueryRow(`SELECT version FROM hosted_capture_version WHERE id=1`).Scan(&v); err != nil {
			t.Fatal(err)
		}
		return v
	}
	waitVersion := func(want int64) {
		t.Helper()
		if got := version(); got != want {
			t.Fatalf("committed flag authority version = %d, want %d", got, want)
		}
		// A watchdog poll alone cannot satisfy this deadline; the worker
		// must observe the committed notification.
		waitHostedLeaseCondition(t, fmt.Sprintf("flag authority version %d", want), 5*time.Second, func(context.Context) bool {
			cache.mu.RLock()
			defer cache.mu.RUnlock()
			return cache.version == want
		})
	}

	path := "/api/v1/projects/" + a + "/feature-flags/checkout"
	handler := reader.Handler()
	evaluate := func(token, bearer string, status int) map[string]any {
		t.Helper()
		// A payload project_id is never authoritative.
		body, err := json.Marshal(map[string]string{"token": token, "distinct_id": "alice", "project_id": b})
		if err != nil {
			t.Fatal(err)
		}
		r := httptest.NewRequest(http.MethodPost, "/flags/?v=2", bytes.NewReader(body))
		if bearer != "" {
			r.Header.Set("Authorization", "Bearer "+bearer)
		}
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != status {
			t.Fatalf("flag evaluation returned %d, want %d: %s", w.Code, status, w.Body)
		}
		if status != 200 {
			return nil
		}
		var result map[string]any
		if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
		return result["flags"].(map[string]any)
	}
	check := func(token string, status int) map[string]any {
		t.Helper()
		return evaluate(token, "", status)
	}
	warm := func(label string, f func()) {
		t.Helper()
		wire.take()
		f()
		trace := wire.take()
		if trace.statements != 0 || len(trace.exchanges) != 0 {
			t.Fatalf("warm %s evaluation made %d PostgreSQL statements, %d exchanges: %v",
				label, trace.statements, len(trace.exchanges), trace.exchanges)
		}
	}
	decision := func(flags map[string]any, enabled bool) {
		t.Helper()
		checkout, ok := flags["checkout"].(map[string]any)
		if !ok || checkout["enabled"] != enabled || len(flags) != 1 {
			t.Fatalf("unexpected checkout decision: %v", flags)
		}
	}
	for _, credential := range []string{public, server} {
		if len(check(credential, 200)) != 0 {
			t.Fatal("empty project returned flags")
		}
	}
	if len(evaluate("", serviceKey, 200)) != 0 {
		t.Fatal("empty project returned flags for native service key")
	}
	warm("empty project", func() {
		check(public, 200)
		check(server, 200)
		evaluate("", serviceKey, 200)
	})
	v := version()
	request(t, writer, http.MethodPut, path, adminToken, `{"active":true,"groups":[{}]}`, 200)
	waitVersion(v + 1)

	decision(check(public, 200), true)
	for _, tc := range []struct{ label, token, bearer string }{
		{"server", server, ""}, {"service bearer", "", serviceKey},
	} {
		// A cold credential for a known project must read only its
		// authority, not another copy of the flag definition.
		wire.take()
		decision(evaluate(tc.token, tc.bearer, 200), true)
		trace := wire.take()
		if trace.statements != 1 {
			t.Fatalf("cold %s credential made %d statements for a warm project; want one: %v",
				tc.label, trace.statements, trace.exchanges)
		}
		for _, exchange := range trace.exchanges {
			if strings.Contains(exchange.query, "project_feature_flags") {
				t.Fatal("another credential reloaded the warm project definition")
			}
		}
		warm(tc.label, func() { decision(evaluate(tc.token, tc.bearer, 200), true) })
	}
	warm("browser", func() { decision(check(public, 200), true) })
	// Flag evaluation also warms the shared capture credential authority.
	warm("capture authority after flag", func() {
		for _, tc := range []struct{ bearer, selector string }{{"", public}, {"", server}, {serviceKey, ""}} {
			authority, _, err := cache.resolve(t.Context(), tc.bearer, tc.selector, func(ctx context.Context) (hostedCaptureAuthority, error) {
				return reader.loadHostedCaptureAuthority(ctx, tc.bearer, tc.selector)
			})
			if err != nil || authority.projectErr != nil || !captureProjectScoped(authority.actor) {
				t.Fatalf("invalid warmed capture authority: %v", err)
			}
		}
	})
	for _, denied := range []string{readOnly, multi, wildcard, serviceKey} {
		check(denied, 401)
	}
	request(t, reader, http.MethodGet, "/api/v1/projects/"+a+"/feature-flags", public, "", 401)
	if len(check(other, 200)) != 0 {
		t.Fatal("public key resolved another project")
	}
	const writers = 8
	results := make(chan error, writers)
	v = version()
	for i := range writers {
		go func() {
			key := fmt.Sprintf("concurrent-%d", i)
			flag := featureflags.Flag{Key: key, Active: true, Groups: []featureflags.Group{{}}}
			results <- writer.updateFeatureFlag(t.Context(), b, key, &flag)
		}()
	}
	for range writers {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	waitVersion(v + writers)
	var revision int
	if err := control.QueryRow(`SELECT revision FROM project_feature_flags WHERE project_id=$1`, b).Scan(&revision); err != nil || revision != writers {
		t.Fatalf("concurrent flag revision = %d, %v", revision, err)
	}
	if count := len(check(other, 200)); count != writers {
		t.Fatalf("concurrent flag writes retained %d/%d rules", count, writers)
	}
	decision(check(public, 200), true)

	// Neither the definition nor its committed version changes on rollback.
	v = version()
	tx, err = control.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`UPDATE project_feature_flags SET definition='[]',revision=revision+1 WHERE project_id=$1`, a); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	waitVersion(v)
	warm("rolled back definition", func() { decision(check(public, 200), true) })

	// The writing worker has no listener: local commit invalidation must
	// make its very next request observe the new definition.
	writer.hosted = &hostedRuntime{capture: &hostedCaptureCache{db: control, clock: time.Now}}
	if err := writer.hosted.capture.refresh(t.Context()); err != nil {
		t.Fatal(err)
	}
	localEvaluate := func() map[string]any {
		return request(t, writer, http.MethodPost, "/flags/?v=2", "", `{"token":"`+public+`","distinct_id":"alice"}`, 200)["flags"].(map[string]any)
	}
	decision(localEvaluate(), true)
	request(t, writer, http.MethodPut, path, adminToken, `{"active":true,"groups":[{"rollout_percentage":0}]}`, 200)
	decision(localEvaluate(), false)
	waitVersion(v + 1)
	decision(check(public, 200), false)
	decision(check(server, 200), false)
	decision(evaluate("", serviceKey, 200), false)

	v = version()
	request(t, writer, http.MethodDelete, path, adminToken, "", 204)
	waitVersion(v + 1)
	if len(check(public, 200)) != 0 {
		t.Fatal("second worker did not see the flag deletion")
	}
	v = version()
	request(t, writer, http.MethodPut, path, adminToken, `{"active":true,"groups":[{}]}`, 200)
	waitVersion(v + 1)
	decision(check(public, 200), true)

	// Validate the credential again after a project mode or scope change.
	execChanged := func(statement string, args ...any) {
		t.Helper()
		v := version()
		if _, err := control.Exec(statement, args...); err != nil {
			t.Fatal(err)
		}
		waitVersion(v + 1)
	}
	execChanged(`UPDATE projects SET ingestion_mode='server_only' WHERE id=$1`, a)
	check(public, 401)
	check(server, 401)
	decision(evaluate("", serviceKey, 200), true)
	execChanged(`UPDATE projects SET ingestion_mode='mixed' WHERE id=$1`, a)
	decision(check(public, 200), true)
	execChanged(`UPDATE access_keys SET projects=$1 WHERE token_hash=$2`, `["`+a+`","`+b+`"]`, hash(public))
	check(public, 401)
	execChanged(`UPDATE access_keys SET projects=$1 WHERE token_hash=$2`, `["`+a+`"]`, hash(public))
	decision(check(public, 200), true)
	decision(evaluate("", serviceKey, 200), true)
	execChanged(`UPDATE access_keys SET revoked_at=$1 WHERE token_hash=$2`, now(), hash(public))
	check(public, 401)
	decision(evaluate("", serviceKey, 200), true)
	execChanged(`UPDATE access_keys SET revoked_at=$1 WHERE id='flag-parent'`, now())
	evaluate("", serviceKey, 401)

	// Keep a valid server key warm so project deletion, not the prior key
	// revocation, must fence it on the second worker.
	decision(check(server, 200), true)
	v = version()
	if err := writer.beginControlProjectDeletion(t.Context(), a); err != nil {
		t.Fatal(err)
	}
	waitVersion(v + 1)
	check(server, 401)
	request(t, writer, http.MethodPut, path, adminToken, `{"active":true,"groups":[{}]}`, 404)
	v = version()
	if err := writer.completeControlProjectDeletion(t.Context(), a); err != nil {
		t.Fatal(err)
	}
	waitVersion(v + 1)
	check(server, 401)
	var count int
	if err := control.QueryRow(`SELECT count(*) FROM project_feature_flags WHERE project_id=$1`, a).Scan(&count); err != nil || count != 0 {
		t.Fatalf("project deletion left %d flag snapshots: %v", count, err)
	}
	if count := len(check(other, 200)); count != writers {
		t.Fatalf("deletion changed unrelated project: %d flags", count)
	}
	warm("unrelated project after deletion", func() { check(other, 200) })

	// A disconnected worker cannot continue serving cached decisions without
	// a fresh, subscribed authority snapshot.
	cancel()
	<-done
	check(other, 503)

	// With no notification delivery, the watchdog's durable version read
	// also invalidates the project definition. Run its refresh directly
	// instead of sleeping for the full watchdog period.
	poll := &hostedCaptureCache{db: replicaControl, clock: time.Now}
	reader.hosted.capture = poll
	if err := poll.refresh(t.Context()); err != nil {
		t.Fatal(err)
	}
	if count := len(check(other, 200)); count != writers {
		t.Fatalf("watchdog fixture unexpectedly has %d flags", count)
	}
	request(t, writer, http.MethodPut, "/api/v1/projects/"+b+"/feature-flags/concurrent-0", adminToken, `{"active":false}`, 200)
	if err := poll.refresh(t.Context()); err != nil {
		t.Fatal(err)
	}
	if flags := check(other, 200); len(flags) != writers-1 || flags["concurrent-0"] != nil {
		t.Fatalf("watchdog version refresh retained inactive flag: %v", flags)
	}
	poll.checked = time.Now().Add(-hostedCaptureFreshness)
	warm("expired authority", func() { check(other, 503) })
}
