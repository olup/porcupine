package porcupine

import (
	"bytes"
	"compress/gzip"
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
	replicaControl, err := openSharedControl(t.Context(), SharedConfig{DatabaseURL: dsn})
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
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	path := "/api/v1/projects/" + a + "/feature-flags/checkout"
	check := func(token string, status int) map[string]any {
		return request(t, reader, http.MethodPost, "/flags/?v=2", "", `{"token":"`+token+`","distinct_id":"alice"}`, status)
	}
	if len(check(public, 200)["flags"].(map[string]any)) != 0 {
		t.Fatal("new project has flags")
	}
	request(t, writer, http.MethodPut, path, adminToken, `{"active":true,"groups":[{}]}`, 200)
	if check(public, 200)["flags"].(map[string]any)["checkout"].(map[string]any)["enabled"] != true {
		t.Fatal("second worker did not load shared flag")
	}
	if len(check(other, 200)["flags"].(map[string]any)) != 0 {
		t.Fatal("public key resolved another project")
	}
	const writers = 8
	results := make(chan error, writers)
	for i := range writers {
		go func() {
			key := fmt.Sprintf("concurrent-%d", i)
			flag := featureflags.Flag{Key: key, Active: true, Groups: []featureflags.Group{{}}}
			results <- writer.updateFeatureFlag(t.Context(), b, key, &flag)
		}()
	}
	for range writers {
		if err := <-results; err != nil {
			t.Error(err)
		}
	}
	var revision int
	if err := control.QueryRow(`SELECT revision FROM project_feature_flags WHERE project_id=$1`, b).Scan(&revision); err != nil || revision != writers {
		t.Fatalf("concurrent flag revision = %d, %v", revision, err)
	}
	if count := len(check(other, 200)["flags"].(map[string]any)); count != writers {
		t.Fatalf("concurrent flag writes retained %d/%d rules", count, writers)
	}
	request(t, writer, http.MethodPut, path, adminToken, `{"active":true,"groups":[{"rollout_percentage":0}]}`, 200)
	if check(public, 200)["flags"].(map[string]any)["checkout"].(map[string]any)["enabled"] != false {
		t.Fatal("second worker did not see the rollout change on its next request")
	}
	request(t, writer, http.MethodDelete, path, adminToken, "", 204)
	if len(check(public, 200)["flags"].(map[string]any)) != 0 {
		t.Fatal("second worker did not see the deletion on its next request")
	}
	request(t, writer, http.MethodPut, path, adminToken, `{"active":true,"groups":[{}]}`, 200)
	check(public, 200)
	if _, err := control.Exec(`UPDATE access_keys SET revoked_at=$1 WHERE token_hash=$2`, now(), hash(public)); err != nil {
		t.Fatal(err)
	}
	check(public, 401)
	if err := writer.beginControlProjectDeletion(t.Context(), a); err != nil {
		t.Fatal(err)
	}
	request(t, writer, http.MethodPut, path, adminToken, `{"active":true,"groups":[{}]}`, 404)
	if err := writer.completeControlProjectDeletion(t.Context(), a); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := control.QueryRow(`SELECT count(*) FROM project_feature_flags WHERE project_id=$1`, a).Scan(&count); err != nil || count != 0 {
		t.Fatalf("project deletion left %d flag snapshots: %v", count, err)
	}
	check(other, 200)
}
