package porcupine

import (
	"context"
	"database/sql"
	"encoding/json"
	"github.com/olup/porcupine/internal/auth"
	"slices"
	"strings"
	"testing"

	eventapi "github.com/olup/porcupine/internal/event"
)

func runProjectPurge(t *testing.T, s *Service, project string, commit bool) {
	t.Helper()
	control, err := s.control.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer control.Rollback()
	journal, err := s.db.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Rollback()
	if err := purgeProjectGrants(t.Context(), control, project, true); err != nil {
		t.Fatal(err)
	}
	if _, err := control.ExecContext(t.Context(), "DELETE FROM projects WHERE id=?", project); err != nil {
		t.Fatal(err)
	}
	if err := purgeProjectLocalRecords(t.Context(), journal, project); err != nil {
		t.Fatal(err)
	}
	if commit {
		if err := journal.Commit(); err != nil {
			t.Fatal(err)
		}
		if err := control.Commit(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestProjectPurgeSQLiteRowsAndAccounting(t *testing.T) {
	t.Parallel()
	s := service(t, 20)
	remove, aKey := project(t, s)
	keep, bKey := project(t, s)
	request(t, s, "POST", "/capture/", "", captureBody(aKey, "stable"), 200)
	request(t, s, "POST", "/capture/", "", captureBody(bKey, "stable"), 200)
	var adminID string
	if err := s.control.QueryRow("SELECT id FROM access_keys WHERE token_hash=?", hash(adminToken)).Scan(&adminID); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{remove, keep} {
		for _, q := range []string{
			"INSERT INTO delivery_quarantine SELECT id,321,'now' FROM events WHERE project_id=?1",
			"INSERT INTO identity_profiles VALUES(?1,'user',1,'{}',1)",
			"INSERT INTO identity_links VALUES(?1,'anon','user',1)",
			"INSERT OR IGNORE INTO event_receipts(project_id,uuid) VALUES(?1,'stable')",
			"INSERT INTO event_mutation_batches(mutation_id,project_id,actor_id,idempotency_key_hash,request_hash,matched_count,created_at) VALUES('group-' || ?1,?1,?2,'group-key','hash',1,'now')",
			"INSERT INTO mutation_audit(mutation_id,project_id,uuid,actor_id,operation,idempotency_key_hash,request_hash,expected_revision,state,created_at,batch_id) VALUES(?1,?1,'stable',?2,'delete','key','hash',1,'pending','now','group-' || ?1)",
			"INSERT INTO mutation_outbox SELECT seq,project_id,uuid,'{}' FROM mutation_audit WHERE project_id=?1",
			"INSERT INTO pipelines VALUES(?1,?1,?2,'webhook','hook','paused','{}',X'00',1)",
			"INSERT INTO webhook_deliveries(id,pipeline_id,project_id,event_uuid,payload,bytes,state,next_attempt_ms,created_at_ms) VALUES(?1,?1,?1,'stable','{}',2,'queued',0,1)",
			"INSERT INTO webhook_members VALUES(?1,?1,'stable',?1)",
			"INSERT INTO export_jobs(id,project_id,actor_id,sql,parameters,format,idempotency_hash,request_hash,state,event_watermark,mutation_watermark,created_at) VALUES(?1,?1,?2,'SELECT 1','{}','csv','i','r','completed',1,1,'now')",
			"INSERT INTO export_files(job_id,attempt_id,file_index,object_key) VALUES(?1,'attempt',0,'result.csv')",
			"INSERT INTO import_uploads(id,project_id,actor_id,idempotency_hash,request_hash,state,created_at,updated_at) VALUES(?1,?1,?2,'i','r','uploading','now','now')",
			"INSERT INTO import_upload_files(id,job_id,ordinal,path,kind,size_bytes,sha256,hash_state) VALUES(?1,?1,0,'input','events',2,'hash',X'00')",
			"INSERT INTO import_upload_samples VALUES(?1,?1,1,'invalid')",
			"INSERT INTO metadata VALUES('last_delivery_success:' || ?1,'now')",
		} {
			args := []any{id}
			if strings.Contains(q, "?2") {
				args = append(args, adminID)
			}
			if _, err := s.db.Exec(q, args...); err != nil {
				t.Fatalf("%s: %v", q, err)
			}
		}
	}
	runProjectPurge(t, s, remove, false)
	if eventCount(t, s) != 2 {
		t.Fatal("partial purge after rollback")
	}
	runProjectPurge(t, s, remove, true)
	for _, table := range []string{"projects", "events", "event_receipts", "project_queue_usage", "delivery_quarantine", "identity_profiles", "identity_links", "event_mutation_batches", "mutation_audit", "mutation_outbox", "export_jobs", "export_files", "import_uploads", "import_upload_files", "import_upload_samples", "pipelines", "webhook_deliveries", "webhook_members"} {
		var n int
		if err := s.db.QueryRow("SELECT count(*) FROM " + table).Scan(&n); err != nil || n != 1 {
			t.Fatalf("%s count = %d err %v", table, n, err)
		}
	}
	for _, q := range []string{
		"SELECT pending_count FROM queue_usage",
		"SELECT pending_count FROM project_queue_usage WHERE project_id=?",
		"SELECT count FROM webhook_queue_usage WHERE scope='instance'",
		"SELECT count(*) FROM webhook_queue_usage WHERE scope='project:' || ?",
		"SELECT count(*) FROM metadata WHERE key='last_delivery_success:' || ?",
		"SELECT count(*) FROM events WHERE project_id=?",
	} {
		var args []any
		if strings.Contains(q, "?") {
			args = []any{keep}
		}
		var n int
		if err := s.db.QueryRow(q, args...).Scan(&n); err != nil || n != 1 {
			t.Fatalf("%s = %d: %v", q, n, err)
		}
	}
	var violations int
	if err := s.db.QueryRow("SELECT count(*) FROM pragma_foreign_key_check").Scan(&violations); err != nil || violations != 0 {
		t.Fatal(violations, err)
	}
}

func TestProjectPurgeCredentialScopes(t *testing.T) {
	t.Parallel()
	s := service(t, 20)
	remove, _ := project(t, s)
	keep, _ := project(t, s)
	one, oneToken := key(t, s, []string{"events:read"}, []string{remove})
	_, bothToken := key(t, s, []string{"events:read"}, []string{remove, keep})
	_, manager := key(t, s, []string{"management:read"}, []string{keep})
	h := EmailHuman{ID: eventapi.NewID(), Email: "dev@example.org", CreatedAt: now(), Projects: []string{remove, keep}, Permissions: []string{"events:edit", "events:read"}, Grants: []HumanProjectGrant{{remove, []string{"events:edit"}}, {keep, []string{"events:read"}}}}
	tx, err := s.control.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if err := insertEmailHuman(t.Context(), tx, h); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	runProjectPurge(t, s, remove, true)
	request(t, s, "GET", "/api/v1/projects/"+keep+"/events", oneToken, "", 401)
	request(t, s, "GET", "/api/v1/projects/"+keep+"/events", bothToken, "", 200)
	result := request(t, s, "GET", "/api/v1/access-keys", manager, "", 200)
	for _, v := range result["access_keys"].([]any) {
		if v.(map[string]any)["id"] == one {
			t.Fatal("unrelated project manager saw a deleted project's credential")
		}
	}
	record, err := loadEmailHuman(t.Context(), s.control, h.ID)
	if err != nil || !slices.Equal(record.Projects, []string{keep}) || !slices.Equal(record.Permissions, []string{"events:read"}) || len(record.ProjectPermissions) != 1 {
		t.Fatal(record, err)
	}
	runProjectPurge(t, s, keep, true)
	var grants string
	var revoked sql.NullString
	if err := s.control.QueryRow("SELECT project_grants,revoked_at FROM email_humans JOIN access_keys ON principal_id=id WHERE id=?", h.ID).Scan(&grants, &revoked); err != nil {
		t.Fatal(err)
	}
	var remaining []HumanProjectGrant
	if json.Unmarshal([]byte(grants), &remaining) != nil || remaining == nil || len(remaining) != 0 || revoked.Valid {
		t.Fatal("human should remain provisionable with zero grants")
	}
}

func TestProjectPurgeMachineGrants(t *testing.T) {
	t.Parallel()
	f := newOAuthIntegration(t)
	admin := f.token(t, "bootstrap", adminToken, f.s.resources.apiResource).AccessToken
	remove, _ := f.project(t, admin)
	keep, _ := f.project(t, admin)
	rights := []string{"events:read"}
	multi := f.createClient(t, admin, rights, []string{remove, keep})
	single := f.createClient(t, admin, rights, []string{remove})
	unaffected := f.createClient(t, admin, rights, []string{keep})
	serviceKey := func(client string) string {
		t.Helper()
		var key AccessKeyCreated
		f.call(t, "POST", "/api/v1/oauth-clients/"+client+"/api-keys", admin, map[string]any{
			"name": "reader", "audience": "api", "permissions": rights, "projects": []string{keep},
		}, 201, &key)
		return key.Token
	}
	multiKey := serviceKey(multi.ClientID)
	keepKey := serviceKey(unaffected.ClientID)
	multiToken := f.token(t, multi.ClientID, multi.ClientSecret, f.s.resources.apiResource).AccessToken
	singleToken := f.token(t, single.ClientID, single.ClientSecret, f.s.resources.apiResource).AccessToken
	runProjectPurge(t, f.s, remove, true)
	path := "/api/v1/projects/" + keep + "/events"
	f.call(t, "GET", path, multiKey, nil, 401, nil)
	f.call(t, "GET", path, keepKey, nil, 200, nil)
	f.call(t, "GET", path, singleToken, nil, 401, nil)
	f.call(t, "GET", path, multiToken, nil, 200, nil)
	actor, err := f.s.authenticateResource(t.Context(), multiToken, f.s.resources.apiResource)
	if err != nil || !slices.Equal(actor.Projects, []string{keep}) {
		t.Fatal(actor, err)
	}
}

func TestProjectPurgeOIDCIdentityDoesNotRestoreDeletedProject(t *testing.T) {
	t.Parallel()
	s := service(t, 20)
	removed, _ := project(t, s)
	keep, _ := project(t, s)
	human := EmailHuman{ID: eventapi.NewID(), Email: "member@example.test", CreatedAt: now(), Permissions: []string{"events:read"}, Projects: []string{removed, keep}, Grants: []HumanProjectGrant{
		{ProjectID: removed, Permissions: []string{"events:read"}}, {ProjectID: keep, Permissions: []string{"events:read"}},
	}}
	tx, err := s.control.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := insertEmailHuman(t.Context(), tx, human); err != nil {
		tx.Rollback()
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	provider := newOIDCMock(t)
	upstream, err := auth.NewLogin(t.Context(), auth.LoginConfig{Issuer: "http://127.0.0.1:9000", OIDC: &auth.OIDCConfig{Issuer: provider.host.URL, ClientID: "upstream-client", ClientSecret: "mock-client-secret"}})
	if err != nil {
		t.Fatal(err)
	}
	seeder := &Service{db: s.db, control: s.control, oauth: &oauthRuntime{config: OAuthConfig{Email: &EmailConfig{}}, browser: upstream}}
	if _, err := seeder.loginAccounts().LinkOIDCIdentity(t.Context(), "member", human.Email); err != nil {
		t.Fatal(err)
	}
	if _, err := s.control.Exec("INSERT INTO project_deletions(project_id,completed) VALUES(?,1)", removed); err != nil {
		t.Fatal(err)
	}
	runProjectPurge(t, s, removed, true)
	got, err := seeder.loginAccounts().LinkOIDCIdentity(t.Context(), "member", human.Email)
	if err != nil {
		t.Fatal(err)
	}
	current, err := loadEmailHuman(t.Context(), s.control, got.ID)
	if err != nil || !slices.Equal(current.Projects, []string{keep}) {
		t.Fatal("identity link restored deleted project", got, err)
	}
}
