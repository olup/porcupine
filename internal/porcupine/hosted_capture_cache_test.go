package porcupine

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/acceptance"
	"github.com/olup/porcupine/internal/auth"
)

func TestHostedCaptureCacheFencesJournalAdmission(t *testing.T) {
	t.Parallel()
	cache := &hostedCaptureCache{
		clock: time.Now, generation: 1, checked: time.Now(),
		entries: make(map[hostedCaptureKey]hostedCaptureAuthority),
	}
	loads := 0
	load := func(context.Context) (hostedCaptureAuthority, error) {
		loads++
		return hostedCaptureAuthority{
			actor:   auth.Principal{Projects: []string{"p"}, Permissions: []string{"events:write"}},
			project: hostedCaptureProject{tenant: "t", allowed: true, mode: ingestionMixed},
		}, nil
	}
	ctx := t.Context()
	_, lease, err := cache.resolve(ctx, "", "test-key", load)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := cache.resolve(ctx, "", "test-key", load); err != nil || loads != 1 {
		t.Fatalf("warm authorization queried the loader: loads=%d, err=%v", loads, err)
	}

	db, unlock, err := openHostedJournal(ctx, filepath.Join(t.TempDir(), "journal.db"), "shared-test")
	if err != nil {
		t.Fatal(err)
	}
	lifetime, stop := context.WithCancel(ctx)
	defer stop()
	b, err := acceptance.NewJournalBuffer(ctx, lifetime, testBufferConfig(), func(context.Context, acceptance.FlushBatch) error { return nil }, cache.lockAdmission, nil, db, unlock)
	if err != nil {
		_ = db.Close()
		unlock()
		t.Fatal(err)
	}
	defer b.Drain(ctx)
	journaled := func(want int) {
		t.Helper()
		var rows int
		if err := db.QueryRowContext(ctx, `SELECT count(*) FROM requests`).Scan(&rows); err != nil || rows != want {
			t.Fatalf("journal row count: got %d, want %d, err %v", rows, want, err)
		}
	}
	accept := func(lease hostedCaptureLease) (acceptance.Result, error) {
		work, cancel := context.WithDeadline(ctx, lease.deadline)
		defer cancel()
		work = context.WithValue(work, hostedCaptureLeaseKey{}, lease)
		return b.Accept(work, testBufferBatch(t, "p", 1), acceptance.Peer{}, true)
	}

	s := &Service{hosted: &hostedRuntime{capture: cache}}
	s.invalidateHostedCapture()
	if _, err := accept(lease); err == nil {
		t.Fatal("admitted a request authorized before an observed change")
	}
	journaled(0)
	_, lease, err = cache.resolve(ctx, "", "test-key", load)
	if err != nil {
		t.Fatal(err)
	}
	result, err := accept(lease)
	ack, _ := result.(acceptance.BufferedResult)
	if err != nil || !ack.Journaled {
		t.Fatalf("fresh authority did not acknowledge a durable append: %#v, %v", result, err)
	}
	journaled(1)

	cache.checked = time.Now().Add(-hostedCaptureFreshness)
	if _, _, err := cache.resolve(ctx, "", "test-key", load); !errors.Is(err, auth.ErrUnavailable) || loads != 2 {
		t.Fatalf("authority used past its refresh deadline: loads=%d, err=%v", loads, err)
	}
	lease.deadline = cache.checked.Add(hostedCaptureFreshness)
	if _, err := accept(lease); err == nil {
		t.Fatal("admitted an expired in-flight request")
	}
	journaled(1)
}

func TestSharedHostedCaptureNotificationFencesWarmCredential(t *testing.T) {
	t.Parallel()
	dsn, writer, reader := sharedQueryTestFixture(t)
	ctx := t.Context()
	if _, err := writer.control.ExecContext(ctx, `INSERT INTO access_keys(id,name,token_hash,permissions,projects,created_at)
VALUES('notify-key','notify',$1,'["events:write"]','["a"]','now'),('notify-neighbor','neighbor',$2,'["events:write"]','["c"]','now')`,
		hash("notify-credential"), hash("neighbor-credential")); err != nil {
		t.Fatal(err)
	}
	cache := &hostedCaptureCache{db: reader.control, clock: time.Now, dsn: dsn}
	watch, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		cache.run(watch)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	waitHostedLeaseCondition(t, "initial subscribed authority snapshot", 5*time.Second, func(context.Context) bool {
		return cache.fresh()
	})
	resolve := func(key string) (hostedCaptureLease, error) {
		_, lease, err := cache.resolve(ctx, "", key, func(work context.Context) (hostedCaptureAuthority, error) {
			return reader.loadHostedCaptureKey(work, key)
		})
		return lease, err
	}
	lease, err := resolve("notify-credential")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.control.ExecContext(ctx, `UPDATE access_keys SET revoked_at='now' WHERE id='notify-key'`); err != nil {
		t.Fatal(err)
	}
	waitHostedLeaseCondition(t, "committed cross-worker credential notification", 5*time.Second, func(context.Context) bool {
		_, err := resolve("notify-credential")
		return errors.Is(err, sql.ErrNoRows)
	})
	if release, err := cache.lockAdmission(context.WithValue(ctx, hostedCaptureLeaseKey{}, lease), "a"); err == nil {
		release()
		t.Fatal("an in-flight request retained revoked authority after notification")
	}
	if _, err := resolve("neighbor-credential"); err != nil {
		t.Fatalf("unrelated project could not resolve authority after the notification: %v", err)
	}
}

func TestSharedHostedCaptureCacheUpdatesAcrossWorkers(t *testing.T) {
	t.Parallel()
	_, a, b := sharedQueryTestFixture(t)
	ctx := t.Context()
	a.eventRules, b.eventRules = &eventRules{clock: time.Now}, &eventRules{clock: time.Now}
	b.resources = &resourceRuntime{apiResource: "https://example.test/api/v1"}
	b.oauth = &oauthRuntime{}
	ca := &hostedCaptureCache{db: a.control, clock: a.clock}
	cb := &hostedCaptureCache{db: b.control, clock: b.clock}
	refresh := func(c *hostedCaptureCache) {
		t.Helper()
		if err := c.refresh(ctx); err != nil {
			t.Fatal(err)
		}
	}
	legacy, browser := "test-legacy-key", "pc_ci_test-browser-key"
	serviceKey := serviceKeyPrefix + strings.Repeat("a", 43)
	oauthToken := "pc_at_" + strings.Repeat("b", 43)
	other := "test-other-project"
	exec := func(statement string, args ...any) {
		t.Helper()
		if _, err := a.control.ExecContext(ctx, statement, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO access_keys(id,name,token_hash,permissions,projects,source_id,created_at,kind,client_ingestion_token)
VALUES('capture-legacy','legacy',$1,'["events:write"]','["a"]','source','now','access',NULL),
('capture-browser','browser',$2,'["events:write"]','["a"]','','now','client_ingestion',$3),
('capture-other','other',$4,'["events:write"]','["c"]','','now','access',NULL),
('capture-service','service',$5,'["events:write"]','["a"]','source','now','access',NULL),
('capture-parent','parent',$6,'["events:write"]','["a"]','source','now','access',NULL)`, hash(legacy), hash(browser), browser, hash(other), hash(serviceKey), hash("test-parent"))
	exec(`INSERT INTO oauth_clients(client_id,secret_hash) VALUES('capture-parent','hash');
INSERT INTO service_api_keys(principal_id,client_id,audience) VALUES('capture-service','capture-parent','api');
INSERT INTO tenant_credentials(principal_id,tenant_id) VALUES('capture-service','one'),('capture-parent','one')`)
	exec(`INSERT INTO oauth_tokens(token_hash,client_id,resource,scope,projects_json,issued_at_ms,expires_at_ms)
VALUES($1,'capture-parent',$2,'events:write','["a"]',$3,$4)`, hash(oauthToken), b.resources.apiResource, time.Now().UnixMilli(), time.Now().Add(time.Hour).UnixMilli())
	refresh(ca)
	refresh(cb)
	keysA := &hostedCookielessKeys{db: a.control, capture: ca}
	keysB := &hostedCookielessKeys{db: b.control, capture: cb}
	first, err := keysA.CookielessKey(ctx, "2026-11-30")
	if err != nil {
		t.Fatal(err)
	}
	second, err := keysB.CookielessKey(ctx, "2026-11-30")
	if err != nil || !bytes.Equal(first, second) {
		t.Fatalf("cookieless workers did not share the daily key: %v", err)
	}
	if _, err := keysA.CookielessKey(ctx, "2026-12-01"); err != nil {
		t.Fatal(err)
	}
	refresh(cb)
	if _, err := keysB.CookielessKey(ctx, "2026-11-30"); err == nil {
		t.Fatal("worker retained yesterday's cookieless key after the shared day advanced")
	}
	resolve := func(c *hostedCaptureCache, bearer, selector string) (hostedCaptureAuthority, hostedCaptureLease, error) {
		t.Helper()
		return c.resolve(ctx, bearer, selector, func(ctx context.Context) (hostedCaptureAuthority, error) {
			return b.loadHostedCaptureAuthority(ctx, bearer, selector)
		})
	}
	for _, request := range []struct {
		bearer, selector string
		api, browser     bool
	}{
		{selector: legacy},
		{bearer: browser, browser: true},
		{bearer: serviceKey, api: true},
		{bearer: oauthToken, api: true},
	} {
		got, lease, err := resolve(cb, request.bearer, request.selector)
		if err != nil || got.projectErr != nil || got.project.tenant != "one" || got.project.mode != ingestionMixed ||
			!captureProjectScoped(got.actor) || got.api != request.api || got.actor.ClientIngestionKey != request.browser || lease.project != "a" {
			t.Fatalf("unexpected capture authority: %+v, %+v, %v", got, lease, err)
		}
	}
	if _, _, err := resolve(cb, serviceKey, other); err == nil {
		t.Fatal("accepted a selector outside the bearer scope")
	}
	if _, _, err := resolve(ca, "", other); err != nil {
		t.Fatal(err)
	}

	// A change rolled back with its transaction must leave the cache valid.
	tx, err := a.control.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE projects SET ingestion_mode='server_only' WHERE id='a'`); err != nil {
		_ = tx.Rollback()
		t.Fatal(err)
	}
	refresh(cb)
	if cb.version != ca.version {
		t.Fatal("an uncommitted policy changed the capture version")
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}

	exec(`UPDATE projects SET ingestion_mode='server_only' WHERE id='a';
UPDATE tenants SET ingestion_monthly_events=1 WHERE id='one';
UPDATE access_keys SET revoked_at='now' WHERE id='capture-parent';
INSERT INTO hosted_recovery_pending(project_id,quarantine_code) VALUES('a','native_evidence_gap')`)
	// A cold credential can observe the new policy before the periodic
	// refresh has obtained the quota counters for it.
	cold, coldLease, err := resolve(ca, "", legacy)
	if err != nil {
		t.Fatal(err)
	}
	if err := ca.admit(cold.project, &coldLease, 0); !errors.Is(err, auth.ErrUnavailable) {
		t.Fatalf("admission without the new quota sample returned %v", err)
	}
	refresh(cb)
	if cb.version != ca.version+1 {
		t.Fatal("an authority transaction did not advance the capture version exactly once")
	}
	if _, _, err := resolve(cb, serviceKey, ""); err == nil {
		t.Fatal("worker retained a revoked service API key")
	}
	if _, _, err := resolve(cb, oauthToken, ""); err == nil {
		t.Fatal("worker retained an OAuth token for a revoked machine account")
	}
	got, lease, err := resolve(cb, "", legacy)
	if err != nil || got.project.mode != ingestionServerOnly || !got.project.quarantined {
		t.Fatalf("worker missed project policy or quarantine: %+v, %v", got, err)
	}
	if err := cb.admit(got.project, &lease, 0); err != nil {
		t.Fatal(err)
	}
	exec(`INSERT INTO tenant_usage(tenant_id,period_start,accepted_events,accepted_exceptions) VALUES('one',$1,1,0)`, cb.usageMonth.Format(time.RFC3339))
	cb.usageAt = time.Now().Add(-hostedPolicyRefreshInterval)
	refresh(cb)
	var denied *tenantIngestionError
	if err := cb.admit(got.project, &lease, 0); !errors.As(err, &denied) || denied.code != "ingestion_budget_exceeded" || ca.version+1 != cb.version {
		t.Fatalf("quota refresh did not observe usage without invalidating authority: %v", err)
	}

	exec(`INSERT INTO project_deletions(project_id,completed) VALUES('a',0)`)
	refresh(cb)
	got, _, err = resolve(cb, "", legacy)
	if err != nil || got.projectErr == nil {
		t.Fatalf("worker retained a deleted project: %+v, %v", got, err)
	}
	got, _, err = resolve(cb, "", other)
	if err != nil || got.projectErr != nil || got.project.tenant != "two" {
		t.Fatalf("another tenant lost capture authority: %+v, %v", got, err)
	}
	exec(`INSERT INTO tenant_deletions(tenant_id,state,started_at,updated_at) VALUES('two','deleting','now','now')`)
	refresh(cb)
	got, _, err = resolve(cb, "", other)
	if err != nil || got.projectErr == nil {
		t.Fatalf("worker retained a project in a deleted tenant: %+v, %v", got, err)
	}
}
