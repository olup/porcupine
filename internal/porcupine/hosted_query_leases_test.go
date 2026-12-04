package porcupine

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/lake"
	"github.com/olup/porcupine/internal/query"
)

func configureTestQueryLeases(t *testing.T, services ...*Service) {
	t.Helper()
	var inc *hostedIncarnation
	for _, s := range services {
		if err := s.queries.UseHostedActivity(inc.registerTx, finishHostedProjectActivity, func(context.Context, string) bool { return true }); err != nil {
			t.Fatal(err)
		}
		s.queries.UseHostedAdmission()
		t.Cleanup(func() {
			s.queries.Drain()
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			if err := s.queries.ObserveHostedUsage(ctx); err != nil {
				t.Error(err)
			}
		})
	}
}

func testQueryLeaseAuthority(ctx context.Context, project, tenant string, concurrency int) context.Context {
	limits := query.InteractiveQueryConfig{MaxConcurrent: concurrency, TimeoutMS: 5000, MaxRows: 1000, MaxResultBytes: 1048576}
	return query.WithHostedAuthority(ctx, project, tenant, "", limits, func(context.Context) (query.InteractiveQueryConfig, error) {
		return limits, nil
	})
}

func runLeasedQuery(ctx context.Context, service *Service, project string) error {
	_, _, err := service.queries.SQL(ctx, queryReadHook{read: func(context.Context, lake.QueryExecutionLimits) error { return nil }}, project, "", nil, nil)
	return err
}

func TestSharedHostedQueryLeasesReuseTenantSlotAndProjectFence(t *testing.T) {
	t.Parallel()
	_, a, b := sharedQueryTestFixture(t)
	configureTestQueryLeases(t, a, b)
	ctx := t.Context()
	projectA := testQueryLeaseAuthority(ctx, "a", "one", 1)
	projectB := testQueryLeaseAuthority(ctx, "b", "one", 1)
	projectC := testQueryLeaseAuthority(ctx, "c", "two", 1)
	if err := runLeasedQuery(projectA, a, "a"); err != nil {
		t.Fatal(err)
	}
	lock, err := b.control.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback()
	if _, err := lock.ExecContext(ctx, `LOCK TABLE shared_query_permits, hosted_project_activity, usage_executions IN ACCESS EXCLUSIVE MODE`); err != nil {
		t.Fatal(err)
	}
	bounded, cancel := context.WithTimeout(projectA, time.Second)
	defer cancel()
	if err := runLeasedQuery(bounded, a, "a"); err != nil {
		t.Fatalf("cached query waited for PostgreSQL: %v", err)
	}
	if err := lock.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err := runLeasedQuery(projectB, a, "b"); err != nil {
		t.Fatalf("failed to reuse tenant slot across projects: %v", err)
	}
	if err := runLeasedQuery(projectB, b, "b"); queryStatus(err) != http.StatusTooManyRequests {
		t.Fatalf("second worker bypassed tenant budget: %v", err)
	}
	if err := runLeasedQuery(projectC, b, "c"); err != nil {
		t.Fatalf("another tenant was blocked: %v", err)
	}
	var slots, tickets, usageBefore int
	err = a.control.QueryRowContext(ctx, `SELECT
		(SELECT count(*) FROM shared_query_permits WHERE tenant_id='one' AND project_id IS NULL),
		(SELECT count(*) FROM hosted_project_activity WHERE project_id IN ('a','b')),
		(SELECT count(*) FROM usage_executions)`).Scan(&slots, &tickets, &usageBefore)
	if err != nil || slots != 1 || tickets != 2 || usageBefore != 0 {
		t.Fatalf("tenant slots=%d project tickets=%d usage before publication=%d error=%v", slots, tickets, usageBefore, err)
	}
	if err := a.queries.ObserveHostedUsage(ctx); err != nil {
		t.Fatal(err)
	}
	var queries int
	if err := a.control.QueryRowContext(ctx, `SELECT sum(query_count) FROM usage_rollups WHERE tenant_id='one'`).Scan(&queries); err != nil || queries != 3 {
		t.Fatalf("published %d queries, want 3, error %v", queries, err)
	}
	a.queries.Drain()
	if err := a.queries.ObserveHostedUsage(ctx); err != nil {
		t.Fatal(err)
	}
	err = a.control.QueryRowContext(ctx, `SELECT
		(SELECT count(*) FROM shared_query_permits WHERE tenant_id='one'),
		(SELECT count(*) FROM hosted_project_activity WHERE project_id IN ('a','b'))`).Scan(&slots, &tickets)
	if err != nil || slots != 0 || tickets != 0 {
		t.Fatalf("after drain, tenant slots=%d project tickets=%d error=%v", slots, tickets, err)
	}
}

func TestSharedHostedQueryAdmissionRollsBackOnExpiredIncarnation(t *testing.T) {
	t.Parallel()
	_, a, b := sharedQueryTestFixture(t)
	configureTestQueryLeases(t, a, b)
	ctx := t.Context()
	if _, err := a.control.ExecContext(ctx, `INSERT INTO hosted_worker_incarnations(incarnation_id,expires_at,reclaim_after)
VALUES('expired',clock_timestamp()-interval '1 second',clock_timestamp()+interval '1 minute')`); err != nil {
		t.Fatal(err)
	}
	limits := query.InteractiveQueryConfig{MaxConcurrent: 1, TimeoutMS: 5000, MaxRows: 1000, MaxResultBytes: 1048576}
	stale := query.WithHostedAuthority(ctx, "a", "one", "expired", limits, func(context.Context) (query.InteractiveQueryConfig, error) {
		return limits, nil
	})
	if err := runLeasedQuery(stale, a, "a"); queryStatus(err) != http.StatusServiceUnavailable {
		t.Fatalf("expired worker dispatched a query: %v", err)
	}
	var slots, tickets int
	err := a.control.QueryRowContext(ctx, `SELECT
		(SELECT count(*) FROM shared_query_permits WHERE tenant_id='one'),
		(SELECT count(*) FROM hosted_project_activity WHERE project_id='a')`).Scan(&slots, &tickets)
	if err != nil || slots != 0 || tickets != 0 {
		t.Fatalf("after failed admission, tenant slots=%d project tickets=%d error=%v", slots, tickets, err)
	}
	if err := runLeasedQuery(testQueryLeaseAuthority(ctx, "b", "one", 1), b, "b"); err != nil {
		t.Fatalf("another worker could not take the tenant slot: %v", err)
	}
}

func TestSharedHostedQueryLeasesRejectOldTenantBudget(t *testing.T) {
	t.Parallel()
	_, a, b := sharedQueryTestFixture(t)
	configureTestQueryLeases(t, a, b)
	ctx := t.Context()
	if _, err := a.control.ExecContext(ctx, `UPDATE tenants SET hot_query_max_concurrent=2 WHERE id='one'`); err != nil {
		t.Fatal(err)
	}
	oldA := testQueryLeaseAuthority(ctx, "a", "one", 2)
	oldB := testQueryLeaseAuthority(ctx, "b", "one", 2)
	_, _, releaseA, err := a.holdQuery(oldA, "a")
	if err != nil {
		t.Fatal(err)
	}
	defer releaseA()
	_, _, releaseB, err := b.holdQuery(oldB, "b")
	if err != nil {
		t.Fatal(err)
	}
	defer releaseB()
	if err := releaseA(); err != nil {
		t.Fatal(err)
	}
	if err := releaseB(); err != nil {
		t.Fatal(err)
	}
	if _, err := a.control.ExecContext(ctx, `UPDATE tenants SET hot_query_max_concurrent=1 WHERE id='one'`); err != nil {
		t.Fatal(err)
	}
	newA := testQueryLeaseAuthority(ctx, "a", "one", 1)
	newB := testQueryLeaseAuthority(ctx, "b", "one", 1)
	if err := runLeasedQuery(newA, a, "a"); queryStatus(err) != http.StatusTooManyRequests {
		t.Fatalf("old idle lease bypassed lowered budget: %v", err)
	}
	if err := runLeasedQuery(newB, b, "b"); err != nil {
		t.Fatalf("failed to grant a slot under the reduced budget: %v", err)
	}
	var slots int
	if err := a.control.QueryRowContext(ctx, `SELECT count(*) FROM shared_query_permits WHERE tenant_id='one'`).Scan(&slots); err != nil || slots != 1 {
		t.Fatalf("after lowering, slots=%d err=%v", slots, err)
	}
}

func TestSharedHostedQueryLeasesKeepProjectFenceThroughCanceledRead(t *testing.T) {
	t.Parallel()
	_, a, b := sharedQueryTestFixture(t)
	configureTestQueryLeases(t, a, b)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	projectA := testQueryLeaseAuthority(ctx, "a", "one", 1)
	native, _, release, err := a.holdQuery(projectA, "a")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	cancel()
	<-native.Done()
	if _, err := b.control.ExecContext(t.Context(), `INSERT INTO project_deletions(project_id,tenant_id,completed) VALUES('a','one',0)`); err != nil {
		t.Fatal(err)
	}
	assertTicket := func(want bool) {
		t.Helper()
		var exists bool
		if err := b.control.QueryRowContext(t.Context(), `SELECT EXISTS(SELECT 1 FROM hosted_project_activity WHERE project_id='a')`).Scan(&exists); err != nil || exists != want {
			t.Fatalf("canceled read's project ticket present=%v, want %v, error %v", exists, want, err)
		}
	}
	assertTicket(true)
	projectC := testQueryLeaseAuthority(t.Context(), "c", "two", 1)
	if err := runLeasedQuery(projectC, b, "c"); err != nil {
		t.Fatalf("an unrelated project was blocked by the old reader: %v", err)
	}
	if err := release(); err == nil {
		t.Fatal("canceled backend returned success")
	}
	assertTicket(false)
	if err := runLeasedQuery(testQueryLeaseAuthority(t.Context(), "a", "one", 1), b, "a"); queryStatus(err) != http.StatusNotFound {
		t.Fatalf("cold lease bypassed committed deletion fence: %v", err)
	}
}

func TestSharedHostedQueryLeasesRecheckLimitsBeforeDispatch(t *testing.T) {
	t.Parallel()
	_, a, _ := sharedQueryTestFixture(t)
	configureTestQueryLeases(t, a)
	ctx := t.Context()
	if err := runLeasedQuery(testQueryLeaseAuthority(ctx, "a", "one", 1), a, "a"); err != nil {
		t.Fatal(err)
	}
	limits := query.InteractiveQueryConfig{MaxConcurrent: 1, TimeoutMS: 5000, MaxRows: 1000, MaxResultBytes: 1048576}
	checks := 0
	changed := query.WithHostedAuthority(ctx, "a", "one", "", limits, func(context.Context) (query.InteractiveQueryConfig, error) {
		checks++
		if checks == 2 {
			limits.MaxRows = 10
		}
		return limits, nil
	})
	_, _, err := a.queries.SQL(changed, queryReadHook{read: func(context.Context, lake.QueryExecutionLimits) error {
		t.Error("query entered native code with stale row limits")
		return nil
	}}, "a", "", nil, nil)
	if queryStatus(err) != http.StatusServiceUnavailable || checks != 2 || a.queries.UsedSlots() != 0 {
		t.Fatalf("changed authority checks=%d slots=%d err=%v", checks, a.queries.UsedSlots(), err)
	}
}
