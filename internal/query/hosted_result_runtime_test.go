package query

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/lake"
	"github.com/olup/porcupine/internal/usage"
)

func TestHostedResultSignature(t *testing.T) {
	t.Parallel()
	authority := hostedAuthority{project: "a", tenant: "tenant", incarnation: "worker", scope: "credential"}
	limits := InteractiveQueryConfig{MaxConcurrent: 2, TimeoutMS: 5000, MaxRows: 1000, MaxResultBytes: 1024}
	query := "SELECT '$literal  value', $one, $two FROM events"
	params := map[string]string{"one": "1", "two": "2"}
	from := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	to := from.Add(time.Hour)
	span := &lake.QueryTimeRange{From: from, To: to}
	signature, ok := resultSignature(authority, limits, query, params, span)
	if !ok {
		t.Fatal("valid signature rejected")
	}
	sameZone := time.FixedZone("other", 3600)
	same, ok := resultSignature(authority, limits, " \t"+query+"\n", map[string]string{"two": "2", "one": "1"}, &lake.QueryTimeRange{From: from.In(sameZone), To: to.In(sameZone)})
	if !ok || signature != same {
		t.Fatal("equivalent request did not share a key")
	}
	otherTenant, otherIncarnation, otherScope := authority, authority, authority
	otherTenant.tenant = "another"
	otherIncarnation.incarnation = "another"
	otherScope.scope = "another"
	otherLimits := limits
	otherLimits.MaxRows--
	for _, tc := range []struct {
		name      string
		authority hostedAuthority
		limits    InteractiveQueryConfig
		sql       string
		params    map[string]string
		span      *lake.QueryTimeRange
	}{
		{"tenant", otherTenant, limits, query, params, span},
		{"incarnation", otherIncarnation, limits, query, params, span},
		{"credential", otherScope, limits, query, params, span},
		{"limits", authority, otherLimits, query, params, span},
		{"literal", authority, limits, strings.ReplaceAll(query, "literal  value", "literal value"), params, span},
		{"binding", authority, limits, query, map[string]string{"one": "2", "two": "1"}, span},
		{"window", authority, limits, query, params, &lake.QueryTimeRange{From: from, To: to.Add(time.Second)}},
		{"unbounded", authority, limits, query, params, nil},
	} {
		if other, ok := resultSignature(tc.authority, tc.limits, tc.sql, tc.params, tc.span); !ok || other == signature {
			t.Errorf("%s was not a distinct signature", tc.name)
		}
	}
	nilParams, _ := resultSignature(authority, limits, "SELECT 1", nil, nil)
	emptyParams, _ := resultSignature(authority, limits, "SELECT 1", map[string]string{}, nil)
	if nilParams != emptyParams {
		t.Error("empty and omitted parameters should share a key")
	}
	for _, invalid := range []string{query + "\x00", query + "\xff", query + strings.Repeat(" ", lake.MaxSQLBytes)} {
		if _, ok := resultSignature(authority, limits, invalid, params, span); ok {
			t.Error("invalid statement shares an eligible key")
		}
	}
}

func TestNativeExecutionWithoutExtraUsageRetainsReservation(t *testing.T) {
	t.Parallel()
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "control.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	_, err = db.ExecContext(t.Context(), `
CREATE TABLE tenants (id TEXT, hot_query_max_concurrent INT, hot_query_timeout_ms INT, hot_query_max_rows INT, hot_query_max_result_bytes INT);
CREATE TABLE projects (id TEXT, tenant_id TEXT);
CREATE TABLE project_deletions (project_id TEXT);
INSERT INTO tenants VALUES ('tenant', 2, 60000, 1000, 1048576);
INSERT INTO projects VALUES ('project', 'tenant');`)
	if err != nil {
		t.Fatal(err)
	}
	limits, err := Normalize(&InteractiveQueryConfig{TimeoutMS: 60000})
	if err != nil {
		t.Fatal(err)
	}
	r := New(limits, time.Now, nil)
	r.Bind(db, "", 0)
	// The only available usage record belongs to the admitted request.
	r.recorder = usage.NewBatchRecorder(nil, "test", time.Now, 1)
	execution, err := r.recorder.StartExecution(t.Context(), "tenant", "project", "sql")
	if err != nil {
		t.Fatal(err)
	}
	execution.Begin()
	defer execution.Finish()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	entered, interrupted, returned := make(chan struct{}), make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(returned) })
	t.Cleanup(release)
	done := make(chan error, 1)
	go func() {
		_, err := r.runExecution(ctx, "project", opSQL, false, func(native context.Context, _ InteractiveQueryConfig) error {
			close(entered)
			<-native.Done()
			close(interrupted)
			<-returned
			return nil
		})
		done <- err
	}()
	select {
	case <-entered:
	case err := <-done:
		t.Fatalf("shared read refused despite usage already admitted: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("shared read did not enter backend")
	}
	cancel()
	select {
	case <-interrupted:
	case <-time.After(3 * time.Second):
		t.Fatal("native execution did not cancel")
	}
	if r.UsedSlots() != 1 {
		t.Fatal("native reservation released before backend return")
	}
	release()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("canceled backend returned success")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("native execution failed to return")
	}
	if r.UsedSlots() != 0 {
		t.Fatal("native reservation not released")
	}
}

func TestCheckSharedAuthorityRefusesRevocationAndDraining(t *testing.T) {
	t.Parallel()
	r := New(InteractiveQueryConfig{MaxConcurrent: 2, MaxRows: 1000, MaxResultBytes: 1024, TimeoutMS: 5000}, time.Now, nil)
	revoked := errors.New("revoked")
	var denied bool
	authority := hostedAuthority{project: "a", check: func(context.Context) (InteractiveQueryConfig, error) {
		if denied {
			return InteractiveQueryConfig{}, revoked
		}
		return InteractiveQueryConfig{MaxConcurrent: 3, MaxRows: 20, MaxResultBytes: 512, TimeoutMS: 1000}, nil
	}}
	if effective, err := r.checkSharedAuthority(t.Context(), authority); err != nil || effective.MaxConcurrent != 2 || effective.MaxRows != 20 {
		t.Fatalf("effective policy = %+v, %v", effective, err)
	}
	denied = true
	if _, err := r.checkSharedAuthority(t.Context(), authority); !errors.Is(err, revoked) {
		t.Fatalf("revocation was not enforced: %v", err)
	}
	r.keeper.draining = true
	denied = false
	if _, err := r.checkSharedAuthority(t.Context(), authority); err == nil {
		t.Fatal("draining worker accepted shared read")
	}
}
