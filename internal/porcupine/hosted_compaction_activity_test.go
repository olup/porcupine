package porcupine

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	lakeapi "github.com/olup/porcupine/internal/lake"
)

func TestDuckLakeS3SharedPostgresCompactionActivityUsesOneStatement(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	dsn := sharedPostgresDSN(t)
	s, host, _ := hostedCleanupWorker(t, hostedJourneyConfig(t, dsn, nativeS3Fixture(t)))
	removed, _ := sharedJourneyProject(t, host.URL, defaultTenantID, "compaction fenced")
	kept, _ := sharedJourneyProject(t, host.URL, defaultTenantID, "compaction active")
	wireDSN, wire := recordHostedPostgresWire(t, dsn)
	db, err := openSharedControl(ctx, SharedConfig{DatabaseURL: wireDSN})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	f := &hostedLiveFlusher{publisher: &hostedEffectPublisher{control: db}}
	key := lakeapi.ProjectWriteKey{SourceID: s.hosted.native.Config.SharedSourceID, ProjectID: kept}
	wire.take()
	if err := f.beginNativeActivity(ctx, key, "active"); err != nil {
		t.Fatal(err)
	}
	trace := wire.take()
	registered := slices.ContainsFunc(trace.exchanges, func(exchange hostedPostgresWireExchange) bool {
		return strings.Contains(exchange.query, "register_hosted_direct_activity")
	})
	if trace.statements != 1 || !registered {
		t.Fatalf("activity registration used %d statements: %v", trace.statements, trace.exchanges)
	}

	blocker, err := s.control.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer blocker.Rollback()
	var pid int
	if err := blocker.QueryRowContext(ctx, `SELECT pg_backend_pid() FROM projects WHERE id=$1 FOR UPDATE`, removed).Scan(&pid); err != nil {
		t.Fatal(err)
	}
	if _, err := blocker.ExecContext(ctx, `INSERT INTO project_deletions(project_id,tenant_id,completed) VALUES($1,$2,0)`, removed, defaultTenantID); err != nil {
		t.Fatal(err)
	}
	key.ProjectID = removed
	waiter := make(chan error, 1)
	go func() { waiter <- f.beginNativeActivity(ctx, key, "fenced") }()
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for {
		var waiting bool
		if err := s.control.QueryRowContext(ctx, `SELECT EXISTS(
SELECT 1 FROM pg_locks WHERE NOT granted AND $1=ANY(pg_blocking_pids(pid)))`, pid).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting {
			break
		}
		select {
		case err := <-waiter:
			t.Fatalf("registration returned while deletion owned the project lock: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-tick.C:
		}
	}
	if err := blocker.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-waiter; !errors.Is(err, errHostedProjectFenced) {
		t.Fatalf("registration missed the deletion fence: %v", err)
	}
	var active, fenced int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FILTER (WHERE project_id=$1),count(*) FILTER (WHERE project_id=$2)
FROM hosted_project_activity WHERE activity_id IN ('active','fenced')`, kept, removed).Scan(&active, &fenced); err != nil || active != 1 || fenced != 0 {
		t.Fatalf("activity tickets active=%d fenced=%d: %v", active, fenced, err)
	}
}
