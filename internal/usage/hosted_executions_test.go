package usage

import (
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/testfixtures/postgresfixture"
)

func TestSharedHostedUsageBatchRecordsOnlyNewObservations(t *testing.T) {
	t.Parallel()
	db, err := sql.Open("pgx", postgresfixture.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := t.Context()
	if _, err := db.ExecContext(ctx, RollupSchema+ExecutionSchema); err != nil {
		t.Fatal(err)
	}
	clock := time.Now
	r := NewBatchRecorder(db, "test", clock, 2)
	a, err := r.StartExecution(ctx, "tenant", "project", "sql")
	if err != nil {
		t.Fatal(err)
	}
	b, err := r.StartExecution(ctx, "tenant", "second", "profile")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.StartExecution(ctx, "tenant", "project", "catalog"); !errors.Is(err, ErrCapacity) {
		t.Fatalf("expected bounded admission, got %v", err)
	}
	if count := selectExecutionCount(t, db); count != 0 {
		t.Fatalf("%d executions persisted before observation", count)
	}
	b.ended, b.elapsed = true, 250
	if err := r.Observe(ctx); err != nil {
		t.Fatal(err)
	}
	if count := selectExecutionCount(t, db); count != 2 {
		t.Fatalf("%d executions persisted, want 2", count)
	}
	assertHostedUsage(t, db, "second", 1, 250, 0)

	// Simulate replay after an uncertain commit result while recovering one
	// interrupted execution. The count survives, and resuming clears lost.
	if _, err := db.ExecContext(ctx, `UPDATE usage_executions SET lost=1 WHERE id=$1`, a.id); err != nil {
		t.Fatal(err)
	}
	a.ended, a.elapsed = true, 2_000_000
	for range 2 {
		if err := r.observeBatch(ctx, []*Execution{a, b}); err != nil {
			t.Fatal(err)
		}
	}
	assertHostedUsage(t, db, "project", 1, 2_000_000, 0)
	assertHostedUsage(t, db, "second", 1, 250, 0)
	var lost int
	if err := db.QueryRowContext(ctx, `SELECT lost FROM usage_executions WHERE id=$1`, a.id).Scan(&lost); err != nil || lost != 0 {
		t.Fatalf("lost=%d, err=%v", lost, err)
	}
	if _, err := r.StartExecution(ctx, "tenant", "project", "catalog"); err != nil {
		t.Fatalf("observation failed to free capacity: %v", err)
	}
}

func selectExecutionCount(t *testing.T, db *sql.DB) int {
	t.Helper()
	var count int
	if err := db.QueryRowContext(t.Context(), `SELECT count(*) FROM usage_executions`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}

func assertHostedUsage(t *testing.T, db *sql.DB, project string, wantCount, wantElapsed, wantUnresolved int64) {
	t.Helper()
	var count, elapsed, unresolved int64
	err := db.QueryRowContext(t.Context(), `SELECT query_count,query_micros,unresolved_queries FROM usage_rollups WHERE project_id=$1`, project).Scan(&count, &elapsed, &unresolved)
	if err != nil || count != wantCount || elapsed != wantElapsed || unresolved != wantUnresolved {
		t.Fatalf("usage for %s = count %d elapsed %d unresolved %d, error %v", project, count, elapsed, unresolved, err)
	}
}
