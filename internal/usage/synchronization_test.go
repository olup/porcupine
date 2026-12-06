package usage

import (
	"context"
	"errors"
	"testing"
)

func TestRecorderSynchronizeRetainsUnpublishedRevisionOnFailure(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	journal := usageDB(t, JournalSchema)
	control := usageDB(t, ControlSchema)
	r := NewRecorder(journal, "source", clock)
	s := NewStore(control, false, config(), clock)
	execution, err := r.StartExecution(ctx, "t", "p", "sql")
	if err != nil {
		t.Fatal(err)
	}
	execution.Begin()
	execution.Finish()
	if _, err = control.ExecContext(ctx, `CREATE TRIGGER fail_publication BEFORE INSERT ON usage_rollups BEGIN SELECT RAISE(ABORT,'publication unavailable');END`); err != nil {
		t.Fatal(err)
	}
	if err = r.Synchronize(ctx, s); err == nil {
		t.Fatal("expected publication failure")
	}
	pending, err := r.Pending(ctx)
	if err != nil || len(pending) != 1 || pending[0].Counters.Queries != 1 || pending[0].Unresolved != 0 {
		t.Fatal(pending, err)
	}
	if _, err = control.ExecContext(ctx, `DROP TRIGGER fail_publication`); err != nil {
		t.Fatal(err)
	}
	// Retain the cancellation-aware publication lock, not only the lock
	// inside Observe.
	if err = r.flush.Lock(ctx); err != nil {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	err = r.Synchronize(canceled, s)
	r.flush.Unlock()
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err = r.Synchronize(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	pending, err = r.Pending(ctx)
	if err != nil || len(pending) != 0 {
		t.Fatal(pending, err)
	}
	var queries, revision int
	if err = control.QueryRowContext(ctx, `SELECT query_count,revision FROM usage_rollups WHERE tenant_id='t' AND project_id='p'`).Scan(&queries, &revision); err != nil || queries != 1 || revision != 2 {
		t.Fatal(queries, revision, err)
	}
}
