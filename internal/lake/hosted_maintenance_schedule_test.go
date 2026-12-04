package lake

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/event"
)

func TestSharedNativeRegistryHostedMaintenanceWake(t *testing.T) {
	t.Parallel()
	db, dsn := registryTestDB(t)
	ctx, stop := context.WithTimeout(t.Context(), 15*time.Second)
	defer stop()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	check(migrateNativeRegistry(ctx, db))
	source := event.NewID()
	const project = "project"
	_, err := db.ExecContext(ctx, `INSERT INTO pc_native_sources(source_id,fingerprint) VALUES($1,'binding')`, source)
	check(err)
	r := &postgresNativeRegistry{db: db, source: source, fingerprint: "binding"}
	s := &DuckLakeStore{Config: DuckLakeConfig{PostgresURL: dsn}, registry: r}
	checkDeadlines := func(wantCompaction, wantCleanup time.Time) {
		t.Helper()
		compaction, cleanup, err := s.HostedMaintenanceDeadlines(ctx)
		if err != nil || !compaction.Equal(wantCompaction) || !cleanup.Equal(wantCleanup) {
			t.Fatalf("deadlines (%s, %s), want (%s, %s), error %v", compaction, cleanup, wantCompaction, wantCleanup, err)
		}
	}
	wake := make(chan struct{}, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.WatchHostedMaintenance(ctx, wake)
	}()
	defer func() {
		stop()
		<-done
	}()
	awaitWake := func() {
		t.Helper()
		select {
		case <-wake:
		case <-ctx.Done():
			t.Fatal("maintenance did not wake", ctx.Err())
		}
	}
	awaitWake()
	checkDeadlines(time.Time{}, time.Time{})
	_, err = r.ensure(ctx, project)
	check(err)
	check(r.markReady(ctx, project))
	awaitWake()
	epoch := time.UnixMilli(0)
	checkDeadlines(epoch, epoch)

	at := time.Now().Truncate(time.Millisecond)
	expiry := at.Add(hostedCompactionClaimTTL)
	_, claims, err := r.claimHostedCompactionGroup(ctx, at)
	check(err)
	if len(claims) != 1 || claims[0].ProjectID != project {
		t.Fatal("expected a claim for the ready project", claims)
	}
	checkDeadlines(expiry, epoch)
	cleanup, err := r.claimDue(ctx, hostedCleanupSchedule, at, expiry)
	check(err)
	checkDeadlines(expiry, expiry)
	later := at.Add(time.Hour)
	check(r.finishHostedCompactionGroup(ctx, claims[0].ID, at, []hostedCompactionScheduleResult{
		{Project: project, State: "ok", Next: later.UnixMilli(), Sweep: later.UnixMilli()},
	}))
	check(r.finishHostedCleanup(ctx, cleanup, "ok", "", at, later, HostedCleanupStats{}))
	checkDeadlines(later, later)

	// A peer's writes use the same durable scheduling function as live and
	// import bookkeeping. A rolled-back commit must leave the deadline alone.
	note := `SELECT pc_native_note_compaction($1,$2,10000000)`
	tx, err := db.BeginTx(ctx, nil)
	check(err)
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, note, source, project)
	check(err)
	check(tx.Rollback())
	checkDeadlines(later, later)
	_, err = db.ExecContext(ctx, note, source, project)
	check(err)
	awaitWake()
	earlier, cleanupAt, err := s.HostedMaintenanceDeadlines(ctx)
	check(err)
	if !earlier.Before(later) || earlier.Before(at) || !cleanupAt.Equal(later) {
		t.Fatalf("peer work did not advance only compaction: %s %s", earlier, cleanupAt)
	}
	s.Config.DisableCleanup = true
	checkDeadlines(earlier, time.Time{})
	r.fingerprint = "different binding"
	if _, _, err := s.HostedMaintenanceDeadlines(ctx); err == nil || errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("changed source binding appeared idle", err)
	}
}
