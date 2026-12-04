package lake

import (
	"context"
	"errors"
	"testing"
)

func TestDuckLakeS3SharedPostgresHostedMaintenanceGuarded(t *testing.T) {
	t.Parallel()
	ctx, a, b, scope, _ := hostedMaintenanceExperiment(t)
	_, coordinator := nativeFenceControl(t)
	owner := acquireFenceSession(t, coordinator, scope.Key)
	fence := owner.Fence(scope.StreamID)
	if err := a.AdvanceWriteFence(ctx, fence); err != nil {
		t.Fatal(err)
	}
	p := a.Projects[scope.Key.ProjectID]
	for _, marker := range []string{"one", "two", "three"} {
		if err := fenceWitnessTx(ctx, p, fence, marker, nil, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	before := maintenanceExperimentFiles(t, ctx, p)
	var retriesBefore, retriesAfter int
	if err := p.DB.QueryRowContext(ctx, `SELECT current_setting('ducklake_max_retry_count')`).Scan(&retriesBefore); err != nil {
		t.Fatal(err)
	}
	stats, err := b.MaintainHostedProject(ctx, owner)
	if err != nil || !stats.Completed || stats.FilesProcessed == 0 || stats.FilesCreated == 0 {
		t.Fatal(stats, err)
	}
	if after := maintenanceExperimentFiles(t, ctx, p); after >= before {
		t.Fatal("guarded maintenance did no work", before, after)
	}
	if err := p.DB.QueryRowContext(ctx, `SELECT current_setting('ducklake_max_retry_count')`).Scan(&retriesAfter); err != nil || retriesBefore != retriesAfter || retriesBefore == 0 {
		t.Fatal("ordinary engine retry policy changed", retriesBefore, retriesAfter, err)
	}
	if err := b.Close(); err != nil {
		t.Fatal("dedicated engine or resident lease leaked", err)
	}
	if _, err := a.SealHostedProject(ctx, fence); err != nil {
		t.Fatal(err)
	}
	if stats, err := a.MaintainHostedProject(ctx, owner); !errors.Is(err, ErrProjectWriteFenceStale) || stats.Completed {
		t.Fatal("sealed maintenance accepted", stats, err)
	}
	if stats, err := a.MaintainHostedProject(ctx, nil); !errors.Is(err, ErrProjectWriteFenceStale) || stats.Completed {
		t.Fatal("missing session accepted", stats, err)
	}
	if err := p.MaintenanceCommand(ctx, "CALL ducklake_merge_adjacent_files('lake')", &DuckLakeMaintenanceStats{}); !errors.Is(err, ErrHostedNativeGuardRequired) {
		t.Fatal("legacy hosted path opened", err)
	}
}

func TestDuckLakeS3SharedPostgresHostedMaintenanceRetriesFreshGuard(t *testing.T) {
	t.Parallel()
	ctx, a, b, scope, pause := hostedMaintenanceExperiment(t)
	_, coordinator := nativeFenceControl(t)
	owner := acquireFenceSession(t, coordinator, scope.Key)
	fence := owner.Fence(scope.StreamID)
	if err := a.AdvanceWriteFence(ctx, fence); err != nil {
		t.Fatal(err)
	}
	p := a.Projects[scope.Key.ProjectID]
	for _, marker := range []string{"one", "two", "three"} {
		if err := fenceWitnessTx(ctx, p, fence, marker, nil, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	pause.armed.Store(true)
	type outcome struct {
		stats DuckLakeMaintenanceStats
		err   error
	}
	result := make(chan outcome, 1)
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		stats, err := b.MaintainHostedProject(ctx, owner)
		result <- outcome{stats, err}
	}()
	defer func() { pause.release(); <-returned }()
	select {
	case <-pause.entered:
	case result := <-result:
		t.Fatal("maintenance returned before native PUT pause", result)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := b.Close(); err == nil {
		t.Fatal("store closed while dedicated engine was active")
	}
	if len(b.Projects) != 0 {
		t.Fatal("private maintenance opened an unused resident engine")
	}
	if err := b.DeleteProject(ctx, scope.Key.ProjectID); err == nil || err.Error() != "DuckLake project is in use" {
		t.Fatal("shared deletion did not protect private maintenance", err)
	}
	if err := b.DropSealedHostedProject(ctx, HostedProjectSeal{Scope: scope}); err == nil || err.Error() != "DuckLake project is in use" {
		t.Fatal("hosted deletion did not protect private maintenance", err)
	}
	// Another native commit with this still-valid acquisition occupies snapshot+1.
	// Maintenance must retry the whole guarded transaction, without a new epoch.
	if err := fenceWitnessTx(ctx, p, fence, "intervening", nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	pause.release()
	select {
	case result := <-result:
		if result.err != nil || !result.stats.Completed {
			t.Fatal("valid owner did not retry fresh snapshot", result)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	var count int
	if err := p.DB.QueryRowContext(ctx, `SELECT count(*) FROM lake.heads`).Scan(&count); err != nil || count != 4 {
		t.Fatal("retry lost native rows", count, err)
	}
	if err := b.Close(); err != nil {
		t.Fatal("maintenance leaked engine/lease", err)
	}
}

func TestDuckLakeS3SharedPostgresHostedMaintenanceFencesStaleCommit(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx, a, b, scope, pause := hostedMaintenanceExperiment(t)
	control, coordinator := nativeFenceControl(t)
	owner := acquireFenceSession(t, coordinator, scope.Key)
	fence := owner.Fence(scope.StreamID)
	if err := a.AdvanceWriteFence(ctx, fence); err != nil {
		t.Fatal(err)
	}
	p := a.Projects[scope.Key.ProjectID]
	for _, marker := range []string{"one", "two"} {
		if err := fenceWitnessTx(ctx, p, fence, marker, nil, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	worker, err := b.openProjectEngine(ctx, scope.Key.ProjectID, nil, true, true)
	if err != nil {
		t.Fatal(err)
	}
	defer worker.DB.Close()
	pause.armed.Store(true)
	returned := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		// Keep the native CALL alive after physical coordinator loss so the
		// stale commit reaches the PostgreSQL fence.
		var stats DuckLakeMaintenanceStats
		returned <- worker.hostedMaintenanceAttempt(ctx, fence,
			"CALL ducklake_merge_adjacent_files('lake','heads',max_compacted_files=>1)", false, &stats)
	}()
	defer func() { pause.release(); <-done }()
	select {
	case <-pause.entered:
	case err := <-returned:
		t.Fatal("compaction never reached the paused output PUT", err)
	case <-ctx.Done():
		t.Fatal(context.Cause(ctx))
	}
	paths := maintenanceExperimentPaths(t, ctx, p)
	terminateFenceSession(t, control, owner)
	successor := acquireFenceSession(t, coordinator, scope.Key)
	next := successor.Fence(scope.StreamID)
	if err := a.AdvanceWriteFence(ctx, next); err != nil {
		t.Fatal(err)
	}
	if _, err := a.SealHostedProject(ctx, next); err != nil {
		t.Fatal(err)
	}
	pause.release()
	select {
	case err := <-returned:
		if !errors.Is(err, errHostedReadViewChanged) {
			t.Fatal("stale compaction did not return a PostgreSQL guard conflict", err)
		}
	case <-ctx.Done():
		t.Fatal(context.Cause(ctx))
	}
	if maintenanceExperimentPaths(t, ctx, p) != paths {
		t.Fatal("stale compaction changed committed files")
	}
}

// A live flush of a busy project writes one event file of 1-2 MB per table.
// Those files must stay eligible, or every flush adds a permanent file.
func TestDuckLakeS3SharedPostgresHostedMaintenanceMergesFlushSizedFiles(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx, a, b, scope, _ := hostedMaintenanceExperiment(t)
	_, coordinator := nativeFenceControl(t)
	owner := acquireFenceSession(t, coordinator, scope.Key)
	fence := owner.Fence(scope.StreamID)
	if err := a.AdvanceWriteFence(ctx, fence); err != nil {
		t.Fatal(err)
	}
	p := a.Projects[scope.Key.ProjectID]
	const files, rows = 3, 30000
	for i := range files {
		tx, err := p.DB.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := stageFenceWitness(ctx, tx, p, fence); err != nil {
			t.Fatal(err)
		}
		// Hashes do not compress, so each file lands between 1 MiB and the filter.
		if _, err := tx.ExecContext(ctx, `INSERT INTO lake.heads SELECT md5(?||range::VARCHAR)||md5(range::VARCHAR||?),range,0,false,'2026-11-17T00:00:00Z' FROM range(?)`, i, i, rows); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	var before, smallest, largest int64
	if err := p.DB.QueryRowContext(ctx, `SELECT count(*),min(data_file_size_bytes),max(data_file_size_bytes) FROM ducklake_list_files('lake','heads')`).Scan(&before, &smallest, &largest); err != nil {
		t.Fatal(err)
	}
	if before < files || smallest <= 1<<20 || largest >= 4<<20 {
		t.Fatal("fixture files are not flush-sized", before, smallest, largest)
	}
	stats, err := b.MaintainHostedProject(ctx, owner)
	if err != nil || !stats.Completed || stats.FilesProcessed < files {
		t.Fatal(stats, err)
	}
	if after := maintenanceExperimentFiles(t, ctx, p); after > int(before)-files+1 {
		t.Fatal("flush-sized files were not merged", before, after)
	}
	var count int
	if err := p.DB.QueryRowContext(ctx, `SELECT count(*) FROM lake.heads WHERE revision=0 AND NOT is_deleted`).Scan(&count); err != nil || count != files*rows {
		t.Fatal("compaction changed logical rows", count, err)
	}
}
