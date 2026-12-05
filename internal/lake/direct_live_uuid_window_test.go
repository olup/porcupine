package lake

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/event"
)

func TestSharedNativeDirectLiveUUIDWindow(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, _ := registryTestDB(t)
	if err := migrateNativeRegistry(ctx, db); err != nil {
		t.Fatal(err)
	}
	source := event.NewID()
	if _, err := db.ExecContext(ctx, `INSERT INTO pc_native_sources(source_id,fingerprint) VALUES($1,'binding')`, source); err != nil {
		t.Fatal(err)
	}
	r := &postgresNativeRegistry{db: db, source: source}
	stream := event.NewID()
	ensure := func(project string) HostedProjectScope {
		p, err := r.ensure(ctx, project)
		if err != nil {
			t.Fatal(err)
		}
		return HostedProjectScope{Key: ProjectWriteKey{SourceID: source, ProjectID: project}, CatalogID: p.CatalogID, StreamID: stream}
	}
	a, b := ensure("one"), ensure("two")
	otherStream := a
	otherStream.StreamID = event.NewID()
	window := 48 * time.Hour
	now := time.Date(2026, 12, 2, 14, 0, 0, 0, time.UTC)
	newInput := func(uuid string, at time.Time) LiveCommitInput {
		return LiveCommitInput{Event: event.Event{UUID: uuid}, AdmittedAt: at}
	}
	binary := newInput("binary\x00uuid", now.Add(-time.Hour))
	older := newInput(binary.Event.UUID, now.Add(-2*time.Hour))
	expired := newInput("expired", now.Add(-window-time.Second))
	boundary := newInput("boundary", now.Add(-window))
	otherProject := newInput(binary.Event.UUID, now)
	withTx := func(run func(*sql.Tx)) {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		run(tx)
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	store := &DuckLakeStore{}
	withTx(func(tx *sql.Tx) {
		prepared := directPreparedLive{
			member: DirectLiveMember{Batch: LiveCommitBatch{Scope: a, ID: "batch"}}, now: now, window: window,
			effective: []LiveCommitInput{binary, boundary, expired}, uuidInsertOnly: true,
		}
		if _, err := store.writeDirectLiveIndex(ctx, tx, &prepared, 17, 0); err != nil {
			t.Fatal(err)
		}
		prepared.effective, prepared.uuidInsertOnly = []LiveCommitInput{older}, false
		if _, err := store.writeDirectLiveIndex(ctx, tx, &prepared, 17, 0); err != nil {
			t.Fatal(err)
		}
		prepared.effective, prepared.duplicateFingerprint = nil, "fingerprint"
		if _, err := store.writeDirectLiveIndex(ctx, tx, &prepared, 17, 0); err != nil {
			t.Fatal(err)
		}
		prepared.member.Batch.Scope = b
		prepared.effective, prepared.duplicateFingerprint, prepared.uuidInsertOnly = []LiveCommitInput{otherProject}, "", true
		if _, err := store.writeDirectLiveIndex(ctx, tx, &prepared, 18, 0); err != nil {
			t.Fatal(err)
		}
	})
	withTx(func(tx *sql.Tx) {
		inputs := []LiveCommitInput{binary, boundary, expired}
		snapshot, known, err := loadDirectLiveUUIDsForTest(ctx, tx, a, inputs)
		if err != nil || snapshot != 17 || len(known) != 2 || !known[binary.Event.UUID].Equal(binary.AdmittedAt) || !known[boundary.Event.UUID].Equal(boundary.AdmittedAt) {
			t.Fatal("index lost the watermark, binary UUID, or exact window boundary", snapshot, known, err)
		}
		if snapshot, known, err := loadDirectLiveUUIDsForTest(ctx, tx, b, inputs); err != nil || snapshot != 18 || len(known) != 1 || !known[binary.Event.UUID].Equal(otherProject.AdmittedAt) {
			t.Fatal("index crossed projects sharing the same stream ID", snapshot, known, err)
		}
		if snapshot, known, err := loadDirectLiveUUIDsForTest(ctx, tx, otherStream, inputs); err != nil || snapshot != -1 || len(known) != 0 {
			t.Fatal("index crossed streams in the same project", snapshot, known, err)
		}
		if fingerprint, found, err := readDirectDuplicateReceipt(ctx, tx, b, "batch"); err != nil || found || fingerprint != "" {
			t.Fatal("duplicate receipt crossed projects", fingerprint, found, err)
		}
		// A UUID rejected at the boundary can be accepted by a later input in
		// the same batch, and then blocks further repeats in that batch.
		retryAt := binary.AdmittedAt.Add(window)
		batch := LiveCommitBatch{Scope: a, Inputs: []LiveCommitInput{
			newInput(binary.Event.UUID, retryAt),
			newInput(binary.Event.UUID, retryAt.Add(time.Nanosecond)),
			newInput(binary.Event.UUID, retryAt.Add(2*time.Nanosecond)),
		}}
		catalog := directCatalog{tx: tx, snapshot: directSnapshot{id: 17}, stats: &DirectLiveCycleStats{}}
		positions, _, insertOnly, err := catalog.directLiveSelections(ctx, batch, retryAt, window, directLiveUUIDWindow{snapshot: snapshot, known: known}, nil)
		if err != nil || len(positions) != 1 || positions[0] != 1 || insertOnly {
			t.Fatal("wrong selection at the exact expiry boundary", positions, insertOnly, err)
		}
	})
	later := now.Add(window)
	withTx(func(tx *sql.Tx) {
		if more, err := pruneDirectLiveUUIDs(ctx, tx, a, later, 1); err != nil || !more {
			t.Fatal("pruning did not report reaching its bound", more, err)
		}
		if _, known, err := loadDirectLiveUUIDsForTest(ctx, tx, a, []LiveCommitInput{binary, boundary}); err != nil || len(known) != 1 || !known[binary.Event.UUID].Equal(binary.AdmittedAt) {
			t.Fatal("bounded pruning removed more than the oldest row", known, err)
		}
	})
	if more, err := r.pruneHostedDirectLiveUUIDs(ctx, a, later); err != nil || more {
		t.Fatal("pruning did not finish one bounded batch", more, err)
	}
	withTx(func(tx *sql.Tx) {
		if _, known, err := loadDirectLiveUUIDsForTest(ctx, tx, a, []LiveCommitInput{binary, boundary}); err != nil || len(known) != 0 {
			t.Fatal("expired row remained in the compact index", known, err)
		}
		if _, known, err := loadDirectLiveUUIDsForTest(ctx, tx, b, []LiveCommitInput{binary}); err != nil || !known[binary.Event.UUID].Equal(otherProject.AdmittedAt) {
			t.Fatal("pruning crossed projects", known, err)
		}
		if fingerprint, found, err := readDirectDuplicateReceipt(ctx, tx, a, "batch"); err != nil || !found || fingerprint != "fingerprint" {
			t.Fatal("independent duplicate receipt did not survive pruning", fingerprint, found, err)
		}
	})
	withTx(func(tx *sql.Tx) {
		prepared := directPreparedLive{
			member: DirectLiveMember{Batch: LiveCommitBatch{Scope: a, ID: "refresh"}}, now: now, window: window,
			effective: []LiveCommitInput{binary, boundary}, uuidInsertOnly: true,
		}
		if _, err := store.writeDirectLiveIndex(ctx, tx, &prepared, 18, 0); err != nil {
			t.Fatal(err)
		}
		prepared.now, prepared.uuidInsertOnly = later, false
		refreshed := newInput(binary.Event.UUID, later)
		prepared.effective = []LiveCommitInput{refreshed}
		if _, err := store.writeDirectLiveIndex(ctx, tx, &prepared, 19, 0); err != nil {
			t.Fatal(err)
		}
		snapshot, known, err := loadDirectLiveUUIDsForTest(ctx, tx, a, []LiveCommitInput{binary, boundary})
		if err != nil || snapshot != 19 || len(known) != 1 || !known[binary.Event.UUID].Equal(refreshed.AdmittedAt) {
			t.Fatal("live pruning lost a refreshed UUID or left an expired row", snapshot, known, err)
		}
	})
}

func TestSharedNativeDirectLiveUUIDMigration(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, _ := registryTestDB(t)
	const oldVersion = 11
	for i, step := range nativeRegistrySteps[:oldVersion] {
		if _, err := db.ExecContext(ctx, step); err != nil {
			t.Fatalf("apply version %d: %v", i+1, err)
		}
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO pc_native_registry_version VALUES(1,$1)`, oldVersion); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO pc_native_sources(source_id,fingerprint) VALUES('source','binding');
INSERT INTO pc_native_projects(source_id,project_id,catalog_id) VALUES('source','one','catalog-one'),('source','two','catalog-two');
INSERT INTO pc_native_direct_live_positions(source_id,project_id,stream_id,snapshot_id,retention_ns)
VALUES('source','one','stream',17,172800000000000),('source','two','stream',18,172800000000000);
INSERT INTO pc_native_direct_live_uuids VALUES
('source','one','stream',decode('0041ff','hex'),'2026-12-02T14:00:00Z'),
('source','two','stream',decode('0041ff','hex'),'2026-12-02T15:00:00Z');
INSERT INTO pc_native_direct_live_duplicates VALUES('source','one','stream','batch','fingerprint');`); err != nil {
		t.Fatal(err)
	}
	if err := migrateNativeRegistry(ctx, db); err != nil {
		t.Fatal(err)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	const uuid = "\x00A\xff"
	inputs := []LiveCommitInput{{Event: event.Event{UUID: uuid}}}
	for i, project := range []string{"one", "two"} {
		scope := HostedProjectScope{Key: ProjectWriteKey{SourceID: "source", ProjectID: project}, StreamID: "stream"}
		snapshot, known, err := loadDirectLiveUUIDsForTest(ctx, tx, scope, inputs)
		want := time.Date(2026, 12, 2, 14+i, 0, 0, 0, time.UTC)
		if err != nil || snapshot != 17+int64(i) || len(known) != 1 || !known[uuid].Equal(want) {
			t.Fatalf("migrated project %s: snapshot=%d, UUIDs=%v, err=%v", project, snapshot, known, err)
		}
		fingerprint, found, err := readDirectDuplicateReceipt(ctx, tx, scope, "batch")
		if err != nil || found != (i == 0) || found && fingerprint != "fingerprint" {
			t.Fatalf("migrated project %s receipt: fingerprint=%q, found=%v, err=%v", project, fingerprint, found, err)
		}
	}
}

func loadDirectLiveUUIDsForTest(ctx context.Context, tx *sql.Tx, scope HostedProjectScope, inputs []LiveCommitInput) (int64, map[string]time.Time, error) {
	var snapshot sql.NullInt64
	var matches []byte
	if err := tx.QueryRowContext(ctx, `SELECT w.snapshot_id,w.matches FROM (SELECT 1) AS requested
LEFT JOIN LATERAL (`+directLiveUUIDWindowSQL+`) w ON true`, scope.Key.SourceID, scope.Key.ProjectID,
		scope.StreamID, directLiveInputUUIDs(inputs)).Scan(&snapshot, &matches); err != nil {
		return 0, nil, err
	}
	window, err := decodeDirectLiveUUIDWindow(snapshot, matches)
	return window.snapshot, window.known, err
}
