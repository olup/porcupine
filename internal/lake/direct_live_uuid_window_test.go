package lake

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/event"
)

func TestSharedNativeDirectLiveUUIDPrunePlan(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, _ := registryTestDB(t)
	if err := migrateNativeRegistry(ctx, db); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 2, 14, 0, 0, 0, time.UTC)
	window := 48 * time.Hour
	cutoff := now.Add(-window)
	scope := HostedProjectScope{Key: ProjectWriteKey{SourceID: "source", ProjectID: "one"}, CatalogID: "catalog-one", StreamID: "stream"}
	if _, err := db.ExecContext(ctx, `INSERT INTO pc_native_sources(source_id,fingerprint) VALUES('source','binding');
INSERT INTO pc_native_projects(source_id,project_id,catalog_id) VALUES('source','one','catalog-one'),('source','two','catalog-two');
INSERT INTO pc_native_direct_live_positions(source_id,project_id,stream_id,snapshot_id,retention_ns)
VALUES('source','one','stream',17,172800000000000),('source','two','stream',17,172800000000000)`); err != nil {
		t.Fatal(err)
	}
	// Neither a large same-scope live window nor expired rows in peer scopes
	// should cause the outer DELETE or the candidate lookup to scan the catalog.
	if _, err := db.ExecContext(ctx, `INSERT INTO pc_native_direct_live_uuids(scope_id,uuid_key,admitted_at)
SELECT scope_id,pc_native_live_uuid_key(convert_to(g::text,'UTF8')),
 CASE WHEN project_id='one' THEN $1::timestamptz ELSE $2::timestamptz END
FROM pc_native_direct_live_positions CROSS JOIN generate_series(1,20000) g`, now, cutoff.Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	maintenanceArgs := []any{scope.Key.SourceID, scope.Key.ProjectID, scope.StreamID, now, now.Nanosecond(), 1}
	run := func(query string, args []any, pruned, remainingExpired, refreshed int) {
		t.Helper()
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		var raw []byte
		if err := tx.QueryRowContext(ctx, "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "+query, directCatalogArgs(args)...).Scan(&raw); err != nil {
			t.Fatal(err)
		}
		assertBoundedUUIDPrunePlan(t, raw, pruned)
		var expired, recent, peer int
		if err := tx.QueryRowContext(ctx, `SELECT
 (SELECT count(*) FROM pc_native_direct_live_uuids u JOIN pc_native_direct_live_positions p USING(scope_id)
  WHERE project_id='one' AND admitted_at<$1),
 (SELECT count(*) FROM pc_native_direct_live_uuids u JOIN pc_native_direct_live_positions p USING(scope_id)
  WHERE project_id='one' AND uuid_key=pc_native_live_uuid_key(convert_to('refresh','UTF8')) AND admitted_at=$2),
 (SELECT count(*) FROM pc_native_direct_live_uuids u JOIN pc_native_direct_live_positions p USING(scope_id)
  WHERE project_id='two' AND admitted_at<$1)`, cutoff, now).Scan(&expired, &recent, &peer); err != nil {
			t.Fatal(err)
		}
		if expired != remainingExpired || recent != refreshed || peer != 20000 {
			t.Fatalf("prune changed wrong rows: expired=%d, refreshed=%d, peer=%d", expired, recent, peer)
		}
	}
	prepared := directPreparedLive{
		member: DirectLiveMember{Batch: LiveCommitBatch{Scope: scope}}, now: now, window: window,
		effective: []LiveCommitInput{{Event: event.Event{UUID: "refresh"}, AdmittedAt: now}},
	}
	live := func(pruned, remainingExpired int) {
		t.Helper()
		mutation := directLiveMutationSQL(&prepared, 18, nil)
		run("WITH "+mutation.ctes+" SELECT "+mutation.result, mutation.args, pruned, remainingExpired, 1)
	}
	if _, err := db.ExecContext(ctx, `ANALYZE pc_native_direct_live_uuids`); err != nil {
		t.Fatal(err)
	}
	run(pruneDirectLiveUUIDsSQL, maintenanceArgs, 0, 0, 0)
	live(0, 0)

	// When the selected scope also has a substantial expiry backlog, work
	// must stay bounded and the live statement must not delete its refreshed UUID.
	const expired = 4097
	if _, err := db.ExecContext(ctx, `INSERT INTO pc_native_direct_live_uuids(scope_id,uuid_key,admitted_at)
SELECT scope_id,pc_native_live_uuid_key(convert_to('expired-'||g,'UTF8')),$1::timestamptz
FROM pc_native_direct_live_positions CROSS JOIN generate_series(1,4096) g WHERE project_id='one'
UNION ALL SELECT scope_id,pc_native_live_uuid_key(convert_to('refresh','UTF8')),$2::timestamptz
FROM pc_native_direct_live_positions WHERE project_id='one'`, cutoff.Add(-time.Hour), cutoff.Add(-2*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `ANALYZE pc_native_direct_live_uuids`); err != nil {
		t.Fatal(err)
	}
	run(pruneDirectLiveUUIDsSQL, maintenanceArgs, 1, expired-1, 0)
	live(directLiveUUIDPruneLimit, expired-directLiveUUIDPruneLimit-1)
	for i := 0; i < 600; i++ {
		prepared.effective = append(prepared.effective, LiveCommitInput{Event: event.Event{UUID: fmt.Sprintf("new-%d", i)}, AdmittedAt: now})
	}
	limit := 2 * len(prepared.effective)
	live(limit, expired-limit-1)
}

func assertBoundedUUIDPrunePlan(t *testing.T, raw []byte, pruned int) {
	t.Helper()
	type node struct {
		Kind     string  `json:"Node Type"`
		Relation string  `json:"Relation Name"`
		Alias    string  `json:"Alias"`
		Index    string  `json:"Index Name"`
		Rows     float64 `json:"Actual Rows"`
		Loops    int     `json:"Actual Loops"`
		Hit      int     `json:"Shared Hit Blocks"`
		Read     int     `json:"Shared Read Blocks"`
		Plans    []node
	}
	var explained []struct{ Plan node }
	if err := json.Unmarshal(raw, &explained); err != nil || len(explained) != 1 {
		t.Fatalf("invalid EXPLAIN output: %v\n%s", err, raw)
	}
	targets, candidates := 0, 0
	var visit func(node)
	visit = func(n node) {
		if n.Relation == "pc_native_direct_live_uuids" {
			switch n.Alias {
			case "u":
				// ModifyTable also names the target; inspect its scan child.
				if n.Kind != "ModifyTable" {
					targets++
					if n.Kind != "Tid Scan" || n.Loops != 1 || n.Rows != float64(pruned) || n.Hit+n.Read > 8*pruned+128 {
						t.Fatalf("UUID delete target was not a bounded TID scan:\n%s", raw)
					}
				}
			case "pc_native_direct_live_uuids":
				if n.Kind != "ModifyTable" {
					candidates++
					if n.Kind != "Index Scan" || n.Index != "pc_native_direct_live_uuids_age" || n.Loops != 1 ||
						n.Rows != float64(pruned) || n.Hit+n.Read > 4*pruned+64 {
						t.Fatalf("UUID candidate selection was not one bounded age-index scan:\n%s", raw)
					}
				}
			}
		}
		for _, child := range n.Plans {
			visit(child)
		}
	}
	visit(explained[0].Plan)
	if targets != 1 || candidates != 1 {
		t.Fatalf("expected one target and one candidate scan, got %d and %d:\n%s", targets, candidates, raw)
	}
}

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

func TestSharedNativeDirectLiveUUIDKeyUpgrade(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, _ := registryTestDB(t)
	// Apply the immediate predecessor of the compact-key migration.
	version := len(nativeRegistrySteps) - 1
	for _, step := range nativeRegistrySteps[:version] {
		if _, err := db.ExecContext(ctx, step); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO pc_native_registry_version VALUES(1,$1)`, version); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO pc_native_sources(source_id,fingerprint) VALUES('source','binding');
INSERT INTO pc_native_projects(source_id,project_id,catalog_id) VALUES('source','one','catalog-one'),('source','two','catalog-two');
INSERT INTO pc_native_direct_live_positions(source_id,project_id,stream_id,snapshot_id,retention_ns)
VALUES('source','one','stream',17,172800000000000),('source','two','stream',18,172800000000000)`); err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 12, 2, 14, 0, 0, 0, time.UTC)
	values := directLiveUUIDKeyCases()
	inputs := make([]LiveCommitInput, len(values))
	for i, value := range values {
		inputs[i].Event.UUID = value
		if _, err := db.ExecContext(ctx, `INSERT INTO pc_native_direct_live_uuids(scope_id,uuid,admitted_at)
SELECT scope_id,$1,$2::timestamptz + CASE project_id WHEN 'one' THEN interval '0' ELSE interval '1 hour' END
FROM pc_native_direct_live_positions`, []byte(value), at.Add(time.Duration(i)*time.Second)); err != nil {
			t.Fatal(err)
		}
	}
	if err := migrateNativeRegistry(ctx, db); err != nil {
		t.Fatal(err)
	}
	for _, value := range values {
		var key []byte
		if err := db.QueryRowContext(ctx, `SELECT pc_native_live_uuid_key($1)`, []byte(value)).Scan(&key); err != nil || !bytes.Equal(key, directLiveUUIDKey(value)) {
			t.Fatalf("SQL and Go UUID key differ for %q: %x, %v", value, key, err)
		}
	}
	for i, project := range []string{"one", "two"} {
		scope := HostedProjectScope{Key: ProjectWriteKey{SourceID: "source", ProjectID: project}, StreamID: "stream"}
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		snapshot, known, err := loadDirectLiveUUIDsForTest(ctx, tx, scope, inputs)
		tx.Rollback()
		if err != nil || snapshot != 17+int64(i) || len(known) != len(values) {
			t.Fatalf("migrated %s: snapshot=%d, UUID count=%d, error=%v", project, snapshot, len(known), err)
		}
		for j, value := range values {
			want := at.Add(time.Duration(i)*time.Hour + time.Duration(j)*time.Second)
			if !known[value].Equal(want) {
				t.Fatalf("migrated %s UUID %q at %s, want %s", project, value, known[value], want)
			}
		}
	}
	// Re-initialization must not encode rows a second time.
	if err := migrateNativeRegistry(ctx, db); err != nil {
		t.Fatal(err)
	}
	var rows int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM pc_native_direct_live_uuids`).Scan(&rows); err != nil || rows != 2*len(values) {
		t.Fatalf("re-initialized UUID count %d, error=%v", rows, err)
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
