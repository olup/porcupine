package lake

import (
	"context"
	"reflect"
	"testing"

	"github.com/olup/porcupine/internal/event"
)

func TestCompactionPersonIndexOneHop(t *testing.T) {
	t.Parallel()
	p := directCompactionPersons{links: map[string]string{"a": "b", "b": "c"}, indices: map[string]int64{"b": 1, "c": 2, "": 3}}
	// A link is one hop, not a transitive union. Existing malformed historical
	// link chains must still be materialized with the public SQL semantics.
	for raw, want := range map[string]int64{"a": 1, "b": 2, "c": 2, "": 3} {
		if got, ok := p.resolve(raw); !ok || got != want {
			t.Fatalf("resolve %q: %d %t, want %d", raw, got, ok, want)
		}
	}
	if _, ok := p.resolve("missing"); ok {
		t.Fatal("missing person unexpectedly resolved")
	}
	var absent *directCompactionPersons
	if _, ok := absent.resolve("a"); ok {
		t.Fatal("nil resolver returned a person")
	}
}

func TestCompactionPersonIndexMemoryBudget(t *testing.T) {
	t.Parallel()
	// A benchmark-sized index with 1.67M 36-byte IDs fits the manifest bound.
	if cost := 1_670_000 * (36 + 96); cost > personIndexManifestLimit {
		t.Fatalf("year-scale person index costs %d, manifest budget %d", cost, personIndexManifestLimit)
	}
	// Registration in a saturated batch remains a no-op, permitting exact
	// legacy fallback without contacting PostgreSQL.
	p := directCompactionPersons{indices: map[string]int64{"known": 1}, bytes: personIndexMemoryLimit}
	if err := p.register(t.Context(), []string{"known", "new", "\x00", "\xff"}); err != nil {
		t.Fatal(err)
	}
	if _, ok := p.resolve("new"); ok {
		t.Fatal("capacity overflow returned an index")
	}
}

func TestSharedPersonIndexReservationsAndInvalidation(t *testing.T) {
	t.Parallel()
	db, _ := registryTestDB(t)
	ctx := t.Context()
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	if err := migrateNativeRegistry(ctx, db); err != nil {
		t.Fatal(err)
	}
	source := event.NewID()
	exec(`INSERT INTO pc_native_sources(source_id,fingerprint) VALUES($1,'fixture')`, source)
	setup := func(project string) HostedProjectScope {
		t.Helper()
		scope := HostedProjectScope{Key: ProjectWriteKey{SourceID: source, ProjectID: project}, CatalogID: SharedNativeCatalogID(source, project), StreamID: event.NewID()}
		schema := SharedNativeSchema(scope.CatalogID)
		exec(`INSERT INTO pc_native_projects(source_id,project_id,catalog_id,ready) VALUES($1,$2,$3,1)`, source, project, scope.CatalogID)
		exec(`INSERT INTO pc_native_hosted_streams(source_id,project_id,catalog_id,stream_id,fence_epoch,fence_nonce,generation,state,next_effect_seq,ack_effect_seq,identity_ready)
VALUES($1,$2,$3,$4,0,'',0,'open',0,0,true)`, source, project, scope.CatalogID, scope.StreamID)
		exec("CREATE SCHEMA " + schema)
		t.Cleanup(func() { _, _ = db.ExecContext(context.Background(), "DROP SCHEMA IF EXISTS "+schema+" CASCADE") })
		exec("CREATE TABLE " + schema + ".ducklake_snapshot(snapshot_id bigint); CREATE TABLE " + schema + ".ducklake_snapshot_changes(snapshot_id bigint,changes_made text,author text); CREATE TABLE " + schema + ".ducklake_table(table_id bigint,table_name text,end_snapshot bigint); CREATE TABLE " + schema + ".ducklake_data_file(data_file_id bigint,table_id bigint,end_snapshot bigint); CREATE TABLE " + schema + ".ducklake_delete_file(delete_file_id bigint,table_id bigint)")
		exec("INSERT INTO " + schema + ".ducklake_table VALUES(1,'identity_links',NULL),(2,'current_events',NULL); INSERT INTO " + schema + ".ducklake_snapshot VALUES(10)")
		exec(`SELECT pc_native_install_person_index($1,$2,$3,$4)`, schema, source, project, scope.StreamID)
		return scope
	}
	a, b := setup("a"), setup("b")
	reserve := func(scope HostedProjectScope, ids []string, want map[string]int64) {
		t.Helper()
		got, err := reservePersonIndices(ctx, db, scope, ids)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("reserve %q: got %v, %v want %v", scope.Key.ProjectID, got, err, want)
		}
	}
	reserve(a, []string{"b", "a", "b"}, map[string]int64{"a": 1, "b": 2})
	reserve(a, []string{"a", "c"}, map[string]int64{"a": 1, "c": 3})
	reserve(b, []string{"b"}, map[string]int64{"b": 1})
	// Two overlapping reservations must serialize without assigning an ID
	// twice or letting a concurrent caller observe another index for it.
	type reservation struct {
		values map[string]int64
		err    error
	}
	results := make(chan reservation, 2)
	for _, ids := range [][]string{{"d", "common"}, {"e", "common"}} {
		go func() { values, err := reservePersonIndices(ctx, db, a, ids); results <- reservation{values, err} }()
	}
	left, right := <-results, <-results
	if left.err != nil || right.err != nil || left.values["common"] != right.values["common"] {
		t.Fatalf("racing person index reservations disagree: %+v %+v", left, right)
	}

	read := func(scope HostedProjectScope, unsafe int64, want map[string]int64) {
		t.Helper()
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		indices, version, err := loadPersonIndex(ctx, tx, scope)
		if err != nil || version != unsafe || !reflect.DeepEqual(indices, want) {
			t.Fatalf("read index %q: %v %d %v, want %v %d", scope.Key.ProjectID, indices, version, err, want, unsafe)
		}
	}
	want := map[string]int64{"a": 1, "b": 2, "c": 3}
	for id, idx := range left.values {
		want[id] = idx
	}
	for id, idx := range right.values {
		want[id] = idx
	}
	if len(want) != 6 {
		t.Fatalf("expected dense six-person dictionary: %v", want)
	}
	seen := map[int64]bool{}
	for _, idx := range want {
		if idx < 1 || idx > 6 || seen[idx] {
			t.Fatalf("invalid dense index %v", want)
		}
		seen[idx] = true
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	prior := map[string]int64{"a": 1, "b": 2, "c": 3}
	loaded, _, err := loadPersonIndex(ctx, tx, a, prior)
	_ = tx.Rollback()
	if err != nil || !reflect.DeepEqual(want, loaded) || len(prior) != 3 {
		t.Fatalf("incremental load: %+v %+v %+v", want, loaded, err)
	}
	schema := SharedNativeSchema(a.CatalogID)
	exec("INSERT INTO " + schema + ".ducklake_data_file VALUES(1,1,NULL),(2,2,NULL)")
	// Unrelated event changes and new link rows never invalidate materialized persons.
	exec("UPDATE " + schema + ".ducklake_data_file SET end_snapshot=11 WHERE table_id=2")
	read(a, 0, want)
	// Pure native link compaction may retire files but preserves every link.
	tx, err = db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, "UPDATE "+schema+".ducklake_data_file SET end_snapshot=11 WHERE table_id=1; INSERT INTO "+schema+".ducklake_data_file VALUES(3,1,NULL); INSERT INTO "+schema+".ducklake_snapshot VALUES(11); INSERT INTO "+schema+".ducklake_snapshot_changes VALUES(11,'merge_adjacent:1','porcupine-bookkeeping-v1')"); err != nil {
		_ = tx.Rollback()
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	read(a, 0, want)
	// A real position delete in an aborted transaction is not observable.
	tx, err = db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO "+schema+".ducklake_delete_file VALUES(4,1)"); err != nil {
		_ = tx.Rollback()
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	read(a, 0, want)
	// A committed deletion invalidates every earlier resolved interpretation,
	// even after old DuckLake snapshot metadata and deletes are expired.
	exec("INSERT INTO " + schema + ".ducklake_delete_file VALUES(4,1)")
	read(a, 12, want)
	exec("DELETE FROM " + schema + ".ducklake_snapshot WHERE snapshot_id=10")
	read(a, 12, want)
	read(b, 0, map[string]int64{"b": 1})
	// Project lifecycle removes the dictionary with the hosted stream.
	exec(`DELETE FROM pc_native_hosted_streams WHERE source_id=$1 AND project_id=$2`, source, "a")
	read(a, 0, nil)
	read(b, 0, map[string]int64{"b": 1})
}
