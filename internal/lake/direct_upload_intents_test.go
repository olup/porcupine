package lake

import (
	"database/sql"
	"errors"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/event"
)

func directUploadTestStore(t *testing.T) (*DuckLakeStore, *postgresNativeRegistry) {
	t.Helper()
	ctx := t.Context()
	db, _ := registryTestDB(t)
	if err := migrateNativeRegistry(ctx, db); err != nil {
		t.Fatal(err)
	}
	source := event.NewID()
	if _, err := db.ExecContext(ctx, `INSERT INTO pc_native_sources(source_id,fingerprint) VALUES($1,'binding')`, source); err != nil {
		t.Fatal(err)
	}
	registry := &postgresNativeRegistry{db: db, source: source}
	store := &DuckLakeStore{registry: registry, Remote: &DuckLakeObjectStore{
		sourceID: source, Namespace: "test/" + source + "/", Config: DuckLakeS3Config{Bucket: "fixture"},
	}}
	return store, registry
}

func directUploadTestProject(t *testing.T, store *DuckLakeStore, registry *postgresNativeRegistry, project string) (HostedProjectScope, ProjectWriteFence, string) {
	t.Helper()
	ctx := t.Context()
	p, err := registry.ensure(ctx, project)
	if err != nil {
		t.Fatal(err)
	}
	if err := registry.markReady(ctx, project); err != nil {
		t.Fatal(err)
	}
	key := ProjectWriteKey{SourceID: registry.source, ProjectID: project}
	scope := HostedProjectScope{Key: key, CatalogID: p.CatalogID, StreamID: event.NewID()}
	fence := ProjectWriteFence{Key: key, StreamID: scope.StreamID, Epoch: 1, AcquisitionID: event.NewID()}
	return scope, fence, store.Remote.projectPath(project) + "main/heads/ducklake-0195e082-c000-7000-8000-000000000001.parquet"
}

func TestSharedNativeDirectUploadIntents(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store, registry := directUploadTestStore(t)
	db := registry.db
	a, first, aURI := directUploadTestProject(t, store, registry, "a")
	b, second, bURI := directUploadTestProject(t, store, registry, "neighbor")
	if _, err := store.registerDirectUploadIntent(ctx, a, first, []string{bURI}, nil); err == nil {
		t.Fatal("neighbor key could be registered")
	}
	aAttempt, err := store.registerDirectUploadIntent(ctx, a, first, []string{aURI}, nil)
	if err != nil {
		t.Fatal(err)
	}
	bAttempt, err := store.registerDirectUploadIntent(ctx, b, second, []string{bURI}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.completeDirectUpload(ctx, a, first, aAttempt, aURI, ""); err != nil {
		t.Fatal(err)
	}
	finish := func(commit bool) {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if err := store.finishDirectUploadIntent(ctx, tx, a, first, aAttempt, 1); err != nil {
			t.Fatal("persisted upload no longer available to final transaction", err)
		}
		if commit {
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
		}
	}
	finish(false)
	finish(true)
	// A retained reference takes precedence over an intent, even for an ended
	// data file, positional delete, or file already queued for native cleanup.
	schema := SharedNativeSchema(a.CatalogID)
	ddl := strings.ReplaceAll(`CREATE SCHEMA meta;
CREATE TABLE meta.ducklake_data_file(path text,end_snapshot bigint);
CREATE TABLE meta.ducklake_delete_file(path text);
CREATE TABLE meta.ducklake_files_scheduled_for_deletion(path text);
INSERT INTO meta.ducklake_data_file VALUES('year=2026/month=9/ducklake-0195e082-c000-7000-8000-000000000001.parquet',17);
INSERT INTO meta.ducklake_delete_file VALUES('ducklake-0195e082-c000-7000-8000-000000000002-delete.parquet');
INSERT INTO meta.ducklake_files_scheduled_for_deletion VALUES('s3://bucket/project/ducklake-0195e082-c000-7000-8000-000000000003.parquet');`, "meta", schema)
	if _, err := db.ExecContext(ctx, ddl); err != nil {
		t.Fatal(err)
	}
	names := []string{path.Base(aURI), "ducklake-0195e082-c000-7000-8000-000000000002-delete.parquet", "ducklake-0195e082-c000-7000-8000-000000000003.parquet"}
	if refs, err := registry.directUploadReferences(ctx, a, names); err != nil || len(refs) != 3 {
		t.Fatal("reference check missed catalog file", refs, err)
	}
	aAttempt, err = store.registerDirectUploadIntent(ctx, a, first, []string{aURI}, nil)
	if err != nil {
		t.Fatal(err)
	}
	successor := first
	successor.Epoch++
	successor.AcquisitionID = event.NewID()
	now := time.Now().UTC().Add(time.Hour)
	if removed, more, err := store.reconcileDirectUploads(ctx, a, successor, now, now); err != nil || more || removed != 0 {
		t.Fatal("cleanup failed its retained-reference check", removed, more, err)
	}
	var witness sql.NullTime
	if err := db.QueryRowContext(ctx, `SELECT witnessed_at FROM pc_native_direct_uploads WHERE attempt_id=$1`, aAttempt).Scan(&witness); err != nil || witness.Valid {
		t.Fatal("cleanup witnessed a referenced key as eligible for deletion", witness, err)
	}
	for _, function := range []func() error{
		func() error { return store.completeDirectUpload(ctx, b, first, bAttempt, bURI, "") },
		func() error { return store.completeDirectUpload(ctx, b, second, aAttempt, bURI, "") },
	} {
		if err := function(); !errors.Is(err, ErrProjectWriteFenceStale) {
			t.Fatal("cross-project upload completion did not refuse", err)
		}
	}
	seal := HostedProjectSeal{Scope: b}
	if err := registry.authorizeHostedDeletion(ctx, seal); err != nil {
		t.Fatal(err)
	}
	if _, err := store.registerDirectUploadIntent(ctx, b, second, []string{bURI}, nil); !errors.Is(err, ErrProjectWriteFenceStale) {
		t.Fatal("sealed project could register an upload", err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE pc_native_projects SET deleted=1 WHERE source_id=$1 AND project_id=$2`, registry.source, b.Key.ProjectID); err != nil {
		t.Fatal(err)
	}
	now = time.Now().UTC()
	retired, err := registry.claimRetiredDirectUploads(ctx, now, now)
	if err != nil || len(retired) != 1 || retired[0].scope != b || retired[0].state != "started" || retired[0].witness.Valid {
		t.Fatal("tombstone did not retain exact unresolved upload", retired, err)
	}
}

func TestSharedNativeDirectUploadAdvance(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store, registry := directUploadTestStore(t)
	scope, fence, second := directUploadTestProject(t, store, registry, "advance")
	first := strings.Replace(second, "000000000001.parquet", "000000000003.parquet", 1)
	third := strings.Replace(second, "000000000001.parquet", "000000000002.parquet", 1)
	attempt, err := store.registerDirectUploadIntent(ctx, scope, fence, []string{first, second, third}, nil)
	if err != nil {
		t.Fatal(err)
	}
	key := func(uri string) string {
		t.Helper()
		key, err := store.directUploadKey(scope, uri)
		if err != nil {
			t.Fatal(err)
		}
		return key
	}
	assertState := func(uri, want string) {
		t.Helper()
		var got string
		err := registry.db.QueryRowContext(ctx, `SELECT state FROM pc_native_direct_uploads WHERE attempt_id=$1 AND object_key=$2`, attempt, key(uri)).Scan(&got)
		if err != nil || got != want {
			t.Fatalf("%s state = %q, want %q (error %v)", path.Base(uri), got, want, err)
		}
	}
	assertState(first, "started")
	assertState(second, "pending")
	assertState(third, "pending")

	stale := fence
	stale.AcquisitionID = event.NewID()
	if err := store.completeDirectUpload(ctx, scope, stale, attempt, first, second); !errors.Is(err, ErrProjectWriteFenceStale) {
		t.Fatal("stale fence advanced upload", err)
	}
	if err := store.completeDirectUpload(ctx, scope, fence, attempt, second, third); !errors.Is(err, ErrProjectWriteFenceStale) {
		t.Fatal("pending upload authorized another PUT", err)
	}
	assertState(first, "started")
	assertState(second, "pending")
	assertState(third, "pending")

	if err := store.completeDirectUpload(ctx, scope, fence, attempt, first, second); err != nil {
		t.Fatal(err)
	}
	assertState(first, "uploaded")
	assertState(second, "started")
	assertState(third, "pending")

	if _, err := registry.db.ExecContext(ctx, `UPDATE pc_native_direct_uploads SET retired=true WHERE attempt_id=$1 AND object_key=$2`, attempt, key(third)); err != nil {
		t.Fatal(err)
	}
	if err := store.completeDirectUpload(ctx, scope, fence, attempt, second, third); !errors.Is(err, ErrProjectWriteFenceStale) {
		t.Fatal("retired upload was authorized", err)
	}
	assertState(second, "uploaded")
	assertState(third, "pending")
}
