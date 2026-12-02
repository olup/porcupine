package lake

import (
	"errors"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/event"
)

func TestSharedNativeDirectUploadIntents(t *testing.T) {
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
	registry := &postgresNativeRegistry{db: db, source: source}
	store := &DuckLakeStore{registry: registry, Remote: &DuckLakeObjectStore{
		sourceID: source, Namespace: "test/" + source + "/", Config: DuckLakeS3Config{Bucket: "fixture"},
	}}
	setup := func(project string) (HostedProjectScope, ProjectWriteFence, string) {
		p, err := registry.ensure(ctx, project)
		if err != nil {
			t.Fatal(err)
		}
		if err := registry.markReady(ctx, project); err != nil {
			t.Fatal(err)
		}
		key := ProjectWriteKey{SourceID: source, ProjectID: project}
		scope := HostedProjectScope{Key: key, CatalogID: p.CatalogID, StreamID: event.NewID()}
		fence := ProjectWriteFence{Key: key, StreamID: scope.StreamID, Epoch: 1, AcquisitionID: event.NewID()}
		uri := store.Remote.projectPath(project) + "main/heads/ducklake-0195e082-c000-7000-8000-000000000001.parquet"
		return scope, fence, uri
	}
	a, first, aURI := setup("a")
	b, second, bURI := setup("neighbor")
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
	if err := store.startDirectUpload(ctx, a, first, aAttempt, aURI); err != nil {
		t.Fatal(err)
	}
	if err := store.markDirectUploadComplete(ctx, a, first, aAttempt, aURI); err != nil {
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
	for _, function := range []func() error{
		func() error { return store.startDirectUpload(ctx, b, first, bAttempt, bURI) },
		func() error { return store.startDirectUpload(ctx, b, second, aAttempt, bURI) },
	} {
		if err := function(); !errors.Is(err, ErrProjectWriteFenceStale) {
			t.Fatal("cross-project upload start did not refuse", err)
		}
	}
	if err := store.startDirectUpload(ctx, b, second, bAttempt, bURI); err != nil {
		t.Fatal(err)
	}
	seal := HostedProjectSeal{Scope: b}
	if err := registry.authorizeHostedDeletion(ctx, seal); err != nil {
		t.Fatal(err)
	}
	if _, err := store.registerDirectUploadIntent(ctx, b, second, []string{bURI}, nil); !errors.Is(err, ErrProjectWriteFenceStale) {
		t.Fatal("sealed project could register an upload", err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE pc_native_projects SET deleted=1 WHERE source_id=$1 AND project_id=$2`, source, b.Key.ProjectID); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	retired, err := registry.claimRetiredDirectUploads(ctx, now, now)
	if err != nil || len(retired) != 1 || retired[0].scope != b || retired[0].state != "started" || retired[0].witness.Valid {
		t.Fatal("tombstone did not retain exact unresolved upload", retired, err)
	}
}
