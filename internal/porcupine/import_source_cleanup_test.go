package porcupine

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/importsource"
	lakeapi "github.com/olup/porcupine/internal/lake"
)

func sourceCleanupManager(t *testing.T) (*importManager, *time.Time, string) {
	t.Helper()
	open := func(name string, schema schemaStore) *sql.DB {
		db, err := openLocalSQLite(filepath.Join(t.TempDir(), name))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		if err := migrateSQLite(t.Context(), db, schema); err != nil {
			t.Fatal(err)
		}
		return db
	}
	db, control := open("journal.db", journalSchema), open("control.db", localControlSchema)
	directory := filepath.Join(t.TempDir(), "sources")
	store, err := importsource.NewLocal(directory)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	clock := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	m := &importManager{db: db, sourceStore: store, rules: &eventRules{clock: func() time.Time { return clock }}, service: &Service{control: control}}
	return m, &clock, directory
}

func seedCleanupScope(t *testing.T, m *importManager, project string) importsource.Scope {
	t.Helper()
	scope := importsource.Scope{ProjectID: project, JobID: "job-" + project, Generation: "generation"}
	if _, err := m.db.Exec(`INSERT INTO import_source_cleanup(project_id,job_id,source_generation,tenant_id,store_id,state,encoded_bytes,decoded_bytes,metadata_bytes) VALUES($1,$2,$3,'tenant',$4,'active',100,200,30)`, scope.ProjectID, scope.JobID, scope.Generation, m.sourceStore.ID()); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"global", "tenant:tenant", "project:" + project} {
		if _, err := m.db.Exec(`INSERT INTO import_source_capacity(scope,encoded_bytes,decoded_bytes,metadata_bytes,reserved_jobs) VALUES($1,100,200,30,1) ON CONFLICT(scope) DO UPDATE SET encoded_bytes=import_source_capacity.encoded_bytes+100,decoded_bytes=import_source_capacity.decoded_bytes+200,metadata_bytes=import_source_capacity.metadata_bytes+30,reserved_jobs=import_source_capacity.reserved_jobs+1`, name); err != nil {
			t.Fatal(err)
		}
	}
	return scope
}

func putCleanupSource(t *testing.T, m *importManager, scope importsource.Scope, intent string) importsource.Ref {
	t.Helper()
	data := []byte("unregistered source bytes\n")
	ref, err := m.sourceStore.PutImmutable(t.Context(), importsource.Write{Scope: scope, IntentID: intent, FileID: "file", SHA256: importTestSHA(data), Bytes: int64(len(data))}, bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	return ref
}

func TestImportSourceCleanupSurvivesRestartAndLostPutResponse(t *testing.T) {
	t.Parallel()
	m, clock, directory := sourceCleanupManager(t)
	a, b := seedCleanupScope(t, m, "selected"), seedCleanupScope(t, m, "neighbor")
	putCleanupSource(t, m, a, "lost-response")
	neighbor := putCleanupSource(t, m, b, "retained")
	// Only selected project is terminal. No native catalog or job metadata is
	// needed to retain and clean its namespace after deletion.
	run := func() {
		t.Helper()
		if err := m.cleanupProjectImportSources(t.Context(), a.ProjectID); err != nil && !errors.Is(err, errImportSourceCleanupPending) {
			t.Fatal(err)
		}
	}
	run()
	*clock = clock.Add(2 * time.Minute)
	run()
	run()
	var state string
	if err := m.db.QueryRow(`SELECT state FROM import_source_cleanup WHERE project_id=$1`, a.ProjectID).Scan(&state); err != nil || state != "scanning" {
		t.Fatal(state, err)
	}
	// An accepted PUT whose response was lost appears during the retained
	// tombstone window. A fresh worker finds it without registered block refs.
	putCleanupSource(t, m, a, "late-response")
	store, err := importsource.NewLocal(directory)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	m.sourceStore = store
	*clock = clock.Add(2 * time.Minute)
	run()
	run()
	run()
	var active, encoded int64
	if err := m.db.QueryRow(`SELECT reserved_jobs,encoded_bytes FROM import_source_capacity WHERE scope='global'`).Scan(&active, &encoded); err != nil || active != 1 || encoded != 100 {
		t.Fatal(active, encoded, err)
	}
	reader, err := store.Open(t.Context(), b, neighbor)
	if err != nil {
		t.Fatal("neighbor deleted", err)
	}
	reader.Close()
	if err := m.db.QueryRow(`SELECT state FROM import_source_cleanup WHERE project_id=$1`, a.ProjectID).Scan(&state); err != nil || state != "purged" {
		t.Fatal(state, err)
	}
}

func TestImportSourceCleanupHonorsRestoreAndProviderIdentity(t *testing.T) {
	t.Parallel()
	m, clock, _ := sourceCleanupManager(t)
	scope := seedCleanupScope(t, m, "held")
	ref := putCleanupSource(t, m, scope, "put")
	tx, err := m.service.control.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := preserveImportSourceRestoreHolds(t.Context(), m.db, tx); err != nil {
		tx.Rollback()
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	*clock = clock.Add(time.Hour)
	if err := m.cleanupProjectImportSources(t.Context(), scope.ProjectID); !errors.Is(err, errImportSourceCleanupPending) {
		t.Fatal(err)
	}
	reader, err := m.sourceStore.Open(t.Context(), scope, ref)
	if err != nil {
		t.Fatal(err)
	}
	reader.Close()
	if _, err := m.service.control.Exec(`DELETE FROM import_source_restore_holds`); err != nil {
		t.Fatal(err)
	}
	other, err := importsource.NewLocal(filepath.Join(t.TempDir(), "other-sources"))
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	m.sourceStore = other
	*clock = clock.Add(2 * time.Minute)
	if err := m.cleanupProjectImportSources(t.Context(), scope.ProjectID); !errors.Is(err, errImportSourceStoreChanged) {
		t.Fatal(err)
	}
	var state string
	if err := m.db.QueryRow(`SELECT state FROM import_source_cleanup WHERE project_id=$1`, scope.ProjectID).Scan(&state); err != nil || state != "active" {
		t.Fatal(state, err)
	}
}

func TestHostedImportSourceRecoveryFloor(t *testing.T) {
	t.Parallel()
	m, clock, _ := sourceCleanupManager(t)
	marked := *clock
	m.hosted = &hostedLiveFlusher{}
	m.service.hosted = &hostedRuntime{native: &lakeapi.DuckLakeStore{Config: lakeapi.DuckLakeConfig{CleanupGrace: time.Hour, RestoreWindow: time.Hour, RestoreMaxReaderTime: time.Minute, RestoreSafetyMargin: time.Minute}}}
	if err := m.sourceRecoveryFloor(t.Context(), marked); !errors.Is(err, errHostedRecoveryFloor) {
		t.Fatal(err)
	}
	*clock = clock.Add(2 * time.Hour)
	m.service.hosted.recoveryFloor = func(context.Context) (time.Time, error) { return marked.Add(-time.Second), nil }
	if err := m.sourceRecoveryFloor(t.Context(), marked); !errors.Is(err, errHostedRecoveryFloor) {
		t.Fatal(err)
	}
	m.service.hosted.recoveryFloor = func(context.Context) (time.Time, error) { return marked, nil }
	if err := m.sourceRecoveryFloor(t.Context(), marked); err != nil {
		t.Fatal(err)
	}
}

func TestImportSourceCleanupWaitsForJournalDelivery(t *testing.T) {
	t.Parallel()
	m, clock, _ := sourceCleanupManager(t)
	importMetadataSeed(t, m.db)
	scope := seedCleanupScope(t, m, "p")
	ref := putCleanupSource(t, m, scope, "completed-input")
	for _, q := range []string{
		`INSERT INTO import_uploads(id,project_id,actor_id,source_id,format,idempotency_hash,request_hash,state,created_at,updated_at,source_generation,delivery_cursor) VALUES('job-p','p','actor','native','native','cleanup-idempotency','cleanup-request','completed','now','now','generation',1)`,
		`INSERT INTO events(id,project_id,uuid,event,distinct_id,properties,timestamp,received_at) VALUES(1,'p','uuid','historical','person','{}','2026-01-01','2026-01-01')`,
	} {
		if _, err := m.db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	if err := m.cleanupProjectImportSources(t.Context(), "p"); !errors.Is(err, errImportSourceCleanupPending) {
		t.Fatal(err)
	}
	reader, err := m.sourceStore.Open(t.Context(), scope, ref)
	if err != nil {
		t.Fatal("undelivered source removed", err)
	}
	reader.Close()
	if _, err := m.db.Exec(`UPDATE events SET delivered=1 WHERE id=1`); err != nil {
		t.Fatal(err)
	}
	*clock = clock.Add(2 * time.Minute)
	if err := m.cleanupProjectImportSources(t.Context(), "p"); !errors.Is(err, errImportSourceCleanupPending) {
		t.Fatal(err)
	}
	var state string
	if err := m.db.QueryRow(`SELECT state FROM import_source_cleanup WHERE project_id='p'`).Scan(&state); err != nil || state != "fenced" {
		t.Fatal(state, err)
	}
}

func TestImportSourceCleanupRetiredIntentKeepsRegisteredRetry(t *testing.T) {
	t.Parallel()
	m, actor, clock := importMetadataFixture(t, false)
	m.service.control = m.control.(*sql.DB)
	data := []byte("{}\n")
	manifest, block := importTestSource(t, "native", "events.jsonl", "events", data)
	job, err := m.createJob(t.Context(), "p", actor, importCreateRequest{Manifest: manifest, IdempotencyKey: "retired"})
	if err != nil {
		t.Fatal(err)
	}
	first, err := m.beginBlockWrite(t.Context(), "p", job.ID, job.Files[0].ID, actor, block)
	if err != nil {
		t.Fatal(err)
	}
	put := func(w importBlockWrite) importsource.Ref {
		t.Helper()
		ref, err := m.sourceStore.PutImmutable(t.Context(), importsource.Write{Scope: w.Scope, IntentID: w.IntentID, FileID: w.FileID, Ordinal: w.Block.Ordinal, SHA256: w.Block.EncodedSHA256, Bytes: w.Block.EncodedBytes}, bytes.NewReader(data))
		if err != nil {
			t.Fatal(err)
		}
		return ref
	}
	lost := put(first)
	if err := m.retireBlockWrite(t.Context(), first, "upload_failed"); err != nil {
		t.Fatal(err)
	}
	retry, err := m.beginBlockWrite(t.Context(), "p", job.ID, job.Files[0].ID, actor, block)
	if err != nil {
		t.Fatal(err)
	}
	retained := put(retry)
	if err := m.registerBlock(t.Context(), retry, retained, actor); err != nil {
		t.Fatal(err)
	}
	clock.Add((importSourceWriteTimeout + 2*importSourceLateWriteWindow).Milliseconds())
	for range 2 {
		if err := m.cleanupRetiredImportWrites(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	var complete int
	if err := m.db.QueryRow(`SELECT cleanup_complete FROM import_source_writes WHERE id=$1`, first.IntentID).Scan(&complete); err != nil || complete != 0 {
		t.Fatal("first scan prematurely settled", complete, err)
	}
	clock.Add((2 * importSourceLateWriteWindow).Milliseconds())
	if err := m.cleanupRetiredImportWrites(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := m.db.QueryRow(`SELECT cleanup_complete FROM import_source_writes WHERE id=$1`, first.IntentID).Scan(&complete); err != nil || complete != 1 {
		t.Fatal(complete, err)
	}
	if reader, err := m.sourceStore.Open(t.Context(), first.Scope, lost); err == nil {
		reader.Close()
		t.Fatal("retired orphan remains")
	}
	reader, err := m.sourceStore.Open(t.Context(), retry.Scope, retained)
	if err != nil {
		t.Fatal("registered retry removed", err)
	}
	reader.Close()
}
