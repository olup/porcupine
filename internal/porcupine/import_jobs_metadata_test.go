package porcupine

import (
	"context"
	"database/sql"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/auth"
	"github.com/olup/porcupine/internal/importer"
	"github.com/olup/porcupine/internal/importsource"
	lakeapi "github.com/olup/porcupine/internal/lake"
)

func importMetadataSeed(t *testing.T, db *sql.DB) {
	t.Helper()
	for _, q := range []string{
		`INSERT INTO tenants(id,name,created_at,hot_query_max_concurrent,hot_query_timeout_ms,hot_query_max_rows,hot_query_max_result_bytes) VALUES('tenant','tenant','2026-01-01',1,1000,100,1024)`,
		`INSERT INTO projects(id,tenant_id,name,created_at) VALUES('p','tenant','A','2026-01-01'),('q','tenant','B','2026-01-01')`,
		`INSERT INTO access_keys(id,name,token_hash,permissions,projects,created_at) VALUES('actor','actor','secret-hash','["imports:write","events:write"]','["p","q"]','2026-01-01')`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
}

func importMetadataFixture(t *testing.T, pg bool) (*importManager, auth.Principal, *atomic.Int64) {
	t.Helper()
	ctx := context.Background()
	var db, control *sql.DB
	if pg {
		db, _ = sharedControlFixture(t)
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := migrateSharedControl(ctx, tx); err != nil {
			tx.Rollback()
			t.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		control = db
		importMetadataSeed(t, db)
	} else {
		var err error
		db, err = openLocalSQLite(filepath.Join(t.TempDir(), "journal.db"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		control, err = openLocalSQLite(filepath.Join(t.TempDir(), "control.db"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { control.Close() })
		if err := migrateSQLite(ctx, db, journalSchema); err != nil {
			t.Fatal(err)
		}
		if err := migrateSQLite(ctx, control, localControlSchema); err != nil {
			t.Fatal(err)
		}
		importMetadataSeed(t, db)
		importMetadataSeed(t, control)
	}
	clock := &atomic.Int64{}
	clock.Store(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixMilli())
	rules := &eventRules{clock: func() time.Time { return time.UnixMilli(clock.Load()) }}
	store, err := importsource.NewLocal(filepath.Join(t.TempDir(), "source"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	m := &importManager{db: db, control: control, rules: rules, service: &Service{eventRules: rules}, sourceStore: store}
	if pg {
		m.hosted = &hostedLiveFlusher{}
	}
	return m, auth.Principal{ID: "actor", Permissions: []string{"imports:write", "events:write"}, Projects: []string{"p", "q"}}, clock
}

func TestSharedImportSourceMetadataTransactions(t *testing.T) {
	t.Parallel()
	for _, pg := range []bool{false, true} {
		name := "SQLite"
		if pg {
			name = "Postgres"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			m, actor, clock := importMetadataFixture(t, pg)
			ctx := context.Background()
			manifest, block := importTestSource(t, "native", "events.jsonl", "events", []byte("{}\n"))
			request := importCreateRequest{Manifest: manifest, IdempotencyKey: "source"}
			job, err := m.createJob(ctx, "p", actor, request)
			if err != nil {
				t.Fatal(err)
			}
			retry, err := m.createJob(ctx, "p", actor, request)
			if err != nil || retry.ID != job.ID {
				t.Fatalf("create retry: %s %v", retry.ID, err)
			}
			var jobs int
			if err := m.db.QueryRow(`SELECT reserved_jobs FROM import_source_capacity WHERE scope='global'`).Scan(&jobs); err != nil || jobs != 1 {
				t.Fatalf("reservation duplicated: %d %v", jobs, err)
			}
			if err := m.submitJob(ctx, "p", job.ID, actor); err == nil {
				t.Fatal("incomplete source submitted")
			}
			write, err := m.beginBlockWrite(ctx, "p", job.ID, job.Files[0].ID, actor, block)
			if err != nil {
				t.Fatal(err)
			}
			changed := block
			changed.DecodedSHA256 = strings.Repeat("f", 64)
			if _, err := m.beginBlockWrite(ctx, "p", job.ID, job.Files[0].ID, actor, changed); err == nil {
				t.Fatal("conflicting retry accepted")
			}
			if _, err := m.beginBlockWrite(ctx, "q", job.ID, job.Files[0].ID, actor, block); err == nil {
				t.Fatal("cross-project source write accepted")
			}
			ref := importsource.Ref{Key: "immutable-block", SHA256: block.EncodedSHA256, Bytes: block.EncodedBytes}
			var wg sync.WaitGroup
			failures := make(chan error, 4)
			for range 4 {
				wg.Go(func() { failures <- m.registerBlock(ctx, write, ref, actor) })
			}
			wg.Wait()
			close(failures)
			for err := range failures {
				if err != nil {
					t.Fatal(err)
				}
			}
			job, err = m.loadJob(ctx, "p", job.ID)
			if err != nil {
				t.Fatal(err)
			}
			if job.UploadedEncodedBytes != block.EncodedBytes || job.Files[0].UploadedBlocks != 1 || job.Progress.DecodedOffset != 0 {
				t.Fatalf("upload changed acceptance or counted retries: %+v", job)
			}
			if err := m.submitJob(ctx, "p", job.ID, actor); err != nil {
				t.Fatal(err)
			}
			if err := m.submitJob(ctx, "p", job.ID, actor); err != nil {
				t.Fatal(err)
			}
			runnable, ok, err := m.nextRunnableJob(ctx, "p")
			if err != nil || !ok || runnable.ID != job.ID {
				t.Fatalf("submit not runnable: %v %v", ok, err)
			}
			if _, err := m.beginBlockWrite(ctx, "p", job.ID, job.Files[0].ID, actor, block); err == nil {
				t.Fatal("submitted source mutated")
			}
			// Terminalization fences late registration but retains independently owned scope.
			if _, err := m.db.Exec(`UPDATE import_uploads SET state='cancelled',revision=revision+1 WHERE id=$1`, job.ID); err != nil {
				t.Fatal(err)
			}
			if err := m.registerBlock(ctx, write, ref, actor); err == nil {
				t.Fatal("late registration resurrected cancelled job")
			}
			scopes, err := m.listImportSourceCleanup(ctx, "p", 10)
			if err != nil || len(scopes) != 1 {
				t.Fatalf("cleanup scope missing: %v %v", scopes, err)
			}
			fenced, err := m.fenceImportSourceCleanup(ctx, scopes[0].Scope, scopes[0].Revision)
			if err != nil {
				t.Fatal(err)
			}
			if err := m.settleImportSourceCleanup(ctx, fenced.Scope, fenced.Revision); err == nil {
				t.Fatal("cleanup skipped provider window")
			}
			clock.Store(fenced.After.UnixMilli())
			if err := m.deferImportSourceCleanup(ctx, fenced.Scope, fenced.Revision, clockTime(clock)); err != nil {
				t.Fatal(err)
			}
			clock.Add(importSourceLateWriteWindow.Milliseconds())
			scopes, err = m.listImportSourceCleanup(ctx, "p", 10)
			if err != nil || len(scopes) != 1 {
				t.Fatalf("rescan scope missing: %v", err)
			}
			if err := m.settleImportSourceCleanup(ctx, scopes[0].Scope, scopes[0].Revision); err != nil {
				t.Fatal(err)
			}
			if err := m.settleImportSourceCleanup(ctx, scopes[0].Scope, scopes[0].Revision); err != nil {
				t.Fatal(err)
			}
			if err := m.db.QueryRow(`SELECT reserved_jobs FROM import_source_capacity WHERE scope='global'`).Scan(&jobs); err != nil || jobs != 0 {
				t.Fatalf("capacity not released exactly once: %d %v", jobs, err)
			}
		})
	}
}
func clockTime(clock *atomic.Int64) time.Time { return time.UnixMilli(clock.Load()) }

func TestImportSourceCapacityAndRevocation(t *testing.T) {
	t.Parallel()
	m, actor, _ := importMetadataFixture(t, false)
	ctx := context.Background()
	manifest, block := importTestSource(t, "native", "events.jsonl", "events", []byte("{}\n"))
	m.sourceLimits.ProjectEncodedBytes = 5123
	job, err := m.createJob(ctx, "p", actor, importCreateRequest{Manifest: manifest, IdempotencyKey: "a"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.createJob(ctx, "p", actor, importCreateRequest{Manifest: manifest, IdempotencyKey: "b"}); err == nil {
		t.Fatal("project capacity overflow accepted")
	}
	other, err := m.createJob(ctx, "q", actor, importCreateRequest{Manifest: manifest, IdempotencyKey: "b"})
	if err != nil {
		t.Fatal(err)
	}
	if job.SourceScope == other.SourceScope {
		t.Fatal("two projects share source ownership")
	}
	write, err := m.beginBlockWrite(ctx, "p", job.ID, job.Files[0].ID, actor, block)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.control.(*sql.DB).Exec(`UPDATE access_keys SET revoked_at='revoked' WHERE id='actor'`); err != nil {
		t.Fatal(err)
	}
	if err := m.registerBlock(ctx, write, importsource.Ref{Key: "late", SHA256: block.EncodedSHA256, Bytes: block.EncodedBytes}, actor); err == nil {
		t.Fatal("revoked actor registered stored source")
	}
	var n int
	if err := m.db.QueryRow(`SELECT count(*) FROM import_source_writes WHERE id=$1`, write.IntentID).Scan(&n); err != nil || n != 1 {
		t.Fatal("revocation lost orphan ownership", err)
	}
	if _, err := m.loadJob(ctx, "q", job.ID); err == nil {
		t.Fatal("cross-project status returned a job")
	}
}

func TestImportSourcesUpgradePreservesAcceptedState(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db, err := openLocalSQLite(filepath.Join(t.TempDir(), "v0301.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	previous := journalSchema
	previous.steps = previous.steps[:13]
	if err := migrateSQLite(ctx, db, previous); err != nil {
		t.Fatal(err)
	}
	importMetadataSeed(t, db)
	for _, state := range []string{"uploading", "completed"} {
		if _, err := db.Exec(`INSERT INTO import_uploads(id,project_id,actor_id,idempotency_hash,request_hash,state,created_at,updated_at,delivery_cursor) VALUES($1,'p','actor',$1,'manifest',$1,'old','old',42)`, state); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`INSERT INTO import_upload_files(id,job_id,ordinal,path,kind,size_bytes,offset_bytes,sha256,hash_state,rows,accepted) VALUES($1,$1,0,'old.jsonl','events',100,50,'digest',X'00',8,7)`, state); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Exec(`INSERT INTO events(project_id,uuid,event,distinct_id,properties,timestamp,received_at,delivered) VALUES('p','accepted','event','person','{}','old','old',1)`); err != nil {
		t.Fatal(err)
	}
	if err := migrateSQLite(ctx, db, journalSchema); err != nil {
		t.Fatal(err)
	}
	var state, reason string
	var cursor, accepted int64
	if err := db.QueryRow(`SELECT state,error,delivery_cursor FROM import_uploads WHERE id='uploading'`).Scan(&state, &reason, &cursor); err != nil || state != "failed" || reason != "reupload_required" || cursor != 42 {
		t.Fatalf("old incomplete job: %s %s %d %v", state, reason, cursor, err)
	}
	if err := db.QueryRow(`SELECT state FROM import_uploads WHERE id='completed'`).Scan(&state); err != nil || state != "completed" {
		t.Fatal("completed receipt lost", err)
	}
	if err := db.QueryRow(`SELECT accepted FROM import_upload_files WHERE id='uploading'`).Scan(&accepted); err != nil || accepted != 7 {
		t.Fatal("accepted counters lost", err)
	}
	var count int
	if err := db.QueryRow(`SELECT count(*) FROM events WHERE uuid='accepted'`).Scan(&count); err != nil || count != 1 {
		t.Fatal("accepted event lost", err)
	}
	if err := db.QueryRow(`SELECT count(*) FROM import_uploads WHERE state IN ('queued','processing')`).Scan(&count); err != nil || count != 0 {
		t.Fatal("legacy job became runnable", err)
	}
	fresh, err := openLocalSQLite(filepath.Join(t.TempDir(), "fresh.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.Close()
	if err := migrateSQLite(ctx, fresh, journalSchema); err != nil {
		t.Fatal(err)
	}
	if sqliteSchema(t, db) != sqliteSchema(t, fresh) {
		t.Fatal("upgraded schema differs from initialization")
	}
}

func TestSharedImportSourcesUpgradePreservesProofOwnership(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	db, _ := sharedControlFixture(t)
	ctx := context.Background()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, step := range sharedControlSteps[:33] {
		if _, err := tx.ExecContext(ctx, step); err != nil {
			tx.Rollback()
			t.Fatal(err)
		}
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO metadata(key,value) VALUES('schema_version','33')`); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	importMetadataSeed(t, db)
	for _, state := range []string{"uploading", "completed"} {
		if _, err := db.Exec(`INSERT INTO import_uploads(id,project_id,actor_id,source_id,format,idempotency_hash,request_hash,state,created_at,updated_at,delivery_cursor) VALUES($1,'p','actor','native','native',$1,'manifest',$1,'old','old',42)`, state); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(`INSERT INTO import_upload_files(id,job_id,ordinal,path,kind,size_bytes,offset_bytes,sha256,rows,accepted,generation,parser_key,parser_version,parser_sha256,parser_bytes) VALUES($1,$1,0,'old.jsonl','events',100,50,'digest',8,7,3,'owned-checkpoint','version','checkpoint-sha',128)`, state); err != nil {
			t.Fatal(err)
		}
	}
	tx, err = db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := migrateSharedControl(ctx, tx); err != nil {
		tx.Rollback()
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	var state, reason, key, version string
	var accepted, generation int64
	if err := db.QueryRow(`SELECT state,error FROM import_uploads WHERE id='uploading'`).Scan(&state, &reason); err != nil || state != "failed" || reason != "reupload_required" {
		t.Fatalf("legacy upgrade %s %s %v", state, reason, err)
	}
	if err := db.QueryRow(`SELECT accepted,generation,parser_key,parser_version FROM import_upload_files WHERE id='uploading'`).Scan(&accepted, &generation, &key, &version); err != nil || accepted != 7 || generation != 3 || key != "owned-checkpoint" || version != "version" {
		t.Fatal("native proof/checkpoint ownership changed", err)
	}
	if err := db.QueryRow(`SELECT state FROM import_uploads WHERE id='completed'`).Scan(&state); err != nil || state != "completed" {
		t.Fatal("completed metadata lost", err)
	}
	var payloadColumns int
	if err := db.QueryRow(`SELECT count(*) FROM information_schema.columns WHERE table_schema=current_schema() AND table_name IN ('import_uploads','import_upload_files','import_source_blocks','import_source_writes') AND column_name IN ('payload','tail','body','hash_state','gzip','decoded_payload')`).Scan(&payloadColumns); err != nil || payloadColumns != 0 {
		t.Fatal("source payload columns leaked into PostgreSQL", err)
	}
}

func TestImportSourceTombstoneSurvivesProjectMetadataPurge(t *testing.T) {
	t.Parallel()
	m, actor, clock := importMetadataFixture(t, false)
	ctx := context.Background()
	manifest, block := importTestSource(t, "native", "events.jsonl", "events", []byte("{}\n"))
	a, err := m.createJob(ctx, "p", actor, importCreateRequest{Manifest: manifest, IdempotencyKey: "a"})
	if err != nil {
		t.Fatal(err)
	}
	b, err := m.createJob(ctx, "q", actor, importCreateRequest{Manifest: manifest, IdempotencyKey: "b"})
	if err != nil {
		t.Fatal(err)
	}
	w, err := m.beginBlockWrite(ctx, "p", a.ID, a.Files[0].ID, actor, block)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if err := stageImportSourceCleanupTx(ctx, tx, "p"); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM import_upload_files WHERE job_id=$1`, a.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM import_uploads WHERE id=$1`, a.ID); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	scopes, err := m.listImportSourceCleanup(ctx, "p", 10)
	if err != nil || len(scopes) != 1 || scopes[0].Scope != w.Scope {
		t.Fatalf("orphan ownership lost: %+v %v", scopes, err)
	}
	if got, err := m.loadJob(ctx, "q", b.ID); err != nil || got.State != "uploading" {
		t.Fatal("other project changed", err)
	}
	fenced, err := m.fenceImportSourceCleanup(ctx, w.Scope, scopes[0].Revision)
	if err != nil {
		t.Fatal(err)
	}
	if fenced.After.Before(clockTime(clock).Add(importSourceWriteTimeout)) {
		t.Fatal("cleanup can run before in-flight PUT deadline")
	}
}

func TestImportExpiredIntentRetryReservesOrphans(t *testing.T) {
	t.Parallel()
	m, actor, clock := importMetadataFixture(t, false)
	ctx := context.Background()
	manifest, block := importTestSource(t, "native", "events.jsonl", "events", []byte("{}\n"))
	j, err := m.createJob(ctx, "p", actor, importCreateRequest{Manifest: manifest, IdempotencyKey: "source"})
	if err != nil {
		t.Fatal(err)
	}
	first, err := m.beginBlockWrite(ctx, "p", j.ID, j.Files[0].ID, actor, block)
	if err != nil {
		t.Fatal(err)
	}
	clock.Add((9 * time.Minute).Milliseconds())
	retry, err := m.beginBlockWrite(ctx, "p", j.ID, j.Files[0].ID, actor, block)
	if err != nil || retry.IntentID != first.IntentID || !retry.Deadline.Equal(first.Deadline) {
		t.Fatalf("retry extended write lifetime: %+v %v", retry, err)
	}
	clock.Store(first.Deadline.UnixMilli())
	retry, err = m.beginBlockWrite(ctx, "p", j.ID, j.Files[0].ID, actor, block)
	if err != nil || retry.IntentID == first.IntentID {
		t.Fatalf("expired intent reused: %+v %v", retry, err)
	}
	var encoded int64
	if err := m.db.QueryRow(`SELECT encoded_bytes FROM import_source_capacity WHERE scope='global'`).Scan(&encoded); err != nil || encoded != 2*block.EncodedBytes {
		t.Fatalf("orphan retry capacity not reserved: %d %v", encoded, err)
	}
	var state string
	if err := m.db.QueryRow(`SELECT state FROM import_source_writes WHERE id=$1`, first.IntentID).Scan(&state); err != nil || state != "retired" {
		t.Fatal("expired ownership not retained", err)
	}
	if err := m.registerBlock(ctx, first, importsource.Ref{Key: "late", SHA256: block.EncodedSHA256, Bytes: block.EncodedBytes}, actor); err == nil {
		t.Fatal("expired write registered")
	}
	if err := m.registerBlock(ctx, retry, importsource.Ref{Key: "current", SHA256: block.EncodedSHA256, Bytes: block.EncodedBytes}, actor); err != nil {
		t.Fatal(err)
	}
	// An accepted descriptor remains idempotent and only counts one uploaded block.
	status, err := m.loadJob(ctx, "p", j.ID)
	if err != nil || status.Files[0].UploadedBlocks != 1 {
		t.Fatal("retry changed source counter", err)
	}
	if _, err := m.db.Exec(`UPDATE import_uploads SET state='cancelled',revision=revision+1 WHERE id=$1`, j.ID); err != nil {
		t.Fatal(err)
	}
	scopes, err := m.listImportSourceCleanup(ctx, "p", 10)
	if err != nil || len(scopes) != 1 {
		t.Fatal("cleanup scope missing", err)
	}
	fenced, err := m.fenceImportSourceCleanup(ctx, j.SourceScope, scopes[0].Revision)
	if err != nil {
		t.Fatal(err)
	}
	clock.Store(fenced.After.UnixMilli())
	if err := m.deferImportSourceCleanup(ctx, fenced.Scope, fenced.Revision, clockTime(clock)); err != nil {
		t.Fatal(err)
	}
	clock.Add(importSourceLateWriteWindow.Milliseconds())
	scopes, err = m.listImportSourceCleanup(ctx, "p", 10)
	if err != nil || len(scopes) != 1 {
		t.Fatal("cleanup rescan missing", err)
	}
	for range 2 {
		if err := m.settleImportSourceCleanup(ctx, scopes[0].Scope, scopes[0].Revision); err != nil {
			t.Fatal(err)
		}
	}
	for _, scope := range []string{"global", "tenant:tenant", "project:p"} {
		var encoded, decoded, metadata, reserved int64
		if err := m.db.QueryRow(`SELECT encoded_bytes,decoded_bytes,metadata_bytes,reserved_jobs FROM import_source_capacity WHERE scope=$1`, scope).Scan(&encoded, &decoded, &metadata, &reserved); err != nil || encoded != 0 || decoded != 0 || metadata != 0 || reserved != 0 {
			t.Fatalf("retry reservation not released exactly once for %s: %d %d %d %d %v", scope, encoded, decoded, metadata, reserved, err)
		}
	}
}

func TestImportActiveLimitExcludesTerminalReservations(t *testing.T) {
	t.Parallel()
	m, actor, _ := importMetadataFixture(t, false)
	ctx := context.Background()
	m.sourceLimits.ActiveJobs = 1
	manifest, _ := importTestSource(t, "native", "empty.jsonl", "events", nil)
	a, err := m.createJob(ctx, "p", actor, importCreateRequest{Manifest: manifest, IdempotencyKey: "a"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.createJob(ctx, "q", actor, importCreateRequest{Manifest: manifest, IdempotencyKey: "b"}); err == nil {
		t.Fatal("active limit exceeded")
	}
	if _, err := m.db.Exec(`UPDATE import_uploads SET state='completed' WHERE id=$1`, a.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := m.createJob(ctx, "q", actor, importCreateRequest{Manifest: manifest, IdempotencyKey: "b"}); err != nil {
		t.Fatal("terminal retained source consumed active execution slot", err)
	}
	var retained int
	if err := m.db.QueryRow(`SELECT reserved_jobs FROM import_source_capacity WHERE scope='global'`).Scan(&retained); err != nil || retained != 2 {
		t.Fatal("terminal source capacity released before cleanup", err)
	}
}

func TestImportPublishedFinalProgressIsAtomicAndReplayable(t *testing.T) {
	t.Parallel()
	m, actor, _ := importMetadataFixture(t, false)
	ctx := context.Background()
	manifest, block := importTestSource(t, "native", "events.jsonl", "events", []byte("{}\n"))
	j, err := m.createJob(ctx, "p", actor, importCreateRequest{Manifest: manifest, IdempotencyKey: "source"})
	if err != nil {
		t.Fatal(err)
	}
	w, err := m.beginBlockWrite(ctx, "p", j.ID, j.Files[0].ID, actor, block)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.registerBlock(ctx, w, importsource.Ref{Key: "immutable", SHA256: block.EncodedSHA256, Bytes: block.EncodedBytes}, actor); err != nil {
		t.Fatal(err)
	}
	if err := m.submitJob(ctx, "p", j.ID, actor); err != nil {
		t.Fatal(err)
	}
	outcome := &lakeapi.ImportChunkOutcome{
		Key:            lakeapi.ImportChunkKey{Scope: lakeapi.HostedProjectScope{Key: lakeapi.ProjectWriteKey{ProjectID: "p"}}, JobID: j.ID, FileID: j.Files[0].ID, Start: 0, ExpectedEnd: block.DecodedBytes, Phase: "final-bytes"},
		ManifestSHA256: j.ManifestSHA256, SourceID: j.SourceID, Format: "native", InputSHA256: block.DecodedSHA256,
		Next: lakeapi.ImportFileCheckpoint{Generation: 1, Offset: block.DecodedBytes, LineNumber: 1, Completed: true, Counts: importer.ImportCounts{Rows: 1, Accepted: 1}}, AccountedAt: m.rules.clock(),
	}
	for range 2 {
		tx, err := m.db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := m.publishImportProgressTx(ctx, tx, lakeapi.NativeCommitEvidence{Import: outcome}); err != nil {
			tx.Rollback()
			t.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	got, err := m.loadJob(ctx, "p", j.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != "completed" || got.CleanupState != "pending" || got.Files[0].Counts.Accepted != 1 || got.Files[0].Progress.DecodedOffset != block.DecodedBytes {
		t.Fatalf("final proof did not atomically settle job: %+v", got)
	}
	outcome.Next.Generation = 3
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if err := m.publishImportProgressTx(ctx, tx, lakeapi.NativeCommitEvidence{Import: outcome}); err == nil {
		t.Fatal("stale predecessor accepted")
	}
}
