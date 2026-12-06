package output

import (
	"bytes"
	"compress/gzip"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/auth"
	"github.com/olup/porcupine/internal/exportstore"
	lakeapi "github.com/olup/porcupine/internal/lake"
	"github.com/olup/porcupine/internal/usage"
)

type exportSnapshotFixture struct {
	snapshot lakeapi.ExportSnapshot
	read     func(lakeapi.ExportSnapshot, lakeapi.ExportStreamCallbacks) error
}

func (f exportSnapshotFixture) CaptureExportSnapshot(context.Context, string) (lakeapi.ExportSnapshot, error) {
	return f.snapshot, nil
}

func (f exportSnapshotFixture) ExportAtSnapshot(_ context.Context, _, _ string, _ map[string]string, snapshot lakeapi.ExportSnapshot, _ int64, callbacks lakeapi.ExportStreamCallbacks) (lakeapi.ExportStreamResult, error) {
	cols := []lakeapi.AnalyticsResultColumn{{Name: "value", Type: "VARCHAR"}}
	if err := callbacks.Columns(cols); err != nil {
		return lakeapi.ExportStreamResult{}, err
	}
	if f.read != nil {
		if err := f.read(snapshot, callbacks); err != nil {
			return lakeapi.ExportStreamResult{}, err
		}
	}
	return lakeapi.ExportStreamResult{Columns: cols, Rows: 1}, nil
}

func sharedExportPostgresFixture(t *testing.T, ctx context.Context) (*sql.DB, *exportTestS3, ExportConfig, ExportDependencies) {
	t.Helper()
	db, err := sql.Open("pgx", pipelinePostgresDSN(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	_, err = db.ExecContext(ctx, `
CREATE TABLE tenants(id TEXT PRIMARY KEY);
CREATE TABLE projects(id TEXT PRIMARY KEY, tenant_id TEXT NOT NULL REFERENCES tenants(id));
CREATE TABLE tenant_deletions(tenant_id TEXT PRIMARY KEY);
CREATE TABLE project_deletions(project_id TEXT PRIMARY KEY,tenant_id TEXT);
CREATE TABLE access_keys(id TEXT PRIMARY KEY, revoked_at TEXT);
CREATE TABLE test_export_activity(project_id TEXT,attempt_id TEXT PRIMARY KEY);
CREATE TABLE hosted_jobs(project_id TEXT,kind TEXT,unit_key TEXT,input_ref TEXT,state TEXT DEFAULT 'pending');
CREATE UNIQUE INDEX test_export_units ON hosted_jobs(project_id,kind,unit_key) WHERE state<>'done';
CREATE TABLE managed_artifact_ownership(tenant_id TEXT,project_id TEXT,kind TEXT,storage_id TEXT,object_key TEXT,upload_id TEXT,PRIMARY KEY(tenant_id,project_id,kind,storage_id,object_key,upload_id));
INSERT INTO tenants VALUES('tenant');
INSERT INTO projects VALUES ('a','tenant'),('b','tenant');
INSERT INTO access_keys VALUES('reader',NULL);
`+ExportPostgresSchemaV1+usage.ControlSchema)
	if err != nil {
		t.Fatal(err)
	}
	fake := &exportTestS3{}
	server := httptest.NewServer(fake)
	t.Cleanup(server.Close)
	config := ExportConfig{MaxExecutionSeconds: 20, S3: exportstore.Config{Region: "us-east-1", Bucket: "private-exports", Prefix: "isolated", Endpoint: server.URL, AccessKeyID: "key", SecretAccessKey: "secret", UsePathStyle: true}}
	load := func(context.Context, string) (auth.Principal, error) { return fixtureActor(), nil }
	enqueue := func(ctx context.Context, tx *sql.Tx, project, unit, ref string) error {
		_, err := tx.ExecContext(ctx, `INSERT INTO hosted_jobs(project_id,kind,unit_key,input_ref) VALUES($1,'export',$2,$3) ON CONFLICT DO NOTHING`, project, unit, ref)
		return err
	}
	d := ExportDependencies{
		Control: db, Clock: time.Now, EnqueueHostedJob: enqueue, Usage: usage.NewRecorder(db, "test-hosted-export", time.Now),
		SnapshotCut: func(ctx context.Context, project string, commit func(context.Context, ExportControlTx) error) error {
			var tickets int
			if err := db.QueryRowContext(ctx, `SELECT count(*) FROM test_export_activity WHERE project_id=$1`, project).Scan(&tickets); err != nil {
				return err
			}
			if tickets != 1 {
				t.Errorf("native capture activity count=%d", tickets)
			}
			run := func(ctx context.Context, work func(context.Context, *sql.Tx) error) error {
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					return err
				}
				defer tx.Rollback()
				if err = work(ctx, tx); err != nil {
					return err
				}
				return tx.Commit()
			}
			if err := commit(ctx, run); err != nil {
				return err
			}
			var jobs int
			if err := db.QueryRowContext(ctx, `SELECT count(*) FROM export_jobs WHERE project_id=$1`, project).Scan(&jobs); err != nil {
				return err
			}
			if jobs != 1 {
				t.Errorf("snapshot cut released before job was persisted: %d", jobs)
			}
			return nil
		},
		LoadActor: load, LoadActorTx: func(ctx context.Context, _ *sql.Tx, id string) (auth.Principal, error) { return load(ctx, id) },
		CurrentActorTx: func(_ context.Context, _ *sql.Tx, actor auth.Principal) (auth.Principal, error) { return actor, nil },
		RequireActive:  func(context.Context, string) error { return nil },

		BeginActivity: func(ctx context.Context, _ string) (context.Context, func(), bool) { return ctx, func() {}, true },
		Acquire:       func(context.Context) (func(), bool) { return func() {}, true },
		BeginAttemptTx: func(ctx context.Context, tx *sql.Tx, project, attempt string) error {
			if _, err := lockActiveExportProject(ctx, tx, project); err != nil {
				return err
			}
			_, err := tx.ExecContext(ctx, `INSERT INTO test_export_activity VALUES($1,$2)`, project, attempt)
			return err
		},
		EndAttempt: func(ctx context.Context, project, attempt string) error {
			_, err := db.ExecContext(ctx, `DELETE FROM test_export_activity WHERE project_id=$1 AND attempt_id=$2`, project, attempt)
			return err
		},
	}
	return db, fake, config, d
}

func TestSharedPostgresExportRetryFencesPreviousAttemptAndAccountsOnce(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	db, fake, config, d := sharedExportPostgresFixture(t, ctx)
	enqueue := d.EnqueueHostedJob
	admitted := lakeapi.ExportSnapshot{CatalogID: "catalog-a", Version: 8}
	a, err := NewPostgresExports(d, exportSnapshotFixture{snapshot: admitted}, &config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(a.Close)
	b, err := NewPostgresExports(d, exportSnapshotFixture{
		snapshot: lakeapi.ExportSnapshot{CatalogID: admitted.CatalogID, Version: admitted.Version + 1},
		read: func(snapshot lakeapi.ExportSnapshot, cb lakeapi.ExportStreamCallbacks) error {
			if snapshot != admitted {
				t.Errorf("retry used snapshot %+v, want %+v", snapshot, admitted)
			}
			return cb.Row([]json.RawMessage{json.RawMessage(`"data"`)})
		},
	}, &config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(b.Close)
	request := ExportRequest{IdempotencyKey: "same-request", SQL: "SELECT value FROM events"}
	job, err := a.Submit(ctx, "a", request, fixtureActor())
	if err != nil || job.Consistency != retainedExportConsistency {
		t.Fatalf("submit: %+v %v", job, err)
	}
	if same, err := b.Submit(ctx, "a", request, fixtureActor()); err != nil || same.ID != job.ID {
		t.Fatalf("cross-worker idempotency: %+v %v", same, err)
	}
	var ref string
	if err := db.QueryRowContext(ctx, `SELECT input_ref FROM hosted_jobs WHERE project_id='a' AND kind='export' AND unit_key=$1`, exportUnitKey(job.ID)).Scan(&ref); err != nil || ref != job.ID {
		t.Fatalf("admission did not persist the unit: %q %v", ref, err)
	}
	if _, err = db.ExecContext(ctx, `DELETE FROM hosted_jobs WHERE project_id='a'`); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := b.ScheduleHostedJobs(ctx, enqueue); err != nil {
			t.Fatal(err)
		}
	}
	var units int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM hosted_jobs WHERE project_id='a' AND input_ref=$1`, job.ID).Scan(&units); err != nil || units != 1 {
		t.Fatalf("reconciliation unit count=%d: %v", units, err)
	}
	if done, err := b.RunHostedJob(ctx, "b", job.ID, nil); !done || err != nil {
		t.Fatalf("another project could execute export: done=%t err=%v", done, err)
	}
	if _, err := b.Get(ctx, "b", job.ID); err == nil {
		t.Fatal("another project could read the export")
	}
	queued, ok := a.nextQueuedExport(ctx)
	if !ok {
		t.Fatal("queued export missing")
	}
	first, err := a.claimExport(ctx, queued, nil)
	if err != nil {
		t.Fatal(err)
	}
	if done, err := b.RunHostedJob(ctx, "a", job.ID, nil); done || err != nil {
		t.Fatalf("live attempt reclaimed: done=%t err=%v", done, err)
	}
	sink := newExportSink(ctx, a, first)
	if err = sink.setColumns([]lakeapi.AnalyticsResultColumn{{Name: "value"}}); err != nil {
		t.Fatal(err)
	}
	if err = sink.writeRow([]json.RawMessage{json.RawMessage(`"old attempt"`)}); err != nil {
		t.Fatal(err)
	}
	if err = sink.finish(); err != nil {
		t.Fatal(err)
	}
	lostQueue := errors.New("queue lease lost")
	if err = a.publishExport(ctx, first, lakeapi.ExportStreamResult{}, sink, func(context.Context, *sql.Tx) error { return lostQueue }); !errors.Is(err, lostQueue) {
		t.Fatalf("lost queue lease permitted publication: %v", err)
	}
	var state ExportState
	if err := db.QueryRowContext(ctx, `SELECT state FROM export_jobs WHERE id=$1`, job.ID).Scan(&state); err != nil || state != ExportRunning {
		t.Fatalf("queue fence changed domain state: %s %v", state, err)
	}
	if _, err = db.ExecContext(ctx, `UPDATE export_jobs SET lease_until=clock_timestamp()-interval '1 second' WHERE id=$1`, job.ID); err != nil {
		t.Fatal(err)
	}
	if done, err := b.RunHostedJob(ctx, "a", job.ID, nil); !done || err != nil {
		t.Fatalf("reclaim: done=%t err=%v", done, err)
	}
	current, err := b.loadExport(ctx, "a", job.ID)
	if err != nil || current.Attempts != 2 || current.State != ExportSucceeded || current.AttemptID == first.AttemptID || current.Snapshot != admitted {
		t.Fatalf("reclaimed job: %+v %v", current, err)
	}
	if err = a.publishExport(ctx, first, lakeapi.ExportStreamResult{}, sink, nil); !errors.Is(err, errExportCanceled) {
		t.Fatalf("stale attempt published: %v", err)
	}
	if done, err := b.RunHostedJob(ctx, "a", job.ID, nil); !done || err != nil {
		t.Fatalf("completed unit replay: done=%t err=%v", done, err)
	}
	var published int64
	if err = db.QueryRowContext(ctx, `SELECT sum(export_bytes) FROM usage_rollups WHERE project_id='a'`).Scan(&published); err != nil || published <= 0 || published != current.Bytes {
		t.Fatalf("usage=%d export=%d: %v", published, current.Bytes, err)
	}
	var tickets int
	if err = db.QueryRowContext(ctx, `SELECT count(*) FROM test_export_activity`).Scan(&tickets); err != nil || tickets != 1 {
		t.Fatalf("stale actual-return ticket count=%d: %v", tickets, err)
	}
	a.finishExportActivity(first.ProjectID, first.AttemptID)
	if err = db.QueryRowContext(ctx, `SELECT count(*) FROM test_export_activity`).Scan(&tickets); err != nil || tickets != 0 {
		t.Fatalf("activity ticket count after return=%d: %v", tickets, err)
	}
	fake.mu.Lock()
	objects, deletes := len(fake.objects), fake.deletes
	fake.mu.Unlock()
	if objects != 2 || deletes != 0 {
		t.Fatalf("published objects=%d cleanup deletes=%d", objects, deletes)
	}

	expired, err := a.Submit(ctx, "b", request, fixtureActor())
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.ExecContext(ctx, `INSERT INTO export_external_authority(job_id,tenant_id,issuer,expires_at_ms) VALUES($1,'tenant','https://issuer.example',$2)`, expired.ID, time.Now().Add(-time.Minute).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	if err := b.ScheduleHostedJobs(ctx, enqueue); err != nil {
		t.Fatal(err)
	}
	if done, err := b.RunHostedJob(ctx, "b", expired.ID, nil); !done || err != nil {
		t.Fatalf("expired authority not settled: done=%t err=%v", done, err)
	}
	expired, err = b.Get(ctx, "b", expired.ID)
	if err != nil || expired.State != ExportExpired || expired.Error != "authorization_expired" || expired.Attempts != 0 {
		t.Fatalf("external authorization expiration: %+v %v", expired, err)
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if err = StageExportProjectCleanupTx(ctx, tx, "a"); err != nil {
		t.Fatal(err)
	}
	if err = tx.Commit(); err != nil {
		t.Fatal(err)
	}
	inventory := func() []HostedDeletionArtifact {
		t.Helper()
		tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		items, err := b.HostedDeletionInventory(ctx, tx, "tenant", "a")
		if err != nil {
			t.Fatal(err)
		}
		return items
	}
	artifacts := inventory()
	if len(artifacts) != 2 {
		t.Fatalf("retained artifact inventory: %+v", artifacts)
	}
	for _, artifact := range artifacts {
		if err := b.DeleteHostedArtifact(ctx, artifact); err != nil {
			t.Fatal(err)
		}
	}
	if got := inventory(); len(got) != 0 {
		t.Fatalf("provider still has retained artifacts: %+v", got)
	}
	if _, err = b.Get(ctx, "b", expired.ID); err != nil {
		t.Fatalf("targeted deletion affected another project: %v", err)
	}
	if _, err = db.ExecContext(ctx, `UPDATE export_jobs SET retire_after=clock_timestamp()-interval '1 second' WHERE id=$1`, expired.ID); err != nil {
		t.Fatal(err)
	}
	if err := b.ScheduleHostedJobs(ctx, enqueue); err != nil {
		t.Fatal(err)
	}
	if _, err = b.Get(ctx, "b", expired.ID); err == nil {
		t.Fatal("settled export persisted after the idempotency horizon")
	}
	_, err = db.ExecContext(ctx, `INSERT INTO export_jobs(id,project_id,actor_id,sql,parameters,format,idempotency_hash,request_hash,state,snapshot_catalog_id,snapshot_version,created_at)
SELECT 'owned-'||slot,'b','reader','','{}','jsonl','owned-'||slot,'fixture','succeeded','catalog-b',1,'now'
FROM generate_series(1,$1::integer) AS slot`, maxHostedProjectOwnedExports)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = b.Submit(ctx, "b", request, fixtureActor()); err == nil || err.Error() != "retained export capacity is full" {
		t.Fatalf("retained export capacity permitted another job: %v", err)
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if len(fake.objects) != 0 || fake.deletes != 2 {
		t.Fatalf("deleted project objects=%d cleanup deletes=%d", len(fake.objects), fake.deletes)
	}
}

func TestSharedPostgresExportRecoversEarlyCheckpoints(t *testing.T) {
	t.Parallel()
	for _, checkpoint := range []struct {
		name                                    string
		keyOnly, unknownUpload, multipart, part bool
	}{
		{name: "claim-before-file"},
		{name: "file-key-reserved", keyOnly: true},
		{name: "multipart-initiation-unknown", keyOnly: true, unknownUpload: true},
		{name: "multipart-initiated", multipart: true},
		{name: "multipart-part-persisted", multipart: true, part: true},
	} {
		t.Run(checkpoint.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			db, fake, config, d := sharedExportPostgresFixture(t, ctx)
			admitted := lakeapi.ExportSnapshot{CatalogID: "catalog-a", Version: 8}
			a, err := NewPostgresExports(d, exportSnapshotFixture{snapshot: admitted}, &config)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(a.Close)
			job, err := a.Submit(ctx, "a", ExportRequest{IdempotencyKey: checkpoint.name, SQL: "SELECT value FROM events"}, fixtureActor())
			if err != nil {
				t.Fatal(err)
			}
			queued, err := a.loadExport(ctx, "a", job.ID)
			if err != nil {
				t.Fatal(err)
			}
			first, err := a.claimExport(ctx, queued, nil)
			if err != nil {
				t.Fatal(err)
			}
			var abandoned exportArtifact
			if checkpoint.keyOnly {
				// Simulate the boundary between the durable exact-key
				// reservation and committing the remote multipart upload ID.
				key := job.ID + "/" + first.AttemptID + "/part-000001.jsonl.gz"
				if err := a.withExportAttempt(ctx, first, func(exec exportExecer) error {
					_, err := exec.ExecContext(ctx, `INSERT INTO export_files(job_id,attempt_id,file_index,object_key,storage_id)
VALUES($1,$2,1,$3,$4)`, job.ID, first.AttemptID, key, a.store.OwnershipID())
					return err
				}); err != nil {
					t.Fatal(err)
				}
				if checkpoint.unknownUpload {
					// Begin committed remotely, but its ID never made it to PG.
					upload, err := a.store.Begin(ctx, key)
					if err != nil || upload.ID() == "" {
						t.Fatalf("remote multipart initiation: %v", err)
					}
				}
				artifacts, err := a.exportArtifacts(ctx, job.ID, first.AttemptID)
				if err != nil || len(artifacts) != 1 || artifacts[0].Key != key || artifacts[0].UploadID != "" || artifacts[0].Complete {
					t.Fatalf("exact-key checkpoint: %+v %v", artifacts, err)
				}
				abandoned = artifacts[0]
			} else if checkpoint.multipart {
				sink := newExportSink(ctx, a, first)
				if err = sink.setColumns([]lakeapi.AnalyticsResultColumn{{Name: "value"}}); err != nil {
					t.Fatal(err)
				}
				if err = sink.writeRow([]json.RawMessage{json.RawMessage(`"abandoned"`)}); err != nil {
					t.Fatal(err)
				}
				if checkpoint.part {
					// Feed the real multipart writer a full part. This is the
					// provider checkpoint after an upload part, before Complete.
					if n, err := sink.current.upload.Write(make([]byte, exportstore.PartSize)); err != nil || n != exportstore.PartSize {
						t.Fatalf("partial write=%d: %v", n, err)
					}
				}
				artifacts, err := a.exportArtifacts(ctx, job.ID, first.AttemptID)
				if err != nil || len(artifacts) != 1 || artifacts[0].UploadID == "" || artifacts[0].Complete {
					t.Fatalf("multipart checkpoint: %+v %v", artifacts, err)
				}
				abandoned = artifacts[0]
				fake.mu.Lock()
				parts, exists := fake.parts[abandoned.UploadID]
				fake.mu.Unlock()
				if !exists || checkpoint.part != (len(parts) == 1) {
					t.Fatalf("provider checkpoint exists=%t parts=%d", exists, len(parts))
				}
			} else {
				artifacts, err := a.exportArtifacts(ctx, job.ID, first.AttemptID)
				if err != nil || len(artifacts) != 0 {
					t.Fatalf("claim-before-file checkpoint: %+v %v", artifacts, err)
				}
			}
			var metered int64
			if err = db.QueryRowContext(ctx, `SELECT coalesce(sum(export_bytes),0) FROM usage_rollups WHERE project_id='a'`).Scan(&metered); err != nil || metered != 0 {
				t.Fatalf("interrupted attempt metered=%d: %v", metered, err)
			}

			// Drop the domain instance without finalizing its running attempt,
			// then expire the persisted lease rather than sleeping for it.
			a.Close()
			if _, err = db.ExecContext(ctx, `UPDATE export_jobs SET lease_until=clock_timestamp()-interval '1 second' WHERE id=$1`, job.ID); err != nil {
				t.Fatal(err)
			}
			b, err := NewPostgresExports(d, exportSnapshotFixture{
				snapshot: lakeapi.ExportSnapshot{CatalogID: admitted.CatalogID, Version: admitted.Version + 1},
				read: func(snapshot lakeapi.ExportSnapshot, cb lakeapi.ExportStreamCallbacks) error {
					if snapshot != admitted {
						t.Errorf("retry snapshot=%+v, want %+v", snapshot, admitted)
					}
					return cb.Row([]json.RawMessage{json.RawMessage(`"winner"`)})
				},
			}, &config)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(b.Close)
			for range 2 {
				if done, err := b.RunHostedJob(ctx, "a", job.ID, nil); !done || err != nil {
					t.Fatalf("recovery or queue replay: done=%t err=%v", done, err)
				}
			}
			current, err := b.loadExport(ctx, "a", job.ID)
			if err != nil || current.State != ExportSucceeded || current.Attempts != 2 || current.AttemptID == first.AttemptID || current.Snapshot != admitted ||
				current.StartedAt != first.StartedAt || current.Rows != 1 || current.FileCount != 1 || current.CleanupPending {
				t.Fatalf("recovered export: %+v %v", current, err)
			}
			if err = db.QueryRowContext(ctx, `SELECT coalesce(sum(export_bytes),0) FROM usage_rollups WHERE project_id='a'`).Scan(&metered); err != nil || metered != current.Bytes || metered <= 0 {
				t.Fatalf("metered=%d, export bytes=%d: %v", metered, current.Bytes, err)
			}
			stale, err := b.exportArtifacts(ctx, job.ID, first.AttemptID)
			if err != nil || len(stale) != 0 {
				t.Fatalf("abandoned checkpoints not retired: %+v %v", stale, err)
			}
			var tickets int
			if err := db.QueryRowContext(ctx, `SELECT count(*) FROM test_export_activity WHERE attempt_id=$1`, first.AttemptID).Scan(&tickets); err != nil || tickets != 1 {
				t.Fatalf("recovery discarded unreturned activity=%d: %v", tickets, err)
			}
			var owned int
			if err := db.QueryRowContext(ctx, `SELECT count(*) FROM managed_artifact_ownership WHERE project_id='a' AND kind='export'`).Scan(&owned); err != nil {
				t.Fatal(err)
			}
			if checkpoint.multipart || checkpoint.keyOnly {
				var key, upload, namespace string
				err = db.QueryRowContext(ctx, `SELECT object_key,upload_id,storage_id FROM managed_artifact_ownership WHERE project_id='a' AND kind='export'`).Scan(&key, &upload, &namespace)
				if err != nil || owned != 1 || key != abandoned.Key || upload != abandoned.UploadID || namespace != b.store.OwnershipID() {
					t.Fatalf("abandoned ownership count=%d key=%q upload=%q: %v", owned, key, upload, err)
				}
			} else if owned != 0 {
				t.Fatalf("claim-before-file retained %d nonexistent objects", owned)
			}
			winner, err := b.exportArtifacts(ctx, job.ID, current.AttemptID)
			if err != nil || len(winner) != 1 || !winner[0].Complete || winner[0].Rows != 1 || winner[0].Bytes != current.Bytes {
				t.Fatalf("published manifest: %+v %v", winner, err)
			}
			fake.mu.Lock()
			body := fake.objects["/private-exports/isolated/"+winner[0].Key]
			objectCount, pending, aborts, completes := len(fake.objects), len(fake.parts), fake.aborts, fake.completes
			fake.mu.Unlock()
			wantAborts := 0
			if checkpoint.multipart || checkpoint.unknownUpload {
				wantAborts = 1
			}
			if objectCount != 1 || pending != 0 || aborts != wantAborts || completes != 1 {
				t.Fatalf("provider objects=%d pending=%d aborts=%d completes=%d", objectCount, pending, aborts, completes)
			}
			reader, err := gzip.NewReader(bytes.NewReader(body))
			if err != nil {
				t.Fatal(err)
			}
			decoded, err := io.ReadAll(reader)
			reader.Close()
			if err != nil || string(decoded) != "{\"value\":\"winner\"}\n" || int64(len(decoded)) != current.DecodedBytes {
				t.Fatalf("recovered content=%q bytes=%d: %v", decoded, current.DecodedBytes, err)
			}
		})
	}
}
