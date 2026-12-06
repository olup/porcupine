package porcupine

import (
	"database/sql"
	"errors"
	"net/http/httptest"
	"testing"
	"time"

	eventapi "github.com/olup/porcupine/internal/event"
	lakeapi "github.com/olup/porcupine/internal/lake"
)

func TestDuckLakeS3SharedPostgresHostedImportUploads(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	fixture := nativeS3Fixture(t)
	dsn := sharedPostgresDSN(t)
	start := func() *sharedJourneyNode {
		t.Helper()
		lake := lakeapi.DuckLakeConfig{Directory: t.TempDir(), PostgresURL: dsn, S3: &fixture.storage, MemoryLimitMB: 128, Threads: 1, MaxOpenProjects: 2, MaintenanceInterval: 24 * time.Hour, CleanupGrace: 10 * 24 * time.Hour, RestoreWindow: 24 * time.Hour, RestoreMaxReaderTime: time.Hour, RestoreSafetyMargin: time.Hour}
		s, err := Open(Config{Profile: ProfileHosted, AcceptanceMode: AcceptanceModeBuffered, BootstrapToken: adminToken, Shared: &SharedConfig{DatabaseURL: dsn}, DuckLake: &lake})
		if err != nil {
			t.Fatal(err)
		}
		s.hosted.stopRecovery()
		<-s.hosted.recoveryDone
		s.hosted.stopRecovery = nil
		host := httptest.NewServer(s.Handler())
		t.Cleanup(func() {
			host.Close()
			if err := s.Close(); err != nil {
				t.Error(err)
			}
		})
		return &sharedJourneyNode{service: s, host: host}
	}
	a, b := start(), start()
	db := a.service.control
	native := a.service.hosted.native
	// Emulate an existing control-plane project with no analytical catalog yet.
	project := eventapi.NewID()
	if _, err := db.Exec(`INSERT INTO projects(id,tenant_id,name,created_at,ingestion_mode) VALUES($1,$2,'first historical write',$3,'mixed')`, project, defaultTenantID, now()); err != nil {
		t.Fatal(err)
	}
	nativeKey := lakeapi.ProjectWriteKey{SourceID: native.Config.SharedSourceID, ProjectID: project}
	if _, err := native.LookupHostedProjectExisting(t.Context(), nativeKey); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("fixture already has native project: %v", err)
	}
	other, _ := sharedJourneyProject(t, b.host.URL, defaultTenantID, "other project")
	keyID, token := sharedJourneyKey(t, a.host.URL, project, []string{"imports:write", "events:write", "events:read"})
	_, foreign := sharedJourneyKey(t, b.host.URL, other, []string{"imports:write", "events:write", "events:read"})
	data := importTestRow("fresh-historical-only")
	manifest, block := importTestSource(t, "posthog", "events.jsonl", "events", data)
	job := importTestCreate(t, a.service, project, token, "fresh-project", manifest)
	importTestPut(t, a.service, project, job, job.Files[0], token, block, data, 200)
	importTestSubmit(t, a.service, project, token, job)
	// The request only sealed the immutable source; no native catalog was needed.
	if _, err := native.LookupHostedProjectExisting(t.Context(), nativeKey); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("upload initialized native state: %v", err)
	}
	if _, err := db.Exec(`CREATE FUNCTION reject_async_import_checkpoint() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'checkpoint interrupted'; END $$;
CREATE TRIGGER reject_async_import_checkpoint BEFORE UPDATE ON import_upload_files FOR EACH ROW EXECUTE FUNCTION reject_async_import_checkpoint()`); err != nil {
		t.Fatal(err)
	}
	if _, err := a.service.imports.runImportQuantum(t.Context(), project); err == nil {
		t.Fatal("publication fault unexpectedly succeeded")
	}
	scope, err := native.LookupHostedProjectExisting(t.Context(), nativeKey)
	if err != nil {
		t.Fatal("first import did not initialize native project", err)
	}
	original, err := native.PendingNativeEffects(t.Context(), scope, 0, 2)
	if err != nil || len(original.Evidence) != 1 || original.Evidence[0].Import.Key.Phase != "final-bytes" || original.Evidence[0].AcceptedImport != 1 || original.AcknowledgedThrough != 0 {
		t.Fatalf("missing atomic final native batch: %+v %v", original, err)
	}
	before := importTestStored(t, a.service, project, job)
	if before.Progress.DecodedOffset != 0 || before.Files[0].Counts.Accepted != 0 {
		t.Fatal("failed publication advanced metadata", before)
	}
	// The already committed proof must publish even after authority is revoked.
	if _, err = db.Exec(`UPDATE access_keys SET revoked_at=$1 WHERE id=$2`, now(), keyID); err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(`DROP TRIGGER reject_async_import_checkpoint ON import_upload_files; DROP FUNCTION reject_async_import_checkpoint()`); err != nil {
		t.Fatal(err)
	}
	if _, err = b.service.imports.runImportQuantum(t.Context(), project); err != nil {
		t.Fatal("cold worker failed to publish admitted proof", err)
	}
	completed := importTestStored(t, b.service, project, job)
	if completed.State != "completed" || completed.Files[0].Counts.Accepted != 1 || completed.Files[0].Counts.Duplicates != 0 || completed.Files[0].Progress.Generation != 1 {
		t.Fatalf("replay reclassified accepted proof: %+v", completed)
	}
	public := importTestJob(t, importTestRequest(t, b.service, "GET", importTestBase(project, job.ID), adminToken, nil, nil, 200))
	if public.State != "completed" || !public.Processing.Complete || !public.Delivery.Ready {
		t.Fatalf("published final delivery not ready: %+v", public)
	}
	if _, err = b.service.imports.runImportQuantum(t.Context(), project); err != nil {
		t.Fatal(err)
	}
	after, err := native.PendingNativeEffects(t.Context(), scope, 0, 2)
	if err != nil || len(after.Evidence) != 1 || after.Evidence[0].ProofFingerprint != original.Evidence[0].ProofFingerprint || after.AcknowledgedThrough != 1 {
		t.Fatalf("recovery changed native proof: %+v %v", after, err)
	}
	var imported, outputJobs int64
	if err = db.QueryRow(`SELECT coalesce(sum(import_events),0) FROM usage_rollups WHERE tenant_id=$1`, defaultTenantID).Scan(&imported); err != nil || imported != 1 {
		t.Fatal("usage replayed", imported, err)
	}
	if err = db.QueryRow(`SELECT count(*) FROM pipeline_effect_jobs`).Scan(&outputJobs); err != nil || outputJobs != 0 {
		t.Fatal("import created destinations", outputJobs, err)
	}
	// b published a's native proof, but its query manifest may still precede
	// the remote import commit until the next catalog poll and refresh.
	deadline := time.NewTimer(b.service.hosted.native.Config.QueryOwnedPollInterval + 10*time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		result := sharedJourneyQuery(t, b.host.URL, project, adminToken, "SELECT count(*) AS n FROM events WHERE is_imported=1 AND timestamp='2020-01-02T03:04:05Z'", 200)
		count := result["result"].(map[string]any)["data"].([]any)[0].(map[string]any)["n"]
		if count == "1" {
			break
		}
		if count != "0" {
			t.Fatal("unexpected imported history count", result)
		}
		select {
		case <-deadline.C:
			t.Fatal("history/timestamp lost after query manifest refresh window", result)
		case <-ticker.C:
		}
	}
	result := sharedJourneyQuery(t, b.host.URL, other, foreign, "SELECT count(*) AS n FROM events", 200)
	if result["result"].(map[string]any)["data"].([]any)[0].(map[string]any)["n"] != "0" {
		t.Fatal("cross-project import", result)
	}
	if err = checkSharedImportMetadata(t.Context(), db); err != nil {
		t.Fatal(err)
	}
}
