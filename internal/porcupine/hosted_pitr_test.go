package porcupine

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	eventapi "github.com/olup/porcupine/internal/event"
	"github.com/olup/porcupine/internal/importer"
	lakeapi "github.com/olup/porcupine/internal/lake"
)

const pitrRestorePoint = "before_event_mutations"

func TestSharedHostedPostgresPITR(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	runSharedHostedPostgresPITR(t, HostedLiveWriterDuckDB)
}

func TestSharedHostedPostgresPITRDirect(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	runSharedHostedPostgresPITR(t, HostedLiveWriterDirect)
}

func TestSharedHostedPostgresPITRDirectCompaction(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	bin := os.Getenv("PORCUPINE_TEST_PITR_POSTGRES_BIN")
	if bin == "" {
		t.Skip("run make hosted-restore-drill with PORCUPINE_TEST_PITR_POSTGRES_BIN set")
	}
	if os.Getenv("PORCUPINE_TEST_DUCKLAKE_S3_ENDPOINT") == "" {
		t.Fatal("the PITR drill requires the isolated S3 fixture")
	}
	for _, before := range []bool{true, false} {
		name := "after_compaction"
		if before {
			name = "before_compaction"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			runDirectCompactionPITR(t, bin, name, before)
		})
	}
}

func runDirectCompactionPITR(t *testing.T, bin, restorePoint string, before bool) {
	t.Helper()
	ctx := t.Context()
	fixture := nativeS3Fixture(t)
	pg := newPITRPostgres(t, bin)
	admin := pg.admin()
	if _, err := admin.ExecContext(ctx, "CREATE DATABASE hosted"); err != nil {
		t.Fatal(err)
	}
	pg.backup()
	config := hostedJourneyConfig(t, pg.dsn("hosted"), fixture)
	// Keep compaction under explicit control between the restore points.
	config.Roles = RoleCapture | RoleQuery
	config.HostedLiveWriter = HostedLiveWriterDirect
	config.OAuth = &OAuthConfig{Issuer: "https://porcupine-pitr-hosted.invalid"}
	s, host, closePrimary := hostedCleanupWorker(t, config)
	token := accountTestToken(t, s)
	project, _ := sharedJourneyProjectAs(t, host.URL, token, defaultTenantID, "compaction target")
	_, key := sharedJourneyServiceKey(t, host.URL, token, defaultTenantID, "reader", project, []string{"events:read"})
	for _, name := range []string{"before-first", "before-second", "before-third"} {
		hostedCleanupWrite(t, s, project, name)
	}
	projectKey := lakeapi.ProjectWriteKey{SourceID: s.hosted.native.Config.SharedSourceID, ProjectID: project}
	scope, err := s.hosted.native.LookupHostedProjectExisting(ctx, projectKey)
	if err != nil {
		t.Fatal(err)
	}
	schema := lakeapi.SharedNativeSchema(scope.CatalogID)
	layout := func(s *Service) (int, int) {
		t.Helper()
		var files, merged int
		err := s.control.QueryRowContext(ctx, `
SELECT count(*), count(*) FILTER(WHERE d.path ~ '-period-[1-4]\.parquet$')
FROM `+schema+`.ducklake_data_file d
JOIN `+schema+`.ducklake_table t USING(table_id)
WHERE t.table_name='current_events' AND t.end_snapshot IS NULL AND d.end_snapshot IS NULL`).Scan(&files, &merged)
		if err != nil {
			t.Fatal(err)
		}
		return files, merged
	}
	recordRestorePoint := func() {
		t.Helper()
		if _, err := admin.ExecContext(ctx, "SELECT pg_create_restore_point($1)", restorePoint); err != nil {
			t.Fatal(err)
		}
	}
	if files, merged := layout(s); files != 3 || merged != 0 {
		t.Fatalf("pre-compaction layout has %d files and %d direct outputs", files, merged)
	}
	if before {
		recordRestorePoint()
	}
	// Close the month so a quiet project can skip to the month tier.
	if err := s.hosted.native.CompactHostedGroupsDue(ctx, time.Now().Add(32*24*time.Hour), s.hosted.flusher.coordinator, s.beginHostedCompactionActivity, s.compactHostedProject); err != nil {
		t.Fatal(err)
	}
	if files, merged := layout(s); files != 1 || merged != 1 {
		t.Fatalf("post-compaction layout has %d files and %d direct outputs", files, merged)
	}
	if !before {
		recordRestorePoint()
	}
	hostedCleanupWrite(t, s, project, "after-restore-point")
	closePrimary()
	pg.recover(restorePoint)
	config.DuckLake.Directory = t.TempDir()
	restored, restoredHost, _ := hostedCleanupWorker(t, config)
	wantFiles, wantMerged := 1, 1
	if before {
		wantFiles, wantMerged = 3, 0
	}
	if files, merged := layout(restored); files != wantFiles || merged != wantMerged {
		t.Fatalf("restored layout has %d files and %d direct outputs, want %d and %d", files, merged, wantFiles, wantMerged)
	}
	rows := sharedJourneyQuery(t, restoredHost.URL, project, key, "SELECT event FROM events ORDER BY event", 200)["result"].(map[string]any)["data"].([]any)
	var names []string
	for _, row := range rows {
		names = append(names, row.(map[string]any)["event"].(string))
	}
	if !slices.Equal(names, []string{"before-first", "before-second", "before-third"}) {
		t.Fatalf("restore at %s returned %v", restorePoint, names)
	}
}

func runSharedHostedPostgresPITR(t *testing.T, writer HostedLiveWriter) {
	t.Helper()
	bin := os.Getenv("PORCUPINE_TEST_PITR_POSTGRES_BIN")
	if bin == "" {
		t.Skip("run make hosted-restore-drill with PORCUPINE_TEST_PITR_POSTGRES_BIN set")
	}
	if os.Getenv("PORCUPINE_TEST_DUCKLAKE_S3_ENDPOINT") == "" {
		t.Fatal("the PITR drill requires the isolated S3 fixture")
	}
	fixture := nativeS3Fixture(t)
	if writer == HostedLiveWriterDirect {
		fixture = pitrVersionedFixture(t, fixture)
	}
	pg := newPITRPostgres(t, bin)
	postgresAdmin := pg.admin()
	if _, err := postgresAdmin.ExecContext(t.Context(), "CREATE DATABASE hosted"); err != nil {
		t.Fatal(err)
	}
	// The base backup predates all service records and migrations.
	pg.backup()
	hostedConfig := hostedJourneyConfig(t, pg.dsn("hosted"), fixture)
	hostedConfig.Roles = RoleCapture | RoleQuery
	hostedConfig.HostedLiveWriter = writer
	hostedConfig.OAuth = &OAuthConfig{Issuer: "https://porcupine-pitr-hosted.invalid"}
	hostedConfig.DuckLake.MaintenanceInterval = time.Hour
	hostedConfig.DuckLake.CleanupGrace = 72 * time.Hour
	hostedConfig.DuckLake.RestoreWindow = 24 * time.Hour
	// The drill supports restores only at or after its named restore point.
	var restoreFloor atomic.Pointer[time.Time]
	hostedConfig.HostedRecoveryFloor = func(context.Context) (time.Time, error) {
		if floor := restoreFloor.Load(); floor != nil {
			return *floor, nil
		}
		return time.Time{}, errors.New("restore point not recorded")
	}
	hosted, hostedHTTP, closeHosted := hostedCleanupWorker(t, hostedConfig)
	primary := pitrWorker{hostedHTTP, hosted}
	admin := accountTestToken(t, hosted)
	projectA, _ := sharedJourneyProjectAs(t, primary.URL, admin, defaultTenantID, "original project")
	tenant := sharedJourneyHTTP(t, primary.URL, http.MethodPost, "/api/v1/tenants", admin, []byte(`{"name":"PITR neighbor"}`), nil, 201)
	otherTenant := tenant["tenant"].(map[string]any)["id"].(string)
	projectB, _ := sharedJourneyProjectAs(t, primary.URL, admin, otherTenant, "isolated project")
	projectC, _ := sharedJourneyProjectAs(t, primary.URL, admin, defaultTenantID, "hosted output project")
	scope, outputReader := pitrCreateHostedOutput(t, primary, admin, projectC)
	deliveryID := pitrReadHostedOutput(t, primary, scope)
	pitrAssertEvent(t, primary.URL, projectC, outputReader, "hosted")
	revokedID, revoked := sharedJourneyServiceKey(t, primary.URL, admin, defaultTenantID, "revoked reader", projectA, []string{"events:read"})
	_, editor := sharedJourneyServiceKey(t, primary.URL, admin, defaultTenantID, "editor", projectA, []string{"events:read", "events:edit", "events:delete"})
	_, foreign := sharedJourneyServiceKey(t, primary.URL, admin, otherTenant, "neighbor reader", projectB, []string{"events:read"})
	uuid := hostedCleanupWrite(t, hosted, projectA, "original")
	hostedCleanupWrite(t, hosted, projectB, "neighbor")
	pitrAssertEvent(t, primary.URL, projectA, revoked, "original")
	pitrAssertEvent(t, primary.URL, projectB, foreign, "neighbor")
	hostedProject, _ := sharedJourneyProjectAs(t, primary.URL, admin, defaultTenantID, "hosted project under deletion")
	_, hostedReader := pitrCreateHostedOutput(t, primary, admin, hostedProject)
	hostedKeys := fixture.keys(t, fixture.projectPrefix(t, hosted.hosted.native, hostedProject))
	if len(hostedKeys) < 2 {
		t.Fatal("hosted recovery target must include Parquet and an immutable live manifest")
	}
	referencedKeys := fixture.keys(t, fixture.projectPrefix(t, hosted.hosted.native, projectA))
	if len(referencedKeys) == 0 {
		t.Fatal("the recovery target must reference S3 Parquet")
	}
	if writer == HostedLiveWriterDirect {
		var directProjects int
		err := hosted.control.QueryRowContext(t.Context(), `SELECT count(*) FROM pc_native_direct_live_positions
WHERE project_id IN ($1,$2,$3,$4)`, projectA, projectB, projectC, hostedProject).Scan(&directProjects)
		if err != nil || directProjects != 4 {
			t.Fatalf("restore target has %d direct-written projects, want 4: %v", directProjects, err)
		}
	}
	var importProof lakeapi.NativeCommitEvidence
	var importRows []lakeapi.ImportRowOutcome
	if writer == HostedLiveWriterDirect {
		importProof, importRows = pitrCreateImportReceipt(t, primary, admin)
	}
	// Commit an empty history pass before creating the restore point.
	idleAt := time.Now()
	restoreFloor.Store(&idleAt)
	historyProjects := 4
	if importProof.Import != nil {
		historyProjects++
	}
	for range historyProjects {
		if err := hosted.hosted.native.CleanupHostedDue(t.Context(), idleAt, hosted.hosted.flusher.coordinator, hosted.cleanupHostedHistory); err != nil {
			t.Fatal(err)
		}
	}
	assertIdlePass := func(s *Service) {
		t.Helper()
		var state string
		var success, snapshots, files int64
		err := s.control.QueryRowContext(t.Context(), `SELECT state,last_success,snapshots_expired,files_deleted FROM pc_native_cleanup WHERE project_id=$1`,
			projectA).Scan(&state, &success, &snapshots, &files)
		if err != nil || state != "ok" || success != idleAt.UnixMilli() || snapshots != 0 || files != 0 {
			t.Fatalf("idle history pass: state=%q last_success=%d expired=%d deleted=%d (%v)", state, success, snapshots, files, err)
		}
	}
	assertIdlePass(hosted)
	restoreAt := time.Now()
	restoreFloor.Store(&restoreAt)
	if _, err := postgresAdmin.ExecContext(t.Context(), "SELECT pg_create_restore_point($1)", pitrRestorePoint); err != nil {
		t.Fatal(err)
	}

	if importProof.Import != nil {
		// The content-addressed key now has a newer version with different bytes.
		// Restoration must follow the original retained version, not the latest key.
		fixture.put(t, importProof.Import.ReceiptPages[0].Object.Key, "post-restore-point rewrite")
	}

	eventPath := "/api/v1/projects/" + projectA + "/events/" + uuid
	edit := sharedJourneyHTTP(t, primary.URL, http.MethodPatch, eventPath, editor, []byte(
		`{"expected_revision":"0","idempotency_key":"restore-edit","snapshot":{"event":"edited","distinct_id":"a","timestamp":"2020-01-01T00:00:00Z","properties":{"amount":42}}}`), nil, 202)
	projectKey := lakeapi.ProjectWriteKey{SourceID: hosted.hosted.native.Config.SharedSourceID, ProjectID: projectA}
	if err := hosted.hosted.flusher.RecoverProject(t.Context(), projectKey); err != nil {
		t.Fatal(err)
	}
	pitrAssertEvent(t, primary.URL, projectA, editor, "edited")
	deletion, err := json.Marshal(map[string]any{"expected_revision": edit["revision"], "idempotency_key": "restore-delete"})
	if err != nil {
		t.Fatal(err)
	}
	sharedJourneyHTTP(t, primary.URL, http.MethodDelete, eventPath, editor, deletion, nil, 202)
	if err := hosted.hosted.flusher.RecoverProject(t.Context(), projectKey); err != nil {
		t.Fatal(err)
	}
	// Hosted history cleanup with its clock past every grace still keeps the
	// files that the restore point references.
	for day := range 12 {
		if err := hosted.hosted.native.CleanupHostedDue(t.Context(), time.Now().Add(time.Duration(30+day)*24*time.Hour), hosted.hosted.flusher.coordinator, hosted.cleanupHostedHistory); err != nil {
			t.Fatal(err)
		}
	}
	var expired int64
	if err := hosted.control.QueryRowContext(t.Context(), `SELECT snapshots_expired FROM pc_native_cleanup WHERE project_id=$1`, projectA).Scan(&expired); err != nil {
		t.Fatal(err)
	}
	if expired == 0 {
		t.Fatal("history cleanup did not expire any snapshots before PITR")
	}
	sharedJourneyHTTP(t, primary.URL, http.MethodDelete, "/api/v1/access-keys/"+revokedID, admin, nil, nil, 204)
	pitrAssertEvent(t, primary.URL, projectA, editor, "")
	sharedJourneyQuery(t, primary.URL, projectA, revoked, "SELECT event FROM events", 401)

	if err := hosted.beginControlProjectDeletion(t.Context(), hostedProject); err != nil {
		t.Fatal(err)
	}
	if err := hosted.hosted.flusher.sealProject(t.Context(), hostedProject); err != nil {
		t.Fatal(err)
	}
	if err := hosted.cleanHostedProject(t.Context(), hostedProject); err != nil {
		t.Fatal(err)
	}
	if err := hosted.cleanHostedProject(t.Context(), hostedProject); !errors.Is(err, errHostedRecoveryFloor) {
		t.Fatalf("hosted cleanup crossed the current restore target: %v", err)
	}
	closeHosted()
	prefix := strings.TrimSuffix(fixture.storage.Prefix, "/") + "/"
	beforeRestore := fixture.keys(t, prefix)
	for _, key := range hostedKeys {
		if !slices.Contains(beforeRestore, key) {
			t.Fatalf("hosted cleanup dropped retained object %s", key)
		}
	}
	for _, key := range referencedKeys {
		if !slices.Contains(beforeRestore, key) {
			t.Fatalf("obsolete-file grace failed to retain %s", key)
		}
	}
	pg.recover(pitrRestorePoint)
	hostedConfig.DuckLake.Directory = t.TempDir()
	restoredHosted, restoredHTTP, _ := hostedCleanupWorker(t, hostedConfig)
	assertIdlePass(restoredHosted)
	restored := pitrWorker{restoredHTTP, restoredHosted}
	if importProof.Import != nil {
		pitrAssertImportReceipt(t, restoredHosted, importProof, importRows)
	}
	pitrAssertEvent(t, restored.URL, hostedProject, hostedReader, "hosted")
	pitrAssertEvent(t, restored.URL, projectA, revoked, "original")

	// Reapply the post-target revocation over the private fixture listener.
	restoredAdmin := accountTestToken(t, restoredHosted)
	sharedJourneyHTTP(t, restored.URL, http.MethodDelete, "/api/v1/access-keys/"+revokedID, restoredAdmin, nil, nil, 204)
	sharedJourneyQuery(t, restored.URL, projectA, revoked, "SELECT event FROM events", 401)
	sharedJourneyQuery(t, restored.URL, projectA, foreign, "SELECT event FROM events", 403)
	sharedJourneyQuery(t, restored.URL, projectB, editor, "SELECT event FROM events", 403)
	pitrAssertEvent(t, restored.URL, projectA, editor, "original")
	pitrAssertEvent(t, restored.URL, projectB, foreign, "neighbor")
	pitrAssertEvent(t, restored.URL, projectC, outputReader, "hosted")
	if id := pitrReadHostedOutput(t, restored, scope); id != deliveryID {
		t.Fatalf("restored output changed delivery identity: %s != %s", id, deliveryID)
	}
	if afterRestore := fixture.keys(t, prefix); !slices.Equal(beforeRestore, afterRestore) {
		t.Fatalf("recovery changed S3 objects: before=%v after=%v", beforeRestore, afterRestore)
	}
	native := restoredHosted.hosted.native
	scopeAfterRestore, err := native.LookupHostedProjectExisting(t.Context(), lakeapi.ProjectWriteKey{SourceID: native.Config.SharedSourceID, ProjectID: hostedProject})
	if err != nil {
		t.Fatal(err)
	}
	proofs, err := native.PendingNativeEffects(t.Context(), scopeAfterRestore, 0, 2)
	if err != nil || len(proofs.Evidence) != 1 {
		t.Fatalf("restore lost the hosted native proof: %+v %v", proofs, err)
	}
	if _, err := native.Remote.ReadImmutableEffectObject(t.Context(), scopeAfterRestore, proofs.Evidence[0].Effects.Manifest); err != nil {
		t.Fatal("restore could not read the hosted immutable manifest", err)
	}
}

type pitrWorker struct {
	*httptest.Server
	service *Service
}

func pitrAssertEvent(t *testing.T, origin, project, key, want string) {
	t.Helper()
	rows := sharedJourneyQuery(t, origin, project, key, "SELECT event FROM events", 200)["result"].(map[string]any)["data"].([]any)
	if want == "" && len(rows) == 0 {
		return
	}
	if len(rows) != 1 || rows[0].(map[string]any)["event"] != want {
		t.Fatalf("want event %q, got %v", want, rows)
	}
}

// Versioning is bucket-wide; never enable it on the shared parallel-test fixture.
func pitrVersionedFixture(t *testing.T, fixture duckLakeS3Fixture) duckLakeS3Fixture {
	t.Helper()
	fixture.storage.Bucket = "porcupine-pitr-" + eventapi.NewID()
	bucket := aws.String(fixture.storage.Bucket)
	_, err := fixture.client.CreateBucket(t.Context(), &s3.CreateBucketInput{Bucket: bucket})
	s3FixtureError(t, fixture, "create PITR versioned bucket", err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		for {
			page, err := fixture.client.ListObjectVersions(ctx, &s3.ListObjectVersionsInput{Bucket: bucket})
			s3FixtureError(t, fixture, "list PITR object versions", err)
			var objects []types.ObjectIdentifier
			for _, object := range page.Versions {
				objects = append(objects, types.ObjectIdentifier{Key: object.Key, VersionId: object.VersionId})
			}
			for _, marker := range page.DeleteMarkers {
				objects = append(objects, types.ObjectIdentifier{Key: marker.Key, VersionId: marker.VersionId})
			}
			if len(objects) == 0 {
				break
			}
			result, err := fixture.client.DeleteObjects(ctx, &s3.DeleteObjectsInput{Bucket: bucket, Delete: &types.Delete{Objects: objects}})
			s3FixtureError(t, fixture, "delete PITR object versions", err)
			if len(result.Errors) != 0 {
				t.Fatal("PITR versioned object cleanup failed")
			}
		}
		_, err := fixture.client.DeleteBucket(ctx, &s3.DeleteBucketInput{Bucket: bucket})
		s3FixtureError(t, fixture, "delete PITR versioned bucket", err)
	})
	_, err = fixture.client.PutBucketVersioning(t.Context(), &s3.PutBucketVersioningInput{Bucket: bucket, VersioningConfiguration: &types.VersioningConfiguration{Status: types.BucketVersioningStatusEnabled}})
	s3FixtureError(t, fixture, "enable PITR bucket versioning", err)
	return fixture
}

func pitrCreateImportReceipt(t *testing.T, worker pitrWorker, admin string) (lakeapi.NativeCommitEvidence, []lakeapi.ImportRowOutcome) {
	t.Helper()
	project, _ := sharedJourneyProjectAs(t, worker.URL, admin, defaultTenantID, "import receipt project")
	accounts := "/api/v1/tenants/" + defaultTenantID + "/service-accounts"
	permissions := []string{"imports:write", "events:write", "events:read"}
	projects := []string{project}
	body, _ := json.Marshal(TenantServiceAccountSpec{Name: "archive", Permissions: permissions, Projects: projects, SourceID: "archive"})
	account := sharedJourneyHTTP(t, worker.URL, http.MethodPost, accounts, admin, body, nil, 201)
	body, _ = json.Marshal(TenantServiceKeySpec{Name: "archive key", Audience: "api", Permissions: permissions, Projects: projects})
	key := sharedJourneyHTTP(t, worker.URL, http.MethodPost, accounts+"/"+account["client_id"].(string)+"/api-keys", admin, body, nil, 201)["token"].(string)
	const row = `{"uuid":"pitr-import","event":"historical","distinct_id":"actor","timestamp":"2020-01-01T00:00:00Z","properties":{}}` + "\n"
	job := stageHostedImport(t, worker.service, project, key, "posthog", "pitr-receipts", map[string][]byte{"events.jsonl": []byte(row + row + "invalid\n")})
	counts := importer.ImportCounts{Rows: 3, Accepted: 1, Duplicates: 1, Invalid: 1}
	assertHostedImportCounts(t, importTestWait(t, worker.service, project, key, job), counts)
	store := worker.service.lake
	scope, err := store.LookupHostedProjectExisting(t.Context(), lakeapi.ProjectWriteKey{SourceID: store.Config.SharedSourceID, ProjectID: project})
	if err != nil {
		t.Fatal(err)
	}
	proofs, err := store.PendingNativeEffects(t.Context(), scope, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	for _, proof := range proofs.Evidence {
		if proof.Import == nil || proof.Import.Key.JobID != job.ID || proof.Import.Delta.Rows == 0 {
			continue
		}
		if proof.Import.Key.PolicyVersion != 3 || proof.Import.Delta != counts || len(proof.Import.ReceiptPages) != 1 || proof.Import.ReceiptPages[0].Object.VersionID == "" {
			t.Fatal("missing version-pinned v3 import receipt")
		}
		rows := pitrImportRows(t, store, *proof.Import)
		if len(rows) != 3 || rows[0].Position != 1 || rows[1].Position != 2 || rows[2].Position != 3 || rows[0].EventID <= 0 || rows[0].EventID != rows[1].EventID || rows[0].Counts.Accepted != 1 || rows[1].Counts.Duplicates != 1 || rows[2].Counts.Invalid != 1 {
			t.Fatalf("unexpected original receipt rows: %+v", rows)
		}
		return proof, rows
	}
	t.Fatal("native import receipt proof missing before PITR")
	return lakeapi.NativeCommitEvidence{}, nil
}

func pitrImportRows(t *testing.T, store *lakeapi.DuckLakeStore, outcome lakeapi.ImportChunkOutcome) []lakeapi.ImportRowOutcome {
	t.Helper()
	var rows []lakeapi.ImportRowOutcome
	if err := store.ReadImportReceiptPages(t.Context(), outcome, func(page []lakeapi.ImportRowOutcome) error {
		rows = append(rows, page...)
		return nil
	}); err != nil {
		t.Fatal("read pinned import receipt", err)
	}
	return rows
}

func pitrAssertImportReceipt(t *testing.T, s *Service, original lakeapi.NativeCommitEvidence, originalRows []lakeapi.ImportRowOutcome) {
	t.Helper()
	proofs, err := s.lake.PendingNativeEffects(t.Context(), original.Scope, original.Sequence-1, 1)
	if err != nil || len(proofs.Evidence) != 1 || proofs.Evidence[0].Import == nil {
		t.Fatal("restore lost import proof", err)
	}
	restored := proofs.Evidence[0]
	if restored.OperationID != original.OperationID || restored.ProofFingerprint != original.ProofFingerprint || !slices.Equal(restored.Import.ReceiptPages, original.Import.ReceiptPages) {
		t.Fatal("restore changed import proof or exact version pin")
	}
	if rows := pitrImportRows(t, s.lake, *restored.Import); !slices.Equal(rows, originalRows) {
		t.Fatalf("restore changed original import row outcomes: got %+v, want %+v", rows, originalRows)
	}
}
