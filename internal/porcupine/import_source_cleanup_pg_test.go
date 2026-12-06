package porcupine

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	eventapi "github.com/olup/porcupine/internal/event"
	"github.com/olup/porcupine/internal/importsource"
	lakeapi "github.com/olup/porcupine/internal/lake"
)

func TestDuckLakeS3SharedPostgresImportSourceCleanupBeforeCatalog(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	fixture := nativeS3Fixture(t)
	service := sharedDeletionFixture(t)
	config := fixture.storage
	config.Bucket += "-imports-" + eventapi.NewID()[:8]
	if _, err := fixture.client.CreateBucket(t.Context(), &s3.CreateBucketInput{Bucket: aws.String(config.Bucket)}); err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.client.PutBucketVersioning(t.Context(), &s3.PutBucketVersioningInput{Bucket: aws.String(config.Bucket), VersioningConfiguration: &s3types.VersioningConfiguration{Status: s3types.BucketVersioningStatusEnabled}}); err != nil {
		t.Fatal(err)
	}
	store, err := importsource.NewS3(t.Context(), importsource.S3Config{Region: config.Region, Bucket: config.Bucket, Prefix: config.Prefix, Endpoint: config.Endpoint, AccessKeyID: config.AccessKeyID, SecretAccessKey: config.SecretAccessKey, UsePathStyle: config.UsePathStyle, CACertFile: config.CACertFile})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	clock := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	service.hosted = &hostedRuntime{native: &lakeapi.DuckLakeStore{Config: lakeapi.DuckLakeConfig{CleanupGrace: time.Minute, RestoreWindow: time.Hour, RestoreMaxReaderTime: time.Minute, RestoreSafetyMargin: time.Minute}}, recoveryFloor: func(context.Context) (time.Time, error) { return clock.Add(-time.Minute), nil }}
	m := &importManager{db: service.control, sourceStore: store, hosted: &hostedLiveFlusher{}, service: service, rules: &eventRules{clock: func() time.Time { return clock }}}
	a, b := seedCleanupScope(t, m, "selected"), seedCleanupScope(t, m, "neighbor")
	selected := putCleanupSource(t, m, a, "lost-response")
	neighbor := putCleanupSource(t, m, b, "neighbor")
	key := config.Prefix + "/" + selected.Key
	// Simulate an accepted provider retry whose response never reached metadata,
	// plus a multipart attempt whose parts remain owned by the same generation.
	if _, err := fixture.client.PutObject(t.Context(), &s3.PutObjectInput{Bucket: aws.String(config.Bucket), Key: aws.String(key), Body: bytes.NewReader([]byte("unregistered source bytes\n"))}); err != nil {
		t.Fatal(err)
	}
	upload, err := fixture.client.CreateMultipartUpload(t.Context(), &s3.CreateMultipartUploadInput{Bucket: aws.String(config.Bucket), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.client.UploadPart(t.Context(), &s3.UploadPartInput{Bucket: aws.String(config.Bucket), Key: aws.String(key), UploadId: upload.UploadId, PartNumber: aws.Int32(1), Body: bytes.NewReader([]byte("part"))}); err != nil {
		t.Fatal(err)
	}
	if _, err := m.db.Exec(`INSERT INTO import_source_restore_holds(tenant_id,project_id,job_id,source_generation,store_id) VALUES('tenant',$1,$2,$3,$4)`, a.ProjectID, a.JobID, a.Generation, store.ID()); err != nil {
		t.Fatal(err)
	}
	run := func() {
		t.Helper()
		if err := m.cleanupProjectImportSources(t.Context(), a.ProjectID); err != nil && !errors.Is(err, errImportSourceCleanupPending) {
			t.Fatal(err)
		}
	}
	run()
	page, err := store.Inventory(t.Context(), a, "")
	if err != nil || len(page.Artifacts) < 2 {
		t.Fatal("restore hold lost object versions", len(page.Artifacts), err)
	}
	if _, err := m.db.Exec(`DELETE FROM import_source_restore_holds WHERE project_id=$1`, a.ProjectID); err != nil {
		t.Fatal(err)
	}
	clock = clock.Add(2 * time.Minute)
	run()
	clock = clock.Add(2 * time.Minute)
	// Version inventory and multipart inventory are independently paginated.
	for range 4 {
		run()
	}
	clock = clock.Add(2 * time.Minute)
	for range 4 {
		run()
	}
	if err := m.cleanupProjectImportSources(t.Context(), a.ProjectID); err != nil {
		t.Fatal(err)
	}
	empty, err := sweepImportSourceArtifacts(t.Context(), store, a, "")
	if err != nil || !empty {
		t.Fatal("source artifacts remain", err)
	}
	reader, err := store.Open(t.Context(), b, neighbor)
	if err != nil {
		t.Fatal("neighbor deleted", err)
	}
	reader.Close()
	var released int
	if err := m.db.QueryRow(`SELECT capacity_released FROM import_source_cleanup WHERE project_id=$1`, a.ProjectID).Scan(&released); err != nil || released != 1 {
		t.Fatal(released, err)
	}
}

func TestSharedImportSourceAbsentCatalogEvidence(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	service := sharedDeletionFixture(t)
	for _, q := range []string{
		`INSERT INTO import_uploads(id,project_id,actor_id,source_id,format,idempotency_hash,request_hash,state,created_at,updated_at,source_generation) VALUES('source-job','removed','actor','native','native','idempotency','manifest','uploading','now','now','generation')`,
		`INSERT INTO import_upload_files(id,job_id,ordinal,path,kind,size_bytes,sha256) VALUES('source-file','source-job',0,'source.jsonl','events',1,'')`,
	} {
		if _, err := service.control.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	flusher := &hostedLiveFlusher{publisher: &hostedEffectPublisher{control: service.control}}
	if err := flusher.verifyNoHostedCatalogEvidence(t.Context(), "removed"); err != nil {
		t.Fatal("source bytes mistaken for native evidence", err)
	}
	scope := lakeapi.HostedProjectScope{Key: lakeapi.ProjectWriteKey{ProjectID: "removed"}}
	if refs, err := service.hostedImportCleanupObjects(t.Context(), scope); err != nil || len(refs) != 0 {
		t.Fatal(refs, err)
	}
	if _, err := service.control.Exec(`UPDATE import_upload_files SET generation=1 WHERE id='source-file'`); err != nil {
		t.Fatal(err)
	}
	if err := flusher.verifyNoHostedCatalogEvidence(t.Context(), "removed"); !errors.Is(err, lakeapi.ErrNativeEvidenceGap) {
		t.Fatal("lost native catalog accepted", err)
	}
	if _, err := service.hostedImportCleanupObjects(t.Context(), scope); !errors.Is(err, lakeapi.ErrNativeEvidenceGap) {
		t.Fatal("lost parser owner accepted", err)
	}
}

func TestSharedImportSourceCleanupNoRestore(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	service := sharedDeletionFixture(t)
	store, err := importsource.NewLocal(filepath.Join(t.TempDir(), "sources"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	clock := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	service.hosted = &hostedRuntime{native: &lakeapi.DuckLakeStore{Config: lakeapi.DuckLakeConfig{
		CleanupGrace: 5 * time.Minute, RestoreWindow: time.Minute, RestoreMaxReaderTime: time.Minute, RestoreSafetyMargin: time.Minute,
	}}}
	m := &importManager{db: service.control, sourceStore: store, hosted: &hostedLiveFlusher{}, service: service, rules: &eventRules{clock: func() time.Time { return clock }}}
	a, b := seedCleanupScope(t, m, "removed"), seedCleanupScope(t, m, "kept")
	selected, neighbor := putCleanupSource(t, m, a, "selected"), putCleanupSource(t, m, b, "neighbor")
	// Simulate parser cleanup already complete in sealed project deletion;
	// no analytical catalog is needed for these source-only namespaces.
	if _, err := m.db.Exec(`INSERT INTO project_deletions(project_id,tenant_id,completed) VALUES($1,'default',0)`, a.ProjectID); err != nil {
		t.Fatal(err)
	}
	run := func() error {
		return m.cleanupProjectImportSources(t.Context(), a.ProjectID)
	}
	if err := run(); !errors.Is(err, errImportSourceCleanupPending) {
		t.Fatal(err)
	}
	clock = clock.Add(2 * time.Minute)
	if err := run(); lakeapi.CleanupWaitingReason(err) != "recovery floor not configured" {
		t.Fatal(err)
	}
	if status := m.sourceCleanupStatus(); status.WaitingScopes != 1 || status.WaitingReasons["recovery floor not configured"] != 1 {
		t.Fatal(status)
	}
	checkSelected := func() {
		t.Helper()
		reader, err := store.Open(t.Context(), a, selected)
		if err != nil {
			t.Fatal("source removed before guards passed", err)
		}
		reader.Close()
	}
	checkSelected()

	// Only the explicit setting bypasses the absent floor. All other guards
	// retain their timing and project isolation.
	service.hosted.native.Config.RestoreFloorNone = true
	service.hosted.native.Config.RestoreWindow = 0
	service.hosted.recoveryFloor = func(context.Context) (time.Time, error) {
		t.Fatal("explicit no-restore cleanup queried the floor")
		return time.Time{}, nil
	}
	clock = clock.Add(time.Minute)
	if err := run(); lakeapi.CleanupWaitingReason(err) != "cleanup grace not elapsed" {
		t.Fatal(err)
	}
	checkSelected()
	if _, err := m.db.Exec(`INSERT INTO import_source_restore_holds(tenant_id,project_id,job_id,source_generation,store_id) VALUES('tenant',$1,$2,$3,$4)`, a.ProjectID, a.JobID, a.Generation, store.ID()); err != nil {
		t.Fatal(err)
	}
	clock = clock.Add(3 * time.Minute)
	if err := run(); !errors.Is(err, errImportSourceCleanupPending) {
		t.Fatal(err)
	}
	checkSelected()
	if _, err := m.db.Exec(`DELETE FROM import_source_restore_holds WHERE project_id=$1`, a.ProjectID); err != nil {
		t.Fatal(err)
	}
	clock = clock.Add(time.Minute)
	for range 2 {
		if err := run(); !errors.Is(err, errImportSourceCleanupPending) {
			t.Fatal(err)
		}
	}
	var state string
	if err := m.db.QueryRow(`SELECT state FROM import_source_cleanup WHERE project_id=$1`, a.ProjectID).Scan(&state); err != nil || state != "scanning" {
		t.Fatal(state, err)
	}
	clock = clock.Add(importSourceLateWriteWindow)
	if err := run(); err != nil {
		t.Fatal(err)
	}
	if status := m.sourceCleanupStatus(); status.WaitingScopes != 0 || status.FailedScopes != 0 {
		t.Fatal(status)
	}
	reader, err := store.Open(t.Context(), b, neighbor)
	if err != nil {
		t.Fatal("neighbor deleted", err)
	}
	reader.Close()
	var reserved int
	if err := m.db.QueryRow(`SELECT reserved_jobs FROM import_source_capacity WHERE scope='global'`).Scan(&reserved); err != nil || reserved != 1 {
		t.Fatal(reserved, err)
	}
}
