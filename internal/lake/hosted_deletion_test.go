package lake

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	"github.com/olup/porcupine/internal/event"
)

func TestDuckLakeS3SharedPostgresHostedDeletionInventoryAndDrop(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx, a, b, config := sharedNativeStores(t)
	control, coordinator := nativeFenceControl(t)
	if _, err := control.ExecContext(ctx, `CREATE SEQUENCE shared_event_id_sequence AS BIGINT INCREMENT BY 1024 MINVALUE 1 CACHE 1 NO CYCLE`); err != nil {
		t.Fatal(err)
	}
	key := ProjectWriteKey{SourceID: config.SharedSourceID, ProjectID: "delete-selected"}
	scope, err := a.InitializeHostedProject(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	other, err := b.InitializeHostedProject(ctx, ProjectWriteKey{SourceID: config.SharedSourceID, ProjectID: "delete-neighbor"})
	if err != nil {
		t.Fatal(err)
	}
	neighborOwner := acquireFenceSession(t, coordinator, other.Key)
	neighborFence := neighborOwner.Fence(other.StreamID)
	if err := b.AdvanceWriteFence(ctx, neighborFence); err != nil {
		t.Fatal(err)
	}
	neighborBatch := LiveCommitBatch{ID: "inventory-live", TenantID: "tenant-a", Scope: other, Inputs: []LiveCommitInput{newLiveInput(t, other.Key.ProjectID, "viewed", event.NewID(), "neighbor", `{}`)}}
	commitLiveFixture(t, b, neighborOwner, neighborBatch, &liveProofStager{objects: b.Remote, attempt: neighborFence.AcquisitionID})
	if err := neighborOwner.Release(); err != nil {
		t.Fatal(err)
	}
	owner := acquireFenceSession(t, coordinator, key)
	fence := owner.Fence(scope.StreamID)
	if err := a.AdvanceWriteFence(ctx, fence); err != nil {
		t.Fatal(err)
	}
	if _, err := a.InventorySealedHostedProject(ctx, HostedProjectSeal{Scope: scope}); !errors.Is(err, ErrProjectWriteFenceStale) {
		t.Fatal("open catalog accepted", err)
	}
	if err := a.DropSealedHostedProject(ctx, HostedProjectSeal{Scope: scope}); !errors.Is(err, ErrProjectWriteFenceStale) {
		t.Fatal("drop without sealed inventory accepted", err)
	}
	batch := LiveCommitBatch{ID: "inventory-live", TenantID: "tenant-a", Scope: scope, Inputs: []LiveCommitInput{newLiveInput(t, key.ProjectID, "viewed", event.NewID(), "person", `{}`)}}
	commit := commitLiveFixture(t, a, owner, batch, &liveProofStager{objects: a.Remote, attempt: fence.AcquisitionID}).(CommittedLiveBatch)
	// A parser PUT can succeed before native proof commit. Its reserved owner
	// prefix contains the exact new object even if it never appeared in proof.
	parser, err := a.Remote.PutImmutableImportCheckpoint(ctx, scope, "import-job", "import-file", []byte(`{"state":"fixture"}`))
	if err != nil {
		t.Fatal(err)
	}
	parserPrefix, err := a.Remote.HostedImportCheckpointPrefix(scope, "import-job", "import-file")
	if err != nil {
		t.Fatal(err)
	}
	unknownParser := parserPrefix + "other.json"
	if _, err := a.Remote.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(config.S3.Bucket), Key: aws.String(unknownParser), Body: strings.NewReader("fixture"),
	}); err != nil {
		t.Fatal(err)
	}
	upload, err := a.Remote.client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{
		Bucket: aws.String(config.S3.Bucket), Key: aws.String(parser.Key),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Remote.client.UploadPart(ctx, &s3.UploadPartInput{
		Bucket: aws.String(config.S3.Bucket), Key: aws.String(parser.Key), UploadId: upload.UploadId,
		PartNumber: aws.Int32(1), Body: strings.NewReader("incomplete parser upload"),
	}); err != nil {
		t.Fatal(err)
	}
	directRoot := a.Remote.projectPath(scope.Key.ProjectID) + "main/heads/ducklake-"
	orphanURI, lateURI := directRoot+"0195e082-c000-7000-8000-000000000001.parquet", directRoot+"0195e082-c000-7000-8000-000000000002.parquet"
	uploads := acquireDirectLiveTestGroup(t, directLiveTestCoordinator(t, a.SharedCatalog), key)
	attempt := directUploadTestIntent(t, a, scope, uploads.Session(key), orphanURI, lateURI)
	registry := a.registry.(*postgresNativeRegistry)
	if counts := writeDirectUploadTestGroup(t, registry, registerDirectUploadGroupSQL, attempt); counts[attempt.AttemptID] != 2 {
		t.Fatalf("register orphaned uploads = %v", counts)
	}
	orphan, late := attempt.Keys[0], attempt.Keys[1]
	if _, err := a.Remote.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(config.S3.Bucket), Key: aws.String(orphan), Body: strings.NewReader("direct writer orphan"),
	}); err != nil {
		t.Fatal(err)
	}
	attempt.Uploaded = []string{orphan}
	if counts := writeDirectUploadTestGroup(t, registry, settleDirectUploadGroupSQL, attempt); counts[attempt.AttemptID] != 1 {
		t.Fatalf("settle known successful upload = %v", counts)
	}
	seal, err := a.SealHostedProject(ctx, fence)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.InventorySealedHostedProject(ctx, seal); !errors.Is(err, ErrNativeEvidenceGap) {
		t.Fatal("seal without acknowledged effects accepted", err)
	}
	if err := a.AcknowledgeNativeEffects(ctx, fence, scope, seal.FinalSequence); err != nil {
		t.Fatal(err)
	}

	scheduledSuffix := "main/heads/scheduled.parquet"
	prefix := a.Remote.ProjectPrefix(key.ProjectID)
	scheduled, sibling := prefix+scheduledSuffix, prefix+scheduledSuffix+".sentinel"
	neighbor := a.Remote.ProjectPrefix(other.Key.ProjectID) + "sentinel"
	for _, object := range []string{scheduled, sibling, neighbor} {
		if _, err := a.Remote.client.PutObject(ctx, &s3.PutObjectInput{
			Bucket: aws.String(config.S3.Bucket), Key: aws.String(object), Body: strings.NewReader("fixture"),
		}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := a.SharedCatalog.ExecContext(ctx, "INSERT INTO "+SharedNativeSchema(scope.CatalogID)+
		".ducklake_files_scheduled_for_deletion (data_file_id,path,path_is_relative,schedule_start) VALUES(-1,$1,true,now())", scheduledSuffix); err != nil {
		t.Fatal(err)
	}
	inventory, err := a.InventorySealedHostedProject(ctx, seal)
	if err != nil {
		t.Fatal(err)
	}
	if len(inventory.ParquetKeys) <= 1 || !slices.Contains(inventory.ParquetKeys, scheduled) || !slices.Contains(inventory.ParquetKeys, orphan) ||
		!slices.Contains(inventory.ParquetKeys, late) || slices.Contains(inventory.ParquetKeys, sibling) || slices.Contains(inventory.ParquetKeys, neighbor) {
		t.Fatal("unexpected exact Parquet inventory", inventory.ParquetKeys)
	}
	if len(inventory.LiveManifests) != 1 || inventory.LiveManifests[0] != commit.Evidence.Effects.Manifest {
		t.Fatal("missing exact live manifest", inventory.LiveManifests)
	}
	partsInput := &s3.ListPartsInput{Bucket: aws.String(config.S3.Bucket), Key: aws.String(parser.Key), UploadId: upload.UploadId}
	if parts, err := a.Remote.client.ListParts(ctx, partsInput); err != nil || len(parts.Parts) != 1 {
		t.Fatal("fixture could not verify active upload", parts, err)
	}
	if err := a.AbortHostedProjectObjectUpload(ctx, scope, parser.Key, aws.ToString(upload.UploadId)); err != nil {
		t.Fatal(err)
	}
	var apiErr smithy.APIError
	if _, err := a.Remote.client.ListParts(ctx, partsInput); !errors.As(err, &apiErr) || apiErr.ErrorCode() != "NoSuchUpload" {
		t.Fatal("aborted upload remained available", err)
	}
	if err := a.AbortHostedProjectObjectUpload(ctx, scope, parser.Key, aws.ToString(upload.UploadId)); err != nil {
		t.Fatal("exact upload abort retry", err)
	}
	parserArtifacts, err := a.HostedImportCheckpointArtifacts(ctx, scope, "import-job", "import-file")
	if err != nil || len(parserArtifacts) != 1 || parserArtifacts[0].Key != parser.Key {
		t.Fatal("reserved parser inventory is incorrect", parserArtifacts, err)
	}
	if err := a.DeleteHostedProjectObject(ctx, scope, parser.Key, parserArtifacts[0].VersionID); err != nil {
		t.Fatal(err)
	}
	stale := seal
	stale.FinalSequence++
	if err := a.DropSealedHostedProject(ctx, stale); !errors.Is(err, ErrProjectWriteFenceStale) {
		t.Fatal("wrong seal accepted", err)
	}
	if err := a.DeleteHostedProjectObject(ctx, scope, neighbor, "null"); !errors.Is(err, ErrProjectWriteFenceStale) {
		t.Fatal("neighbor deletion accepted", err)
	}
	for _, object := range append(inventory.ParquetKeys, inventory.LiveManifests[0].Key) {
		versions, err := a.HostedProjectObjectVersions(ctx, scope, object)
		if object == late && err == nil && len(versions) == 0 {
			continue
		}
		if err != nil || len(versions) != 1 {
			t.Fatal("expected one exact object version", object, versions, err)
		}
		if err := a.DeleteHostedProjectObject(ctx, scope, object, versions[0]); err != nil {
			t.Fatal(err)
		}
		if err := a.DeleteHostedProjectObject(ctx, scope, object, versions[0]); err != nil {
			t.Fatal("exact deletion retry", err)
		}
	}
	if err := b.DropSealedHostedProject(ctx, seal); err != nil {
		t.Fatal("cold drop after deleting native guard files", err)
	}
	if err := a.DropSealedHostedProject(ctx, seal); err != nil {
		t.Fatal("drop retry", err)
	}
	var streams, proofs int
	if err := a.SharedCatalog.QueryRowContext(ctx, `SELECT
(SELECT count(*) FROM pc_native_hosted_streams WHERE source_id=$1 AND project_id=$2),
(SELECT count(*) FROM pc_native_hosted_proofs WHERE source_id=$1 AND project_id=$2)`, key.SourceID, key.ProjectID).Scan(&streams, &proofs); err != nil || streams != 0 || proofs != 0 {
		t.Fatal("drop retained selected PostgreSQL bookkeeping", streams, proofs, err)
	}
	if pending, err := b.PendingNativeEffects(ctx, other, 0, 1); err != nil || pending.NativeHighWater != 1 || len(pending.Evidence) != 1 {
		t.Fatal("drop damaged neighbor's PostgreSQL bookkeeping", pending, err)
	}
	attempt.Uploaded = attempt.Keys
	if counts := writeDirectUploadTestGroup(t, registry, settleDirectUploadGroupSQL, attempt); len(counts) != 0 {
		t.Fatalf("retired keys were reusable after project drop = %v", counts)
	}
	if err := owner.Release(); err != nil {
		t.Fatal(err)
	}
	b.Config.Hosted, b.Config.DisableCleanup = true, false
	b.Config.RestoreWindow, b.Config.RestoreMaxReaderTime, b.Config.RestoreSafetyMargin = time.Second, time.Second, time.Second
	b.Config.SnapshotRetention, b.Config.CleanupGrace = time.Second, 3*time.Second
	b.Config.CleanupInterval = time.Minute
	now := time.Now().UTC()
	passes := 0
	for range 2 {
		err := b.CleanupHostedDue(ctx, now, coordinator, func(ctx context.Context, session *ProjectWriteSession, at time.Time) (HostedCleanupStats, error) {
			if session.key != other.Key {
				t.Fatalf("scheduled history cleanup reopened the dropped project: %v", session.key)
			}
			passes++
			return b.CleanupHostedProject(ctx, session, at, now)
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if passes != 1 {
		t.Fatalf("scheduled history cleanup ran %d passes for the remaining project", passes)
	}
	if _, err := b.CleanupHostedRetiredDirectUploads(ctx, now, now); err != nil {
		t.Fatal("retired intent should wait for the missing object", err)
	}
	if _, err := b.Remote.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(config.S3.Bucket), Key: aws.String(late), Body: strings.NewReader("interrupted direct PUT finished"),
	}); err != nil {
		t.Fatal(err)
	}
	later := now.Add(time.Hour)
	for range 2 {
		if _, err := b.CleanupHostedRetiredDirectUploads(ctx, later, now); err != nil {
			t.Fatal("reconcile deleted project", err)
		}
		appeared, err := b.Remote.directUploadAppeared(ctx, late)
		if err != nil || !appeared {
			t.Fatal("interrupted object was removed before its witness passed the floor", appeared, err)
		}
	}
	b.Config.RestoreFloorNone, b.Config.RestoreWindow = true, 0
	var witnessed time.Time
	if err := b.SharedCatalog.QueryRowContext(ctx, `SELECT witnessed_at FROM pc_native_direct_uploads WHERE source_id=$1 AND project_id=$2 AND object_key=$3`, key.SourceID, key.ProjectID, late).Scan(&witnessed); err != nil {
		t.Fatal("read late upload witness", err)
	}
	if _, err := b.CleanupHostedRetiredDirectUploads(ctx, witnessed.Add(b.Config.CleanupGrace-time.Second), time.Time{}); err != nil {
		t.Fatal("no-restore cleanup before grace", err)
	}
	if appeared, err := b.Remote.directUploadAppeared(ctx, late); err != nil || !appeared {
		t.Fatal("no-restore mode deleted a late upload before its grace", appeared, err)
	}
	if _, err := b.CleanupHostedRetiredDirectUploads(ctx, later, time.Time{}); err != nil {
		t.Fatal("no-restore cleanup after grace", err)
	}
	if appeared, err := b.Remote.directUploadAppeared(ctx, late); err != nil || appeared {
		t.Fatal("no-restore mode retained an eligible late upload", appeared, err)
	}
	if err := a.DeleteProject(ctx, key.ProjectID); !errors.Is(err, ErrHostedNativeGuardRequired) {
		t.Fatal("legacy retry could sweep project prefix", err)
	}
	record, err := b.registry.lookup(ctx, key.ProjectID)
	if err != nil || !record.Deleted || record.CatalogID != scope.CatalogID {
		t.Fatal("catalog tombstone lost", record, err)
	}
	var schemaExists bool
	if err := b.SharedCatalog.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname=$1)`, SharedNativeSchema(scope.CatalogID)).Scan(&schemaExists); err != nil || schemaExists {
		t.Fatal("catalog schema still present", schemaExists, err)
	}
	if got, err := b.LookupHostedProjectExisting(ctx, other.Key); err != nil || got != other {
		t.Fatal("neighbor catalog changed", got, err)
	}
	for _, object := range []string{sibling, neighbor, unknownParser} {
		if _, err := b.Remote.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(config.S3.Bucket), Key: aws.String(object)}); err != nil {
			t.Fatal("sentinel object removed", object, err)
		}
	}
}
