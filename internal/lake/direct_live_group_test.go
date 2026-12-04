package lake

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
)

func TestDuckLakeS3SharedPostgresDirectLiveGroup(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	writer, reader, config := openSharedNativeStores(t, sharedPostgresDSN(t), nativeS3Fixture(t))
	// The suite timeout bounds fixture setup and the journey independently of the direct cycle's deadline.
	ctx := t.Context()
	control := writer.SharedCatalog
	coordinator := directLiveTestCoordinator(t, control)
	scopes := make([]HostedProjectScope, 2)
	keys := make([]ProjectWriteKey, len(scopes))
	for i, project := range []string{"stale", "healthy"} {
		keys[i] = ProjectWriteKey{SourceID: config.SharedSourceID, ProjectID: project}
		var err error
		scopes[i], err = reader.InitializeHostedProject(ctx, keys[i])
		if err != nil {
			t.Fatalf("initialize hosted project %q: %v", project, err)
		}
	}
	peer, err := NewPostgresProjectCoordinator(reader.SharedCatalog, DefaultProjectCoordinatorConfig())
	if err != nil {
		t.Fatal(err)
	}
	held := acquireFenceSession(t, peer, keys[0])
	partial := acquireDirectLiveTestGroup(t, coordinator, keys...)
	if partial.Session(keys[0]) != nil || partial.Session(keys[1]) == nil {
		t.Fatal("group did not skip the busy project and acquire its peer")
	}
	releaseDirectLiveTestGroup(t, partial)
	if err := held.Release(); err != nil {
		t.Fatal(err)
	}
	snapshot := func(scope HostedProjectScope) int64 {
		t.Helper()
		var value int64
		if err := control.QueryRowContext(ctx, `SELECT max(snapshot_id) FROM `+SharedNativeSchema(scope.CatalogID)+`.ducklake_snapshot`).Scan(&value); err != nil {
			t.Fatal(err)
		}
		return value
	}
	before := []int64{snapshot(scopes[0]), snapshot(scopes[1])}
	beforeFiles := [][]string{directLiveTestParquetKeys(t, writer, keys[0].ProjectID), directLiveTestParquetKeys(t, writer, keys[1].ProjectID)}
	group := acquireDirectLiveTestGroup(t, coordinator, keys...)
	if a, b := group.Session(keys[0]), group.Session(keys[1]); a == nil || b == nil || a.pid != b.pid {
		t.Fatal("group members did not share one physical PostgreSQL backend")
	}
	members := make([]DirectLiveMember, len(scopes))
	stagers := make([]*liveProofStager, len(scopes))
	for i, scope := range scopes {
		batch := LiveCommitBatch{ID: "shared-batch", TenantID: "tenant", Scope: scope, Inputs: []LiveCommitInput{
			newLiveInput(t, scope.Key.ProjectID, "page", "shared-uuid", "person", `{"project":"`+scope.Key.ProjectID+`"}`),
		}}
		batch.Inputs[0].AdmittedAt = writer.liveCommitTime()
		session := group.Session(scope.Key)
		stagers[i] = &liveProofStager{objects: writer.Remote, attempt: session.Fence(scope.StreamID).AcquisitionID}
		members[i] = DirectLiveMember{
			Session: session, Batch: batch, Reservation: reserveDirectLiveTestIDs(t, session, batch), Stager: stagers[i],
		}
	}
	if _, err := control.ExecContext(ctx, `CREATE TABLE fixture_authorization_rollback(project_id text PRIMARY KEY)`); err != nil {
		t.Fatal(err)
	}
	members[0].Authorize = func(ctx context.Context, tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `INSERT INTO fixture_authorization_rollback VALUES($1)`, keys[0].ProjectID); err != nil {
			return err
		}
		return ErrProjectWriteFenceStale
	}
	members[1].Authorize = func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `INSERT INTO fixture_authorization_rollback VALUES($1)`, keys[1].ProjectID)
		return err
	}
	commits := 0
	group.commit = func(tx *sql.Tx) error {
		commits++
		return tx.Commit()
	}
	outcomes, cycle := writer.CommitDirectLiveGroup(ctx, group, members)
	if outcomes[0].Result != nil || !errors.Is(outcomes[0].Err, ErrProjectWriteFenceStale) {
		t.Fatalf("stale member outcome = %+v", outcomes[0])
	}
	healthy, ok := outcomes[1].Result.(CommittedLiveBatch)
	if outcomes[1].Err != nil || !ok || !healthy.Fresh || healthy.Evidence.AcceptedLive != 1 || commits != 1 {
		t.Fatalf("healthy member outcome = %+v, group commits = %d", outcomes[1], commits)
	}
	if cycle.AttemptedPUTs == 0 || cycle.CompressedBytes == 0 || len(stagers[0].selected) != 1 || len(stagers[1].selected) != 1 {
		t.Fatalf("fixture did not stage both members: %+v", cycle)
	}
	if got := directLiveTestRows(t, control, `SELECT project_id FROM fixture_authorization_rollback ORDER BY project_id`); !reflect.DeepEqual(got, []string{keys[1].ProjectID}) {
		t.Fatalf("per-member authorization savepoint kept rows %q", got)
	}
	if got := []int64{snapshot(scopes[0]), snapshot(scopes[1])}; !reflect.DeepEqual(got, []int64{before[0], before[1] + 1}) {
		t.Fatalf("snapshots grew from %v to %v", before, got)
	}
	for i, scope := range scopes {
		page, err := reader.PendingNativeEffects(ctx, scope, 0, 10)
		if err != nil || page.NativeHighWater != int64(i) || len(page.Evidence) != i {
			t.Fatalf("proof history for %s = %+v, %v", scope.Key.ProjectID, page, err)
		}
	}
	if len(writer.Projects) != 0 {
		t.Fatal("direct group opened a project DuckDB engine")
	}

	orphans := newDirectLiveTestParquetKeys(t, writer, keys[0].ProjectID, beforeFiles[0])
	registered := newDirectLiveTestParquetKeys(t, writer, keys[1].ProjectID, beforeFiles[1])
	if len(orphans) == 0 || len(registered) == 0 {
		t.Fatalf("staged S3 files missing: stale=%v healthy=%v", orphans, registered)
	}
	releaseDirectLiveTestGroup(t, group)
	assertDirectLiveTestOrphanCleanup(t, reader, coordinator, keys[0], orphans, registered)

	retry := acquireDirectLiveTestGroup(t, coordinator, keys...)
	for i := range members {
		member := &members[i]
		member.Session = retry.Session(keys[i])
		stagers[i].attempt = member.Session.Fence(member.Batch.Scope.StreamID).AcquisitionID
		member.Reservation = reserveDirectLiveTestIDs(t, member.Session, member.Batch)
		member.Authorize = authorizeDirectLiveTest
	}
	members[1].Checkpoint = NativeEffectCheckpoint{Sequence: healthy.Evidence.Sequence, Fingerprint: healthy.Evidence.ProofFingerprint}
	stagers[1].fail = true
	outcomes, _ = writer.CommitDirectLiveGroup(ctx, retry, members)
	successor, ok := outcomes[0].Result.(CommittedLiveBatch)
	if outcomes[0].Err != nil || !ok || !successor.Fresh || successor.Evidence.AcceptedLive != 1 {
		t.Fatalf("stale member retry = %+v", outcomes[0])
	}
	replay, ok := outcomes[1].Result.(CommittedLiveBatch)
	if outcomes[1].Err != nil || !ok || replay.Fresh || !reflect.DeepEqual(replay.Evidence, healthy.Evidence) || len(stagers[1].selected) != 1 {
		t.Fatalf("healthy member retry = %+v", outcomes[1])
	}
	query, err := NewHostedReader(reader)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range keys {
		result, err := query.Query(ctx, key.ProjectID, `SELECT project_id,properties->>'project' AS project FROM events WHERE uuid='shared-uuid'`, nil, DefaultQueryExecutionLimits())
		if err != nil || len(result.Data) != 1 || string(result.Data[0]["project_id"]) != `"`+key.ProjectID+`"` || string(result.Data[0]["project"]) != `"`+key.ProjectID+`"` {
			t.Fatalf("query for %s crossed projects or lost the retry: %+v, %v", key.ProjectID, result.Data, err)
		}
	}

	before = []int64{snapshot(scopes[0]), snapshot(scopes[1])}
	commits = 0
	retry.commit = func(tx *sql.Tx) error {
		commits++
		return tx.Commit()
	}
	for i, evidence := range []NativeCommitEvidence{successor.Evidence, healthy.Evidence} {
		member := &members[i]
		batch := member.Batch
		batch.ID = "fresh-group"
		batch.Inputs = []LiveCommitInput{newLiveInput(t, keys[i].ProjectID, "page", "fresh-uuid", "person", `{}`)}
		batch.Inputs[0].AdmittedAt = writer.liveCommitTime()
		member.Batch = batch
		member.Reservation = reserveDirectLiveTestIDs(t, member.Session, batch)
		member.Checkpoint = NativeEffectCheckpoint{Sequence: evidence.Sequence, Fingerprint: evidence.ProofFingerprint}
		stagers[i].fail = false
	}
	outcomes, _ = writer.CommitDirectLiveGroup(ctx, retry, members)
	for i, outcome := range outcomes {
		commit, ok := outcome.Result.(CommittedLiveBatch)
		if outcome.Err != nil || !ok || !commit.Fresh || commit.Evidence.Sequence != 2 || snapshot(scopes[i]) != before[i]+1 {
			t.Fatalf("fresh group member %d = %+v", i, outcome)
		}
		members[i].Checkpoint = NativeEffectCheckpoint{Sequence: commit.Evidence.Sequence, Fingerprint: commit.Evidence.ProofFingerprint}
	}
	if commits != 1 {
		t.Fatalf("group with two successful members committed %d PostgreSQL transactions", commits)
	}

	// A parse failure in the shared read must not stop another project from
	// committing. The legacy member still receives its format-specific reason.
	legacySchema := SharedNativeSchema(scopes[0].CatalogID)
	setLegacyFormat := func(version, oldColumn, newColumn string) {
		t.Helper()
		if _, err := control.ExecContext(ctx, `UPDATE `+legacySchema+`.ducklake_metadata
SET value=$1 WHERE scope IS NULL AND key='version'`, version); err != nil {
			t.Fatal(err)
		}
		if _, err := control.ExecContext(ctx, `ALTER TABLE `+legacySchema+`.ducklake_schema RENAME COLUMN `+oldColumn+` TO `+newColumn); err != nil {
			t.Fatal(err)
		}
	}
	setLegacyFormat("1.0", "parent_schema_id", "old_parent_schema_id")
	for i := range members {
		member := &members[i]
		member.Batch.ID = "legacy-peer"
		member.Batch.Inputs = []LiveCommitInput{newLiveInput(t, keys[i].ProjectID, "page", "legacy-peer-uuid", "person", `{}`)}
		member.Batch.Inputs[0].AdmittedAt = writer.liveCommitTime()
		member.Reservation = reserveDirectLiveTestIDs(t, member.Session, member.Batch)
	}
	outcomes, _ = writer.CommitDirectLiveGroup(ctx, retry, members)
	setLegacyFormat("1.1", "old_parent_schema_id", "parent_schema_id")
	if outcomes[0].Result != nil || !errors.Is(outcomes[0].Err, ErrDirectLiveUnsupported) || outcomes[0].FallbackReason != directFallbackVersion {
		t.Fatalf("legacy member outcome = %+v", outcomes[0])
	}
	peerCommit, ok := outcomes[1].Result.(CommittedLiveBatch)
	if outcomes[1].Err != nil || !ok || !peerCommit.Fresh || peerCommit.Evidence.Sequence != 3 {
		t.Fatalf("healthy peer outcome = %+v", outcomes[1])
	}
	releaseDirectLiveTestGroup(t, retry)

	var deletedUUIDScope int64
	if err := reader.SharedCatalog.QueryRowContext(ctx, `SELECT scope_id FROM pc_native_direct_live_positions
WHERE source_id=$1 AND project_id=$2 AND stream_id=$3`, scopes[0].Key.SourceID, scopes[0].Key.ProjectID, scopes[0].StreamID).Scan(&deletedUUIDScope); err != nil {
		t.Fatal(err)
	}
	files := directLiveTestParquetKeys(t, writer, keys[0].ProjectID)
	deleteDirectLiveTestProject(t, reader, peer, scopes[0], files)
	var deletedRows, peerRows int64
	if err := reader.SharedCatalog.QueryRowContext(ctx, `SELECT
 (SELECT count(*) FROM pc_native_direct_live_uuids WHERE scope_id=$1),
 (SELECT count(*) FROM pc_native_direct_live_uuids u JOIN pc_native_direct_live_positions p USING(scope_id)
  WHERE p.source_id=$2 AND p.project_id=$3 AND p.stream_id=$4)`, deletedUUIDScope,
		scopes[1].Key.SourceID, scopes[1].Key.ProjectID, scopes[1].StreamID).Scan(&deletedRows, &peerRows); err != nil || deletedRows != 0 || peerRows != 3 {
		t.Fatalf("dedup index rows after deletion: deleted project=%d, peer=%d, err=%v", deletedRows, peerRows, err)
	}
	if remaining := directLiveTestParquetKeys(t, reader, keys[0].ProjectID); len(remaining) != 0 {
		t.Fatalf("project deletion left direct files: %v", remaining)
	}
	if result, err := query.Query(WithFreshHostedCatalog(ctx), keys[1].ProjectID, `SELECT uuid FROM events ORDER BY id`, nil, DefaultQueryExecutionLimits()); err != nil || result.Rows != 3 {
		t.Fatalf("deleted project changed its peer: %+v, %v", result.Data, err)
	}

}

func authorizeDirectLiveTest(context.Context, *sql.Tx) error { return nil }

func reserveDirectLiveTestIDs(t *testing.T, session *ProjectWriteSession, batch LiveCommitBatch) EventIDReservation {
	t.Helper()
	reservation, err := session.ReserveEventIDs(t.Context(), batch.Scope.StreamID, batch.ID, len(batch.Inputs))
	if err != nil {
		t.Fatal(err)
	}
	return reservation
}

func directLiveTestParquetKeys(t *testing.T, store *DuckLakeStore, project string) []string {
	t.Helper()
	objects, err := store.Remote.client.ListObjectsV2(t.Context(), &s3.ListObjectsV2Input{
		Bucket: aws.String(store.Remote.Config.Bucket), Prefix: aws.String(store.Remote.ProjectPrefix(project)),
	})
	if err != nil {
		t.Fatal(err)
	}
	var keys []string
	for _, object := range objects.Contents {
		key := aws.ToString(object.Key)
		if strings.HasSuffix(key, ".parquet") {
			keys = append(keys, key)
		}
	}
	return keys
}

func newDirectLiveTestParquetKeys(t *testing.T, store *DuckLakeStore, project string, before []string) []string {
	t.Helper()
	return slices.DeleteFunc(directLiveTestParquetKeys(t, store, project), func(key string) bool { return slices.Contains(before, key) })
}

func assertDirectLiveTestOrphanCleanup(t *testing.T, store *DuckLakeStore, coordinator *PostgresProjectCoordinator, key ProjectWriteKey, orphans, registered []string) {
	t.Helper()
	session := acquireFenceSession(t, coordinator, key)
	defer session.Release()
	prepareDirectLiveTestCleanup(t, store, key)
	// An advanced recovery floor makes the fixture eligible for deletion as
	// soon as a separate cleanup pass has witnessed each unreferenced object.
	now := time.Now().Add(time.Hour)
	assertObject := func(key string, exists bool) {
		t.Helper()
		_, err := store.Remote.client.HeadObject(t.Context(), &s3.HeadObjectInput{
			Bucket: aws.String(store.Remote.Config.Bucket), Key: aws.String(key),
		})
		if exists {
			if err != nil {
				t.Fatalf("expected to retain %q: %v", key, err)
			}
			return
		}
		var apiErr smithy.APIError
		if !errors.As(err, &apiErr) || (apiErr.ErrorCode() != "NotFound" && apiErr.ErrorCode() != "NoSuchKey") {
			t.Fatalf("expected to remove %q: %v", key, err)
		}
	}
	for pass, floor := range []time.Time{now, time.Now().Add(-time.Hour), now, now} {
		_, err := store.CleanupHostedProject(t.Context(), session, now, floor)
		if err != nil && (pass != 1 || !errors.Is(err, ErrHostedCleanupGuard)) {
			t.Fatal(err)
		}
		for _, object := range orphans {
			assertObject(object, pass < 2)
		}
		for _, object := range registered {
			assertObject(object, true)
		}
	}
}

func prepareDirectLiveTestCleanup(t *testing.T, store *DuckLakeStore, key ProjectWriteKey) {
	t.Helper()
	// The production scheduler creates the witness row before invoking cleanup.
	if _, err := store.SharedCatalog.ExecContext(t.Context(), `
INSERT INTO pc_native_cleanup(source_id,project_id,attempt_id,next_attempt,last_attempt,state)
VALUES($1,$2,'fixture',0,0,'running')
ON CONFLICT(source_id,project_id) DO NOTHING`, key.SourceID, key.ProjectID); err != nil {
		t.Fatal(err)
	}
	store.Config.DisableCleanup = false
	store.Config.SnapshotRetention = time.Second
	store.Config.CleanupGrace = 3 * time.Second
	store.Config.RestoreWindow = time.Second
	store.Config.RestoreMaxReaderTime = time.Second
	store.Config.RestoreSafetyMargin = time.Second
}

func deleteDirectLiveTestProject(t *testing.T, store *DuckLakeStore, coordinator *PostgresProjectCoordinator, scope HostedProjectScope, files []string) {
	t.Helper()
	ctx := t.Context()
	owner := acquireFenceSession(t, coordinator, scope.Key)
	defer owner.Release()
	fence := owner.Fence(scope.StreamID)
	if err := store.AdvanceWriteFence(ctx, fence); err != nil {
		t.Fatal(err)
	}
	seal, err := store.SealHostedProject(ctx, fence)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.AcknowledgeNativeEffects(ctx, fence, scope, seal.FinalSequence); err != nil {
		t.Fatal(err)
	}
	inventory, err := store.InventorySealedHostedProject(ctx, seal)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range files {
		if !slices.Contains(inventory.ParquetKeys, key) {
			t.Fatalf("project deletion inventory omitted %q", key)
		}
	}
	for _, object := range inventory.ParquetKeys {
		versions, err := store.HostedProjectObjectVersions(ctx, scope, object)
		if err != nil {
			t.Fatal(err)
		}
		for _, version := range versions {
			if err := store.DeleteHostedProjectObject(ctx, scope, object, version); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := store.DropSealedHostedProject(ctx, seal); err != nil {
		t.Fatal(err)
	}
}
