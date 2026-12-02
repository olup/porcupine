package lake

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"
)

func TestDuckLakeS3SharedPostgresHostedBookkeepingCutover(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	writer, reader, _ := directLiveTestStores(t)
	ctx := t.Context()
	coordinator := directLiveTestCoordinator(t, writer.SharedCatalog)
	key := ProjectWriteKey{SourceID: writer.Config.SharedSourceID, ProjectID: "legacy-hosted"}
	peer := ProjectWriteKey{SourceID: key.SourceID, ProjectID: "peer-hosted"}
	scope, err := reader.InitializeHostedProject(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	peerScope, err := reader.InitializeHostedProject(ctx, peer)
	if err != nil {
		t.Fatal(err)
	}
	group := acquireDirectLiveTestGroup(t, coordinator, key)
	session := group.Session(key)
	fence := session.Fence(scope.StreamID)
	first := LiveCommitBatch{ID: "first", TenantID: "tenant", Scope: scope, Inputs: []LiveCommitInput{
		newLiveInput(t, key.ProjectID, "event", "first-uuid", "person", `{}`),
	}}
	stager := directLiveTestStagerFunc(func(context.Context, SelectedLiveEffects) (StagedLiveEffects, error) {
		return StagedLiveEffects{PlanID: "no-outputs"}, nil
	})
	result, err := commitDirectLiveTest(ctx, writer, group, first, reserveDirectLiveTestIDs(t, session, first), stager, NativeEffectCheckpoint{})
	if err != nil {
		t.Fatal(err)
	}
	firstProof := result.(CommittedLiveBatch).Evidence
	releaseDirectLiveTestGroup(t, group)

	// Recreate the legacy layout with the same event files and original proof.
	// Discovery must move only this project's bookkeeping on the next access.
	project, release, err := reader.LeaseProject(ctx, key.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	tx, err := project.DB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	encodedProof, err := json.Marshal(firstProof)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO lake.native_commit_proofs (`+nativeProofColumns+`) VALUES(?,?,?,?,?,?,?)`,
		nativeProofVersion, firstProof.Sequence, firstProof.OperationID, firstProof.InputFingerprint,
		firstProof.ProofFingerprint, string(firstProof.Kind), string(encodedProof)); err != nil {
		t.Fatal(err)
	}
	total := firstProof.Totals[0]
	if _, err := tx.ExecContext(ctx, `INSERT INTO lake.native_usage_totals VALUES(?,?,?,?)`, total.Day, total.Revision, total.Live, total.Import); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE lake.hosted_write_guard SET generation=1,fence_epoch=?,fence_nonce=?,next_effect_seq=1,tenant_id=?`,
		fence.Epoch, fence.AcquisitionID, first.TenantID); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	pg, err := writer.SharedCatalog.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer pg.Rollback()
	for _, table := range []string{"pc_native_hosted_proofs", "pc_native_hosted_streams"} {
		if _, err := pg.ExecContext(ctx, `DELETE FROM `+table+` WHERE source_id=$1 AND project_id=$2`, key.SourceID, key.ProjectID); err != nil {
			t.Fatal(err)
		}
	}
	schema := SharedNativeSchema(scope.CatalogID)
	if _, err := pg.ExecContext(ctx, `DROP TRIGGER pc_native_hosted_commit ON `+schema+`.ducklake_snapshot_changes`); err != nil {
		t.Fatal(err)
	}
	if err := pg.Commit(); err != nil {
		t.Fatal(err)
	}

	gotScope, err := writer.LookupDirectHostedProjectExisting(ctx, key)
	if err != nil || gotScope != scope {
		t.Fatalf("migrated scope: %+v, %v", gotScope, err)
	}
	page, err := reader.PendingNativeEffects(ctx, scope, 0, 10)
	if err != nil || page.NativeHighWater != 1 || !reflect.DeepEqual(page.Evidence, []NativeCommitEvidence{firstProof}) {
		t.Fatalf("migrated proof: %+v, %v", page, err)
	}
	peerPage, err := reader.PendingNativeEffects(ctx, peerScope, 0, 10)
	if err != nil || peerPage.NativeHighWater != 0 || len(peerPage.Evidence) != 0 {
		t.Fatalf("peer proof scope: %+v, %v", peerPage, err)
	}

	retry := acquireDirectLiveTestGroup(t, coordinator, key)
	defer releaseDirectLiveTestGroup(t, retry)
	session = retry.Session(key)
	checkpoint := NativeEffectCheckpoint{Sequence: firstProof.Sequence, Fingerprint: firstProof.ProofFingerprint}
	replayed, err := commitDirectLiveTest(ctx, writer, retry, first, reserveDirectLiveTestIDs(t, session, first), stager, checkpoint)
	if err != nil || !reflect.DeepEqual(replayed, CommittedLiveBatch{Evidence: firstProof}) {
		t.Fatalf("migrated replay: %+v, %v", replayed, err)
	}
	second := LiveCommitBatch{ID: "second", TenantID: first.TenantID, Scope: scope, Inputs: []LiveCommitInput{
		newLiveInput(t, key.ProjectID, "event", "second-uuid", "person", `{}`),
	}}
	written, err := commitDirectLiveTest(ctx, writer, retry, second, reserveDirectLiveTestIDs(t, session, second), stager, checkpoint)
	if err != nil {
		t.Fatal(err)
	}
	totals := written.(CommittedLiveBatch).Evidence.Totals
	if len(totals) != 1 || totals[0].Revision != 2 || totals[0].Live != 2 {
		t.Fatalf("usage after migrated history: %+v", totals)
	}
}
