package lake

import (
	"errors"
	"testing"
)

func TestDuckLakeS3SharedPostgresDirectLivePreparation(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx, writer, reader, config := sharedNativeStores(t)
	coordinator := directLiveTestCoordinator(t, writer.SharedCatalog)
	key := ProjectWriteKey{SourceID: config.SharedSourceID, ProjectID: "direct-live-preparation"}
	scope, err := reader.InitializeHostedProject(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	group := acquireDirectLiveTestGroup(t, coordinator, key)
	fence := group.Session(key).Fence(scope.StreamID)
	first := LiveCommitBatch{ID: "first", TenantID: "tenant", Scope: scope,
		Inputs: []LiveCommitInput{newLiveInput(t, key.ProjectID, "page", "first-arrival", "person", "{}")}}
	first.Inputs[0].AdmittedAt = writer.liveCommitTime()
	prepared := func(batch LiveCommitBatch, checkpoint NativeEffectCheckpoint) (*directPreparedLive, string) {
		t.Helper()
		fingerprint, err := validateLiveCommitBatch(fence, batch)
		if err != nil {
			t.Fatal(err)
		}
		return &directPreparedLive{fence: fence, now: writer.liveCommitTime(),
			member: DirectLiveMember{Batch: batch, Checkpoint: checkpoint}}, fingerprint
	}
	cold, fingerprint := prepared(first, NativeEffectCheckpoint{})
	state, catalog, replay, err := writer.readDirectLivePreparation(ctx, cold, fingerprint)
	if catalog != nil && catalog.tx != nil {
		if err := catalog.tx.Rollback(); err != nil {
			t.Fatal(err)
		}
	}
	if err != nil || replay != nil || catalog == nil || catalog.tx == nil || state.window.snapshot != -1 {
		t.Fatalf("initial UUID catch-up did not use a repeatable-read catalog: replay=%v err=%v", replay, err)
	}
	stager := &liveProofStager{objects: writer.Remote, attempt: fence.AcquisitionID}
	result, err := commitDirectLiveTest(ctx, writer, group, first, reserveDirectLiveTestIDs(t, group.Session(key), first), stager, NativeEffectCheckpoint{})
	committed, ok := result.(CommittedLiveBatch)
	if err != nil || !ok || !committed.Fresh {
		t.Fatalf("first commit = %v, %v", result, err)
	}
	checkpoint := NativeEffectCheckpoint{Sequence: committed.Evidence.Sequence, Fingerprint: committed.Evidence.ProofFingerprint}
	second := first
	second.ID = "second"
	warm, fingerprint := prepared(second, checkpoint)
	state, catalog, replay, err = writer.readDirectLivePreparation(ctx, warm, fingerprint)
	if catalog != nil && catalog.tx != nil {
		defer catalog.tx.Rollback()
	}
	if err != nil || replay != nil || catalog == nil || catalog.tx != nil || warm.stats.AttemptedPGStatements != 1 {
		t.Fatalf("warm catalog read = %d statements, catalog=%t, replay=%v, err=%v",
			warm.stats.AttemptedPGStatements, catalog != nil, replay, err)
	}
	if state.window.snapshot != catalog.snapshot.id || len(state.window.known) != 1 || len(catalog.preparedLiveStats) <= len("[]") {
		t.Fatalf("warm preparation did not return the current UUID and table statistics: %v, %s", state.window, catalog.preparedLiveStats)
	}

	// Older catalogs can lack fields referenced by the combined statement.
	// Keep the version rejection and look up a replay before opening its layout.
	for _, stmt := range []string{
		`UPDATE meta.ducklake_metadata SET value='1.0' WHERE scope IS NULL AND key='version'`,
		`ALTER TABLE meta.ducklake_schema RENAME COLUMN parent_schema_id TO old_parent_schema_id`,
	} {
		if _, err := writer.SharedCatalog.ExecContext(ctx, catalog.sql(stmt)); err != nil {
			t.Fatal(err)
		}
	}
	legacy, fingerprint := prepared(second, checkpoint)
	if _, _, _, err := writer.readDirectLivePreparation(ctx, legacy, fingerprint); !errors.Is(err, ErrDirectLiveUnsupported) || DirectLiveFallbackReason(err) != directFallbackVersion {
		t.Fatalf("old layout compatibility = %v", err)
	}
	retry, fingerprint := prepared(first, checkpoint)
	_, _, result, err = writer.readDirectLivePreparation(ctx, retry, fingerprint)
	prior, ok := result.(CommittedLiveBatch)
	if err != nil || !ok || prior.Fresh || prior.Evidence.ProofFingerprint != checkpoint.Fingerprint {
		t.Fatalf("replay on old layout = %v, %v", result, err)
	}
}
