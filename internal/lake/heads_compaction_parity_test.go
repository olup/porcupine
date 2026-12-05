package lake

import (
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/importer"
)

func TestDuckLakeS3SharedPostgresHeadsCompactionParity(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx, writer, reader, config := sharedNativeStores(t)
	now := time.Now().UTC().Truncate(time.Microsecond)
	writer.liveClock = func() time.Time { return now }
	reader.liveClock = writer.liveClock
	coordinator := directLiveTestCoordinator(t, writer.SharedCatalog)
	scope := newCompactionTestProject(t, reader, config.SharedSourceID, "heads")
	peer := newCompactionTestProject(t, reader, config.SharedSourceID, "peer")
	const firstUUID, directUUID, importUUID = "common-prefix-éclair", "common-prefix-日", "common-prefix-import"

	batch := func(scope HostedProjectScope, id string, uuids ...string) LiveCommitBatch {
		t.Helper()
		b := LiveCommitBatch{ID: id, Scope: scope, TenantID: "tenant"}
		for _, uuid := range uuids {
			input := newLiveInput(t, scope.Key.ProjectID, "page", uuid, "actor", `{}`)
			input.AdmittedAt = now.Add(-time.Duration(len(uuid)) * time.Microsecond)
			input.Event.ReceivedAt = input.AdmittedAt.Format(time.RFC3339Nano)
			b.Inputs = append(b.Inputs, input)
		}
		return b
	}
	commit := func(b LiveCommitBatch, checkpoint NativeEffectCheckpoint, native, rejectEffects bool) LiveCommitResult {
		t.Helper()
		var result LiveCommitResult
		var err error
		if native {
			owner := acquireFenceSession(t, coordinator, b.Scope.Key)
			defer owner.Release()
			fence := owner.Fence(b.Scope.StreamID)
			if err := reader.AdvanceWriteFence(ctx, fence); err != nil {
				t.Fatal(err)
			}
			stager := &liveProofStager{objects: reader.Remote, attempt: fence.AcquisitionID, fail: rejectEffects}
			result, err = commitNativeLiveTest(ctx, reader, owner, b, reserveDirectLiveTestIDs(t, owner, b), stager, checkpoint)
		} else {
			group := acquireDirectLiveTestGroup(t, coordinator, b.Scope.Key)
			defer releaseDirectLiveTestGroup(t, group)
			owner := group.Session(b.Scope.Key)
			stager := &liveProofStager{objects: writer.Remote, attempt: owner.Fence(b.Scope.StreamID).AcquisitionID, fail: rejectEffects}
			result, err = commitDirectLiveTest(ctx, writer, group, b, reserveDirectLiveTestIDs(t, owner, b), stager, checkpoint)
		}
		if err != nil {
			t.Fatalf("commit %s (native=%t): %v", b.ID, native, err)
		}
		return result
	}
	fresh := func(result LiveCommitResult, accepted int64) NativeCommitEvidence {
		t.Helper()
		got, ok := result.(CommittedLiveBatch)
		if !ok || !got.Fresh || got.Evidence.AcceptedLive != accepted {
			t.Fatalf("expected %d freshly accepted events, got %#v", accepted, result)
		}
		return got.Evidence
	}
	checkpointOf := func(proof NativeCommitEvidence) NativeEffectCheckpoint {
		return NativeEffectCheckpoint{Sequence: proof.Sequence, Fingerprint: proof.ProofFingerprint}
	}
	assertDuplicate := func(result LiveCommitResult) {
		t.Helper()
		if _, ok := result.(DuplicateLiveBatch); !ok {
			t.Fatalf("expected duplicate, got %#v", result)
		}
	}
	window := func(b LiveCommitBatch) (int64, map[string]time.Time) {
		t.Helper()
		tx, err := writer.SharedCatalog.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		snapshot, known, err := loadDirectLiveUUIDsForTest(ctx, tx, b.Scope, b.Inputs)
		if err != nil {
			t.Fatal(err)
		}
		return snapshot, known
	}

	// Seed exclusively through DuckDB so the first direct live commit must
	// reconstruct its UUID window from compacted Parquet, not an existing index.
	first := batch(scope, "native-first", firstUUID, "common-prefix-z")
	original := fresh(commit(first, NativeEffectCheckpoint{}, true, false), 2)
	checkpoint := checkpointOf(original)
	for i := range 2 {
		checkpoint = checkpointOf(fresh(commit(batch(scope, fmt.Sprintf("native-%d", i), fmt.Sprintf("common-prefix-%d", i)), checkpoint, true, false), 1))
	}
	rowsAt := func(project HostedProjectScope, version string) []string {
		t.Helper()
		return compactionTestQuery(t, reader, project, fmt.Sprintf(`SELECT to_json(h)::VARCHAR FROM
(SELECT rowid,* FROM lake.heads%s) h ORDER BY event_id`, version))
	}
	versionAt := func(snapshot int64) string { return fmt.Sprintf(" AT (VERSION => %d)", snapshot) }
	firstSnapshot := compactionTestSnapshot(t, writer, scope)
	firstRows := rowsAt(scope, "")
	assertCompactionTestSuccess(t, writer.compactHostedGroup(ctx, coordinator, nil, []hostedCompactionPlan{
		compactionTestPlan(t, writer, scope, "heads", ""),
	})[0], 3)
	if got := rowsAt(scope, ""); len(got) != 4 || !slices.Equal(firstRows, got) || !slices.Equal(firstRows, rowsAt(scope, versionAt(firstSnapshot))) {
		t.Fatalf("first heads compaction changed current or historical rows: %q", got)
	}

	direct := batch(scope, "mixed-live", firstUUID, directUUID)
	if indexed, known := window(direct); indexed != -1 || len(known) != 0 {
		t.Fatalf("native-only fixture already has a direct UUID index: snapshot=%d, known=%v", indexed, known)
	}
	checkpoint = checkpointOf(fresh(commit(direct, checkpoint, false, false), 1))
	fresh(commit(batch(peer, "same-uuid-in-peer", firstUUID), NativeEffectCheckpoint{}, false, false), 1)
	peerRows := rowsAt(peer, "")
	peerSnapshot := compactionTestSnapshot(t, writer, peer)
	// The import overlaps the first compaction and the uncompacted live write.
	// The new archive row creates a third active file in heads.
	existing, err := reader.LoadEventProjections(ctx, scope.Key.ProjectID, []string{firstUUID, directUUID})
	if err != nil || len(existing) != 2 {
		t.Fatalf("load existing projections: %v, %v", existing, err)
	}
	owner := acquireFenceSession(t, coordinator, scope.Key)
	if err := reader.AdvanceWriteFence(ctx, owner.Fence(scope.StreamID)); err != nil {
		t.Fatal(err)
	}
	archiveRow := func(uuid string) importer.Row {
		return nativeImportRow(scope.Key.ProjectID, uuid, "archive", "actor")
	}
	archive := nativeImportInput(t, reader, scope, "heads-import", "events", ImportFileCheckpoint{}, "bytes",
		archiveRow(firstUUID), archiveRow(directUUID), archiveRow(importUUID))
	archive.TenantID = "tenant"
	imported := commitNativeImport(t, reader, owner, archive)
	if imported.Sequence != checkpoint.Sequence+1 || imported.AcceptedImport != 1 || imported.Import.Delta.Duplicates != 2 ||
		imported.Import.Rows[0].EventID != existing[firstUUID].Event.ID ||
		imported.Import.Rows[1].EventID != existing[directUUID].Event.ID {
		t.Fatalf("import did not preserve the existing heads' IDs: %+v", imported.Import)
	}
	checkpoint = checkpointOf(imported)
	if err := owner.Release(); err != nil {
		t.Fatal(err)
	}

	snapshot := compactionTestSnapshot(t, writer, scope)
	expected := rowsAt(scope, "")
	plan := compactionTestPlan(t, writer, scope, "heads", "")
	plan.units[0].tier = 2
	assertCompactionTestSuccess(t, writer.compactHostedGroup(ctx, coordinator, nil, []hostedCompactionPlan{plan})[0], 3)
	// This tier merges the new encoding with uncompacted Go and DuckDB files.
	if got := rowsAt(scope, ""); len(got) != 6 || !slices.Equal(expected, got) || !slices.Equal(expected, rowsAt(scope, versionAt(snapshot))) {
		t.Fatalf("mixed heads compaction changed current or historical rows: %q", got)
	}
	// The newly imported UUID is absent from the direct writer's window index.
	// Catch-up must read the mixed compacted file, filtering by row snapshot.
	catchup := batch(scope, "after-compaction-direct", importUUID, firstUUID, directUUID)
	if indexed, known := window(catchup); indexed < 0 || indexed >= snapshot || len(known) != 2 || !known[importUUID].IsZero() {
		t.Fatalf("fixture did not require a mixed-file UUID catch-up: snapshot=%d, known=%v", indexed, known)
	}
	assertDuplicate(commit(catchup, checkpoint, false, true))
	if indexed, known := window(catchup); indexed != snapshot+1 || len(known) != 3 {
		t.Fatalf("mixed compaction catch-up did not populate the UUID index: snapshot=%d, known=%v", indexed, known)
	}
	assertDuplicate(commit(batch(scope, "after-compaction-native", importUUID, firstUUID, directUUID), checkpoint, true, true))
	for _, native := range []bool{false, true} {
		replay, ok := commit(first, checkpoint, native, true).(CommittedLiveBatch)
		if !ok || replay.Fresh || !reflect.DeepEqual(replay.Evidence, original) {
			t.Fatalf("native=%t: live replay changed proof: %+v", native, replay)
		}
	}

	owner = acquireFenceSession(t, coordinator, scope.Key)
	fence := owner.Fence(scope.StreamID)
	if err := reader.AdvanceWriteFence(ctx, fence); err != nil {
		t.Fatal(err)
	}
	if replay := commitNativeImport(t, reader, owner, archive); !reflect.DeepEqual(imported, replay) {
		t.Fatalf("mixed compaction changed the import proof: %+v", replay)
	}
	deleteCompactionTestEvent(t, reader, owner, scope, firstUUID)
	tombstone := fmt.Sprintf("%d/1/true", existing[firstUUID].Event.ID)
	if got := compactionTestQuery(t, reader, scope, `SELECT event_id::VARCHAR || '/' || revision::VARCHAR || '/' || is_deleted::VARCHAR FROM lake.heads WHERE uuid=?`, firstUUID); !slices.Equal(got, []string{tombstone}) {
		t.Fatalf("native deletion against compacted heads did not retain a tombstone: %q", got)
	}
	again := nativeImportInput(t, reader, scope, "heads-import", "events", imported.Import.Next, "bytes", archiveRow(firstUUID))
	again.TenantID = "tenant"
	overlap := commitNativeImport(t, reader, owner, again)
	if overlap.Sequence != imported.Sequence+2 || overlap.AcceptedImport != 0 || overlap.Import.Delta.Duplicates != 1 || overlap.Import.Rows[0].EventID != existing[firstUUID].Event.ID {
		t.Fatalf("import resurrected the compacted head's tombstone: %+v", overlap.Import)
	}
	checkpoint = checkpointOf(overlap)
	if err := owner.Release(); err != nil {
		t.Fatal(err)
	}

	assertDuplicate(commit(batch(scope, "deleted-direct", firstUUID), checkpoint, false, true))
	assertDuplicate(commit(batch(scope, "deleted-native", firstUUID), checkpoint, true, true))
	if got := compactionTestQuery(t, reader, scope, `SELECT count(*)::VARCHAR || '/' || count(*) FILTER (WHERE uuid=?)::VARCHAR FROM lake.current_events`, firstUUID); !slices.Equal(got, []string{"5/0"}) {
		t.Fatalf("retry changed the surviving event count: %q", got)
	}
	if got := rowsAt(scope, versionAt(snapshot)); !slices.Equal(expected, got) {
		t.Fatal("native deletion changed the pre-compaction historical heads")
	}
	if got := rowsAt(peer, ""); len(got) != 1 || !slices.Equal(peerRows, got) || compactionTestSnapshot(t, writer, peer) != peerSnapshot {
		t.Fatalf("compaction, retry or deletion crossed into the other project: %q", got)
	}
}
