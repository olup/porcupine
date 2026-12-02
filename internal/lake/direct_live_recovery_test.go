package lake

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"testing"
	"time"
)

func TestDuckLakeS3SharedPostgresDirectLiveDeduplicationWindow(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx, writer, reader, config := sharedNativeStores(t)
	coordinator := directLiveTestCoordinator(t, writer.SharedCatalog)
	key := ProjectWriteKey{SourceID: config.SharedSourceID, ProjectID: "dedup-window"}
	scope, err := reader.InitializeHostedProject(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	group := acquireDirectLiveTestGroup(t, coordinator, key)
	session := group.Session(key)
	now := time.Now().UTC().Truncate(time.Microsecond)
	writer.liveClock = func() time.Time { return now }
	input := newLiveInput(t, key.ProjectID, "page", "same-uuid", "person", `{"visit":1}`)
	input.AdmittedAt = now
	first := LiveCommitBatch{ID: "first-arrival", TenantID: "tenant", Scope: scope, Inputs: []LiveCommitInput{input}}
	stager := &liveProofStager{objects: writer.Remote, attempt: session.Fence(scope.StreamID).AcquisitionID}
	ids := reserveDirectLiveTestIDs(t, session, first)
	result, err := commitDirectLiveTest(ctx, writer, group, first, ids, stager, NativeEffectCheckpoint{})
	original, ok := result.(CommittedLiveBatch)
	if err != nil || !ok || !original.Fresh || original.Evidence.AcceptedLive != 1 {
		t.Fatalf("first arrival = %#v, %v", result, err)
	}
	checkpoint := NativeEffectCheckpoint{Sequence: original.Evidence.Sequence, Fingerprint: original.Evidence.ProofFingerprint}

	// Process both batches after the window closes. Their admission times
	// lie on opposite sides of it.
	now = input.AdmittedAt.Add(49 * time.Hour)
	inside := first
	inside.ID = "inside-window"
	inside.Inputs = []LiveCommitInput{input}
	inside.Inputs[0].AdmittedAt = input.AdmittedAt.Add(48*time.Hour - time.Minute)
	stager.fail = true
	result, err = commitDirectLiveTest(ctx, writer, group, inside, reserveDirectLiveTestIDs(t, session, inside), stager, checkpoint)
	if _, ok := result.(DuplicateLiveBatch); err != nil || !ok || len(stager.selected) != 1 {
		t.Fatalf("arrival inside deduplication window = %#v, %v", result, err)
	}

	outside := first
	outside.ID = "outside-window"
	outside.Inputs = []LiveCommitInput{input}
	outside.Inputs[0].AdmittedAt = input.AdmittedAt.Add(48*time.Hour + time.Minute)
	outside.Inputs[0].Event.Properties = []byte(`{"visit":2}`)
	stager.fail = false
	outsideIDs := reserveDirectLiveTestIDs(t, session, outside)
	result, err = commitDirectLiveTest(ctx, writer, group, outside, outsideIDs, stager, checkpoint)
	repeat, ok := result.(CommittedLiveBatch)
	if err != nil || !ok || !repeat.Fresh || repeat.Evidence.AcceptedLive != 1 || repeat.Evidence.Sequence != 2 {
		t.Fatalf("arrival outside deduplication window = %#v, %v", result, err)
	}
	checkpoint = NativeEffectCheckpoint{Sequence: repeat.Evidence.Sequence, Fingerprint: repeat.Evidence.ProofFingerprint}

	now = now.Add(48*time.Hour + time.Minute)
	stager.fail = true
	result, err = commitDirectLiveTest(ctx, writer, group, inside, reserveDirectLiveTestIDs(t, session, inside), stager, checkpoint)
	if _, ok := result.(DuplicateLiveBatch); err != nil || !ok || len(stager.selected) != 2 {
		t.Fatalf("replayed duplicate batch after its arrival window = %#v, %v", result, err)
	}
	published, err := reader.PublishedLiveBatch(ctx, session.Fence(scope.StreamID), inside, checkpoint)
	if err != nil || !published {
		t.Fatalf("split recovery did not recognize the original duplicate batch: %t, %v", published, err)
	}
	insideIDs := reserveDirectLiveTestIDs(t, session, inside)
	result, err = commitNativeLiveTest(ctx, reader, session, inside, insideIDs, stager, checkpoint)
	if _, ok := result.(DuplicateLiveBatch); err != nil || !ok || len(stager.selected) != 2 {
		t.Fatalf("DuckDB did not recover the Direct receipt: %#v, %v", result, err)
	}
	reused := inside
	reused.Inputs = append([]LiveCommitInput(nil), inside.Inputs...)
	reused.Inputs[0].Event.UUID = "new-on-reuse"
	if _, err := commitNativeLiveTest(ctx, reader, session, reused, insideIDs, stager, checkpoint); !errors.Is(err, errLiveBatchIdentityChanged) || len(stager.selected) != 2 {
		t.Fatalf("DuckDB accepted a Direct batch ID with different input: %v", err)
	}
	result, err = commitDirectLiveTest(ctx, writer, group, first, reserveDirectLiveTestIDs(t, session, first), stager, checkpoint)
	replay, ok := result.(CommittedLiveBatch)
	if err != nil || !ok || replay.Fresh || !reflect.DeepEqual(replay.Evidence, original.Evidence) || len(stager.selected) != 2 {
		t.Fatalf("old batch replay outside deduplication window = %#v, %v", result, err)
	}

	project, release, err := reader.LeaseProject(ctx, key.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	rows, err := project.DB.QueryContext(ctx, `SELECT id, properties FROM lake.current_events WHERE uuid='same-uuid' ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for i, wantID := range []int64{ids.ids[0], outsideIDs.ids[0]} {
		var gotID int64
		var properties string
		if !rows.Next() {
			t.Fatalf("arrival %d missing: %v", i, rows.Err())
		}
		if err := rows.Scan(&gotID, &properties); err != nil || gotID != wantID || properties != []string{`{"visit":1}`, `{"visit":2}`}[i] {
			t.Fatalf("arrival %d = id %d, properties %q, err %v", i, gotID, properties, err)
		}
	}
	if rows.Next() || rows.Err() != nil {
		t.Fatalf("unexpected result after both arrivals: %v", rows.Err())
	}
	if _, err := reader.LoadEventProjections(ctx, key.ProjectID, []string{input.Event.UUID}); !errors.Is(err, ErrEventHeadAmbiguous) {
		t.Fatalf("UUID-only mutation lookup did not report ambiguous retained arrivals: %v", err)
	}
}

type directLiveTestStagerFunc func(context.Context, SelectedLiveEffects) (StagedLiveEffects, error)

func (stage directLiveTestStagerFunc) StageLiveEffects(ctx context.Context, selected SelectedLiveEffects) (StagedLiveEffects, error) {
	return stage(ctx, selected)
}

func TestDuckLakeS3SharedPostgresDirectLiveBackendLoss(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx, writer, reader, config := sharedNativeStores(t)
	coordinator := directLiveTestCoordinator(t, writer.SharedCatalog)
	successor, err := NewPostgresProjectCoordinator(reader.SharedCatalog, DefaultProjectCoordinatorConfig())
	if err != nil {
		t.Fatal(err)
	}
	key := ProjectWriteKey{SourceID: config.SharedSourceID, ProjectID: "recovery"}
	scope, err := reader.InitializeHostedProject(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	group, err := coordinator.TryAcquireGroup(ctx, []ProjectWriteKey{key})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = group.Release() })
	owner := group.Session(key)
	if owner == nil {
		t.Fatal("first worker did not acquire the project")
	}
	competing, err := successor.TryAcquireGroup(ctx, []ProjectWriteKey{key})
	if err != nil {
		t.Fatal(err)
	}
	competingOwner := competing.Session(key)
	releaseDirectLiveTestGroup(t, competing)
	if competingOwner != nil {
		t.Fatal("two workers acquired the same project")
	}
	beforeFiles := directLiveTestParquetKeys(t, writer, key.ProjectID)
	input := newLiveInput(t, key.ProjectID, "page", "after-restart", "person", `{}`)
	input.AdmittedAt = writer.liveCommitTime()
	batch := LiveCommitBatch{ID: "retry-before-commit", TenantID: "tenant", Scope: scope, Inputs: []LiveCommitInput{input}}
	reservation := reserveDirectLiveTestIDs(t, owner, batch)
	beforeUpload := errors.New("fixture interruption before Parquet PUT")
	cancelled := directLiveTestStagerFunc(func(context.Context, SelectedLiveEffects) (StagedLiveEffects, error) {
		return StagedLiveEffects{}, beforeUpload
	})
	if result, err := commitDirectLiveTest(ctx, writer, group, batch, reservation, cancelled, NativeEffectCheckpoint{}); result != nil || !errors.Is(err, beforeUpload) {
		t.Fatalf("failure before Parquet upload = %#v, %v", result, err)
	}
	if files := newDirectLiveTestParquetKeys(t, writer, key.ProjectID, beforeFiles); len(files) != 0 {
		t.Fatalf("failed staging left Parquet objects: %v", files)
	}

	maxSnapshot := `SELECT max(snapshot_id) FROM ` + SharedNativeSchema(scope.CatalogID) + `.ducklake_snapshot`
	var before int64
	if err := reader.SharedCatalog.QueryRowContext(ctx, maxSnapshot).Scan(&before); err != nil {
		t.Fatal(err)
	}
	terminated := false
	group.commit = func(tx *sql.Tx) error {
		var preparing int64
		if err := tx.QueryRowContext(ctx, maxSnapshot).Scan(&preparing); err != nil {
			return err
		}
		if preparing != before+1 {
			return errors.New("fixture did not prepare new catalog snapshot")
		}
		if err := reader.SharedCatalog.QueryRowContext(ctx, `SELECT pg_terminate_backend($1, 2000)`, owner.pid).Scan(&terminated); err != nil {
			return err
		}
		return tx.Commit()
	}
	firstStager := &liveProofStager{objects: writer.Remote, attempt: owner.Fence(scope.StreamID).AcquisitionID}
	result, err := commitDirectLiveTest(ctx, writer, group, batch, reservation, firstStager, NativeEffectCheckpoint{})
	if !terminated || err == nil || result != nil {
		t.Fatalf("connection loss before COMMIT = %#v, %v, terminated=%t", result, err, terminated)
	}
	_ = group.Release()
	var after int64
	if err := reader.SharedCatalog.QueryRowContext(ctx, maxSnapshot).Scan(&after); err != nil || after != before {
		t.Fatalf("disconnected owner changed the snapshot from %d to %d: %v", before, after, err)
	}
	if files := newDirectLiveTestParquetKeys(t, writer, key.ProjectID, beforeFiles); len(files) == 0 {
		t.Fatal("fixture did not upload data before losing the connection")
	}
	page, err := reader.PendingNativeEffects(ctx, scope, 0, 10)
	if err != nil || page.NativeHighWater != 0 || len(page.Evidence) != 0 {
		t.Fatalf("disconnected owner committed a proof: %+v, %v", page, err)
	}

	retry := acquireDirectLiveTestGroup(t, successor, key)
	newOwner := retry.Session(key)
	newReservation := reserveDirectLiveTestIDs(t, newOwner, batch)
	secondStager := &liveProofStager{objects: reader.Remote, attempt: newOwner.Fence(scope.StreamID).AcquisitionID}
	result, err = commitDirectLiveTest(ctx, reader, retry, batch, newReservation, secondStager, NativeEffectCheckpoint{})
	commit, ok := result.(CommittedLiveBatch)
	if err != nil || !ok || !commit.Fresh || commit.Evidence.Sequence != 1 || commit.Evidence.AcceptedLive != 1 {
		t.Fatalf("new worker could not commit after disconnect: %#v, %v", result, err)
	}
	lease, release, err := reader.LeaseProject(ctx, key.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	var id int64
	if err := lease.DB.QueryRowContext(ctx, `SELECT id FROM lake.current_events WHERE uuid='after-restart'`).Scan(&id); err != nil || id != newReservation.ids[0] || id == reservation.ids[0] {
		t.Fatalf("replacement's event ID = %d, %v", id, err)
	}
}
