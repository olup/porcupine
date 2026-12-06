package lake

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/memory"

	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/olup/porcupine/internal/event"
	"github.com/olup/porcupine/internal/importer"
)

func TestDuckLakeS3SharedPostgresPreparedImportCommit(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx, a, b, config := sharedNativeStores(t)
	coordinator := directLiveTestCoordinator(t, a.SharedCatalog)
	key := ProjectWriteKey{SourceID: config.SharedSourceID, ProjectID: "prepared-import"}
	scope, err := a.InitializeHostedProject(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	ev := nativeImportRow(key.ProjectID, event.NewID(), "visit", "person")
	ev.Event.Timestamp = "2001-01-03T00:00:00Z"
	person := nativeImportRow(key.ProjectID, event.NewID(), "$set", "person")
	person.Kind = "persons"
	person.Person = importer.Person{InternalID: "internal-person", IdentifiedID: "person", PersonVersion: 1, MappingVersion: 1, Timestamp: time.Date(2001, 1, 1, 0, 0, 0, 0, time.UTC), Properties: json.RawMessage(`{"archived":1}`)}
	// The later source row has an earlier occurrence timestamp. Physical order
	// differs from source order while row outcomes retain their IDs and order.
	input := nativeImportInput(t, a, scope, "job", "events", ImportFileCheckpoint{}, "bytes", ev, person, ev)
	// A failure before authorizing uploads leaves no attempt. Use an already
	// canceled context to force a true pre-upload interruption.
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := a.PrepareImportChunk(canceled, input); err == nil {
		t.Fatal("canceled preparation succeeded")
	}
	var staged int
	if err := a.SharedCatalog.QueryRowContext(ctx, `SELECT count(*) FROM pc_native_direct_uploads WHERE source_id=$1 AND project_id=$2`, key.SourceID, key.ProjectID).Scan(&staged); err != nil || staged != 0 {
		t.Fatal("pre-upload interruption left direct upload intents", staged, err)
	}
	prepared, err := a.PrepareImportChunk(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	defer prepared.Release()
	// No project writer session has been acquired yet. Every file must
	// already have an uploaded, independently authorized attempt row.
	if err := a.SharedCatalog.QueryRowContext(ctx, `SELECT count(*) FROM pc_native_direct_uploads
WHERE attempt_id=$1 AND state='uploaded' AND NOT retired AND fence_epoch IS NULL AND fence_nonce IS NULL AND prepared_until>clock_timestamp()`,
		prepared.upload.attempt).Scan(&staged); err != nil || staged == 0 || staged != len(prepared.upload.keys) {
		t.Fatal("unfenced upload inventory", staged, err)
	}
	var eventFiles int
	for _, f := range prepared.files {
		if f.table.name != "current_events" {
			continue
		}
		eventFiles++
		r, err := file.NewParquetReader(bytes.NewReader(f.data))
		if err != nil {
			t.Fatal(err)
		}
		chunk, err := r.MetaData().RowGroup(0).ColumnChunk(0)
		if err != nil || chunk.Compression() != compress.Codecs.Zstd {
			t.Fatalf("prepared canonical columns are not ZSTD: %v", err)
		}
		var ordered []string
		if err := scanDirectParquet(ctx, r, f, f.table.columns, nil, memory.DefaultAllocator, func(row directReadRow) error {
			ordered = append(ordered, row.Values[2].(string))
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		r.Close()
		if !reflect.DeepEqual(ordered, []string{person.Event.UUID, ev.Event.UUID}) {
			t.Fatalf("physical event order = %v", ordered)
		}
	}
	if eventFiles == 0 {
		t.Fatal("missing prepared canonical files")
	}
	owner := acquireFenceSession(t, coordinator, key)
	fence := owner.Fence(scope.StreamID)
	if err := a.AdvanceWriteFence(ctx, fence); err != nil {
		t.Fatal(err)
	}
	// The real snapshot transaction fails after the immutable PUTs. Its
	// abandoned keys stay owned by the upload ledger, not the event catalog.
	schema := SharedNativeSchema(scope.CatalogID)
	if _, err := a.SharedCatalog.ExecContext(ctx, `CREATE FUNCTION `+schema+`.reject_import_install() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected import install interruption'; END $$;
CREATE TRIGGER reject_import_install BEFORE INSERT ON `+schema+`.ducklake_snapshot FOR EACH ROW EXECUTE FUNCTION `+schema+`.reject_import_install()`); err != nil {
		t.Fatal(err)
	}
	if _, err := a.CommitPreparedImportChunk(ctx, owner, fence, prepared, nil); err == nil {
		t.Fatal("injected snapshot failure did not stop import")
	}
	if _, err := a.SharedCatalog.ExecContext(ctx, `DROP TRIGGER reject_import_install ON `+schema+`.ducklake_snapshot; DROP FUNCTION `+schema+`.reject_import_install()`); err != nil {
		t.Fatal(err)
	}
	var uploaded int
	if err := a.SharedCatalog.QueryRowContext(ctx, `SELECT count(*) FROM pc_native_direct_uploads WHERE source_id=$1 AND project_id=$2 AND state='uploaded'`, key.SourceID, key.ProjectID).Scan(&uploaded); err != nil || uploaded == 0 {
		t.Fatal("failed install lost ownership of uploaded objects", uploaded, err)
	}
	page, err := b.PendingNativeEffects(ctx, scope, 0, 1)
	if err != nil || page.NativeHighWater != 0 || len(page.Evidence) != 0 {
		t.Fatal("failed install recorded a native proof", page, err)
	}
	// Expiration prevents even a fully uploaded, otherwise current chunk
	// from installing. The same abandoned keys are reconciled below.
	abandoned := prepared.upload
	if _, err := a.SharedCatalog.ExecContext(ctx, `UPDATE pc_native_direct_uploads SET prepared_until=clock_timestamp()-INTERVAL '1 second',next_check_at=clock_timestamp()-INTERVAL '1 second' WHERE attempt_id=$1`, abandoned.attempt); err != nil {
		t.Fatal(err)
	}
	if _, err := a.CommitPreparedImportChunk(ctx, owner, fence, prepared, nil); !errors.Is(err, ErrImportPreparationStale) {
		t.Fatal("accepted expired, fully uploaded preparation", err)
	}
	prepared.Release()
	if err := owner.Release(); err != nil {
		t.Fatal(err)
	}
	prepared, err = b.PrepareImportChunk(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	defer prepared.Release()
	owner = acquireFenceSession(t, coordinator, key)
	fence = owner.Fence(scope.StreamID)
	if err := b.AdvanceWriteFence(ctx, fence); err != nil {
		t.Fatal(err)
	}
	proof, err := b.CommitPreparedImportChunk(ctx, owner, fence, prepared, nil)
	if err != nil || proof.Import.Delta.Accepted != 2 || proof.Import.Delta.Duplicates != 1 || proof.Import.Rows[0].EventID != proof.Import.Rows[2].EventID {
		t.Fatalf("prepared import outcome: %+v (%v)", proof, err)
	}
	if err := owner.Release(); err != nil {
		t.Fatal(err)
	}
	if err := a.SharedCatalog.QueryRowContext(ctx, `SELECT count(*) FROM pc_native_direct_uploads WHERE attempt_id=$1`, prepared.upload.attempt).Scan(&staged); err != nil || staged != 0 {
		t.Fatal("installed inventory was not settled atomically", staged, err)
	}

	// Release follows the writer-session release. Only now may the scratch
	// index include the installed receipts and advance its logical high.
	index := prepared.receiptIndex
	if index == nil || index.high != 0 || !prepared.receiptCommitted {
		t.Fatal("prepared import did not pin an initially-empty receipt index")
	}
	prepared.Release()
	if b.importReceipts.index != index || index.high != proof.Sequence {
		t.Fatal("committed prepared import did not advance receipt index")
	}

	// The inventory was abandoned by a real failed install. Its files are
	// collected only after witnessing and the restore horizon. Simulate one
	// additional PUT whose client disconnected before receiving a result.
	registry := a.registry.(*postgresNativeRegistry)
	lateKey, err := a.directUploadKey(scope, a.Remote.projectPath(key.ProjectID)+"main/heads/ducklake-0195e082-c000-7000-8000-000000000099.parquet")
	if err != nil {
		t.Fatal(err)
	}
	late := preparedImportUpload{attempt: event.NewID(), keys: []string{lateKey}}
	if err := registry.registerPreparedImportUpload(ctx, scope, input.TenantID, proof.Sequence, late); err != nil {
		t.Fatal(err)
	}
	if _, err := a.SharedCatalog.ExecContext(ctx, `UPDATE pc_native_direct_uploads SET prepared_until=clock_timestamp()-INTERVAL '1 second',next_check_at=clock_timestamp()-INTERVAL '1 second' WHERE attempt_id=$1`, late.attempt); err != nil {
		t.Fatal(err)
	}
	owner = acquireFenceSession(t, coordinator, key)
	fence = owner.Fence(scope.StreamID)
	if err := a.AdvanceWriteFence(ctx, fence); err != nil {
		t.Fatal(err)
	}
	now := time.Now().Add(time.Hour)
	if n, _, err := a.reconcileDirectUploads(ctx, scope, fence, now, now); err != nil || n != 0 {
		t.Fatal("cleanup must witness before removing", n, err)
	}
	var witness sql.NullTime
	if err := a.SharedCatalog.QueryRowContext(ctx, `SELECT witnessed_at FROM pc_native_direct_uploads WHERE attempt_id=$1`, late.attempt).Scan(&witness); err != nil || witness.Valid {
		t.Fatal("missing object was witnessed", witness, err)
	}
	fixture := nativeS3Fixture(t)
	fixture.put(t, lateKey, "late PUT")
	now = now.Add(2 * time.Minute)
	if n, _, err := a.reconcileDirectUploads(ctx, scope, fence, now, now); err != nil || n != int64(len(abandoned.keys)) {
		t.Fatal("abandoned uploaded files not collected", n, err)
	}
	var lateWitness time.Time
	if err := a.SharedCatalog.QueryRowContext(ctx, `SELECT witnessed_at FROM pc_native_direct_uploads WHERE attempt_id=$1`, late.attempt).Scan(&lateWitness); err != nil {
		t.Fatal("late PUT was not witnessed", err)
	}
	now = now.Add(2 * time.Minute)
	if n, _, err := a.reconcileDirectUploads(ctx, scope, fence, now, lateWitness); err != nil || n != 0 {
		t.Fatal("restore horizon removed late PUT too early", n, err)
	}
	if n, _, err := a.reconcileDirectUploads(ctx, scope, fence, now, now); err != nil || n != 1 {
		t.Fatal("late PUT not reconciled after witness and grace", n, err)
	}
	if present, err := a.Remote.directUploadAppeared(ctx, lateKey); err != nil || present {
		t.Fatal("late PUT object not removed", present, err)
	}
	if err := owner.Release(); err != nil {
		t.Fatal(err)
	}

	// Replay after a new fence and a lost caller response never needs the old
	// prepared objects or the parser object's physical pin.
	retry := input
	retry.Parser.VersionID = "irrelevant-retry-pin"
	replayed, err := b.PrepareImportChunk(ctx, retry)
	if err != nil {
		t.Fatal(err)
	}
	defer replayed.Release()
	owner = acquireFenceSession(t, coordinator, key)
	fence = owner.Fence(scope.StreamID)
	if err := b.AdvanceWriteFence(ctx, fence); err != nil {
		t.Fatal(err)
	}
	got, err := b.CommitPreparedImportChunk(ctx, owner, fence, replayed, nil)
	if err != nil || !reflect.DeepEqual(got, proof) {
		t.Fatalf("prepared replay changed the original proof: %+v (%v)", got, err)
	}
	if err := owner.Release(); err != nil {
		t.Fatal(err)
	}

	newPerson := person
	newPerson.Event.UUID = event.NewID()
	newPerson.Person.PersonVersion++
	newPerson.Person.Properties = json.RawMessage(`{"archived":2}`)
	liveID := event.NewID()
	next := nativeImportInput(t, b, scope, "job", "events", proof.Import.Next, "final-bytes", newPerson, ev, nativeImportRow(key.ProjectID, liveID, "old-live", ""))
	next.Candidates[1].InvalidReason = "invalid_metadata"
	stale, err := b.PrepareImportChunk(ctx, next)
	if err != nil {
		t.Fatal(err)
	}
	defer stale.Release()
	if stale.receiptIndex != index || stale.outcome.Delta.Duplicates != 1 || stale.outcome.Rows[1].EventID != proof.Import.Rows[0].EventID {
		t.Fatal("cached duplicate ownership changed")
	}
	owner = acquireFenceSession(t, coordinator, key)
	fence = owner.Fence(scope.StreamID)
	if err := a.AdvanceWriteFence(ctx, fence); err != nil {
		t.Fatal(err)
	}
	// A live write on another store invalidates both the optimistic snapshot
	// and the receipt completeness at the new logical high.
	live := LiveCommitBatch{ID: "intervening-live", TenantID: input.TenantID, Scope: scope, Inputs: []LiveCommitInput{newLiveInput(t, key.ProjectID, "live", liveID, "", `{}`)}}
	commitLiveFixture(t, a, owner, live, &liveProofStager{objects: a.Remote, attempt: fence.AcquisitionID})
	if _, err := b.CommitPreparedImportChunk(ctx, owner, fence, stale, nil); !errors.Is(err, ErrImportPreparationStale) {
		t.Fatal("accepted stale preparation", err)
	}
	if err := owner.Release(); err != nil {
		t.Fatal(err)
	}

	fresh, err := b.PrepareImportChunk(ctx, next)
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.Release()
	if fresh.receiptIndex != nil || fresh.outcome.Delta.Duplicates != 2 {
		t.Fatal("exact fallback did not include intervening live receipt")
	}
	owner = acquireFenceSession(t, coordinator, key)
	fence = owner.Fence(scope.StreamID)
	if err := b.AdvanceWriteFence(ctx, fence); err != nil {
		t.Fatal(err)
	}
	updated, err := b.CommitPreparedImportChunk(ctx, owner, fence, fresh, nil)
	if err != nil || updated.Sequence != 3 || updated.Import.Next.Generation != 2 || !updated.Import.Next.Completed || updated.Import.Delta.Duplicates != 2 || updated.Import.Rows[1].EventID != proof.Import.Rows[0].EventID {
		t.Fatal("prepared replacement did not advance exactly once", updated, err)
	}
	project, release, err := a.LeaseProject(ctx, key.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	var traits string
	if err := project.DB.QueryRowContext(ctx, "SELECT traits FROM lake.identity_profiles WHERE identified_id='person'").Scan(&traits); err != nil || traits != `{"archived":2}` {
		t.Fatal("historical replacement did not preserve person state", traits, err)
	}
	var cursorCount int
	if err := project.DB.QueryRowContext(ctx, "SELECT count(*) FROM lake.import_file_heads WHERE job_id='job'").Scan(&cursorCount); err != nil || cursorCount != 1 {
		t.Fatal("cursor replacement was not exact", cursorCount, err)
	}
}

func TestSharedNativePreparedImportUploadLifecycle(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store, registry := directUploadTestStore(t)
	db := registry.db
	scope, uri := directUploadTestProject(t, store, registry, "prepared")
	neighbor, otherURI := directUploadTestProject(t, store, registry, "neighbor")
	for _, p := range []HostedProjectScope{scope, neighbor} {
		if _, err := db.ExecContext(ctx, `INSERT INTO pc_native_hosted_streams
(source_id,project_id,catalog_id,stream_id,fence_epoch,fence_nonce,generation,state,next_effect_seq,ack_effect_seq,identity_ready)
VALUES($1,$2,$3,$4,0,'',0,'open',0,0,true)`, p.Key.SourceID, p.Key.ProjectID, p.CatalogID, p.StreamID); err != nil {
			t.Fatal(err)
		}
	}
	newAttempt := func(uri string, n int) preparedImportUpload {
		t.Helper()
		keys := make([]string, n)
		for i := range keys {
			key, err := store.directUploadKey(scope, strings.Replace(uri, "001.parquet", fmt.Sprintf("%03d.parquet", i+1), 1))
			if err != nil {
				t.Fatal(err)
			}
			keys[i] = key
		}
		return preparedImportUpload{attempt: event.NewID(), keys: keys}
	}
	attempt := newAttempt(uri, 3)
	if err := registry.registerPreparedImportUpload(ctx, scope, "tenant", 0, attempt); err != nil {
		t.Fatal(err)
	}
	if n, err := registry.settlePreparedImportUpload(ctx, scope, attempt, attempt.keys[:1], attempt.keys[1:2]); err != nil || n != 1 {
		t.Fatal("partial preparation settlement", n, err)
	}
	owner := acquireFenceSession(t, directLiveTestCoordinator(t, db), scope.Key)
	defer owner.Release()
	fence := owner.Fence(scope.StreamID)
	now := time.Now().Add(time.Hour) // maintenance's supplied time cannot retire a DB-live prep
	if rows, err := registry.retireDirectUploads(ctx, scope, fence, now, now); err != nil || len(rows) != 0 {
		t.Fatal("retired active prepared inventory", rows, err)
	}
	// Expiration refuses installation and preserves all three cleanup states,
	// including the ambiguous PUT that has not yet appeared.
	if _, err := db.ExecContext(ctx, `UPDATE pc_native_direct_uploads SET prepared_until=clock_timestamp()-INTERVAL '1 second',next_check_at=clock_timestamp()-INTERVAL '1 second' WHERE attempt_id=$1`, attempt.attempt); err != nil {
		t.Fatal(err)
	}
	if err := owner.RunControlTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		return claimPreparedImportUpload(ctx, tx, scope, attempt)
	}); !errors.Is(err, ErrImportPreparationStale) {
		t.Fatal("expired prepared inventory was claimable", err)
	}
	rows, err := registry.retireDirectUploads(ctx, scope, fence, now, now)
	if err != nil || len(rows) != 3 {
		t.Fatal("expired prepared inventory was not retired", rows, err)
	}
	for _, row := range rows {
		if row.witness.Valid {
			t.Fatal("retirement alone witnessed an object", row)
		}
	}
	if n, err := registry.settlePreparedImportUpload(ctx, scope, attempt, attempt.keys[2:], nil); err != nil || n != 0 {
		t.Fatal("late upload authorized a retired inventory", n, err)
	}
	// No new upload authorization after sealing, even before deletion inventory.
	if _, err := db.ExecContext(ctx, `UPDATE pc_native_hosted_streams SET state='sealed',sealed_effect_seq=0 WHERE source_id=$1 AND project_id=$2`, scope.Key.SourceID, scope.Key.ProjectID); err != nil {
		t.Fatal(err)
	}
	if err := registry.registerPreparedImportUpload(ctx, scope, "tenant", 0, newAttempt(strings.Replace(uri, "001.parquet", "004.parquet", 1), 1)); !errors.Is(err, ErrImportPreparationStale) {
		t.Fatal("sealed project authorized preparation", err)
	}
	key, err := store.directUploadKey(neighbor, otherURI)
	if err != nil {
		t.Fatal(err)
	}
	other := preparedImportUpload{attempt: event.NewID(), keys: []string{key}}
	if err := registry.registerPreparedImportUpload(ctx, neighbor, "tenant", 0, other); err != nil {
		t.Fatal("sealed project impacted neighbor", err)
	}
	// A deletion inventory includes registered immutable keys; if a PUT is
	// still unresolved, the tombstone leaves it owned by this exact ledger row.
	if _, err := db.ExecContext(ctx, `UPDATE pc_native_hosted_streams SET state='sealed',sealed_effect_seq=0 WHERE source_id=$1 AND project_id=$2`, neighbor.Key.SourceID, neighbor.Key.ProjectID); err != nil {
		t.Fatal(err)
	}
	if err := registry.authorizeHostedDeletion(ctx, HostedProjectSeal{Scope: neighbor}); err != nil {
		t.Fatal(err)
	}
	var retired bool
	var state string
	if err := db.QueryRowContext(ctx, `SELECT retired,state FROM pc_native_direct_uploads WHERE attempt_id=$1`, other.attempt).Scan(&retired, &state); err != nil || !retired || state != "started" {
		t.Fatal("deletion failed to retain ambiguous prepared PUT", retired, state, err)
	}
}
