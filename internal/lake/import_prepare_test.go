package lake

import (
	"bytes"
	"encoding/json"
	"errors"
	"reflect"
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
	prepared, err := a.PrepareImportChunk(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	defer prepared.Release()
	// A runner that stops before upload has allocated no immutable data
	// objects or catalog entries. Reconstruct the same logical unit.
	prepared.Release()
	var staged int
	if err := a.SharedCatalog.QueryRowContext(ctx, `SELECT count(*) FROM pc_native_direct_uploads WHERE source_id=$1 AND project_id=$2`, key.SourceID, key.ProjectID).Scan(&staged); err != nil || staged != 0 {
		t.Fatal("pre-upload interruption left direct upload intents", staged, err)
	}
	prepared, err = a.PrepareImportChunk(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	defer prepared.Release()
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
	next := nativeImportInput(t, b, scope, "job", "events", proof.Import.Next, "final-bytes", newPerson, ev)
	next.Candidates[1].InvalidReason = "invalid_metadata"
	stale, err := b.PrepareImportChunk(ctx, next)
	if err != nil {
		t.Fatal(err)
	}
	defer stale.Release()
	owner = acquireFenceSession(t, coordinator, key)
	fence = owner.Fence(scope.StreamID)
	if err := a.AdvanceWriteFence(ctx, fence); err != nil {
		t.Fatal(err)
	}
	// A canonical write on another job invalidates its optimistic snapshot.
	other := nativeImportInput(t, a, scope, "other-job", "events", ImportFileCheckpoint{}, "final-bytes", nativeImportRow(key.ProjectID, event.NewID(), "other", "person"))
	commitNativeImport(t, a, owner, other)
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
	owner = acquireFenceSession(t, coordinator, key)
	fence = owner.Fence(scope.StreamID)
	if err := b.AdvanceWriteFence(ctx, fence); err != nil {
		t.Fatal(err)
	}
	updated, err := b.CommitPreparedImportChunk(ctx, owner, fence, fresh, nil)
	if err != nil || updated.Sequence != 3 || updated.Import.Next.Generation != 2 || !updated.Import.Next.Completed || updated.Import.Delta.Duplicates != 1 || updated.Import.Rows[1].EventID != proof.Import.Rows[0].EventID {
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
