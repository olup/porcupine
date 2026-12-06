package lake

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/importer"
)

func TestDirectImportMergeChanges(t *testing.T) {
	t.Parallel()
	known := map[int64]bool{1: true, 2: true}
	for _, tt := range []struct {
		changes string
		files   int64
		valid   bool
	}{
		{"merge_adjacent:1", 1, true},
		{"merge_adjacent:1,merge_adjacent:2", 4, true},
		{"merge_adjacent:1,merge_adjacent:2", 1, false},
		{"merge_adjacent:1,merge_adjacent:1", 2, false},
		{"merge_adjacent:2,merge_adjacent:1", 2, false},
		{"merge_adjacent:3", 1, false},
		{"merge_adjacent:+1", 1, false},
		{"merge_adjacent:01", 1, false},
		{"merge_adjacent:1,inserted_into_table:2", 2, false},
		{"merge_adjacent:1,", 2, false},
		{"rewrite_delete:1", 1, false},
		{"", 1, false},
	} {
		if got := directImportMergeChanges(tt.changes, known, tt.files); got != tt.valid {
			t.Errorf("changes=%q files=%d: got %v, want %v", tt.changes, tt.files, got, tt.valid)
		}
	}
}

func TestDuckLakeS3SharedPostgresPreparedImportCompactionDelta(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx, importerStore, compactor, config := sharedNativeStores(t)
	coordinator := directLiveTestCoordinator(t, importerStore.SharedCatalog)
	scope := newCompactionTestProject(t, importerStore, config.SharedSourceID, "prepared-compaction-delta")

	person := func(id string, version uint64) importer.Row {
		row := nativeImportRow(scope.Key.ProjectID, fmt.Sprintf("person-%s-%d", id, version), "$set", id)
		row.Kind = "persons"
		row.Person = importer.Person{InternalID: "internal-" + id, IdentifiedID: id, PersonVersion: version,
			MappingVersion: 1, Timestamp: time.Date(2001, 1, 1, 0, 0, 0, 0, time.UTC),
			Properties: json.RawMessage(fmt.Sprintf(`{"version":%d}`, version))}
		return row
	}
	commit := func(input ImportChunkInput) NativeCommitEvidence {
		t.Helper()
		p, err := importerStore.PrepareImportChunk(ctx, input)
		if err != nil {
			t.Fatal(err)
		}
		defer p.Release()
		session := acquireFenceSession(t, coordinator, scope.Key)
		defer session.Release()
		fence := session.Fence(scope.StreamID)
		if err := importerStore.AdvanceWriteFence(ctx, fence); err != nil {
			t.Fatal(err)
		}
		evidence, err := importerStore.CommitPreparedImportChunk(ctx, session, fence, p, nil)
		if err != nil {
			t.Fatal(err)
		}
		return evidence
	}

	// Three append-only data and head files, plus three disjoint cursor
	// files. Two persons from one chunk share one identity state file.
	first := nativeImportInput(t, importerStore, scope, "job-0", "archive", ImportFileCheckpoint{}, "bytes",
		person("one", 1), person("two", 1))
	cursor := commit(first).Import.Next
	for i := 1; i < 3; i++ {
		input := nativeImportInput(t, importerStore, scope, fmt.Sprintf("job-%d", i), "archive", ImportFileCheckpoint{}, "bytes",
			nativeImportRow(scope.Key.ProjectID, fmt.Sprintf("event-%d", i), "visit", "visitor"))
		commit(input)
	}

	next := nativeImportInput(t, importerStore, scope, "job-0", "archive", cursor, "bytes",
		nativeImportRow(scope.Key.ProjectID, "next", "visit", "visitor"))
	p, err := importerStore.PrepareImportChunk(ctx, next)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Release()
	if len(p.deletes) != 1 || !p.deletes[0].wholeFile {
		t.Fatalf("expected whole-file cursor replacement, got %v deletes", len(p.deletes))
	}
	// Updating just one person from the two-person file needs a positional
	// delete, which must never be rebased even if that file survives.
	posInput := nativeImportInput(t, importerStore, scope, "job-positional", "archive", ImportFileCheckpoint{}, "bytes", person("one", 2))
	pos, err := importerStore.PrepareImportChunk(ctx, posInput)
	if err != nil {
		t.Fatal(err)
	}
	defer pos.Release()
	if !slices.ContainsFunc(pos.deletes, func(d directDelete) bool { return !d.wholeFile }) {
		t.Fatal("fixture did not stage a positional delete")
	}

	for _, tc := range []struct{ table, month string }{{"current_events", "1"}, {"heads", ""}} {
		plan := compactionTestPlan(t, compactor, scope, tc.table, tc.month)
		assertCompactionTestSuccess(t, compactor.compactHostedGroup(ctx, coordinator, nil, []hostedCompactionPlan{plan})[0], 3)
	}
	if latest := compactionTestSnapshot(t, compactor, scope); latest != p.catalog.snapshot.id+2 {
		t.Fatalf("expected two compaction snapshots, got %d", latest-p.catalog.snapshot.id)
	}
	state, err := readHostedStream(ctx, compactor.SharedCatalog, scope.Key)
	if err != nil || state.High != p.high || pos.high != p.high {
		t.Fatalf("direct compaction changed logical effect high: %+v %v", state, err)
	}

	session := acquireFenceSession(t, coordinator, scope.Key)
	defer session.Release()
	fence := session.Fence(scope.StreamID)
	if err := importerStore.AdvanceWriteFence(ctx, fence); err != nil {
		t.Fatal(err)
	}
	if _, err := importerStore.CommitPreparedImportChunk(ctx, session, fence, pos, nil); !errors.Is(err, ErrImportPreparationStale) {
		t.Fatalf("rebased positional delete: %v", err)
	}

	// Use rollback-only control transactions to reproduce malformed or
	// incomplete history and a missing whole-file target; none of these
	// may authorize a delta even while the latest snapshot and high match.
	for _, fault := range []struct {
		sql  string
		args []any
	}{
		{`UPDATE meta.ducklake_snapshot_changes SET commit_message=NULL WHERE snapshot_id=$1`, []any{p.catalog.snapshot.id + 1}},
		{`UPDATE meta.ducklake_snapshot_changes SET changes_made='merge_adjacent:0,inserted_into_table:1' WHERE snapshot_id=$1`, []any{p.catalog.snapshot.id + 1}},
		{`DELETE FROM meta.ducklake_snapshot_changes WHERE snapshot_id=$1`, []any{p.catalog.snapshot.id + 1}},
		{`DELETE FROM meta.ducklake_snapshot WHERE snapshot_id=$1`, []any{p.catalog.snapshot.id + 1}},
		{`UPDATE meta.ducklake_data_file SET end_snapshot=$1 WHERE data_file_id=$2`, []any{p.catalog.snapshot.id + 1, p.deletes[0].target.id}},
	} {
		rollback := errors.New("rollback injected metadata fault")
		err := session.RunControlTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
			if _, err := tx.ExecContext(ctx, p.catalog.sql(fault.sql), fault.args...); err != nil {
				t.Fatal(err)
			}
			if _, err := p.catalogForInstall(ctx, tx); !errors.Is(err, ErrImportPreparationStale) {
				t.Fatalf("accepted metadata fault %s: %v", fault.sql, err)
			}
			return rollback
		})
		if !errors.Is(err, rollback) {
			t.Fatal(err)
		}
	}

	// The original uploaded attempt is still usable after the two actual
	// file rewrites. Installation reuses those objects and IDs verbatim.
	proof, err := importerStore.CommitPreparedImportChunk(ctx, session, fence, p, nil)
	if err != nil || proof.Sequence != p.high+1 || proof.Import.Delta.Accepted != 1 ||
		proof.Import.Rows[0].EventID != p.outcome.Rows[0].EventID || proof.Import.Next.Generation != 2 {
		t.Fatalf("prepared delta install: %+v (%v)", proof, err)
	}
	if err := session.Release(); err != nil {
		t.Fatal(err)
	}
	var inventory int
	if err := importerStore.SharedCatalog.QueryRowContext(ctx, `SELECT count(*) FROM pc_native_direct_uploads WHERE attempt_id=$1`, p.upload.attempt).Scan(&inventory); err != nil || inventory != 0 {
		t.Fatalf("rebased inventory was not claimed: %d (%v)", inventory, err)
	}
	if got := compactionTestQuery(t, compactor, scope, `SELECT uuid FROM lake.current_events ORDER BY uuid`); !slices.Equal(got, []string{"event-1", "event-2", "next", "person-one-1", "person-two-1"}) {
		t.Fatalf("rebased current events: %v", got)
	}
	if got := compactionTestQuery(t, compactor, scope, `SELECT count(*)::VARCHAR FROM lake.import_file_heads WHERE job_id='job-0'`); !slices.Equal(got, []string{"1"}) {
		t.Fatalf("rebased cursor replacement: %v", got)
	}
}
