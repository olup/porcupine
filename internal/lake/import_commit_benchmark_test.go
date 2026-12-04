package lake

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/olup/porcupine/internal/importer"
)

// Run alone so the first/subsequent chunk measurements do not compete with
// other native tests. Inputs and clocks are identical across implementations.
func TestDuckLakeS3SharedPostgresNativeImportLookupPerformance(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	if os.Getenv("PORCUPINE_TEST_IMPORT_LOOKUP_BENCH") != "1" {
		t.Skip("enable the opt-in import lookup performance run")
	}
	for _, count := range []int{64, 1000} {
		for repeat := 0; repeat < 3; repeat++ {
			t.Run(fmt.Sprintf("rows_%d/repeat_%d", count, repeat), func(t *testing.T) {
				ctx, store, _, config := sharedNativeStores(t)
				control, coordinator := nativeFenceControl(t)
				if _, err := control.ExecContext(ctx, `CREATE SEQUENCE shared_event_id_sequence AS BIGINT INCREMENT BY 1024 MINVALUE 1 CACHE 1 NO CYCLE`); err != nil {
					t.Fatal(err)
				}
				key := ProjectWriteKey{SourceID: config.SharedSourceID, ProjectID: "lookup-benchmark"}
				scope, err := store.InitializeHostedProject(ctx, key)
				if err != nil {
					t.Fatal(err)
				}
				owner := acquireFenceSession(t, coordinator, key)
				fence := owner.Fence(scope.StreamID)
				if err := store.AdvanceWriteFence(ctx, fence); err != nil {
					t.Fatal(err)
				}
				store.liveClock = func() time.Time { return time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC) }
				var previous ImportFileCheckpoint
				var firstRows []importer.Row
				var firstProof NativeCommitEvidence
				for chunk := 0; chunk < 3; chunk++ {
					rows := make([]importer.Row, count)
					for i := range rows {
						id := uuid.NewSHA1(uuid.NameSpaceOID, []byte(fmt.Sprintf("import-lookup/%d/%d/%d", count, chunk, i))).String()
						rows[i] = nativeImportRow(key.ProjectID, id, "page", "browser")
					}
					input := nativeImportInput(t, store, scope, "job", "events", previous, "bytes", rows...)
					ids, err := owner.ReserveEventIDs(ctx, scope.StreamID, input.Key.ID(), count)
					if err != nil {
						t.Fatal(err)
					}
					var proof NativeCommitEvidence
					started := time.Now()
					err = owner.RunNative(ctx, func(ctx context.Context) error {
						var err error
						proof, err = store.CommitImportChunk(ctx, fence, input, ids, nil)
						return err
					})
					elapsed := time.Since(started)
					if err != nil {
						t.Fatal(err)
					}
					if proof.Sequence != int64(chunk+1) || proof.Import.Delta != (importer.ImportCounts{Rows: int64(count), Accepted: int64(count)}) {
						t.Fatal("unexpected commit outcome", proof.Sequence, proof.Import.Delta)
					}
					for i, row := range proof.Import.Rows {
						if row.EventID != ids.ids[i] || row.UUID != rows[i].Event.UUID {
							t.Fatal("reserved IDs or input order changed", i, row)
						}
					}
					t.Logf("IMPORT_LOOKUP rows=%d repeat=%d chunk=%d native_ms=%.3f", count, repeat, chunk, float64(elapsed.Microseconds())/1000)
					previous = proof.Import.Next
					if chunk == 0 {
						firstRows, firstProof = rows, proof
					}
				}
				duplicates := nativeImportInput(t, store, scope, "job", "events", previous, "bytes", firstRows...)
				proof := commitNativeImport(t, store, owner, duplicates)
				if proof.Import.Delta != (importer.ImportCounts{Rows: int64(count), Duplicates: int64(count)}) {
					t.Fatal("existing rows were reaccepted", proof.Import.Delta)
				}
				for i, row := range proof.Import.Rows {
					if row.EventID != firstProof.Import.Rows[i].EventID {
						t.Fatal("existing row ID changed", i, row)
					}
				}
			})
		}
	}
}
