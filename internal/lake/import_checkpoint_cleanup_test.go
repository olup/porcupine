package lake

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/olup/porcupine/internal/event"
)

func TestDuckLakeS3SharedPostgresTerminalImportCheckpointCleanup(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx, store, _, config := sharedNativeStores(t)
	control, coordinator := nativeFenceControl(t)
	if _, err := control.ExecContext(ctx, `CREATE SEQUENCE shared_event_id_sequence AS BIGINT INCREMENT BY 1024 MINVALUE 1 CACHE 1 NO CYCLE`); err != nil {
		t.Fatal(err)
	}
	key := ProjectWriteKey{SourceID: config.SharedSourceID, ProjectID: "terminal-parser"}
	scope, err := store.InitializeHostedProject(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	owner := acquireFenceSession(t, coordinator, key)
	fence := owner.Fence(scope.StreamID)
	if err := store.AdvanceWriteFence(ctx, fence); err != nil {
		t.Fatal(err)
	}
	input := nativeImportInput(t, store, scope, "job", "file", ImportFileCheckpoint{}, "final-bytes", nativeImportRow(key.ProjectID, event.NewID(), "view", "person"))
	proof := commitNativeImport(t, store, owner, input)
	if !proof.Import.Next.Completed {
		t.Fatal("fixture did not finish classification")
	}
	neighbor, err := store.Remote.PutImmutableImportCheckpoint(ctx, scope, "other-job", "file", []byte(`{"neighbor":true}`))
	if err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		if _, err := store.Remote.PutImmutableImportCheckpoint(ctx, scope, "job", "file", []byte(fmt.Sprintf(`{"orphan":%d}`, i))); err != nil {
			t.Fatal(err)
		}
	}
	sweep := func() (bool, error) {
		var empty bool
		err := owner.RunNative(ctx, func(ctx context.Context) error {
			var err error
			empty, err = store.SweepAcknowledgedImportCheckpoints(ctx, fence, scope, "job", "file", 1)
			return err
		})
		return empty, err
	}
	// Commit and final classification can survive a crash before ACK. Parser
	// bytes must remain available until recovery has published and acknowledged.
	if _, err := sweep(); !errors.Is(err, ErrNativeEvidenceGap) {
		t.Fatal("unacknowledged checkpoint removed", err)
	}
	if _, err := store.Remote.ReadImmutableImportCheckpoint(ctx, scope, "job", "file", input.Parser); err != nil {
		t.Fatal(err)
	}
	if err := store.AcknowledgeNativeEffects(ctx, fence, scope, proof.Sequence); err != nil {
		t.Fatal(err)
	}
	if empty, err := sweep(); err != nil || empty {
		t.Fatal("first bounded deletion reported empty", empty, err)
	}
	empty := false
	for range 8 {
		empty, err = sweep()
		if err != nil {
			t.Fatal(err)
		}
		if empty {
			break
		}
	}
	if !empty {
		t.Fatal("terminal checkpoint sweep did not converge")
	}
	if _, err := store.Remote.ReadImmutableImportCheckpoint(ctx, scope, "other-job", "file", neighbor); err != nil {
		t.Fatal("other job checkpoint deleted", err)
	}
	if _, err := store.LookupHostedProjectExisting(ctx, key); err != nil {
		t.Fatal("active project removed", err)
	}
	page, err := store.PendingNativeEffects(ctx, scope, 0, 1)
	if err != nil || len(page.Evidence) != 1 || page.Evidence[0].ProofFingerprint != proof.ProofFingerprint {
		t.Fatal("accepted proof removed", page, err)
	}
}
