package lake

import (
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestDuckLakeS3SharedPostgresNativeProofHistorySnapshots(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx, a, b, config := sharedNativeStores(t)
	control, coordinator := nativeFenceControl(t)
	if _, err := control.ExecContext(ctx, `CREATE SEQUENCE shared_event_id_sequence AS BIGINT INCREMENT BY 1024 MINVALUE 1 CACHE 1 NO CYCLE`); err != nil {
		t.Fatal(err)
	}
	for _, corruption := range []struct {
		name      string
		moveProof bool
	}{
		{name: "missing earlier proof"},
		{name: "earlier proof moved past high water", moveProof: true},
	} {
		t.Run(corruption.name, func(t *testing.T) {
			key := ProjectWriteKey{SourceID: config.SharedSourceID, ProjectID: corruption.name}
			scope, err := a.InitializeHostedProject(ctx, key)
			if err != nil {
				t.Fatal(err)
			}
			session := acquireFenceSession(t, coordinator, key)
			fence := session.Fence(scope.StreamID)
			if err := a.AdvanceWriteFence(ctx, fence); err != nil {
				t.Fatal(err)
			}

			stager := &liveProofStager{objects: a.Remote, attempt: fence.AcquisitionID}
			appendProof := func(sequence int64) NativeCommitEvidence {
				t.Helper()
				id := fmt.Sprintf("proof-%d", sequence)
				batch := LiveCommitBatch{ID: id, TenantID: "history-tenant", Scope: scope,
					Inputs: []LiveCommitInput{newLiveInput(t, key.ProjectID, "view", id, "person", `{}`)}}
				result, ok := commitLiveFixture(t, a, session, batch, stager).(CommittedLiveBatch)
				if !ok || !result.Fresh || result.Evidence.Sequence != sequence {
					t.Fatal(result)
				}
				return result.Evidence
			}

			const high = int64(3)
			for sequence := int64(1); sequence <= high; sequence++ {
				appendProof(sequence)
			}
			if err := b.AcknowledgeNativeEffects(ctx, fence, scope, high); err != nil {
				t.Fatal(err)
			}
			page, err := b.PendingNativeEffects(ctx, scope, high, 1)
			if err != nil || page.NativeHighWater != high || page.AcknowledgedThrough != high || len(page.Evidence) != 0 {
				t.Fatal(page, err)
			}

			reader, err := b.beginHostedBookkeepingRead(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer reader.Rollback()
			prior, err := readHostedStream(ctx, reader, key)
			if err != nil || prior.High != high || prior.Ack != high {
				t.Fatal(prior, err)
			}
			next := high + 1
			proof := appendProof(next)
			pinned, err := readHostedStream(ctx, reader, key)
			if err != nil || pinned != prior {
				t.Fatal("reader advanced past its pinned stream state", pinned, err)
			}
			if err := auditHostedProofs(ctx, reader, scope, high); err != nil {
				t.Fatal("proof audit advanced past its pinned stream state", err)
			}
			if _, err := readHostedProofAt(ctx, reader, scope, next); !errors.Is(err, ErrNativeEvidenceGap) {
				t.Fatal("older reader saw the new proof", err)
			}
			if err := reader.Rollback(); err != nil {
				t.Fatal(err)
			}

			page, err = b.PendingNativeEffects(ctx, scope, high, 1)
			if err != nil || page.NativeHighWater != next || page.AcknowledgedThrough != high || len(page.Evidence) != 1 || page.Evidence[0].ProofFingerprint != proof.ProofFingerprint {
				t.Fatal(page, err)
			}
			if err := b.AcknowledgeNativeEffects(ctx, fence, scope, next); err != nil {
				t.Fatal(err)
			}
			page, err = b.PendingNativeEffects(ctx, scope, next, 1)
			if err != nil || page.NativeHighWater != next || page.AcknowledgedThrough != next || len(page.Evidence) != 0 {
				t.Fatal(page, err)
			}

			db := a.SharedCatalog
			args := []any{key.SourceID, key.ProjectID, scope.StreamID}
			const proofScope = `source_id=$1 AND project_id=$2 AND stream_id=$3`
			_, err = db.ExecContext(ctx, `UPDATE pc_native_hosted_proofs SET effect_seq=2 WHERE `+proofScope+` AND effect_seq=3`, args...)
			var pgErr *pgconn.PgError
			if !errors.As(err, &pgErr) || pgErr.Code != "23505" {
				t.Fatal("PostgreSQL accepted a duplicate sequence", err)
			}
			if corruption.moveProof {
				// Leave the proof count and the last advertised sequence unchanged.
				_, err = db.ExecContext(ctx, `UPDATE pc_native_hosted_proofs SET effect_seq=$4 WHERE `+proofScope+` AND effect_seq=2`, append(args, next+1)...)
			} else {
				_, err = db.ExecContext(ctx, `DELETE FROM pc_native_hosted_proofs WHERE `+proofScope+` AND effect_seq=2`, args...)
			}
			if err != nil {
				t.Fatal(err)
			}
			before, err := readHostedStream(ctx, db, key)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := b.PendingNativeEffects(ctx, scope, next, 1); !errors.Is(err, ErrNativeEvidenceGap) {
				t.Fatal("covered cursor hid a missing sequence", err)
			}
			if err := b.AcknowledgeNativeEffects(ctx, fence, scope, next); !errors.Is(err, ErrNativeEvidenceGap) {
				t.Fatal("ACK accepted corrupt history", err)
			}
			if _, err := b.SealHostedProject(ctx, fence); !errors.Is(err, ErrNativeEvidenceGap) {
				t.Fatal("seal accepted corrupt history", err)
			}
			if after, err := readHostedStream(ctx, db, key); err != nil || after != before {
				t.Fatal("failed ACK or seal changed the stream", after, err)
			}
		})
	}
}
