package lake

import (
	"context"
	"database/sql"
	"errors"
)

var errLiveBatchIdentityChanged = errors.New("native batch identity was reused with different validated input")

func readLiveBatchProof(ctx context.Context, tx *sql.Tx, batch LiveCommitBatch, fingerprint string) (NativeCommitEvidence, bool, error) {
	proof, found, err := readHostedProof(ctx, tx, batch.Scope, batch.ID)
	if found && (proof.Kind != NativeCommitLive || proof.InputFingerprint != fingerprint || proof.TenantID != batch.TenantID) {
		return NativeCommitEvidence{}, false, errLiveBatchIdentityChanged
	}
	return proof, found, err
}

func readLiveDuplicateReceipt(ctx context.Context, tx *sql.Tx, batch LiveCommitBatch, fingerprint string) (bool, error) {
	duplicate, found, err := readDirectDuplicateReceipt(ctx, tx, batch.Scope, batch.ID)
	if found && duplicate != fingerprint {
		return false, errLiveBatchIdentityChanged
	}
	return found, err
}

// PublishedLiveBatch resolves the original batch without retrying its writes.
// The caller must commit a successor fence and reconcile native effect history
// before using its answer to replace the original batch with smaller batches.
func (s *DuckLakeStore) PublishedLiveBatch(ctx context.Context, fence ProjectWriteFence, batch LiveCommitBatch, checkpoint NativeEffectCheckpoint) (bool, error) {
	fingerprint, err := validateLiveCommitBatch(fence, batch)
	if err != nil {
		return false, err
	}
	tx, state, err := s.beginHostedCommitRead(ctx, batch.Scope)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	if err := verifyHostedPredecessor(ctx, tx, state, checkpoint); err != nil {
		return false, err
	}
	proof, found, err := readLiveBatchProof(ctx, tx, batch, fingerprint)
	if err != nil {
		return false, err
	}
	if found {
		if proof.Sequence > checkpoint.Sequence {
			return false, ErrNativeEvidenceGap
		}
		return true, nil
	}
	// A direct duplicate-only batch has no native effect sequence. Its durable
	// receipt still prevents replacing the original after a lost commit reply.
	return readLiveDuplicateReceipt(ctx, tx, batch, fingerprint)
}
