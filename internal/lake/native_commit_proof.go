package lake

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
)

const nativeProofVersion = 1
const nativeProofColumns = `proof_version,effect_seq,operation_id,input_fingerprint,proof_fingerprint,kind,evidence_json`

// Large native import outcomes retain up to 8192 per-row classifications.
// This changes only the admission/read bound; proof version and bytes stay fixed.
const maxNativeProofBytes = 8 << 20

func nativeEvidenceFingerprint(e NativeCommitEvidence) (string, error) {
	e.ProofFingerprint = ""
	raw, err := json.Marshal(struct {
		Version  int
		Evidence NativeCommitEvidence
	}{nativeProofVersion, e})
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:]), nil
}

// ValidateNativeCommitEvidence checks the common envelope and its implemented
// kind. Recovery uses this original native outcome without producer authority.
func ValidateNativeCommitEvidence(e NativeCommitEvidence) error {
	if e.Sequence <= 0 || e.FenceEpoch <= 0 || e.OperationID == "" || len(e.OperationID) > 200 || e.TenantID == "" || e.AccountedAt.IsZero() || e.Scope.Key.SourceID == "" || e.Scope.Key.ProjectID == "" || e.Scope.CatalogID != SharedNativeCatalogID(e.Scope.Key.SourceID, e.Scope.Key.ProjectID) || e.Scope.StreamID == "" || !validNativeHash(e.InputFingerprint) || len(e.Totals) != 1 {
		return errors.New("invalid native commit envelope")
	}
	total := e.Totals[0]
	if total.Day != e.AccountedAt.UTC().Format("2006-01-02T00:00:00Z") || total.Revision != e.Sequence || e.AcceptedLive < 0 || e.AcceptedImport < 0 || e.AcceptedExceptions < 0 || e.AcceptedExceptions > max(e.AcceptedLive, e.AcceptedImport) || total.Live < e.AcceptedLive || total.Import < e.AcceptedImport {
		return errors.New("invalid native cumulative usage proof")
	}
	switch e.Kind {
	case NativeCommitLive:
		if e.AcceptedLive <= 0 || e.AcceptedImport != 0 || e.Import != nil || e.Mutation != nil || e.Effects.PlanID == "" || e.Effects.OutputCount < 0 {
			return errors.New("invalid native live outcome")
		}
	case NativeCommitImport:
		if e.AcceptedLive != 0 || e.Import == nil || e.Mutation != nil || e.Effects != (StagedLiveEffects{}) || e.Import.Delta.Accepted != e.AcceptedImport || !e.Import.AccountedAt.Equal(e.AccountedAt) || e.Import.Key.Scope != e.Scope || e.Import.Key.ID() != e.OperationID {
			return errors.New("invalid native import outcome")
		}
		if err := validateImportOutcome(*e.Import); err != nil {
			return err
		}
	case NativeCommitMutation:
		if e.AcceptedLive != 0 || e.AcceptedImport != 0 || e.Import != nil || e.Effects != (StagedLiveEffects{}) || e.Mutation == nil || !e.Mutation.valid() {
			return errors.New("invalid native mutation outcome")
		}
	default:
		return errors.New("unsupported native commit kind")
	}
	fingerprint, err := nativeEvidenceFingerprint(e)
	if err != nil {
		return err
	}
	if fingerprint != e.ProofFingerprint {
		return errors.New("native commit proof fingerprint mismatch")
	}
	return nil
}
func validNativeHash(s string) bool {
	decoded, err := hex.DecodeString(s)
	return err == nil && len(decoded) == sha256.Size && s == hex.EncodeToString(decoded)
}

type nativeProofScanner interface{ Scan(...any) error }

func scanNativeCommitProof(row nativeProofScanner, scope HostedProjectScope) (NativeCommitEvidence, error) {
	var version int
	var sequence int64
	var id, input, fingerprint, kind, raw string
	if err := row.Scan(&version, &sequence, &id, &input, &fingerprint, &kind, &raw); err != nil {
		return NativeCommitEvidence{}, err
	}
	return decodeNativeCommitProof(version, sequence, id, input, fingerprint, kind, raw, scope)
}

func decodeNativeCommitProof(version int, sequence int64, id, input, fingerprint, kind, raw string, scope HostedProjectScope) (NativeCommitEvidence, error) {
	if version != nativeProofVersion || len(raw) > maxNativeProofBytes {
		return NativeCommitEvidence{}, errors.New("invalid or unsupported native commit proof")
	}
	var e NativeCommitEvidence
	if err := json.Unmarshal([]byte(raw), &e); err != nil {
		return e, err
	}
	if e.Scope != scope || e.Sequence != sequence || e.OperationID != id || e.InputFingerprint != input || e.ProofFingerprint != fingerprint || string(e.Kind) != kind {
		return NativeCommitEvidence{}, errors.New("native proof envelope mismatch")
	}
	return e, ValidateNativeCommitEvidence(e)
}

type NativeEvidencePage struct {
	Evidence            []NativeCommitEvidence
	NativeHighWater     int64
	AcknowledgedThrough int64
}

var ErrNativeEvidenceGap = errors.New("native effect history does not cover the requested publication checkpoint")

// PendingNativeEffects is available to recovery workers after admission is
// fenced. Physical catalog removal must wait for its final sequence to publish.
func (s *DuckLakeStore) PendingNativeEffects(ctx context.Context, scope HostedProjectScope, after int64, limit int) (NativeEvidencePage, error) {
	if scope.Key.SourceID != s.Config.SharedSourceID || scope.StreamID == "" || after < 0 || limit <= 0 || limit > 1000 {
		return NativeEvidencePage{}, errors.New("invalid native effect recovery scope or page")
	}
	if _, err := s.lookupHostedStream(ctx, scope.Key); err != nil {
		return NativeEvidencePage{}, err
	}
	tx, err := s.beginHostedBookkeepingRead(ctx)
	if err != nil {
		return NativeEvidencePage{}, err
	}
	defer tx.Rollback()
	state, err := readHostedStream(ctx, tx, scope.Key)
	if err != nil {
		return NativeEvidencePage{}, err
	}
	if state.Scope != scope || !state.IdentityReady {
		return NativeEvidencePage{}, ErrProjectWriteFenceStale
	}
	page := NativeEvidencePage{NativeHighWater: state.High, AcknowledgedThrough: state.Ack}
	if after > page.NativeHighWater {
		return NativeEvidencePage{}, ErrNativeEvidenceGap
	}
	if err := auditHostedProofs(ctx, tx, scope, page.NativeHighWater); err != nil {
		return NativeEvidencePage{}, err
	}
	if after == page.NativeHighWater {
		return page, nil
	}
	rows, err := tx.QueryContext(ctx, "SELECT "+nativeProofColumns+` FROM pc_native_hosted_proofs
WHERE source_id=$1 AND project_id=$2 AND stream_id=$3 AND effect_seq>$4 ORDER BY effect_seq LIMIT $5`,
		scope.Key.SourceID, scope.Key.ProjectID, scope.StreamID, after, limit)
	if err != nil {
		return NativeEvidencePage{}, err
	}
	last := after
	for rows.Next() {
		e, err := scanNativeCommitProof(rows, scope)
		if err != nil {
			rows.Close()
			return NativeEvidencePage{}, err
		}
		if e.Sequence <= last || e.Sequence-last != 1 || e.Sequence > page.NativeHighWater {
			rows.Close()
			return NativeEvidencePage{}, ErrNativeEvidenceGap
		}
		page.Evidence = append(page.Evidence, e)
		last = e.Sequence
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return NativeEvidencePage{}, err
	}
	if len(page.Evidence) < limit && last != page.NativeHighWater {
		return NativeEvidencePage{}, ErrNativeEvidenceGap
	}
	return page, nil
}
