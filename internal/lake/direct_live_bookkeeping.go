package lake

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"
)

type directLiveBookkeeping struct {
	stream    hostedStreamState
	window    directLiveUUIDWindow
	prior     NativeCommitEvidence
	duplicate sql.NullString
	total     NativeSourceTotals
}

type directLiveProofRow struct {
	Version     int    `json:"proof_version"`
	Sequence    int64  `json:"effect_seq"`
	Operation   string `json:"operation_id"`
	Input       string `json:"input_fingerprint"`
	Fingerprint string `json:"proof_fingerprint"`
	Kind        string `json:"kind"`
	Raw         string `json:"evidence_json"`
}

func decodeDirectLiveProof(raw []byte, scope HostedProjectScope) (NativeCommitEvidence, error) {
	var row directLiveProofRow
	if err := json.Unmarshal(raw, &row); err != nil {
		return NativeCommitEvidence{}, err
	}
	return decodeNativeCommitProof(row.Version, row.Sequence, row.Operation, row.Input, row.Fingerprint, row.Kind, row.Raw, scope)
}

func readDirectLiveBookkeeping(ctx context.Context, tx *sql.Tx, batch LiveCommitBatch,
	checkpoint NativeEffectCheckpoint, now time.Time, observe LiveCommitObserver) (directLiveBookkeeping, error) {
	state := directLiveBookkeeping{total: NativeSourceTotals{Day: now.UTC().Format("2006-01-02T00:00:00Z"), Revision: checkpoint.Sequence + 1}}
	started := time.Now()
	var predecessor, prior, matches []byte
	var snapshot sql.NullInt64
	row := tx.QueryRowContext(ctx, `SELECT `+hostedStreamColumns+`,
 (SELECT row_to_json(p) FROM (SELECT `+nativeProofColumns+` FROM pc_native_hosted_proofs
   WHERE source_id=$1 AND project_id=$2 AND stream_id=$3 AND effect_seq=$5) p),
 (SELECT row_to_json(p) FROM (SELECT `+nativeProofColumns+` FROM pc_native_hosted_proofs
   WHERE source_id=$1 AND project_id=$2 AND stream_id=$3 AND operation_id=$6) p),
 (SELECT fingerprint FROM pc_native_direct_live_duplicates WHERE source_id=$1 AND project_id=$2 AND stream_id=$3 AND batch_id=$6),
 coalesce(t.accepted_live,0),coalesce(t.accepted_import,0),w.snapshot_id,w.matches
`+hostedStreamTables+`
LEFT JOIN LATERAL (SELECT accepted_live,accepted_import FROM pc_native_hosted_proofs
 WHERE source_id=$1 AND project_id=$2 AND stream_id=$3 AND day=$7 AND effect_seq<=$5
 ORDER BY effect_seq DESC LIMIT 1) t ON true
LEFT JOIN LATERAL (`+directLiveUUIDWindowSQL+`) w ON h.stream_id=$3 AND h.next_effect_seq=$5
WHERE p.source_id=$1 AND p.project_id=$2`, batch.Scope.Key.SourceID, batch.Scope.Key.ProjectID, batch.Scope.StreamID,
		directLiveInputUUIDs(batch.Inputs), checkpoint.Sequence, batch.ID, state.total.Day)
	stream, err := scanHostedStream(batch.Scope.Key, row, &predecessor, &prior, &state.duplicate,
		&state.total.Live, &state.total.Import, &snapshot, &matches)
	if err == nil && stream.Scope != batch.Scope {
		err = ErrProjectWriteFenceStale
	}
	if err == nil {
		err = validateHostedPredecessor(stream, checkpoint)
	}
	if err == nil && checkpoint.Sequence > 0 {
		if len(predecessor) == 0 {
			err = ErrNativeEvidenceGap
		} else {
			var proof NativeCommitEvidence
			proof, err = decodeDirectLiveProof(predecessor, batch.Scope)
			if err == nil && proof.ProofFingerprint != checkpoint.Fingerprint {
				err = ErrNativeEvidenceGap
			}
		}
	}
	observe.since(LiveCommitPredecessor, started)
	if err != nil {
		return state, err
	}
	started = time.Now()
	if len(prior) > 0 {
		state.prior, err = decodeDirectLiveProof(prior, batch.Scope)
	}
	observe.since(LiveCommitProofLookup, started)
	state.stream = stream
	if err == nil && state.prior.Sequence == 0 && !state.duplicate.Valid {
		state.window, err = decodeDirectLiveUUIDWindow(snapshot, matches)
	}
	return state, err
}
