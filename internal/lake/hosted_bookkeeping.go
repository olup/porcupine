package lake

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"math"
	"time"
)

type hostedStreamState struct {
	Scope                        HostedProjectScope
	Epoch, Generation, High, Ack int64
	Nonce, State                 string
	Sealed                       sql.NullInt64
	Tenant                       sql.NullString
	IdentityReady                bool
}

type hostedBookkeepingQuery interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func (s *DuckLakeStore) beginHostedBookkeepingRead(ctx context.Context) (*sql.Tx, error) {
	return s.SharedCatalog.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
}

const hostedStreamColumns = `p.catalog_id,p.ready<>0,p.deleted<>0,
 h.catalog_id,h.stream_id,h.fence_epoch,h.fence_nonce,h.generation,h.state,h.next_effect_seq,
 h.ack_effect_seq,h.sealed_effect_seq,h.identity_ready,h.tenant_id`

const hostedStreamTables = `FROM pc_native_projects p LEFT JOIN pc_native_hosted_streams h USING(source_id,project_id)`

func readHostedStream(ctx context.Context, q hostedBookkeepingQuery, key ProjectWriteKey) (hostedStreamState, error) {
	var scanned hostedStreamRow
	if err := q.QueryRowContext(ctx, `SELECT `+hostedStreamColumns+` `+hostedStreamTables+`
WHERE p.source_id=$1 AND p.project_id=$2`, key.SourceID, key.ProjectID).Scan(scanned.fields()...); err != nil {
		return hostedStreamState{Scope: HostedProjectScope{Key: key}}, err
	}
	return scanned.state(key)
}

type hostedStreamRow struct {
	registryCatalog                string
	ready, deleted                 bool
	stream, catalog, nonce, status sql.NullString
	epoch, generation, high, ack   sql.NullInt64
	sealed                         sql.NullInt64
	identityReady                  sql.NullBool
	tenant                         sql.NullString
}

func (r *hostedStreamRow) fields() []any {
	return []any{&r.registryCatalog, &r.ready, &r.deleted, &r.catalog, &r.stream,
		&r.epoch, &r.nonce, &r.generation, &r.status, &r.high, &r.ack, &r.sealed,
		&r.identityReady, &r.tenant}
}

func (r hostedStreamRow) state(key ProjectWriteKey) (hostedStreamState, error) {
	state := hostedStreamState{Scope: HostedProjectScope{Key: key}, Sealed: r.sealed, Tenant: r.tenant}
	if r.deleted {
		return state, errSharedNativeDeleted
	}
	if !r.ready || !r.stream.Valid {
		return state, ErrHostedProjectNotReady
	}
	if r.registryCatalog != SharedNativeCatalogID(key.SourceID, key.ProjectID) || r.catalog.String != r.registryCatalog || r.stream.String == "" {
		return state, ErrProjectWriteFenceStale
	}
	state.Scope.CatalogID, state.Scope.StreamID = r.catalog.String, r.stream.String
	state.Epoch, state.Nonce, state.Generation = r.epoch.Int64, r.nonce.String, r.generation.Int64
	state.State, state.High, state.Ack, state.IdentityReady = r.status.String, r.high.Int64, r.ack.Int64, r.identityReady.Bool
	return state, nil
}

func readHostedProof(ctx context.Context, q hostedBookkeepingQuery, scope HostedProjectScope, id string) (NativeCommitEvidence, bool, error) {
	e, err := scanNativeCommitProof(q.QueryRowContext(ctx, `SELECT `+nativeProofColumns+`
FROM pc_native_hosted_proofs WHERE source_id=$1 AND project_id=$2 AND stream_id=$3 AND operation_id=$4`,
		scope.Key.SourceID, scope.Key.ProjectID, scope.StreamID, id), scope)
	if errors.Is(err, sql.ErrNoRows) {
		return NativeCommitEvidence{}, false, nil
	}
	return e, err == nil, err
}

func readHostedProofAt(ctx context.Context, q hostedBookkeepingQuery, scope HostedProjectScope, sequence int64) (NativeCommitEvidence, error) {
	e, err := scanNativeCommitProof(q.QueryRowContext(ctx, `SELECT `+nativeProofColumns+`
FROM pc_native_hosted_proofs WHERE source_id=$1 AND project_id=$2 AND stream_id=$3 AND effect_seq=$4`,
		scope.Key.SourceID, scope.Key.ProjectID, scope.StreamID, sequence), scope)
	if errors.Is(err, sql.ErrNoRows) {
		return NativeCommitEvidence{}, ErrNativeEvidenceGap
	}
	return e, err
}

func auditHostedProofs(ctx context.Context, q hostedBookkeepingQuery, scope HostedProjectScope, high int64) error {
	var count, maxSequence int64
	if err := q.QueryRowContext(ctx, `SELECT count(*),coalesce(max(effect_seq),0)
FROM pc_native_hosted_proofs WHERE source_id=$1 AND project_id=$2 AND stream_id=$3`,
		scope.Key.SourceID, scope.Key.ProjectID, scope.StreamID).Scan(&count, &maxSequence); err != nil {
		return err
	}
	// The primary key makes sequences unique and the check constraint makes them positive.
	if high < 0 || count != high || maxSequence != high {
		return ErrNativeEvidenceGap
	}
	return nil
}

func readHostedTotals(ctx context.Context, q hostedBookkeepingQuery, scope HostedProjectScope, sequence int64, at time.Time, live, imported int64) ([]NativeSourceTotals, error) {
	total := NativeSourceTotals{Day: at.UTC().Format("2006-01-02T00:00:00Z"), Revision: sequence}
	err := q.QueryRowContext(ctx, `SELECT accepted_live,accepted_import FROM pc_native_hosted_proofs
WHERE source_id=$1 AND project_id=$2 AND stream_id=$3 AND day=$4 AND effect_seq<$5 ORDER BY effect_seq DESC LIMIT 1`,
		scope.Key.SourceID, scope.Key.ProjectID, scope.StreamID, total.Day, sequence).Scan(&total.Live, &total.Import)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	return addHostedTotals(total, live, imported)
}

func addHostedTotals(total NativeSourceTotals, live, imported int64) ([]NativeSourceTotals, error) {
	if live < 0 || imported < 0 || total.Live > math.MaxInt64-live || total.Import > math.MaxInt64-imported {
		return nil, errors.New("native usage counter exhausted")
	}
	total.Live += live
	total.Import += imported
	return []NativeSourceTotals{total}, nil
}

type hostedBookkeepingChange struct {
	Source         string                  `json:"source"`
	Project        string                  `json:"project"`
	Catalog        string                  `json:"catalog"`
	Stream         string                  `json:"stream"`
	Epoch          int64                   `json:"epoch"`
	Nonce          string                  `json:"nonce"`
	Generation     int64                   `json:"generation"`
	High           int64                   `json:"high"`
	Checkpointed   bool                    `json:"checkpointed"`
	Proof          *hostedBookkeepingProof `json:"proof,omitempty"`
	CompactionRows int64                   `json:"compaction_rows,omitempty"`
}

type hostedBookkeepingProof struct {
	Version          int              `json:"version"`
	Operation        string           `json:"operation"`
	InputFingerprint string           `json:"input_fingerprint"`
	ProofFingerprint string           `json:"proof_fingerprint"`
	Kind             NativeCommitKind `json:"kind"`
	Evidence         string           `json:"evidence"`
	Tenant           string           `json:"tenant"`
	Day              string           `json:"day"`
	Live             int64            `json:"live"`
	Imported         int64            `json:"imported"`
}

func encodeHostedBookkeepingChange(fence ProjectWriteFence, state hostedStreamState, proof *NativeCommitEvidence, checkpointed bool) (string, error) {
	if fence.Key != state.Scope.Key || fence.StreamID != state.Scope.StreamID ||
		state.State != "open" || !state.IdentityReady ||
		(fence.Epoch != state.Epoch || fence.AcquisitionID != state.Nonce) && (!checkpointed || fence.Epoch <= state.Epoch) {
		return "", ErrProjectWriteFenceStale
	}
	change := hostedBookkeepingChange{
		Source: fence.Key.SourceID, Project: fence.Key.ProjectID, Catalog: state.Scope.CatalogID,
		Stream: fence.StreamID, Epoch: fence.Epoch, Nonce: fence.AcquisitionID, Generation: state.Generation,
		High: state.High, Checkpointed: checkpointed,
	}
	if proof != nil {
		if proof.Scope != state.Scope || proof.Sequence != state.High+1 || proof.FenceEpoch != fence.Epoch {
			return "", ErrNativeEvidenceGap
		}
		if err := ValidateNativeCommitEvidence(*proof); err != nil {
			return "", err
		}
		raw, err := json.Marshal(proof)
		if err != nil {
			return "", err
		}
		if len(raw) > maxNativeProofBytes {
			return "", errors.New("native proof exceeds bound")
		}
		total := proof.Totals[0]
		// The guarded snapshot trigger reads the operation delta without
		// decoding the retained proof body or touching cumulative usage.
		change.CompactionRows = max(proof.AcceptedLive, proof.AcceptedImport)
		change.Proof = &hostedBookkeepingProof{
			Version: nativeProofVersion, Operation: proof.OperationID, InputFingerprint: proof.InputFingerprint,
			ProofFingerprint: proof.ProofFingerprint, Kind: proof.Kind, Evidence: string(raw), Tenant: proof.TenantID,
			Day: total.Day, Live: total.Live, Imported: total.Import,
		}
	}
	raw, err := json.Marshal(change)
	return string(raw), err
}

func stageHostedDuckDBCommit(ctx context.Context, tx *sql.Tx, fence ProjectWriteFence, state hostedStreamState, e NativeCommitEvidence, checkpointed bool) error {
	change, err := encodeHostedBookkeepingChange(fence, state, &e, checkpointed)
	if err != nil {
		return err
	}
	return stageHostedSnapshotChange(ctx, tx, change)
}

func stageHostedDuckDBFence(ctx context.Context, tx *sql.Tx, fence ProjectWriteFence, state hostedStreamState) error {
	change, err := encodeHostedBookkeepingChange(fence, state, nil, false)
	if err != nil {
		return err
	}
	return stageHostedSnapshotChange(ctx, tx, change)
}

func stageHostedSnapshotChange(ctx context.Context, tx *sql.Tx, change string) error {
	// The pinned DuckLake extension writes this field inside its metadata transaction.
	_, err := tx.ExecContext(ctx, `CALL ducklake_set_commit_message('lake','porcupine-bookkeeping-v1','',extra_info => ?)`, change)
	return err
}

func forceHostedDuckDBSnapshot(ctx context.Context, tx *sql.Tx, token string) error {
	_, err := tx.ExecContext(ctx, `COMMENT ON TABLE lake.hosted_write_guard IS `+LakeLiteral(token))
	return err
}

func (state hostedStreamState) openScope(sealedAllowed bool) (HostedProjectScope, error) {
	if !state.IdentityReady {
		return HostedProjectScope{}, errors.New("hosted identity authority is not ready")
	}
	if state.State == "sealed" && !sealedAllowed {
		return HostedProjectScope{}, ErrProjectWriteSealed
	}
	return state.Scope, nil
}

func (state hostedStreamState) authorize(fence ProjectWriteFence, tenant string, checkpointed bool) error {
	if !validProjectWriteFence(fence) || fence.Key != state.Scope.Key || fence.StreamID != state.Scope.StreamID ||
		state.State != "open" || !state.IdentityReady ||
		(state.Tenant.Valid && state.Tenant.String != tenant) ||
		(fence.Epoch != state.Epoch || fence.AcquisitionID != state.Nonce) && (!checkpointed || fence.Epoch <= state.Epoch) {
		return ErrProjectWriteFenceStale
	}
	if state.Generation == math.MaxInt64 || state.High == math.MaxInt64 {
		return errors.New("native write sequence or generation exhausted")
	}
	return nil
}

func verifyHostedPredecessor(ctx context.Context, q hostedBookkeepingQuery, state hostedStreamState, checkpoint NativeEffectCheckpoint) error {
	if err := validateHostedPredecessor(state, checkpoint); err != nil || checkpoint.Sequence == 0 {
		return err
	}
	proof, err := readHostedProofAt(ctx, q, state.Scope, checkpoint.Sequence)
	if err != nil {
		return err
	}
	if proof.ProofFingerprint != checkpoint.Fingerprint {
		return ErrNativeEvidenceGap
	}
	return nil
}

func validateHostedPredecessor(state hostedStreamState, checkpoint NativeEffectCheckpoint) error {
	if checkpoint.Sequence < 0 || checkpoint.Sequence > state.High {
		return ErrNativeEvidenceGap
	}
	if checkpoint.Sequence < state.High {
		return ErrNativeEffectsPending
	}
	if checkpoint.Sequence == 0 && checkpoint.Fingerprint != "" {
		return ErrNativeEvidenceGap
	}
	return nil
}

func lockHostedStreamGeneration(ctx context.Context, tx *sql.Tx, state hostedStreamState) error {
	var generation int64
	err := tx.QueryRowContext(ctx, `SELECT generation FROM pc_native_hosted_streams
WHERE source_id=$1 AND project_id=$2 AND stream_id=$3 AND generation=$4 FOR NO KEY UPDATE`,
		state.Scope.Key.SourceID, state.Scope.Key.ProjectID, state.Scope.StreamID, state.Generation).Scan(&generation)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrProjectWriteFenceStale
	}
	return err
}
