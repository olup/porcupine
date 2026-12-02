package lake

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"time"
)

func (c *directCatalog) requireHostedLiveSchema(ctx context.Context) error {
	var found bool
	err := c.read(ctx, "schema_version", []string{"version"}, func(row directReadRow) error {
		if found || row.Values[0] != int32(hostedLakeSchemaVersion) {
			return directUnsupported(directFallbackVersion, "hosted analytical schema version differs from the direct writer")
		}
		found = true
		return nil
	})
	if err != nil {
		return err
	}
	if !found {
		return directUnsupported(directFallbackVersion, "missing hosted analytical schema version")
	}
	return nil
}

var directGuardColumns = []string{
	"id", "source_id", "project_id", "catalog_id", "stream_id", "fence_epoch", "fence_nonce",
	"generation", "state", "next_effect_seq", "ack_effect_seq", "sealed_effect_seq", "identity_ready", "tenant_id",
}

func (c *directCatalog) readDirectLiveGuard(ctx context.Context, scope HostedProjectScope, checkpoint NativeEffectCheckpoint) (directReadRow, error) {
	var guard directReadRow
	err := c.read(ctx, "hosted_write_guard", directGuardColumns, func(row directReadRow) error {
		if guard.Values != nil {
			return errors.New("invalid hosted native write guard")
		}
		guard = row
		guard.Values = append([]any(nil), row.Values...)
		return nil
	})
	if err != nil {
		return directReadRow{}, err
	}
	v := guard.Values
	if v == nil || v[0] != int32(1) || v[1] != scope.Key.SourceID || v[2] != scope.Key.ProjectID || v[3] != scope.CatalogID || v[4] != scope.StreamID {
		return directReadRow{}, ErrProjectWriteFenceStale
	}
	high, highOK := v[9].(uint64)
	ack, ackOK := v[10].(uint64)
	if !highOK || !ackOK || high > math.MaxInt64 || ack > high || checkpoint.Sequence < 0 || uint64(checkpoint.Sequence) > high {
		return directReadRow{}, ErrNativeEvidenceGap
	}
	if uint64(checkpoint.Sequence) < high {
		return directReadRow{}, ErrNativeEffectsPending
	}
	if checkpoint.Sequence == 0 && checkpoint.Fingerprint != "" {
		return directReadRow{}, ErrNativeEvidenceGap
	}
	return guard, nil
}

func (c *directCatalog) prepareDirectLiveGuard(ctx context.Context, guard *directReadRow, fence ProjectWriteFence, tenant string, checkpoint NativeEffectCheckpoint) error {
	if checkpoint.Sequence == math.MaxInt64 {
		return errors.New("native effect sequence exhausted")
	}
	v := guard.Values
	epoch, epochOK := v[5].(int64)
	generation, generationOK := v[7].(uint64)
	if !epochOK || !generationOK || v[8] != "open" || v[12] != true || (v[13] != nil && v[13] != tenant) || epoch > fence.Epoch || epoch == fence.Epoch && v[6] != fence.AcquisitionID {
		return ErrProjectWriteFenceStale
	}
	if generation == math.MaxUint64 {
		return errors.New("native guard generation exhausted")
	}
	var found bool
	err := c.read(ctx, "project_write_guard", []string{"id", "deleted"}, func(row directReadRow) error {
		if row.Values[0] != int32(1) {
			return nil
		}
		if found || row.Values[1] != false {
			return errSharedNativeDeleted
		}
		found = true
		return nil
	})
	if err != nil {
		return err
	}
	if !found {
		return errSharedNativeDeleted
	}
	v[5], v[6], v[7] = fence.Epoch, fence.AcquisitionID, generation+1
	v[9], v[10], v[13] = uint64(checkpoint.Sequence+1), uint64(checkpoint.Sequence), tenant
	return nil
}

func (c *directCatalog) readDirectLiveProofs(ctx context.Context, batch LiveCommitBatch, checkpoint NativeEffectCheckpoint, fingerprint string) (NativeCommitEvidence, bool, error) {
	columns := strings.Split(nativeProofColumns, ",")
	if checkpoint.Sequence > 0 {
		bySequence := append([]string{"effect_seq"}, columns[0])
		bySequence = append(bySequence, columns[2:]...)
		var found bool
		err := c.readInt64Matching(ctx, "native_commit_proofs", bySequence, checkpoint.Sequence, func(row directReadRow) error {
			if found {
				return ErrNativeEvidenceGap
			}
			values := append([]any{row.Values[1], row.Values[0]}, row.Values[2:]...)
			proof, err := scanNativeCommitProof(directProofScanner(values), batch.Scope)
			if err != nil {
				return err
			}
			if proof.ProofFingerprint != checkpoint.Fingerprint {
				return ErrNativeEvidenceGap
			}
			found = true
			return nil
		})
		if err != nil {
			return NativeCommitEvidence{}, false, err
		}
		if !found {
			return NativeCommitEvidence{}, false, ErrNativeEvidenceGap
		}
	}
	byOperation := append([]string{"operation_id"}, columns[:2]...)
	byOperation = append(byOperation, columns[3:]...)
	var prior NativeCommitEvidence
	var found bool
	err := c.readRows(ctx, "native_commit_proofs", byOperation, []string{batch.ID}, func(row directReadRow) error {
		if row.Values[0] != batch.ID {
			return nil
		}
		if found {
			return errors.New("native operation proof is not unique")
		}
		values := append([]any{row.Values[1], row.Values[2], row.Values[0]}, row.Values[3:]...)
		proof, err := scanNativeCommitProof(directProofScanner(values), batch.Scope)
		if err != nil {
			return err
		}
		if proof.Kind != NativeCommitLive || proof.InputFingerprint != fingerprint || proof.TenantID != batch.TenantID {
			return errors.New("native batch identity was reused with different validated input")
		}
		if proof.Sequence > checkpoint.Sequence {
			return ErrNativeEvidenceGap
		}
		prior, found = proof, true
		return nil
	})
	return prior, found, err
}

type directProofScanner []any

func (values directProofScanner) Scan(dest ...any) error {
	if len(values) != len(dest) {
		return errors.New("invalid native proof column count")
	}
	for i, v := range values {
		switch target := dest[i].(type) {
		case *int:
			if n, ok := v.(int32); ok {
				*target = int(n)
				continue
			}
		case *int64:
			if n, ok := v.(int64); ok {
				*target = n
				continue
			}
		case *string:
			if s, ok := v.(string); ok {
				*target = s
				continue
			}
		}
		return errors.New("invalid native proof column type")
	}
	return nil
}

func stageDirectLiveProof(ctx context.Context, catalog *directCatalog, e *NativeCommitEvidence) (directFile, error) {
	var err error
	e.ProofFingerprint, err = nativeEvidenceFingerprint(*e)
	if err != nil {
		return directFile{}, err
	}
	if err := ValidateNativeCommitEvidence(*e); err != nil {
		return directFile{}, err
	}
	raw, err := json.Marshal(e)
	if err != nil {
		return directFile{}, err
	}
	if len(raw) > maxNativeProofBytes {
		return directFile{}, errors.New("native proof exceeds bound")
	}
	return catalog.stage(ctx, "native_commit_proofs", [][]any{{
		int32(nativeProofVersion), e.Sequence, e.OperationID, e.InputFingerprint,
		e.ProofFingerprint, string(e.Kind), string(raw),
	}})
}

func (c *directCatalog) readDirectLiveTotals(ctx context.Context, sequence int64, at time.Time, acceptedLive int64) (NativeSourceTotals, *directReadRow, error) {
	total := NativeSourceTotals{Day: at.UTC().Format("2006-01-02T00:00:00Z"), Revision: sequence}
	var previous *directReadRow
	err := c.readRows(ctx, "native_usage_totals", []string{"day", "accepted_live", "accepted_import"}, []string{total.Day}, func(row directReadRow) error {
		if row.Values[0] != total.Day {
			return nil
		}
		if previous != nil {
			return errors.New("native usage total is not unique")
		}
		var liveOK, importOK bool
		total.Live, liveOK = row.Values[1].(int64)
		total.Import, importOK = row.Values[2].(int64)
		if !liveOK || !importOK || total.Live < 0 || total.Import < 0 || total.Live > math.MaxInt64-acceptedLive {
			return errors.New("invalid or exhausted native usage counter")
		}
		previous = &row
		return nil
	})
	if err == nil {
		total.Live += acceptedLive
	}
	return total, previous, err
}

type directDeletions map[int64]struct {
	file      directFile
	positions []int64
}

func (d directDeletions) add(row directReadRow) {
	group := d[row.File.id]
	group.file = row.File
	group.positions = append(group.positions, row.Position)
	d[row.File.id] = group
}

func (d directDeletions) stage(ctx context.Context, catalog *directCatalog) ([]directDelete, error) {
	files := make([]directDelete, 0, len(d))
	for _, group := range d {
		file, err := catalog.stageDeletes(ctx, group.file, group.positions)
		if err != nil {
			return nil, err
		}
		files = append(files, file)
	}
	return files, nil
}
