package lake

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"time"

	"github.com/google/uuid"
	"github.com/olup/porcupine/internal/importer"
)

const nativeProofVersion = 1
const nativeCompactProofVersion = 2
const nativePagedProofVersion = 3
const nativeProofColumns = `proof_version,effect_seq,operation_id,input_fingerprint,proof_fingerprint,kind,evidence_json`

const maxNativeProofBytes = 8 << 20

func nativeEvidenceVersion(e NativeCommitEvidence) int {
	if e.Kind == NativeCommitImport && e.Import != nil {
		switch e.Import.Key.PolicyVersion {
		case 2:
			return nativeCompactProofVersion
		case 3:
			return nativePagedProofVersion
		}
	}
	return nativeProofVersion
}

func nativeEvidenceFingerprint(e NativeCommitEvidence) (string, error) {
	e.ProofFingerprint = ""
	var raw []byte
	var err error
	if nativeEvidenceVersion(e) == nativeCompactProofVersion {
		raw, err = encodeNativeCompactProof(e)
		if err != nil {
			return "", err
		}
		// Domain-separate the compact serialization from the released v1 hash.
		h := sha256.New()
		h.Write([]byte("native-proof-v2\n"))
		h.Write(raw)
		return hex.EncodeToString(h.Sum(nil)), nil
	}
	if nativeEvidenceVersion(e) == nativePagedProofVersion {
		raw, err = encodeNativePagedProof(e)
		if err != nil {
			return "", err
		}
		return nativeDigest(append([]byte("native-proof-v3\n"), raw...)), nil
	}
	raw, err = json.Marshal(struct {
		Version  int
		Evidence NativeCommitEvidence
	}{nativeProofVersion, e})
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:]), nil
}

func encodeNativeCommitProof(e NativeCommitEvidence) (int, []byte, error) {
	version := nativeEvidenceVersion(e)
	var raw []byte
	var err error
	if version == nativeCompactProofVersion {
		raw, err = encodeNativeCompactProof(e)
	} else if version == nativePagedProofVersion {
		raw, err = encodeNativePagedProof(e)
	} else {
		raw, err = json.Marshal(e)
	}
	if err == nil && len(raw) > maxNativeProofBytes {
		err = errors.New("native proof exceeds bound")
	}
	return version, raw, err
}

// The v2 import proof stores only compact receipt rows and the same original
// outcome envelope. Row positions are positive deltas from the previous line,
// IDs are signed varints, and classification/reason codes are fixed. All rows
// share the commit timestamp. JSON's byte-slice encoding transports the binary
// receipts through the existing bounded PostgreSQL text column.
type nativeCompactProof struct {
	Evidence NativeCommitEvidence
	Rows     []byte
}

var errNativeCompactProof = errors.New("invalid compact native import proof")

var nativeProofReasons = [...]string{"", "invalid_row", "invalid_metadata", "row_too_large", "unresolved_identity", "ignored_row"}

func encodeNativeCompactProof(e NativeCommitEvidence) ([]byte, error) {
	if e.Import == nil || len(e.Import.ReceiptPages) != 0 {
		return nil, errNativeCompactProof
	}
	outcome := *e.Import
	rows := outcome.Rows
	outcome.Rows = nil
	e.Import = &outcome
	packed, err := packNativeReceiptRows(outcome, rows)
	if err != nil {
		return nil, err
	}
	return json.Marshal(nativeCompactProof{Evidence: e, Rows: packed})
}

func packNativeReceiptRows(outcome ImportChunkOutcome, rows []ImportRowOutcome) ([]byte, error) {
	if len(rows) > MaxNativeImportPeriodRows {
		return nil, errNativeCompactProof
	}
	var packed []byte
	if rows != nil {
		packed = make([]byte, 0, min(len(rows)*48, importer.MaxNativeImportProofRowBudget))
	}
	last := outcome.Previous.LineNumber
	budget := 0
	accountedAt := outcome.AccountedAt.Format(time.RFC3339Nano)
	for _, r := range rows {
		if last < 0 || r.Position <= last || !validImportCounts(r.Counts) || r.Counts.Rows != 1 || r.ReceivedAt != outcome.AccountedAt && r.ReceivedAt.Format(time.RFC3339Nano) != accountedAt {
			return nil, errNativeCompactProof
		}
		budget += importer.NativeImportProofRowBudget(r.UUID)
		if budget > importer.MaxNativeImportProofRowBudget {
			return nil, errors.New("native import proof row budget exceeded")
		}
		reason := -1
		for i, name := range nativeProofReasons {
			if name == r.Reason {
				reason = i
				break
			}
		}
		if reason < 0 {
			return nil, errNativeCompactProof
		}
		class := 0
		switch {
		case r.Counts.Accepted == 1:
		case r.Counts.Duplicates == 1:
			class = 1
		case r.Counts.Ignored == 1:
			class = 2
		case r.Counts.Invalid == 1:
			class = 3
		}
		if r.Counts.Unresolved == 1 {
			class |= 4
		}
		packed = binary.AppendUvarint(packed, uint64(r.Position-last))
		packed = binary.AppendVarint(packed, r.EventID)
		packed = append(packed, byte(reason<<3|class))
		var err error
		packed, err = appendNativeProofUUID(packed, r.UUID)
		if err != nil {
			return nil, err
		}
		last = r.Position
	}
	if len(packed) > importer.MaxNativeImportProofRowBudget {
		return nil, errors.New("native import proof row budget exceeded")
	}
	return packed, nil
}

// Tags 0..128 encode the length of ordinary UUIDs. The remaining tags encode
// exact canonical strings in 16 or 64 bytes; noncanonical forms stay raw.
const (
	nativeProofUUIDTag         = 129
	nativeProofSourceDigestTag = 130
	nativeProofPersonDigestTag = 131
)

func appendNativeProofUUID(dst []byte, value string) ([]byte, error) {
	if len(value) <= 128 {
		if len(value) == 36 {
			if parsed, err := uuid.Parse(value); err == nil && parsed.String() == value {
				return append(append(dst, nativeProofUUIDTag), parsed[:]...), nil
			}
		}
		return append(append(dst, byte(len(value))), value...), nil
	}
	for tag, prefix := range []string{SourceEventUUIDPrefix, importer.PostHogPersonUUIDPrefix} {
		if validUUIDDigest(value, prefix) {
			dst = append(dst, byte(nativeProofSourceDigestTag+tag))
			return hex.AppendDecode(dst, []byte(value[len(prefix):]))
		}
	}
	return nil, errNativeCompactProof
}

func consumeNativeProofUUID(raw []byte) (string, []byte, error) {
	if len(raw) == 0 {
		return "", nil, errNativeCompactProof
	}
	tag := raw[0]
	raw = raw[1:]
	switch {
	case tag <= 128 && len(raw) >= int(tag):
		return string(raw[:tag]), raw[tag:], nil
	case tag == nativeProofUUIDTag && len(raw) >= 16:
		return uuid.UUID(raw[:16]).String(), raw[16:], nil
	case (tag == nativeProofSourceDigestTag || tag == nativeProofPersonDigestTag) && len(raw) >= 64:
		prefix := SourceEventUUIDPrefix
		if tag == nativeProofPersonDigestTag {
			prefix = importer.PostHogPersonUUIDPrefix
		}
		return prefix + hex.EncodeToString(raw[:64]), raw[64:], nil
	default:
		return "", nil, errNativeCompactProof
	}
}

func decodeNativeCompactProof(raw []byte) (NativeCommitEvidence, error) {
	var proof nativeCompactProof
	if err := json.Unmarshal(raw, &proof); err != nil {
		return NativeCommitEvidence{}, err
	}
	e := proof.Evidence
	if nativeEvidenceVersion(e) != nativeCompactProofVersion || len(e.Import.ReceiptPages) != 0 {
		return NativeCommitEvidence{}, errNativeCompactProof
	}
	rows, err := unpackNativeReceiptRows(*e.Import, proof.Rows)
	if err != nil {
		return NativeCommitEvidence{}, err
	}
	e.Import.Rows = rows
	return e, nil
}

func unpackNativeReceiptRows(outcome ImportChunkOutcome, packed []byte) ([]ImportRowOutcome, error) {
	o := &outcome
	if o.Rows != nil || o.Delta.Rows < 0 || o.Delta.Rows > MaxNativeImportPeriodRows || o.Previous.LineNumber < 0 || len(packed) > importer.MaxNativeImportProofRowBudget || o.Delta.Rows > int64(len(packed))/4 {
		return nil, errNativeCompactProof
	}
	if packed != nil {
		o.Rows = make([]ImportRowOutcome, 0, int(o.Delta.Rows))
	}
	last := o.Previous.LineNumber
	for index := int64(0); index < o.Delta.Rows; index++ {
		delta, n := binary.Uvarint(packed)
		if n <= 0 || delta == 0 || delta > uint64(math.MaxInt64-last) {
			return nil, errNativeCompactProof
		}
		packed = packed[n:]
		id, n := binary.Varint(packed)
		if n <= 0 || len(packed) <= n {
			return nil, errNativeCompactProof
		}
		class := packed[n] & 7
		reason := packed[n] >> 3
		if int(reason) >= len(nativeProofReasons) || class == 5 || class == 7 {
			return nil, errNativeCompactProof
		}
		value, remainder, err := consumeNativeProofUUID(packed[n+1:])
		if err != nil {
			return nil, err
		}
		packed = remainder
		counts := importer.ImportCounts{Rows: 1}
		switch class & 3 {
		case 0:
			counts.Accepted = 1
		case 1:
			counts.Duplicates = 1
		case 2:
			counts.Ignored = 1
		case 3:
			counts.Invalid = 1
		}
		if class&4 != 0 {
			counts.Unresolved = 1
		}
		last += int64(delta)
		o.Rows = append(o.Rows, ImportRowOutcome{Position: last, UUID: value, Reason: nativeProofReasons[reason], EventID: id, Counts: counts, ReceivedAt: o.AccountedAt})
	}
	if len(packed) != 0 {
		return nil, errNativeCompactProof
	}
	return o.Rows, nil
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
	if version != nativeProofVersion && version != nativeCompactProofVersion && version != nativePagedProofVersion || len(raw) > maxNativeProofBytes {
		return NativeCommitEvidence{}, errors.New("invalid or unsupported native commit proof")
	}
	var e NativeCommitEvidence
	var err error
	if version == nativeCompactProofVersion {
		e, err = decodeNativeCompactProof([]byte(raw))
	} else {
		err = json.Unmarshal([]byte(raw), &e)
	}
	if err != nil {
		return e, err
	}
	if nativeEvidenceVersion(e) != version || e.Scope != scope || e.Sequence != sequence || e.OperationID != id || e.InputFingerprint != input || e.ProofFingerprint != fingerprint || string(e.Kind) != kind {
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
