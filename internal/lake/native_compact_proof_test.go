package lake

import (
	"crypto/sha512"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"strings"
	"testing"

	"github.com/olup/porcupine/internal/importer"
)

func compactImportProofFixture(rows []ImportRowOutcome) NativeCommitEvidence {
	_, _, _, proof := nativeImportBoundFixture("final-bytes", 0)
	proof.Import.Key.PolicyVersion = 2
	proof.OperationID = proof.Import.Key.ID()
	proof.Import.Rows = rows
	for i := range rows {
		rows[i].ReceivedAt = proof.AccountedAt
		proof.Import.Delta, _ = addImportCounts(proof.Import.Delta, rows[i].Counts)
		proof.Import.Next.LineNumber = rows[i].Position
	}
	proof.Import.Next.Counts = proof.Import.Delta
	proof.AcceptedImport = proof.Import.Delta.Accepted
	proof.Totals[0].Import = proof.AcceptedImport
	return proof
}

func assertCompactProofRoundtrip(t *testing.T, proof NativeCommitEvidence) []byte {
	t.Helper()
	var err error
	proof.ProofFingerprint, err = nativeEvidenceFingerprint(proof)
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateNativeCommitEvidence(proof); err != nil {
		t.Fatal(err)
	}
	version, raw, err := encodeNativeCommitProof(proof)
	if err != nil || version != nativeCompactProofVersion {
		t.Fatal("cannot encode compact native proof", version, err)
	}
	if len(raw) > maxNativeProofBytes {
		t.Fatal("compact native proof exceeds retained size bound", len(raw))
	}
	got, err := decodeNativeCommitProof(version, proof.Sequence, proof.OperationID, proof.InputFingerprint, proof.ProofFingerprint, string(proof.Kind), string(raw), proof.Scope)
	if err != nil || !reflect.DeepEqual(got, proof) {
		t.Fatal("compact native proof did not preserve original outcome", err)
	}
	t.Logf("compact proof: %d rows, %d bytes", len(proof.Import.Rows), len(raw))
	return raw
}

func TestNativeCompactProofRoundtrip(t *testing.T) {
	t.Parallel()
	rows := make([]ImportRowOutcome, MaxNativeImportPeriodRows)
	for i := range rows {
		rows[i] = ImportRowOutcome{Position: int64(i)*50 + 1, EventID: math.MaxInt64 - int64(i), UUID: fmt.Sprintf("00000000-0000-4000-8000-%012d", i), Counts: importer.ImportCounts{Rows: 1, Accepted: 1}}
	}
	rows[0].UUID = SourceEventUUIDPrefix + strings.Repeat("a", 128)
	rows[1].UUID = importer.PostHogPersonUUIDPrefix + strings.Repeat("b", 128)
	rows[2].UUID = strings.Repeat("\x01", 128)
	rows[2].Counts = importer.ImportCounts{Rows: 1, Duplicates: 1}
	rows[3].UUID = ""
	rows[3].EventID = 0
	rows[3].Counts = importer.ImportCounts{Rows: 1, Invalid: 1}
	rows[3].Reason = "row_too_large"
	rows[4].Counts = importer.ImportCounts{Rows: 1, Accepted: 1, Unresolved: 1}
	rows[4].Reason = "unresolved_identity"
	rows[5].Counts = importer.ImportCounts{Rows: 1, Ignored: 1, Unresolved: 1}
	rows[5].Reason = "unresolved_identity"
	rows[6].UUID = "UPPERCASE-OR-OTHER-UUID"
	rows[6].Counts = importer.ImportCounts{Rows: 1, Ignored: 1}
	rows[6].Reason = "ignored_row"
	rows[7].Counts = importer.ImportCounts{Rows: 1, Invalid: 1}
	rows[7].Reason = "invalid_metadata"
	rows[8].Counts = importer.ImportCounts{Rows: 1, Invalid: 1}
	rows[8].Reason = "invalid_row"
	assertCompactProofRoundtrip(t, compactImportProofFixture(rows))
}

func TestNativeCompactProofDigestBudget(t *testing.T) {
	t.Parallel()
	cost := importer.NativeImportProofRowBudget(SourceEventUUIDPrefix + strings.Repeat("0", 128))
	rows := make([]ImportRowOutcome, importer.MaxNativeImportProofRowBudget/cost)
	for i := range rows {
		digest := sha512.Sum512([]byte(fmt.Sprintf("receipt-%d", i)))
		rows[i] = ImportRowOutcome{Position: int64(i+1) * 10000, EventID: math.MaxInt64 - int64(i), UUID: SourceEventUUIDPrefix + hex.EncodeToString(digest[:]), Counts: importer.ImportCounts{Rows: 1, Accepted: 1}}
	}
	assertCompactProofRoundtrip(t, compactImportProofFixture(rows))
	rows = append(rows, rows[len(rows)-1])
	rows[len(rows)-1].Position++
	proof := compactImportProofFixture(rows)
	if _, err := nativeEvidenceFingerprint(proof); err == nil {
		t.Fatal("compact proof exceeds row budget")
	}
}

func TestNativeCompactProofMalformed(t *testing.T) {
	t.Parallel()
	proof := compactImportProofFixture([]ImportRowOutcome{{Position: 1, EventID: 1, UUID: "test", Counts: importer.ImportCounts{Rows: 1, Accepted: 1}}})
	proof.ProofFingerprint, _ = nativeEvidenceFingerprint(proof)
	raw := assertCompactProofRoundtrip(t, proof)
	for _, mutate := range []func(*nativeCompactProof){
		func(p *nativeCompactProof) { p.Rows = p.Rows[:len(p.Rows)-1] },
		func(p *nativeCompactProof) { p.Rows = append(p.Rows, 1) },
		func(p *nativeCompactProof) { p.Rows[0] = 0 },
		func(p *nativeCompactProof) { p.Rows[1] = 0x80; p.Rows = p.Rows[:2] },
		func(p *nativeCompactProof) { p.Rows[2] = 0xff },
		func(p *nativeCompactProof) { p.Rows[2] = 5 },
		func(p *nativeCompactProof) { p.Rows[3] = 0xff },
		func(p *nativeCompactProof) { p.Rows[4] ^= 1 },
		func(p *nativeCompactProof) { p.Evidence.Import.Delta.Rows = MaxNativeImportPeriodRows + 1 },
		func(p *nativeCompactProof) { p.Evidence.Import.Key.PolicyVersion = 0 },
		func(p *nativeCompactProof) { p.Evidence.Import.Rows = []ImportRowOutcome{} },
	} {
		var compact nativeCompactProof
		if err := json.Unmarshal(raw, &compact); err != nil {
			t.Fatal(err)
		}
		mutate(&compact)
		corrupt, err := json.Marshal(compact)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := decodeNativeCommitProof(nativeCompactProofVersion, proof.Sequence, proof.OperationID, proof.InputFingerprint, proof.ProofFingerprint, string(proof.Kind), string(corrupt), proof.Scope); err == nil {
			t.Fatal("accepted malformed or changed compact proof")
		}
	}
	for _, version := range []int{0, nativeProofVersion, 3} {
		if _, err := decodeNativeCommitProof(version, proof.Sequence, proof.OperationID, proof.InputFingerprint, proof.ProofFingerprint, string(proof.Kind), string(raw), proof.Scope); err == nil {
			t.Fatal("accepted mismatching version", version)
		}
	}
	for _, rows := range [][]ImportRowOutcome{nil, {}} {
		assertCompactProofRoundtrip(t, compactImportProofFixture(rows))
	}
}
