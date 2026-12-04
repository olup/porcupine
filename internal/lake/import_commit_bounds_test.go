package lake

import (
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/importer"
)

func nativeImportBoundFixture(phase string, rows int) (ProjectWriteFence, ImportChunkInput, EventIDReservation, NativeCommitEvidence) {
	key := ProjectWriteKey{SourceID: "source", ProjectID: "project"}
	scope := HostedProjectScope{Key: key, CatalogID: SharedNativeCatalogID(key.SourceID, key.ProjectID), StreamID: "00000000-0000-4000-8000-000000000001"}
	fence := ProjectWriteFence{Key: key, StreamID: scope.StreamID, Epoch: 1, AcquisitionID: "acquired"}
	input := ImportChunkInput{Key: ImportChunkKey{Scope: scope, JobID: "job", FileID: "file", Phase: phase, ExpectedEnd: 16 << 20}, TenantID: "tenant", ManifestSHA256: nativeDigest([]byte("manifest")), SourceID: "archive", Format: "posthog", InputSHA256: nativeDigest([]byte("input")), Parser: ImmutableObjectRef{Key: "checkpoint", SHA256: nativeDigest([]byte("checkpoint")), Bytes: 10}, LineNumber: int64(rows), Parsed: importer.ImportCounts{Rows: int64(rows)}}
	if phase == "finalize" {
		input.Key.ExpectedEnd = 0
		input.InputSHA256 = nativeDigest(nil)
	}
	ids := EventIDReservation{fence: fence, batchID: input.Key.ID()}
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	outcome := ImportChunkOutcome{Key: input.Key, ManifestSHA256: input.ManifestSHA256, SourceID: input.SourceID, Format: input.Format, InputSHA256: input.InputSHA256, AccountedAt: at, Delta: importer.ImportCounts{Rows: int64(rows), Accepted: int64(rows)}}
	for i := 0; i < rows; i++ {
		row := nativeImportRow(key.ProjectID, fmt.Sprintf("00000000-0000-4000-8000-%012d", i), "page", "person")
		input.Candidates = append(input.Candidates, ImportCandidate{Position: int64(i + 1), Row: row})
		ids.ids = append(ids.ids, int64(i+1))
		outcome.Rows = append(outcome.Rows, ImportRowOutcome{Position: int64(i + 1), UUID: row.Event.UUID, EventID: int64(i + 1), ReceivedAt: at, Counts: importer.ImportCounts{Rows: 1, Accepted: 1}})
	}
	outcome.Next = ImportFileCheckpoint{Generation: 1, Offset: input.Key.ExpectedEnd, LineNumber: input.LineNumber, Completed: phase != "bytes", Parser: input.Parser, Counts: outcome.Delta}
	fingerprint, _ := importInputFingerprint(input)
	proof := NativeCommitEvidence{Kind: NativeCommitImport, AcceptedImport: int64(rows), Import: &outcome, Scope: scope, TenantID: input.TenantID, Sequence: 1, OperationID: input.Key.ID(), InputFingerprint: fingerprint, FenceEpoch: 1, AccountedAt: at, Totals: []NativeSourceTotals{{Day: "2026-01-01T00:00:00Z", Revision: 1, Import: int64(rows)}}}
	proof.ProofFingerprint, _ = nativeEvidenceFingerprint(proof)
	return fence, input, ids, proof
}

func TestNativeImportBatchPhasesAndProofBounds(t *testing.T) {
	t.Parallel()
	for _, phase := range []string{"bytes", "final-bytes", "finalize"} {
		t.Run(phase, func(t *testing.T) {
			t.Parallel()
			fence, input, ids, proof := nativeImportBoundFixture(phase, MaxNativeImportBatchRows)
			proof = nativeImportWorstCaseProof(proof)
			if _, err := validateImportInput(fence, input, ids); err != nil {
				t.Fatal(err)
			}
			if err := ValidateNativeCommitEvidence(proof); err != nil {
				t.Fatal(err)
			}
			raw, err := json.Marshal(proof)
			if err != nil {
				t.Fatal(err)
			}
			if len(raw) <= 2<<20 {
				t.Fatal("fixture did not exercise original proof ceiling", len(raw))
			}
			t.Logf("proof phase=%s rows=%d json_bytes=%d bytes_per_row=%.2f", phase, len(proof.Import.Rows), len(raw), float64(len(raw))/float64(len(proof.Import.Rows)))
			got, err := decodeNativeCommitProof(nativeProofVersion, proof.Sequence, proof.OperationID, proof.InputFingerprint, proof.ProofFingerprint, string(proof.Kind), string(raw), proof.Scope)
			if err != nil || !reflect.DeepEqual(got, proof) {
				t.Fatal("large original proof cannot be recovered", len(raw), err)
			}
			proof.Import.Next.Completed = !proof.Import.Next.Completed
			if err := validateImportOutcome(*proof.Import); err == nil {
				t.Fatal("accepted inconsistent completion")
			}
			input.Key.ExpectedEnd = MaxNativeImportBatchBytes + 1
			if _, err := validateImportInput(fence, input, ids); err == nil {
				t.Fatal("accepted oversized byte range")
			}
		})
	}
	_, _, _, proof := nativeImportBoundFixture("bytes", 0)
	if _, err := decodeNativeCommitProof(nativeProofVersion, proof.Sequence, proof.OperationID, proof.InputFingerprint, proof.ProofFingerprint, string(proof.Kind), strings.Repeat(" ", maxNativeProofBytes+1), proof.Scope); err == nil {
		t.Fatal("accepted oversized proof")
	}
	for _, phase := range []string{"bytes", "final-bytes", "unknown"} {
		fence, input, ids, _ := nativeImportBoundFixture(phase, 0)
		input.Key.ExpectedEnd = 0
		if _, err := validateImportInput(fence, input, ids); err == nil {
			t.Fatal("accepted empty/nonterminal or unknown phase", phase)
		}
	}
}

func TestNativeImportOriginalFingerprint(t *testing.T) {
	t.Parallel()
	for _, phase := range []string{"bytes", "finalize"} {
		_, input, _, proof := nativeImportBoundFixture(phase, 1)
		// Original HTTP batches used at most 256 KiB. Preserve their serialized
		// input and proof identities while widening validation and adding a phase.
		if phase == "bytes" {
			input.Key.ExpectedEnd = 1
			proof.Import.Key = input.Key
			proof.Import.Next.Offset = 1
			proof.OperationID = input.Key.ID()
		}
		fingerprint, err := importInputFingerprint(input)
		if err != nil {
			t.Fatal(err)
		}
		proof.InputFingerprint = fingerprint
		proof.ProofFingerprint, err = nativeEvidenceFingerprint(proof)
		if err != nil {
			t.Fatal(err)
		}
		want := map[string][2]string{
			"bytes":    {"c02d7e3ee734c5192cbc71e49a1499558d5afb304b12be9c02ab271ae7083708", "87aa2c2acbe53d66fc47ff01b75947fe5201d311a837dd68273343b967ec6878"},
			"finalize": {"75289d9a21fe4e7e312491a9c274693370ce4f4241a16da7cf053d2ed6aebef9", "4e1b1162939663c769db167bc2fd2d8ac0c5eaf71c563c0d6d90096202b1b85f"},
		}[phase]
		if fingerprint != want[0] || proof.ProofFingerprint != want[1] {
			t.Fatal("original fingerprint changed", phase, fingerprint, proof.ProofFingerprint)
		}
		if err := ValidateNativeCommitEvidence(proof); err != nil {
			t.Fatal(err)
		}
	}
}

func nativeImportWorstCaseProof(proof NativeCommitEvidence) NativeCommitEvidence {
	proof.AccountedAt = proof.AccountedAt.Add(123456789 * time.Nanosecond)
	proof.Import.AccountedAt = proof.AccountedAt
	proof.Import.Delta.Unresolved = MaxNativeImportBatchRows
	proof.Import.Next.Counts.Unresolved = MaxNativeImportBatchRows
	for i := range proof.Import.Rows {
		proof.Import.Rows[i].EventID = math.MaxInt64 - int64(i)
		proof.Import.Rows[i].ReceivedAt = proof.AccountedAt
		proof.Import.Rows[i].Counts.Unresolved = 1
		proof.Import.Rows[i].Reason = "unresolved_identity"
	}
	proof.ProofFingerprint, _ = nativeEvidenceFingerprint(proof)

	return proof
}

func TestNativeImportEscapedUUIDProofBound(t *testing.T) {
	t.Parallel()
	fence, input, ids, proof := nativeImportBoundFixture("final-bytes", MaxNativeImportBatchRows)
	proof = nativeImportWorstCaseProof(proof)
	key := ProjectWriteKey{SourceID: strings.Repeat("s", 200), ProjectID: strings.Repeat("p", 1000)}
	scope := HostedProjectScope{Key: key, CatalogID: SharedNativeCatalogID(key.SourceID, key.ProjectID), StreamID: input.Key.Scope.StreamID}
	input.Key.Scope = scope
	input.Key.JobID = strings.Repeat("j", 200)
	input.Key.FileID = strings.Repeat("f", 200)
	input.Key.Start = 1
	input.Key.ExpectedEnd = 1 + MaxNativeImportBatchBytes
	input.SourceID = strings.Repeat("s", 200)
	input.TenantID = strings.Repeat("t", 200)
	input.Parser.Key = strings.Repeat("k", 4096)
	input.Parser.VersionID = strings.Repeat("v", 1024)
	input.Previous = ImportFileCheckpoint{Generation: 1, Offset: 1, LineNumber: math.MaxInt64 - MaxNativeImportBatchRows - 2, Parser: input.Parser, Counts: importer.ImportCounts{Rows: math.MaxInt64 - MaxNativeImportBatchRows, Accepted: math.MaxInt64 - MaxNativeImportBatchRows}}
	input.LineNumber = math.MaxInt64 - 1
	for i := 0; i < importer.MaxSamples; i++ {
		input.Previous.Samples = append(input.Previous.Samples, importer.ImportRowSample{FileID: input.Key.FileID, RowNumber: input.Previous.LineNumber, Reason: "unresolved_identity"})
	}
	// Every UUID byte expands to six JSON bytes. Three base25 digits make all
	//8192UUIDs distinct without using whitespace or shorter JSON escapes.
	alphabet := []byte{1, 2, 3, 4, 5, 6, 7, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31}
	for i := range input.Candidates {
		raw := []byte(strings.Repeat("\x01", 128))
		v := i
		for digit := 0; digit < 3; digit++ {
			raw[127-digit] = alphabet[v%len(alphabet)]
			v /= len(alphabet)
		}
		uuid := string(raw)
		if !ValidStoredEventUUID(uuid) {
			t.Fatal("fixture UUID not supported")
		}
		input.Candidates[i].Position = input.Previous.LineNumber + int64(i) + 1
		input.Candidates[i].Row.Event.ProjectID = key.ProjectID
		input.Candidates[i].Row.Event.SourceID = input.SourceID
		input.Candidates[i].Row.Event.UUID = uuid
		input.Candidates[i].Row.Event.Event = "$set"
		proof.Import.Rows[i].Position = input.Candidates[i].Position
		proof.Import.Rows[i].UUID = uuid
	}
	source, _ := json.Marshal(map[string]any{"uuid": input.Candidates[0].Row.Event.UUID, "event": "$set", "distinct_id": "person", "properties": map[string]any{}, "timestamp": "2001-01-01T00:00:00Z"})
	if _, err := importer.ParsePostHog(source, "events"); err != nil {
		t.Fatal("fixture UUID is not accepted source input", err)
	}
	fence.Key = key
	ids.fence = fence
	ids.batchID = input.Key.ID()
	fingerprint, err := validateImportInput(fence, input, ids)
	if err != nil {
		t.Fatal(err)
	}
	proof.Scope = scope
	proof.TenantID = input.TenantID
	proof.InputFingerprint = fingerprint
	proof.OperationID = input.Key.ID()
	proof.Import.Key = input.Key
	proof.Import.SourceID = input.SourceID
	proof.Import.Previous = input.Previous
	proof.Import.Next = ImportFileCheckpoint{Generation: 2, Offset: input.Key.ExpectedEnd, LineNumber: input.LineNumber, Completed: true, Parser: input.Parser, Samples: input.Previous.Samples, Counts: importer.ImportCounts{Rows: math.MaxInt64, Accepted: math.MaxInt64, Unresolved: MaxNativeImportBatchRows}}
	proof.ProofFingerprint, err = nativeEvidenceFingerprint(proof)
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateNativeCommitEvidence(proof); err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(proof)
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) <= 4<<20 || len(raw) > maxNativeProofBytes {
		t.Fatal("escaped UUID proof outside expected4..8MiB range", len(raw))
	}
	if _, err := decodeNativeCommitProof(nativeProofVersion, proof.Sequence, proof.OperationID, proof.InputFingerprint, proof.ProofFingerprint, string(proof.Kind), string(raw), proof.Scope); err != nil {
		t.Fatal(err)
	}
	t.Logf("IMPORT_ESCAPED_PROOF rows=%d json_bytes=%d cap_bytes=%d", len(proof.Import.Rows), len(raw), maxNativeProofBytes)
}
