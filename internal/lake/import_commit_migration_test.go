package lake

import (
	"encoding/json"
	"fmt"
	"github.com/google/uuid"
	"reflect"
	"testing"
)

func TestSharedNativeImportProofSizeMigration(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, _ := registryTestDB(t)
	const oldVersion = 12
	for _, step := range nativeRegistrySteps[:oldVersion] {
		if _, err := db.ExecContext(ctx, step); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO pc_native_registry_version VALUES(1,$1)`, oldVersion); err != nil {
		t.Fatal(err)
	}
	_, originalInput, _, old := nativeImportBoundFixture("bytes", 1)
	originalInput.Key.ExpectedEnd = 1
	old.Import.Key = originalInput.Key
	old.Import.Next.Offset = 1
	old.OperationID = originalInput.Key.ID()
	old.InputFingerprint, _ = importInputFingerprint(originalInput)
	old.ProofFingerprint, _ = nativeEvidenceFingerprint(old)
	scope := old.Scope
	if _, err := db.ExecContext(ctx, `INSERT INTO pc_native_sources(source_id,fingerprint) VALUES($1,'binding')`, scope.Key.SourceID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO pc_native_projects(source_id,project_id,catalog_id) VALUES($1,$2,$3)`, scope.Key.SourceID, scope.Key.ProjectID, scope.CatalogID); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO pc_native_hosted_streams VALUES($1,$2,$3,$4,1,'nonce',1,'open',2,0,NULL,true,'tenant')`, scope.Key.SourceID, scope.Key.ProjectID, scope.CatalogID, scope.StreamID); err != nil {
		t.Fatal(err)
	}
	insert := func(proof NativeCommitEvidence) error {
		raw, err := json.Marshal(proof)
		if err != nil {
			return err
		}
		_, err = db.ExecContext(ctx, `INSERT INTO pc_native_hosted_proofs VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,0,$12)`, scope.Key.SourceID, scope.Key.ProjectID, scope.StreamID, nativeProofVersion, proof.Sequence, proof.OperationID, proof.InputFingerprint, proof.ProofFingerprint, proof.Kind, string(raw), proof.Totals[0].Day, proof.AcceptedImport)
		return err
	}
	if err := insert(old); err != nil {
		t.Fatal(err)
	}
	_, _, _, large := nativeImportBoundFixture("final-bytes", MaxNativeImportBatchRows)
	large = nativeImportWorstCaseProof(large)
	for i := range large.Import.Rows {
		large.Import.Rows[i].UUID = uuid.NewSHA1(uuid.NameSpaceOID, []byte(fmt.Sprintf("proof-storage-row-%d", i))).String()
	}
	large.Import.Key.FileID = "large"
	large.OperationID = large.Import.Key.ID()
	large.Sequence = 2
	large.Totals[0].Revision = 2
	var err error
	large.ProofFingerprint, err = nativeEvidenceFingerprint(large)
	if err != nil {
		t.Fatal(err)
	}
	if err := insert(large); err == nil {
		t.Fatal("old schema unexpectedly accepts >2MiB")
	}
	if err := migrateNativeRegistry(ctx, db); err != nil {
		t.Fatal(err)
	}
	preserved, err := readHostedProofAt(ctx, db, scope, 1)
	if err != nil || !reflect.DeepEqual(old, preserved) {
		t.Fatal("migration changed original accepted proof", err)
	}
	if err := insert(large); err != nil {
		t.Fatal(err)
	}
	restored, err := readHostedProofAt(ctx, db, scope, 2)
	if err != nil || !reflect.DeepEqual(large, restored) {
		t.Fatal("large proof did not roundtrip", err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE pc_native_hosted_proofs SET evidence_json=repeat(' ',8388609) WHERE effect_seq=2`); err == nil {
		t.Fatal("schema accepts proof above8MiB")
	}
	var jsonBytes, storedBytes int64
	if err := db.QueryRowContext(ctx, `SELECT octet_length(evidence_json),pg_column_size(evidence_json) FROM pc_native_hosted_proofs WHERE effect_seq=2`).Scan(&jsonBytes, &storedBytes); err != nil {
		t.Fatal(err)
	}
	t.Logf("IMPORT_WORST_PROOF rows=%d json_bytes=%d pg_column_bytes=%d", len(large.Import.Rows), jsonBytes, storedBytes)
}
