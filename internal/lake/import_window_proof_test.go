package lake

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/event"
	"github.com/olup/porcupine/internal/importer"
)

func importPagedProofFixture(t *testing.T) (NativeCommitEvidence, [][]byte, []ImportRowOutcome) {
	t.Helper()
	_, _, _, proof := nativeImportBoundFixture("final-bytes", 3)
	o := proof.Import
	o.Key.PolicyVersion = 3
	// Include a gap, a duplicate of a prior page, and a parser failure.
	rows := o.Rows
	rows[1].Position, rows[2].Position = 4, 7
	rows[1].UUID, rows[1].EventID = rows[0].UUID, rows[0].EventID
	rows[1].Counts = importer.ImportCounts{Rows: 1, Duplicates: 1}
	rows[2].UUID, rows[2].EventID, rows[2].Reason = "", 0, "invalid_row"
	rows[2].Counts = importer.ImportCounts{Rows: 1, Invalid: 1}
	o.Delta = importer.ImportCounts{Rows: 3, Accepted: 1, Duplicates: 1, Invalid: 1}
	o.Next.LineNumber, o.Next.Counts = 7, o.Delta
	o.Rows = nil
	proof.AcceptedImport, proof.Totals[0].Import = 1, 1
	proof.OperationID = o.Key.ID()
	attempt := event.NewID()
	remote := &DuckLakeObjectStore{sourceID: proof.Scope.Key.SourceID, Namespace: "test/" + proof.Scope.Key.SourceID + "/"}
	var bodies [][]byte
	for _, part := range [][]ImportRowOutcome{rows[:1], rows[1:]} {
		raw, page, err := encodeImportReceiptPage(*o, part)
		if err != nil {
			t.Fatal(err)
		}
		page.Object, _, err = remote.describeHostedStreamObject(proof.Scope, importReceiptNamespace, attempt, raw)
		if err != nil {
			t.Fatal(err)
		}
		page.Object.VersionID = "version"
		o.ReceiptPages = append(o.ReceiptPages, page)
		bodies = append(bodies, raw)
	}
	var err error
	proof.ProofFingerprint, err = nativeEvidenceFingerprint(proof)
	if err != nil {
		t.Fatal(err)
	}
	return proof, bodies, rows
}

func TestNativePagedImportProofRoundTrip(t *testing.T) {
	t.Parallel()
	proof, bodies, expected := importPagedProofFixture(t)
	if err := ValidateNativeCommitEvidence(proof); err != nil {
		t.Fatal(err)
	}
	version, raw, err := encodeNativeCommitProof(proof)
	if err != nil || version != nativePagedProofVersion || len(raw) > 8192 {
		t.Fatal("invalid v3 proof envelope", err, version, len(raw))
	}
	got, err := decodeNativeCommitProof(version, proof.Sequence, proof.OperationID, proof.InputFingerprint, proof.ProofFingerprint, string(proof.Kind), string(raw), proof.Scope)
	if err != nil || !reflect.DeepEqual(got, proof) || got.Import.Rows != nil {
		t.Fatal("expected original compact summary", err)
	}
	var hydrated []ImportRowOutcome
	for i, page := range got.Import.ReceiptPages {
		rows, err := decodeImportReceiptPage(*got.Import, page, bodies[i])
		if err != nil {
			t.Fatal(err)
		}
		hydrated = append(hydrated, rows...)
	}
	if !reflect.DeepEqual(hydrated, expected) {
		t.Fatal("receipt page lost exact rows", hydrated, expected)
	}

	for _, mutate := range []func(*ImportChunkOutcome){
		func(o *ImportChunkOutcome) { o.ReceiptPages[1].FirstPosition = o.ReceiptPages[0].LastPosition },
		func(o *ImportChunkOutcome) { o.ReceiptPages[1].Version++ },
		func(o *ImportChunkOutcome) { o.ReceiptPages[0].Counts.Accepted-- },
		func(o *ImportChunkOutcome) {
			o.ReceiptPages[1].Object.Key = strings.Replace(o.ReceiptPages[1].Object.Key, projectLakeDigest(o.Key.Scope.Key.ProjectID), projectLakeDigest("other"), 1)
		},
		func(o *ImportChunkOutcome) { o.ReceiptPages[0].Object.VersionID = strings.Repeat("v", 1025) },
		func(o *ImportChunkOutcome) { o.ReceiptPages[0].Object.SHA256 = "missing" },
		func(o *ImportChunkOutcome) { o.ReceiptPages[0].Object.Bytes = MaxImmutableEffectObjectBytes + 1 },
		func(o *ImportChunkOutcome) { o.Rows = []ImportRowOutcome{} },
		func(o *ImportChunkOutcome) {
			o.ReceiptPages = make([]ImportReceiptPageRef, MaxNativeImportReceiptPages+1)
		},
		func(o *ImportChunkOutcome) { o.ReceiptPages = o.ReceiptPages[:1] },
	} {
		o := *proof.Import
		o.ReceiptPages = append([]ImportReceiptPageRef(nil), o.ReceiptPages...)
		mutate(&o)
		if err := validateImportOutcome(o); err == nil {
			t.Fatal("accepted invalid page envelope")
		}
	}
	// A validly hashed page can nevertheless disagree with its summary.
	page := proof.Import.ReceiptPages[1]
	page.LastPosition++
	if _, err := decodeImportReceiptPage(*proof.Import, page, bodies[1]); err == nil {
		t.Fatal("accepted a misdescribed receipt page")
	}
	corrupt := append([]byte(nil), bodies[0]...)
	corrupt[0] ^= 1
	if _, err := decodeImportReceiptPage(*proof.Import, proof.Import.ReceiptPages[0], corrupt); err == nil {
		t.Fatal("accepted corrupt object")
	}
	o := *proof.Import
	o.Key.JobID = "other-job"
	if _, err := decodeImportReceiptPage(o, proof.Import.ReceiptPages[0], bodies[0]); err == nil {
		t.Fatal("accepted page from a different operation")
	}
}

func TestNativePagedImportProofEmptyFinalize(t *testing.T) {
	t.Parallel()
	_, _, _, proof := nativeImportBoundFixture("finalize", 0)
	proof.Import.Key.PolicyVersion = 3
	proof.Import.InputSHA256 = importFinalizeDigest(proof.Import.Key)
	proof.OperationID = proof.Import.Key.ID()
	proof.ProofFingerprint, _ = nativeEvidenceFingerprint(proof)
	if err := ValidateNativeCommitEvidence(proof); err != nil {
		t.Fatal(err)
	}
	proof.Import.InputSHA256 = nativeDigest(nil) // v2's unframed digest
	if err := validateImportOutcome(*proof.Import); err == nil {
		t.Fatal("accepted unframed v3 finalization digest")
	}
}

func TestNativePagedImportReadVerifiedReceipt(t *testing.T) {
	t.Parallel()
	proof, bodies, expected := importPagedProofFixture(t)
	var gets atomic.Int64
	var mode atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gets.Add(1)
		for i, page := range proof.Import.ReceiptPages {
			if r.Method != "GET" || r.URL.Path != "/bucket/"+page.Object.Key {
				continue
			}
			if r.URL.Query().Get("versionId") != page.Object.VersionID {
				t.Error("receipt read omitted the recorded version pin")
			}
			if mode.Load() == 2 {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("x-amz-version-id", "version")
			body := bodies[i]
			if mode.Load() == 1 {
				body = append([]byte(nil), body...)
				body[len(body)-1] ^= 1
			}
			w.Header().Set("Content-Length", fmt.Sprint(len(body)))
			_, _ = w.Write(body)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()
	remote, err := newDuckLakeObjectStore(t.Context(), DuckLakeS3Config{
		Bucket: "bucket", Prefix: "test", Region: "us-east-1", Endpoint: server.URL, RequestTimeoutSeconds: 3,
		AccessKeyID: "test-id", SecretAccessKey: "test-secret", UsePathStyle: true,
	}, "e44dca05-7664-4a97-a924-43f963e04ce0")
	if err != nil {
		t.Fatal(err)
	}
	defer remote.transport.CloseIdleConnections()
	// Fixture uses a synthetic source ID for proof validation, so configure
	// the test-only store namespace to match that exact fixture.
	remote.sourceID, remote.Namespace = proof.Scope.Key.SourceID, "test/"+proof.Scope.Key.SourceID+"/"
	s := &DuckLakeStore{Remote: remote}
	var got []ImportRowOutcome
	if err := s.ReadImportReceiptPages(t.Context(), *proof.Import, func(rows []ImportRowOutcome) error {
		got = append(got, rows...)
		return nil
	}); err != nil || !reflect.DeepEqual(got, expected) {
		t.Fatal("verified read did not return exact outcomes", err)
	}
	mode.Store(1)
	if err := s.ReadImportReceiptPages(t.Context(), *proof.Import, nil); err == nil {
		t.Fatal("accepted corrupted object")
	}
	mode.Store(2)
	if err := s.ReadImportReceiptPages(t.Context(), *proof.Import, nil); err == nil {
		t.Fatal("accepted missing object")
	}
	prior := gets.Load()
	o := *proof.Import
	o.ReceiptPages = append([]ImportReceiptPageRef(nil), o.ReceiptPages...)
	o.ReceiptPages[0].Object.Key = strings.Replace(o.ReceiptPages[0].Object.Key, "test/", "other/", 1)
	if err := s.ReadImportReceiptPages(t.Context(), o, nil); err == nil || gets.Load() != prior {
		t.Fatal("cross-namespace receipt read reached object store")
	}

	page := proof.Import.ReceiptPages[0]
	owner, _ := importReceiptAttempt(proof.Scope, page.Object)
	if err := s.validateDirectUploadOwnedKey(proof.Scope, page.Object.Key, owner); err != nil {
		t.Fatal("own abandoned receipt page cannot be collected", err)
	}
	if err := s.validateDirectUploadOwnedKey(proof.Scope, page.Object.Key, event.NewID()); err == nil {
		t.Fatal("another attempt can collect receipt page")
	}
	peer := proof.Scope
	peer.Key.ProjectID = "neighbor"
	peer.CatalogID = SharedNativeCatalogID(peer.Key.SourceID, peer.Key.ProjectID)
	if err := s.validateDirectUploadOwnedKey(peer, page.Object.Key, owner); err == nil {
		t.Fatal("neighbor can collect receipt page")
	}
}

// A v3 proof uses a new hash domain, while v1/v2's released JSON stays
// unchanged because absent ReceiptPages is omitted entirely.
func TestNativePagedImportLegacyWireShape(t *testing.T) {
	t.Parallel()
	_, _, _, proof := nativeImportBoundFixture("final-bytes", 1)
	for _, policy := range []int{0, 2} {
		proof.Import.Key.PolicyVersion = policy
		raw, err := json.Marshal(proof)
		if err != nil || strings.Contains(string(raw), "ReceiptPages") {
			t.Fatal("legacy JSON gained receipt page field", err)
		}
	}
}

func TestDuckLakeS3SharedPostgresPagedImportReceiptRetention(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx, a, b, config := sharedNativeStores(t)
	coordinator := directLiveTestCoordinator(t, a.SharedCatalog)
	makeWindow := func(project string) ImportWindowInput {
		scope, err := a.InitializeHostedProject(ctx, ProjectWriteKey{SourceID: config.SharedSourceID, ProjectID: project})
		if err != nil {
			t.Fatal(err)
		}
		row := nativeImportRow(project, event.NewID(), "view", "person")
		input := nativeImportInput(t, a, scope, "job", "file", ImportFileCheckpoint{}, "final-bytes", row, row)
		input.Key.PolicyVersion, input.Key.ExpectedEnd = 3, 2
		ranges := []ImportWindowRange{
			{Start: 0, End: 1, PreviousLine: 0, LineNumber: 1, InputSHA256: nativeDigest([]byte("a")), Parsed: importer.ImportCounts{Rows: 1}, Candidates: input.Candidates[:1]},
			{Start: 1, End: 2, PreviousLine: 1, LineNumber: 2, InputSHA256: nativeDigest([]byte("b")), Parsed: importer.ImportCounts{Rows: 1}, Candidates: input.Candidates[1:]},
		}
		digest := importer.NewWindowDigest()
		for _, r := range ranges {
			if err := digest.Add(r.Start, r.End, r.InputSHA256); err != nil {
				t.Fatal(err)
			}
		}
		input.InputSHA256, input.Candidates = digest.Sum(), nil
		return ImportWindowInput{Input: input, Candidates: 2, Ranges: func(ctx context.Context, visit func(ImportWindowRange) error) error {
			for _, r := range ranges {
				if err := visit(r); err != nil {
					return err
				}
			}
			return nil
		}}
	}
	commit := func(window ImportWindowInput) NativeCommitEvidence {
		t.Helper()
		prepared, err := b.PrepareImportWindow(ctx, window)
		if err != nil {
			t.Fatal(err)
		}
		defer prepared.Release()
		var uploaded int
		if err := a.SharedCatalog.QueryRowContext(ctx, `SELECT count(*) FROM pc_native_direct_uploads WHERE attempt_id=$1 AND state='uploaded'`, prepared.upload.attempt).Scan(&uploaded); err != nil || uploaded != len(prepared.upload.keys) || len(prepared.outcome.ReceiptPages) != 2 {
			t.Fatal("prepared receipts not in exact uploaded ledger inventory", uploaded, err)
		}
		scope := window.Input.Key.Scope
		owner := acquireFenceSession(t, coordinator, scope.Key)
		fence := owner.Fence(scope.StreamID)
		if err := b.AdvanceWriteFence(ctx, fence); err != nil {
			t.Fatal(err)
		}
		proof, err := b.CommitPreparedImportChunk(ctx, owner, fence, prepared, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := owner.Release(); err != nil {
			t.Fatal(err)
		}
		if err := a.SharedCatalog.QueryRowContext(ctx, `SELECT count(*) FROM pc_native_direct_uploads WHERE attempt_id=$1`, prepared.upload.attempt).Scan(&uploaded); err != nil || uploaded != 0 {
			t.Fatal("native commit did not claim receipt inventory", uploaded, err)
		}
		return proof
	}
	window := makeWindow("paged-receipts")
	abandoned, err := a.PrepareImportWindow(ctx, window)
	if err != nil {
		t.Fatal(err)
	}
	abandonedRefs := append([]ImportReceiptPageRef(nil), abandoned.outcome.ReceiptPages...)
	attempt := abandoned.upload
	abandoned.Release()
	proof := commit(window)
	neighbor := commit(makeWindow("receipt-neighbor"))
	scope := proof.Scope
	owner := acquireFenceSession(t, coordinator, scope.Key)
	fence := owner.Fence(scope.StreamID)
	if err := a.AdvanceWriteFence(ctx, fence); err != nil {
		t.Fatal(err)
	}
	if err := a.AcknowledgeNativeEffects(ctx, fence, scope, proof.Sequence); err != nil {
		t.Fatal(err)
	}
	empty := false
	for range 4 {
		empty, err = a.SweepAcknowledgedImportCheckpoints(ctx, fence, scope, "job", "file", 1)
		if err != nil {
			t.Fatal(err)
		}
		if empty {
			break
		}
	}
	if !empty {
		t.Fatal("terminal parser cleanup did not converge")
	}
	if _, err := a.Remote.ReadImmutableImportCheckpoint(ctx, scope, "job", "file", window.Input.Parser); err == nil {
		t.Fatal("terminal parser still exists")
	}
	if _, err := a.SharedCatalog.ExecContext(ctx, `UPDATE pc_native_direct_uploads SET prepared_until=clock_timestamp()-INTERVAL '1 second',next_check_at=clock_timestamp()-INTERVAL '1 second' WHERE attempt_id=$1`, attempt.attempt); err != nil {
		t.Fatal(err)
	}
	now := time.Now().Add(time.Hour)
	if n, _, err := a.reconcileDirectUploads(ctx, scope, fence, now, now); err != nil || n != 0 {
		t.Fatal("abandoned attempts deleted without a restore-floor witness", n, err)
	}
	now = now.Add(2 * time.Minute)
	if n, _, err := a.reconcileDirectUploads(ctx, scope, fence, now, now); err != nil || n != int64(len(attempt.keys)) {
		t.Fatal("abandoned attempt did not collect exact uploaded inventory", n, err)
	}
	for _, p := range abandonedRefs {
		if present, err := a.Remote.directUploadAppeared(ctx, p.Object.Key); err != nil || present {
			t.Fatal("abandoned receipt page survived cleanup", err)
		}
	}
	pending, err := a.PendingNativeEffects(ctx, scope, 0, 1)
	if err != nil || len(pending.Evidence) != 1 || !reflect.DeepEqual(pending.Evidence[0], proof) {
		t.Fatal("retained proof changed after cleanup", err)
	}
	var rows []ImportRowOutcome
	if err := a.ReadImportReceiptPages(ctx, *pending.Evidence[0].Import, func(page []ImportRowOutcome) error {
		rows = append(rows, page...)
		return nil
	}); err != nil || len(rows) != 2 || rows[0].EventID != rows[1].EventID || rows[0].Counts.Accepted != 1 || rows[1].Counts.Duplicates != 1 {
		t.Fatal("exact row receipts not retained after terminal cleanup", rows, err)
	}
	seal, err := a.SealHostedProject(ctx, fence)
	if err != nil {
		t.Fatal(err)
	}
	inventory, err := a.InventorySealedHostedProject(ctx, seal)
	if err != nil || len(inventory.ImportReceipts) != 2 {
		t.Fatal("sealed deletion inventory missed receipt pages", inventory.ImportReceipts, err)
	}
	for i, ref := range inventory.ImportReceipts {
		if ref != proof.Import.ReceiptPages[i].Object {
			t.Fatal("deletion inventory did not retain exact object pins", ref)
		}
		versions, err := a.HostedProjectObjectVersions(ctx, scope, ref.Key)
		if err != nil || len(versions) == 0 {
			t.Fatal("receipt object version unavailable", err)
		}
		for _, version := range versions {
			if err := a.DeleteHostedProjectObject(ctx, scope, ref.Key, version); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := a.ReadImportReceiptPages(ctx, *neighbor.Import, nil); err != nil {
		t.Fatal("selected project cleanup damaged neighbor's retained receipts", err)
	}
	if err := owner.Release(); err != nil {
		t.Fatal(err)
	}
}
