package lake

import (
	"context"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/importer"
)

func testWindowInput(t *testing.T, candidates []ImportCandidate, stride int) (ImportWindowInput, []ImportWindowRange) {
	t.Helper()
	_, input, _, _ := nativeImportBoundFixture("final-bytes", 0)
	input.Key.PolicyVersion = 3
	input.Key.ExpectedEnd = int64(len(candidates))
	input.LineNumber = int64(len(candidates))
	input.Parsed = importer.ImportCounts{Rows: int64(len(candidates))}
	digest := importer.NewWindowDigest()
	var ranges []ImportWindowRange
	for start := 0; start < len(candidates); start += stride {
		end := min(start+stride, len(candidates))
		r := ImportWindowRange{Start: int64(start), End: int64(end), PreviousLine: int64(start), LineNumber: int64(end),
			InputSHA256: nativeDigest([]byte{byte(start), byte(end)}), Parsed: importer.ImportCounts{Rows: int64(end - start)}, Candidates: slices.Clone(candidates[start:end])}
		if err := digest.Add(r.Start, r.End, r.InputSHA256); err != nil {
			t.Fatal(err)
		}
		ranges = append(ranges, r)
	}
	input.InputSHA256 = digest.Sum()
	return ImportWindowInput{Input: input, Candidates: len(candidates), Ranges: func(ctx context.Context, visit func(ImportWindowRange) error) error {
		for _, r := range ranges {
			if err := visit(r); err != nil {
				return err
			}
		}
		return nil
	}}, ranges
}

func TestImportWindowFingerprintBindsRanges(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	_, input, _, _ := nativeImportBoundFixture("final-bytes", 3)
	w, ranges := testWindowInput(t, input.Candidates, 2)
	expected, err := visitImportWindow(ctx, w, nil)
	if err != nil {
		t.Fatal(err)
	}
	// Attempt-time receipt timestamps and immutable physical version pins
	// do not change the logical fingerprint.
	ranges[0].Candidates[0].Row.Event.ReceivedAt = "different attempt clock"
	w.Input.Parser.VersionID = "physical-version"
	got, err := visitImportWindow(ctx, w, nil)
	if err != nil || got != expected {
		t.Fatalf("attempt affected fingerprint: %s %v", got, err)
	}
	ranges[0].Candidates[0].Row.Event.Event = "changed"
	got, err = visitImportWindow(ctx, w, nil)
	if err != nil || got == expected {
		t.Fatalf("row not bound: %s %v", got, err)
	}
	ranges[1].Start++
	if _, err := visitImportWindow(ctx, w, nil); err == nil {
		t.Fatal("gap accepted")
	}
	ranges[1].Start--
	ranges[1].Candidates[0].Position = ranges[0].Candidates[1].Position
	if _, err := visitImportWindow(ctx, w, nil); err == nil {
		t.Fatal("overlapping receipt positions accepted")
	}
}

func TestImportWindowOverlayMatchesSourceOrderedReduction(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := historicalTestDB(t)
	historicalSeed(t, db)
	if _, err := db.Exec("INSERT INTO lake.heads VALUES ('tombstone',99,2,true,'old')"); err != nil {
		t.Fatal(err)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	candidates := historicalDifferentialRows()
	first := nativeImportRow("project", "cross-month", "page", "person")
	first.Event.Timestamp = "2001-02-01T00:00:00Z"
	later := first
	later.Event.Timestamp = "2001-01-01T00:00:00Z"
	invalid := nativeImportRow("project", "invalid-first", "page", "person")
	for _, c := range []ImportCandidate{{Row: first}, {Row: invalid, InvalidReason: "invalid_metadata"}, {Row: nativeImportRow("project", "tombstone", "page", "person"), InvalidReason: "invalid_metadata"}, {Row: later}, {Row: invalid}} {
		c.Position = int64(len(candidates) + 1)
		candidates = append(candidates, c)
	}
	w, _ := testWindowInput(t, candidates, 3)
	input := w.Input
	input.Key.PolicyVersion = 2
	input.Candidates = candidates
	ids := make([]int64, len(candidates))
	for i := range ids {
		ids[i] = 1000 + int64(i)
	}
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	want, accepted, expected, exceptionCount, err := prepareHistoricalImport(ctx, tx, input, EventIDReservation{ids: ids}, at, nil)
	if err != nil {
		t.Fatal(err)
	}
	o, err := openImportWindowOverlay(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer o.close()
	var gotRows []ImportRowOutcome
	var gotAccepted []PreparedLakeProjection
	var gotExceptions int64
	var gotDelta importer.ImportCounts
	var gotSamples []importer.ImportRowSample
	pos := 0
	budget := importer.MaxSamples
	_, err = visitImportWindow(ctx, w, func(part ImportChunkInput) error {
		known, err := o.heads(ctx, tx, part.Candidates, nil)
		if err != nil {
			return err
		}
		state, err := o.identities(ctx, tx, part.Candidates, known)
		if err != nil {
			return err
		}
		end := pos + len(part.Candidates)
		got, rows, state, exceptions, err := reduceHistoricalImport(part, EventIDReservation{ids: ids[pos:end]}, at, known, state, budget)
		if err != nil {
			return err
		}
		pos = end
		gotRows = append(gotRows, got.Rows...)
		gotAccepted = append(gotAccepted, rows...)
		gotExceptions += exceptions
		gotSamples = append(gotSamples, got.Samples...)
		budget -= len(got.Samples)
		gotDelta, err = addImportCounts(gotDelta, got.Delta)
		if err != nil {
			return err
		}
		return o.persist(ctx, rows, state)
	})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(gotRows, want.Rows) || !reflect.DeepEqual(gotAccepted, accepted) || gotExceptions != exceptionCount || gotDelta != want.Delta || !reflect.DeepEqual(gotSamples, want.Samples) {
		t.Fatalf("window decisions diverged: rows=%v accepts=%v exceptions=%d/%d counts=%+v/%+v samples=%v/%v", reflect.DeepEqual(gotRows, want.Rows), reflect.DeepEqual(gotAccepted, accepted), gotExceptions, exceptionCount, gotDelta, want.Delta, gotSamples, want.Samples)
	}
	var profiles, links, persons int
	err = o.visitDirty(ctx, func(state *historicalBatchState) error {
		for id := range state.profiles {
			profiles++
			if !expected.profiles[id] || !reflect.DeepEqual(state.values[id].Profile, expected.values[id].Profile) || state.values[id].ProfileVersion != expected.values[id].ProfileVersion || state.existingProfiles[id] != expected.existingProfiles[id] {
				t.Fatalf("profile %s differs", id)
			}
		}
		for id := range state.links {
			links++
			if !expected.links[id] || state.values[id].Link != expected.values[id].Link {
				t.Fatalf("link %s differs", id)
			}
		}
		for id := range state.persons {
			persons++
			if !expected.persons[id] || state.values[id].Person != expected.values[id].Person || state.existingPersons[id] != expected.existingPersons[id] {
				t.Fatalf("person %s differs", id)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if profiles != len(expected.profiles) || links != len(expected.links) || persons != len(expected.persons) {
		t.Fatal("missing final dirty entries", profiles, links, persons)
	}
}

func TestImportWindowReceiptCacheAppend(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dir := t.TempDir()
	o, err := openImportWindowOverlay(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	_, input, _, _ := nativeImportBoundFixture("final-bytes", 1)
	row := input.Candidates[0].Row.Event
	row.ID = 100
	row.ReceivedAt = "2026-01-01T00:00:00Z"
	prepared, err := PrepareLakeProjection(EventProjection{Event: EventWithMetadata(row)})
	if err != nil {
		t.Fatal(err)
	}
	if err = o.persist(ctx, []PreparedLakeProjection{prepared}, &historicalBatchState{}); err != nil {
		t.Fatal(err)
	}
	o.close()
	index := openImportReceiptIndex(ctx, input.Key.Scope, 1024)
	if index == nil {
		t.Fatal("open exact scratch index")
	}
	c := importReceiptCache{index: index}
	defer c.close()
	c.completeWindow(index, 0, dir)
	if c.index != index || index.high != 1 {
		t.Fatal("window invalidated exact index")
	}
	known, ok := index.lookup(ctx, input.Candidates)
	if !ok || known[row.UUID] != 100 {
		t.Fatal("window receipts not cached")
	}
}

// Parser errors get their v2 per-range sample priority, but every invalid row
// still appears in the exact row outcomes, even after the job budget is spent.
func TestImportWindowInvalidSamplesPreserveJobBudget(t *testing.T) {
	t.Parallel()
	_, input, _, _ := nativeImportBoundFixture("final-bytes", 0)
	budget := importer.MaxSamples
	position := int64(0)
	var samples []importer.ImportRowSample
	for range 4 {
		part := input
		part.Previous.LineNumber = position
		part.LineNumber = position + 8
		part.Parsed = importer.ImportCounts{Rows: 8, Invalid: 8}
		for i := position + 1; i <= part.LineNumber; i++ {
			part.Failures = append(part.Failures, importer.RowFailure{Position: i, Reason: "invalid_row"})
			part.Samples = append(part.Samples, importer.ImportRowSample{FileID: part.Key.FileID, RowNumber: i, Reason: "invalid_row"})
		}
		got, _, _, _, err := reduceHistoricalImport(part, EventIDReservation{}, time.Now(), map[string]int64{}, &historicalBatchState{}, budget)
		if err != nil || len(got.Rows) != 8 || got.Delta.Invalid != 8 {
			t.Fatal("lost invalid outcomes", err)
		}
		samples = append(samples, got.Samples...)
		budget -= len(got.Samples)
		position = part.LineNumber
	}
	if len(samples) != importer.MaxSamples || budget != 0 {
		t.Fatal("incorrect cumulative sample cap", len(samples), budget)
	}
	for i, sample := range samples {
		if sample.RowNumber != int64(i+1) {
			t.Fatalf("sample order[%d]=%d", i, sample.RowNumber)
		}
	}
}
