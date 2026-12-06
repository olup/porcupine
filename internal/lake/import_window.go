package lake

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"

	"github.com/olup/porcupine/internal/importer"
	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

// ImportWindowInput is a contiguous source window with a replayable, ordered,
// bounded stream of parser ranges. Ranges must not retain callback payloads.
type ImportWindowInput struct {
	Input      ImportChunkInput
	Candidates int
	Ranges     func(context.Context, func(ImportWindowRange) error) error
}

type ImportWindowRange struct {
	Start, End, PreviousLine, LineNumber int64
	InputSHA256                          string
	Parsed                               importer.ImportCounts
	Samples                              []importer.ImportRowSample
	Failures                             []importer.RowFailure
	Candidates                           []ImportCandidate
}

func (s *DuckLakeStore) PrepareImportWindow(ctx context.Context, window ImportWindowInput) (*PreparedImportChunk, error) {
	fingerprint, err := visitImportWindow(ctx, window, nil)
	if err != nil {
		return nil, err
	}
	prepared, err := s.prepareImport(ctx, window.Input, fingerprint, &window)
	var sqliteErr *sqlite.Error
	if errors.As(err, &sqliteErr) && sqliteErr.Code()&0xff == sqlite3.SQLITE_FULL {
		return nil, errors.Join(ErrImportBatchCapacity, err)
	}
	return prepared, err
}

// The first pass validates and binds every range before checking prior proof;
// the reducer repeats the pass, rejecting a changed replay before upload.
func visitImportWindow(ctx context.Context, window ImportWindowInput, visit func(ImportChunkInput) error) (string, error) {
	input := window.Input
	k := input.Key
	shape := ProjectWriteFence{Key: k.Scope.Key, StreamID: k.Scope.StreamID, Epoch: 1, AcquisitionID: "preparation"}
	if k.PolicyVersion != 3 || window.Ranges == nil || len(input.Candidates)+len(input.Failures)+len(input.Samples) != 0 ||
		k.Start < 0 || k.ExpectedEnd < k.Start || k.ExpectedEnd-k.Start > importer.MaxWindowDecodedBytes ||
		!(k.Phase == "bytes" || k.Phase == "final-bytes" || k.Phase == "finalize") || (k.ExpectedEnd == k.Start) != (k.Phase == "finalize") ||
		input.Previous.Generation < 0 || input.Previous.Generation == math.MaxInt64 || input.Previous.Offset != k.Start || input.Previous.Completed ||
		input.Previous.LineNumber < 0 || input.LineNumber == math.MaxInt64 || input.LineNumber < input.Previous.LineNumber ||
		!validImportCounts(input.Previous.Counts) || len(input.Previous.Samples) > importer.MaxSamples ||
		!validNativeHash(input.InputSHA256) || !validImportParserRef(input.Parser) ||
		(input.Previous.Generation > 0 && !validImportParserRef(input.Previous.Parser)) ||
		input.Parsed.Rows > int64(importer.MaxWindowRows) || input.Parsed.Rows < 0 ||
		window.Candidates < 0 || int64(window.Candidates) > input.Parsed.Rows ||
		input.Parsed != (importer.ImportCounts{Rows: int64(window.Candidates) + input.Parsed.Invalid, Invalid: input.Parsed.Invalid}) || input.Parsed.Invalid < 0 {
		return "", ErrImportChunkConflict
	}
	if input.Previous.Generation == 0 && (k.Start != 0 || input.Previous.LineNumber != 0 || input.Previous.Parser != (ImmutableObjectRef{}) ||
		input.Previous.Counts != (importer.ImportCounts{}) || len(input.Previous.Samples) != 0) {
		return "", ErrImportChunkConflict
	}
	h := sha256.New()
	enc := json.NewEncoder(h)
	logicalInput := input
	logicalInput.Previous.Parser.VersionID = ""
	logicalInput.Parser.VersionID = ""
	if err := enc.Encode(struct {
		Version int
		Input   ImportChunkInput
	}{3, logicalInput}); err != nil {
		return "", err
	}
	digest := importer.NewWindowDigest()
	offset, line := input.Previous.Offset, input.Previous.LineNumber
	lastPosition := line
	var ranges, candidates int
	var counts importer.ImportCounts
	err := window.Ranges(ctx, func(r ImportWindowRange) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		ranges++
		if ranges > importer.MaxWindowRanges || r.Start != offset || r.End < r.Start || r.End > k.ExpectedEnd ||
			r.PreviousLine != line || r.LineNumber < line || r.LineNumber > input.LineNumber ||
			(r.Start == r.End && !(k.Phase == "finalize" && ranges == 1)) {
			return ErrImportChunkConflict
		}
		if err := digest.Add(r.Start, r.End, r.InputSHA256); err != nil {
			return err
		}
		part := input
		part.Key.PolicyVersion = 2
		part.Key.Start, part.Key.ExpectedEnd = r.Start, r.End
		part.Key.Phase = "bytes"
		if r.End == k.ExpectedEnd {
			part.Key.Phase = k.Phase
		}
		part.InputSHA256, part.LineNumber = r.InputSHA256, r.LineNumber
		part.Previous = ImportFileCheckpoint{Generation: 1, Offset: r.Start, LineNumber: r.PreviousLine}
		if ranges == 1 {
			part.Previous = input.Previous
		}
		part.Parsed, part.Candidates, part.Failures, part.Samples = r.Parsed, r.Candidates, r.Failures, r.Samples
		fingerprint, err := validateImportInput(shape, part, EventIDReservation{fence: shape, batchID: part.Key.ID(), ids: make([]int64, len(r.Candidates))})
		if err != nil {
			return err
		}
		if err := enc.Encode(fingerprint); err != nil {
			return err
		}
		if len(r.Candidates) > 0 && r.Candidates[0].Position <= lastPosition || len(r.Failures) > 0 && r.Failures[0].Position <= lastPosition {
			return ErrImportChunkConflict
		}
		if len(r.Candidates) > 0 {
			lastPosition = max(lastPosition, r.Candidates[len(r.Candidates)-1].Position)
		}
		if len(r.Failures) > 0 {
			lastPosition = max(lastPosition, r.Failures[len(r.Failures)-1].Position)
		}
		counts, err = addImportCounts(counts, r.Parsed)
		if err != nil {
			return err
		}
		candidates += len(r.Candidates)
		if counts.Rows > input.Parsed.Rows || candidates > window.Candidates {
			return ErrImportChunkConflict
		}
		offset, line = r.End, r.LineNumber
		if visit != nil {
			return visit(part)
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	if ranges == 0 || offset != k.ExpectedEnd || line != input.LineNumber || counts != input.Parsed || candidates != window.Candidates || digest.Sum() != input.InputSHA256 {
		return "", ErrImportChunkConflict
	}
	return fmt.Sprintf("%x", h.Sum(nil)), nil
}

const (
	maxImportWindowFiles             = 4096
	maxImportWindowDeletionPositions = 1_000_000
)

func (s *DuckLakeStore) reduceImportWindow(ctx context.Context, tx *sql.Tx, p *PreparedImportChunk, window ImportWindowInput, starts []int64) ([]directFile, directDeletions, error) {
	input := window.Input
	if err := p.catalog.enableImportScratch(s.Root); err != nil {
		return nil, nil, err
	}
	p.catalog.importScratch.limit = maxImportWindowParquetScratchBytes
	overlay, err := openImportWindowOverlay(ctx, p.catalog.importScratch.dir)
	if err != nil {
		return nil, nil, err
	}
	defer overlay.close()
	budget, err := importSampleBudget(ctx, tx, input.Key.JobID)
	if err != nil {
		return nil, nil, err
	}
	at := s.liveCommitTime()
	p.outcome = ImportChunkOutcome{Key: input.Key, ManifestSHA256: input.ManifestSHA256, SourceID: input.SourceID, Format: input.Format, InputSHA256: input.InputSHA256, Previous: input.Previous, AccountedAt: at,
		Next: ImportFileCheckpoint{Generation: input.Previous.Generation + 1, Offset: input.Key.ExpectedEnd, LineNumber: input.LineNumber, Completed: input.Key.Phase != "bytes", Parser: input.Parser, Samples: append([]importer.ImportRowSample(nil), input.Previous.Samples...)}}
	var files []directFile
	position := 0
	fingerprint, err := visitImportWindow(ctx, window, func(part ImportChunkInput) error {
		known, err := overlay.heads(ctx, tx, part.Candidates, func(candidates []ImportCandidate) map[string]int64 {
			var known map[string]int64
			known, p.receiptIndex = s.importReceipts.lookup(ctx, tx, p.key.Scope, p.high, candidates)
			return known
		})
		if err != nil {
			return err
		}
		identities, err := overlay.identities(ctx, tx, part.Candidates, known)
		if err != nil {
			return err
		}
		ids := make([]int64, len(part.Candidates))
		for i := range ids {
			ids[i] = starts[position/int(SharedEventIDBlockSize)] + int64(position)%SharedEventIDBlockSize
			position++
		}
		// Each subrange has the same parser-sample priority and remaining job
		// budget as v2. No subrange checkpoint becomes externally visible.
		part.Previous.Counts = importer.ImportCounts{}
		part.Previous.Samples = nil
		outcome, accepted, identities, exceptions, err := reduceHistoricalImport(part, EventIDReservation{ids: ids}, at, known, identities, budget)
		if err != nil {
			return err
		}
		p.outcome.Delta, err = addImportCounts(p.outcome.Delta, outcome.Delta)
		if err != nil {
			return err
		}
		p.outcome.Samples = append(p.outcome.Samples, outcome.Samples...)
		budget -= len(outcome.Samples)
		p.exceptions += exceptions
		if err := overlay.persist(ctx, accepted, identities); err != nil {
			return err
		}
		if len(outcome.Rows) > 0 {
			if err := stageImportReceiptPage(ctx, p, outcome.Rows); err != nil {
				return err
			}
		}
		eventFiles, err := p.catalog.stageHistoricalPeriodEvents(ctx, accepted)
		if err != nil {
			return err
		}
		files = append(files, eventFiles...)
		if len(files) > maxImportWindowFiles {
			return ErrImportBatchCapacity
		}
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	if fingerprint != p.fingerprint {
		return nil, nil, ErrImportChunkConflict
	}
	p.outcome.Next.Counts, err = addImportCounts(input.Previous.Counts, p.outcome.Delta)
	if err != nil {
		return nil, nil, err
	}
	p.outcome.Next.Samples = append(p.outcome.Next.Samples, p.outcome.Samples...)
	deletions := make(directDeletions)
	err = overlay.visitDirty(ctx, func(state *historicalBatchState) error {
		batch, err := state.stageHistoricalImportWithBatches(ctx, p.catalog, deletions, true)
		if err != nil {
			return err
		}
		files = append(files, batch...)
		if len(files) > maxImportWindowFiles || len(deletions) > maxImportWindowFiles {
			return ErrImportBatchCapacity
		}
		positions := 0
		for _, d := range deletions {
			positions += len(d.positions)
		}
		if positions > maxImportWindowDeletionPositions {
			return ErrImportBatchCapacity
		}
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	return files, deletions, nil
}

var errImportWindowOverlay = errors.New("invalid historical import window overlay")
