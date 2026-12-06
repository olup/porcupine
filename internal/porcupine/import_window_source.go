package porcupine

import (
	"bufio"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"

	"github.com/olup/porcupine/internal/importer"
	lakeapi "github.com/olup/porcupine/internal/lake"
)

// Scratch holds only private, uncommitted parser outputs. The native store
// owner lock permits its import scratch root to be reset on process restart.
type importWindowSpool struct {
	dir       string
	files     []string
	remaining int64
}

func newImportWindowSpool(root string, limit int64) (*importWindowSpool, error) {
	parent := filepath.Join(root, ".import-scratch")
	if err := os.MkdirAll(parent, 0700); err != nil {
		return nil, err
	}
	dir, err := os.MkdirTemp(parent, "source-window-")
	if err != nil {
		return nil, err
	}
	return &importWindowSpool{dir: dir, remaining: limit}, nil
}

var errImportWindowScratchLimit = errors.New("import window source scratch limit reached")

type importSpoolWriter struct {
	ctx  context.Context
	w    io.Writer
	left int64
}

func (w *importSpoolWriter) Write(p []byte) (int, error) {
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}
	if int64(len(p)) > w.left {
		return 0, errImportWindowScratchLimit
	}
	n, err := w.w.Write(p)
	w.left -= int64(n)
	return n, err
}

func (s *importWindowSpool) append(ctx context.Context, r lakeapi.ImportWindowRange) error {
	path := filepath.Join(s.dir, fmt.Sprintf("%03d.jsonl", len(s.files)))
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	buffer := bufio.NewWriterSize(f, 256<<10)
	w := importSpoolWriter{ctx: ctx, w: buffer, left: s.remaining}
	err = encodeImportSpoolRange(&w, r)
	if err == nil {
		err = ctx.Err()
	}
	if err == nil {
		err = buffer.Flush()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		// Do not retain a partial range when the window has reached its limit.
		if removeErr := os.Remove(path); removeErr != nil {
			return removeErr
		}
		return err
	}
	s.remaining = w.left
	s.files = append(s.files, path)
	return nil
}

func (s *importWindowSpool) replay(ctx context.Context, yield func(lakeapi.ImportWindowRange) error) error {
	for _, path := range s.files {
		if err := ctx.Err(); err != nil {
			return err
		}
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		r, err := decodeImportSpoolRange(ctx, f)
		err = errors.Join(err, f.Close())
		if err != nil {
			return err
		}
		if err := yield(r); err != nil {
			return err
		}
	}
	return nil
}

// The scratch format is deliberately deterministic: range headers and candidates
// are ordered JSON records, and raw JSON fields are encoded as bytes to preserve
// their exact input representation. Scratch size is a frozen source cut, so an
// encoder whose type IDs depend on runtime state must not choose that boundary.
// Changing these record bytes requires a new policy version.
type importSpoolHeader struct {
	Range      lakeapi.ImportWindowRange
	Candidates int
}

type importSpoolCandidate struct {
	Candidate                                                        lakeapi.ImportCandidate
	EventProperties, EventContext, PersonProperties, MetadataContext []byte
}

func encodeImportSpoolRange(w io.Writer, r lakeapi.ImportWindowRange) error {
	enc := json.NewEncoder(w)
	candidates := r.Candidates
	r.Candidates = nil
	if err := enc.Encode(importSpoolHeader{Range: r, Candidates: len(candidates)}); err != nil {
		return err
	}
	for _, c := range candidates {
		if c.Row.Event.IdentitySnapshot != "" {
			return errors.New("unexpected import source identity snapshot")
		}
		value := importSpoolCandidate{
			EventProperties:  c.Row.Event.Properties,
			EventContext:     c.Row.Event.Context,
			PersonProperties: c.Row.Person.Properties,
		}
		c.Row.Event.Properties, c.Row.Event.Context, c.Row.Person.Properties = nil, nil, nil
		if c.Row.Ingestion != nil {
			metadata := *c.Row.Ingestion
			value.MetadataContext = metadata.Context
			metadata.Context = nil
			c.Row.Ingestion = &metadata
		}
		value.Candidate = c
		if err := enc.Encode(value); err != nil {
			return err
		}
	}
	return nil
}

func decodeImportSpoolRange(ctx context.Context, r io.Reader) (lakeapi.ImportWindowRange, error) {
	dec := json.NewDecoder(r)
	var header importSpoolHeader
	if err := dec.Decode(&header); err != nil {
		return lakeapi.ImportWindowRange{}, err
	}
	if header.Candidates < 0 || header.Candidates > importer.HostedBatchPolicy().MaxRows || len(header.Range.Candidates) != 0 {
		return lakeapi.ImportWindowRange{}, errors.New("invalid import scratch range")
	}
	if header.Candidates > 0 {
		header.Range.Candidates = make([]lakeapi.ImportCandidate, 0, header.Candidates)
	}
	for range header.Candidates {
		if err := ctx.Err(); err != nil {
			return lakeapi.ImportWindowRange{}, err
		}
		var value importSpoolCandidate
		if err := dec.Decode(&value); err != nil {
			return lakeapi.ImportWindowRange{}, err
		}
		c := value.Candidate
		c.Row.Event.Properties, c.Row.Event.Context, c.Row.Person.Properties = value.EventProperties, value.EventContext, value.PersonProperties
		if c.Row.Ingestion != nil {
			c.Row.Ingestion.Context = value.MetadataContext
		}
		header.Range.Candidates = append(header.Range.Candidates, c)
	}
	if err := dec.Decode(new(json.RawMessage)); err != io.EOF {
		return lakeapi.ImportWindowRange{}, errors.New("unexpected trailing import scratch data")
	}
	return header.Range, nil
}

func (s *importWindowSpool) close() error { return os.RemoveAll(s.dir) }

// prepareHostedWindow spools bounded parser subranges in verified source order,
// and writes only the final parser checkpoint to remote object storage.
func (m *importManager) prepareHostedWindow(ctx context.Context, p importProject, job storedImportJob) (_ lakeapi.ImportWindowInput, spool *importWindowSpool, err error) {
	if err := m.checkImportExecution(ctx, job); err != nil {
		return lakeapi.ImportWindowInput{}, nil, err
	}
	file, err := importJobFile(job)
	if err != nil {
		return lakeapi.ImportWindowInput{}, nil, err
	}
	reader, err := m.openImportRange(ctx, job)
	if err != nil {
		return lakeapi.ImportWindowInput{}, nil, err
	}
	defer reader.Close()
	spool, err = newImportWindowSpool(m.hosted.native.Root, job.Policy.WindowScratchBytes)
	if err != nil {
		return lakeapi.ImportWindowInput{}, nil, err
	}
	// Caller owns spool on both success and failure.
	batch, candidateCount, err := spoolImportWindow(ctx, job, file, reader, spool)
	if err != nil {
		return lakeapi.ImportWindowInput{}, spool, err
	}
	if err := m.checkImportExecution(ctx, job); err != nil {
		return lakeapi.ImportWindowInput{}, spool, err
	}
	// Reuse the v1/v2 checkpoint writer, with the v3 aggregate metadata and
	// no retained row slices. A range is never separately accepted.
	input, err := m.prepareHostedBatch(ctx, p, job, batch)
	if err != nil {
		return lakeapi.ImportWindowInput{}, spool, err
	}
	return lakeapi.ImportWindowInput{Input: input, Candidates: candidateCount, Ranges: spool.replay}, spool, nil
}

func spoolImportWindow(ctx context.Context, job storedImportJob, file storedImportSourceFile, reader io.Reader, spool *importWindowSpool) (importer.Batch, int, error) {
	// State is local until its complete range has fit in scratch.
	policy := job.Policy
	cut := job.Progress.DecodedOffset
	start := cut
	state := file.ChunkState
	state.FileID, state.Kind, state.Format = file.ID, file.Kind, job.Manifest.Format
	state.LineNumber, state.Counts = job.Progress.LineNumber, job.Progress.Checkpoint.Counts
	previousCounts := state.Counts
	digest := importer.NewWindowDigest()
	source := importer.NewWindowReader(reader)
	var final bool
	var candidateCount int
	for len(spool.files) < policy.WindowRanges && cut-start < policy.WindowDecodedBytes && state.Counts.Rows-previousCounts.Rows < int64(policy.WindowRows) {
		rowsLeft := policy.WindowRows - int(state.Counts.Rows-previousCounts.Rows)
		bytesLeft := policy.WindowDecodedBytes - (cut - start)
		batch, err := source.BuildRange(ctx, state, file.DecodedBytes-cut, policy, job.SourceID, rowsLeft, bytesLeft)
		if err != nil {
			return importer.Batch{}, 0, err
		}
		if batch.ConsumedBytes == 0 && !batch.Final {
			return importer.Batch{}, 0, importer.ErrBatchCapacity
		}
		if err := prepareImportBatchSource(job.ProjectID, job.SourceID, &batch); err != nil {
			return importer.Batch{}, 0, err
		}
		r := lakeapi.ImportWindowRange{
			Start: cut, End: cut + batch.ConsumedBytes, PreviousLine: state.LineNumber, LineNumber: batch.State.LineNumber,
			InputSHA256: batch.InputSHA256,
			Parsed:      importer.ImportCounts{Rows: batch.State.Counts.Rows - state.Counts.Rows, Invalid: batch.State.Counts.Invalid - state.Counts.Invalid},
			Failures:    batch.Failures, Samples: batch.Samples,
			Candidates: make([]lakeapi.ImportCandidate, len(batch.Rows)),
		}
		slices.SortFunc(r.Failures, func(a, b importer.RowFailure) int { return cmp.Compare(a.Position, b.Position) })
		for i, row := range batch.Rows {
			row.Event.ProjectID, row.Event.SourceID = job.ProjectID, job.SourceID
			r.Candidates[i] = lakeapi.ImportCandidate{Position: batch.Positions[i], Row: row}
		}
		if err := spool.append(ctx, r); err != nil {
			if errors.Is(err, errImportWindowScratchLimit) {
				if len(spool.files) == 0 {
					return importer.Batch{}, 0, importer.ErrBatchCapacity
				}
				break
			}
			return importer.Batch{}, 0, err
		}
		if err := digest.Add(r.Start, r.End, r.InputSHA256); err != nil {
			return importer.Batch{}, 0, err
		}
		candidateCount += len(r.Candidates)
		cut, state, final = r.End, batch.State, batch.Final
		if final {
			break
		}
	}
	if len(spool.files) == 0 {
		return importer.Batch{}, 0, importer.ErrBatchCapacity
	}
	return importer.Batch{
		Chunk:         importer.Chunk{State: state},
		ConsumedBytes: cut - start, InputSHA256: digest.Sum(), Final: final,
	}, candidateCount, nil
}
