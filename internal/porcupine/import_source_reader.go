package porcupine

import (
	"bytes"
	"context"
	"errors"
	"io"

	"github.com/olup/porcupine/internal/importer"
	"github.com/olup/porcupine/internal/importsource"
)

// A reader holds at most one decoded block. Every byte in that window has
// passed encoded digest, gzip framing/CRC and decoded digest validation before
// it is made visible to the parser, including when resuming inside a block.
type importRangeReader struct {
	ctx         context.Context
	manager     *importManager
	job         storedImportJob
	file        storedImportSourceFile
	nextOrdinal int64
	offset      int64
	window      *bytes.Reader
	closed      bool
}

func (m *importManager) openImportRange(ctx context.Context, job storedImportJob) (io.ReadCloser, error) {
	if m.sourceStore == nil || job.SourceStoreID != m.sourceStore.ID() {
		return nil, errors.New("import source provider unavailable")
	}
	file, err := importJobFile(job)
	if err != nil {
		return nil, err
	}
	if job.Progress.DecodedOffset < 0 || job.Progress.DecodedOffset > file.DecodedBytes {
		return nil, errors.New("invalid import source cursor")
	}
	return &importRangeReader{ctx: ctx, manager: m, job: job, file: file, offset: job.Progress.DecodedOffset, nextOrdinal: job.Progress.DecodedOffset / importer.SourceBlockBytes}, nil
}
func (r *importRangeReader) Read(p []byte) (int, error) {
	if r.closed {
		return 0, io.ErrClosedPipe
	}
	if len(p) == 0 {
		return 0, nil
	}
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	for r.window == nil || r.window.Len() == 0 {
		if r.offset == r.file.DecodedBytes {
			return 0, io.EOF
		}
		blocks, err := r.manager.sourceBlocks(r.ctx, r.job, r.file.ID, r.nextOrdinal-1, 1)
		if err != nil {
			return 0, err
		}
		if len(blocks) != 1 || blocks[0].Block.Ordinal != r.nextOrdinal {
			return 0, importsource.ErrIntegrity
		}
		block := blocks[0]
		if block.Ref.SHA256 != block.Block.EncodedSHA256 || block.Ref.Bytes != block.Block.EncodedBytes {
			return 0, importsource.ErrIntegrity
		}
		input, err := r.manager.sourceStore.Open(r.ctx, r.job.SourceScope, block.Ref)
		if err != nil {
			return 0, err
		}
		var decoded bytes.Buffer
		decoded.Grow(int(block.Block.DecodedBytes))
		err = importer.DecodeSourceBlock(r.ctx, input, block.Block, &decoded)
		err = errors.Join(err, input.Close())
		if err != nil {
			return 0, err
		}
		skip := r.offset - r.nextOrdinal*importer.SourceBlockBytes
		if skip < 0 || skip >= int64(decoded.Len()) || r.nextOrdinal >= r.file.BlockCount {
			return 0, importsource.ErrIntegrity
		}
		r.window = bytes.NewReader(decoded.Bytes()[skip:])
		r.nextOrdinal++
	}
	n, err := r.window.Read(p)
	r.offset += int64(n)
	if r.offset > r.file.DecodedBytes {
		return 0, importsource.ErrIntegrity
	}
	return n, err
}
func (r *importRangeReader) Close() error { r.closed = true; r.window = nil; return nil }
