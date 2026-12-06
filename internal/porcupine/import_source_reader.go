package porcupine

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"

	"github.com/olup/porcupine/internal/importer"
	"github.com/olup/porcupine/internal/importsource"
)

const importSourcePrefetchBlocks = 3

type importDecodedBlock struct {
	data []byte
	err  error
}

type importSourcePrefetch struct {
	cancel context.CancelFunc
	done   chan struct{}
	ready  chan importDecodedBlock
}

// A v1 reader holds one decoded block. For v2/v3, at most three additional blocks
// are fetched and verified concurrently. Both expose only fully verified blocks
// in source order; read-ahead never changes the durable cursor.
type importRangeReader struct {
	ctx         context.Context
	manager     *importManager
	job         storedImportJob
	file        storedImportSourceFile
	nextOrdinal int64
	offset      int64
	window      *bytes.Reader
	prefetch    *importSourcePrefetch
	readErr     error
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

func (r *importRangeReader) decodeBlock(ctx context.Context, block storedImportSourceBlock) ([]byte, error) {
	if block.Ref.SHA256 != block.Block.EncodedSHA256 || block.Ref.Bytes != block.Block.EncodedBytes {
		return nil, importsource.ErrIntegrity
	}
	if err := importer.ValidateSourceBlock(block.Block); err != nil {
		return nil, err
	}
	input, err := r.manager.sourceStore.Open(ctx, r.job.SourceScope, block.Ref)
	if err != nil {
		return nil, err
	}
	var decoded bytes.Buffer
	decoded.Grow(int(block.Block.DecodedBytes))
	err = importer.DecodeSourceBlock(ctx, input, block.Block, &decoded)
	if err = errors.Join(err, input.Close()); err != nil {
		return nil, err
	}
	return decoded.Bytes(), nil
}

func (r *importRangeReader) prefetchPage(ctx context.Context, ready chan<- importDecodedBlock, first int64, count int) error {
	blocks, err := r.manager.sourceBlocks(ctx, r.job, r.file.ID, first-1, count)
	if err != nil {
		return err
	}
	if len(blocks) != count {
		return importsource.ErrIntegrity
	}
	for i, block := range blocks {
		ordinal := first + int64(i)
		if block.Block.Ordinal != ordinal || block.Block.DecodedBytes != min(importer.SourceBlockBytes, r.file.DecodedBytes-ordinal*importer.SourceBlockBytes) {
			return importsource.ErrIntegrity
		}
	}
	pageCtx, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	defer workers.Wait()
	defer cancel()
	var results [importSourcePrefetchBlocks]chan importDecodedBlock
	for i, block := range blocks {
		result := make(chan importDecodedBlock, 1)
		results[i] = result
		workers.Add(1)
		go func() {
			defer workers.Done()
			data, err := r.decodeBlock(pageCtx, block)
			result <- importDecodedBlock{data: data, err: err}
		}()
	}
	for _, result := range results[:count] {
		var block importDecodedBlock
		select {
		case <-ctx.Done():
			return ctx.Err()
		case block = <-result:
		}
		if block.err != nil {
			return block.err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case ready <- block:
		}
	}
	return nil
}

func (r *importRangeReader) startPrefetch(first int64) *importSourcePrefetch {
	ctx, cancel := context.WithCancel(r.ctx)
	p := &importSourcePrefetch{cancel: cancel, done: make(chan struct{}), ready: make(chan importDecodedBlock)}
	go func() {
		defer close(p.done)
		defer close(p.ready)
		for first < r.file.BlockCount {
			count := int(min(importSourcePrefetchBlocks, r.file.BlockCount-first))
			if err := r.prefetchPage(ctx, p.ready, first, count); err != nil {
				select {
				case p.ready <- importDecodedBlock{err: err}:
				case <-ctx.Done():
				}
				return
			}
			first += int64(count)
		}
	}()
	return p
}

func (r *importRangeReader) nextBlock() ([]byte, error) {
	if r.job.Policy.Version >= 2 {
		if r.readErr != nil {
			return nil, r.readErr
		}
		if r.prefetch == nil {
			r.prefetch = r.startPrefetch(r.nextOrdinal)
		}
		var block importDecodedBlock
		select {
		case <-r.ctx.Done():
			return nil, r.ctx.Err()
		case result, ok := <-r.prefetch.ready:
			if !ok {
				return nil, importsource.ErrIntegrity
			}
			block = result
		}
		r.readErr = block.err
		return block.data, block.err
	}
	blocks, err := r.manager.sourceBlocks(r.ctx, r.job, r.file.ID, r.nextOrdinal-1, 1)
	if err != nil {
		return nil, err
	}
	if len(blocks) != 1 || blocks[0].Block.Ordinal != r.nextOrdinal {
		return nil, importsource.ErrIntegrity
	}
	return r.decodeBlock(r.ctx, blocks[0])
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
		decoded, err := r.nextBlock()
		if err != nil {
			return 0, err
		}
		if err := r.ctx.Err(); err != nil {
			return 0, err
		}
		skip := r.offset - r.nextOrdinal*importer.SourceBlockBytes
		if skip < 0 || skip >= int64(len(decoded)) || r.nextOrdinal >= r.file.BlockCount {
			return 0, importsource.ErrIntegrity
		}
		r.window = bytes.NewReader(decoded[skip:])
		r.nextOrdinal++
	}
	n, err := r.window.Read(p)
	r.offset += int64(n)
	if r.offset > r.file.DecodedBytes {
		return 0, importsource.ErrIntegrity
	}
	return n, err
}

func (r *importRangeReader) Close() error {
	r.closed = true
	r.window = nil
	if r.prefetch != nil {
		r.prefetch.cancel()
		<-r.prefetch.done
		r.prefetch = nil
	}
	return nil
}
