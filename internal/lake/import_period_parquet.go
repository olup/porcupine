package lake

import (
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/apache/arrow-go/v18/parquet"
	"golang.org/x/sync/errgroup"
)

const (
	importParquetEncodeWorkers = 2
	importParquetFileRows      = 100_000
	// Reserve room for encoded pages and footer beyond the decoded estimate.
	importParquetInputBytes            = 60 << 20
	maxImportScratchBytes              = 1 << 30
	maxImportWindowParquetScratchBytes = 4 << 30
)

type directImportScratch struct {
	dir   string
	bytes atomic.Int64
	limit int64
}

func importScratchRoot(root string) string {
	return filepath.Join(root, ".import-scratch")
}

// Called only under the exclusive local store owner lock. No prepared
// object survives a process restart: the durable upload ledger owns PUTs.
func resetImportScratch(root string) error {
	return os.RemoveAll(importScratchRoot(root))
}

func (c *directCatalog) enableImportScratch(root string) error {
	if c.importScratch != nil {
		return errors.New("import scratch already enabled")
	}
	parent := importScratchRoot(root)
	if err := os.MkdirAll(parent, 0700); err != nil {
		return err
	}
	dir, err := os.MkdirTemp(parent, "prepare-")
	if err != nil {
		return err
	}
	c.importScratch = &directImportScratch{dir: dir, limit: maxImportScratchBytes}
	return nil
}

type directImportParquetSink struct {
	file    *os.File
	scratch *directImportScratch
	size    int64
	err     error
}

func (b *directImportParquetSink) reserve(length int) error {
	if length > maxDirectParquetFileBytes {
		return directUnsupported(directFallbackFileSize, "staged import Parquet exceeds the direct file byte limit")
	}
	return nil
}

func (b *directImportParquetSink) Write(p []byte) (int, error) {
	if b.err != nil {
		return 0, b.err
	}
	if b.err = b.reserve(int(b.size) + len(p)); b.err != nil {
		return 0, b.err
	}
	nbytes := int64(len(p))
	for {
		prior := b.scratch.bytes.Load()
		if nbytes > b.scratch.limit-prior {
			b.err = ErrImportBatchCapacity
			return 0, b.err
		}
		if b.scratch.bytes.CompareAndSwap(prior, prior+nbytes) {
			break
		}
	}
	n, err := b.file.Write(p)
	b.size += int64(n)
	b.scratch.bytes.Add(int64(n) - nbytes)
	b.err = err
	return n, err
}

func (b *directImportParquetSink) sinkError() error { return b.err }

func (b *directImportParquetSink) sizeAndFooter() (int64, int64, error) {
	var trailer [8]byte
	if b.size < int64(len(trailer)) {
		return 0, 0, errors.New("truncated import Parquet output")
	}
	if _, err := b.file.ReadAt(trailer[:], b.size-int64(len(trailer))); err != nil {
		return 0, 0, err
	}
	if string(trailer[4:]) != "PAR1" {
		return 0, 0, errors.New("invalid import Parquet footer")
	}
	return b.size, int64(binary.LittleEndian.Uint32(trailer[:4])), nil
}

func (c *directCatalog) stageImportScratchParquet(ctx context.Context, table *directTable, columns []directColumn, rows [][]any, partitions []string, deletion bool, props *parquet.WriterProperties) (f directFile, err error) {
	if err := ctx.Err(); err != nil {
		return directFile{}, err
	}
	out, err := os.CreateTemp(c.importScratch.dir, "*.parquet")
	if err != nil {
		return directFile{}, err
	}
	buf := directImportParquetSink{file: out, scratch: c.importScratch}
	defer func() {
		err = errors.Join(err, out.Close())
		if err != nil {
			_ = os.Remove(out.Name())
			c.importScratch.bytes.Add(-buf.size)
		}
	}()
	f, err = encodeDirectParquet(ctx, columns, rows, &buf, props)
	if err != nil {
		return directFile{}, fmt.Errorf("encode %s Parquet: %w", table.name, err)
	}
	f, err = c.nameStagedParquet(f, table, partitions, deletion)
	if err != nil {
		return directFile{}, err
	}
	f.scratchPath = out.Name()
	return f, nil
}

func (f directFile) validateStagedObject() error {
	if f.scratchPath != "" {
		stat, err := os.Stat(f.scratchPath)
		if err == nil && stat.Mode().IsRegular() && f.size > 0 && f.size == stat.Size() && len(f.data) == 0 {
			return nil
		}
		return errors.New("invalid prepared import scratch object")
	}
	if len(f.data) == 0 || f.size != int64(len(f.data)) {
		return errors.New("invalid prepared import object")
	}
	return nil
}

// The source batch already owns bounded, normalized events. Sort only their
// indices, then materialize at most two active Parquet batches and the next
// batch in the producer. The completed file payloads live on scratch, not in
// heap buffers or PostgreSQL. All files still install with the source cursor.
func (c *directCatalog) stageHistoricalPeriodEvents(ctx context.Context, events []PreparedLakeProjection) ([]directFile, error) {
	return c.stageHistoricalPeriodEventsWithLimit(ctx, events, importParquetInputBytes)
}

func (c *directCatalog) stageHistoricalPeriodEventsWithLimit(ctx context.Context, events []PreparedLakeProjection, byteLimit int64) ([]directFile, error) {
	if len(events) == 0 {
		return nil, nil
	}
	if c.importScratch == nil {
		return nil, errors.New("historical period staging requires import scratch")
	}
	heads, table := c.tables["heads"], c.tables["current_events"]
	if heads == nil || table == nil || !table.year.valid || !table.month.valid || table.year.id != table.month.id {
		return nil, errors.New("direct import requires heads and year/month partitions on current_events")
	}
	order := make([]int, len(events))
	uuids := make([]string, len(events))
	for i, prepared := range events {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if year := prepared.timestamp.UTC().Year(); year < 1 || year > 9999 {
			return nil, directUnsupported(directFallbackLayout, "event occurrence year outside supported partition range")
		}
		order[i], uuids[i] = i, liveEventText(prepared.projection.UUID)
	}
	group, encodeCtx := errgroup.WithContext(ctx)
	group.SetLimit(importParquetEncodeWorkers)
	var results []*[]directFile
	produce := func(table *directTable, order []int, partitions []string, makeRow func(PreparedLakeProjection) []any) error {
		var rows [][]any
		var size int64
		emit := func() {
			if len(rows) == 0 {
				return
			}
			batch := rows
			out := new([]directFile)
			results = append(results, out)
			group.Go(func() error {
				if err := encodeCtx.Err(); err != nil {
					return err
				}
				var err error
				*out, err = c.stageImportParquetBatch(encodeCtx, table, batch, partitions)
				return err
			})
			rows, size = nil, 0
		}
		for _, idx := range order {
			if err := encodeCtx.Err(); err != nil {
				return err
			}
			row := makeRow(events[idx])
			bytes := directParquetRowBytes(row)
			if len(rows) == importParquetFileRows || size+bytes > byteLimit {
				emit()
			}
			rows = append(rows, row)
			size += bytes
		}
		emit()
		return nil
	}
	slices.SortFunc(order, func(a, b int) int {
		if result := strings.Compare(uuids[a], uuids[b]); result != 0 {
			return result
		}
		return cmp.Compare(events[a].projection.ID, events[b].projection.ID)
	})
	err := produce(heads, order, nil, directEventHeadRow)
	if err == nil {
		slices.SortFunc(order, func(a, b int) int {
			if result := events[a].timestamp.Compare(events[b].timestamp); result != 0 {
				return result
			}
			return cmp.Compare(events[a].projection.ID, events[b].projection.ID)
		})
		for start := 0; start < len(order); {
			period := events[order[start]].timestamp.UTC()
			year, month := period.Year(), period.Month()
			end := start + 1
			for end < len(order) && sameImportPeriod(events[order[end]].timestamp, year, month) {
				end++
			}
			err = produce(table, order[start:end], []string{strconv.Itoa(year), strconv.Itoa(int(month))}, directEventRow)
			if err != nil {
				break
			}
			start = end
		}
	}
	if encodeErr := group.Wait(); encodeErr != nil {
		return nil, encodeErr
	}
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var files []directFile
	for _, out := range results {
		files = append(files, (*out)...)
	}
	return files, nil
}

func sameImportPeriod(timestamp time.Time, year int, month time.Month) bool {
	timestamp = timestamp.UTC()
	return timestamp.Year() == year && timestamp.Month() == month
}

func (c *directCatalog) stageImportParquetBatch(ctx context.Context, table *directTable, rows [][]any, partitions []string) ([]directFile, error) {
	f, err := c.stageParquetWithProperties(ctx, table, table.columns, rows, partitions, false, directCompactionParquetWriterProperties(table.columns))
	if err == nil {
		return []directFile{f}, nil
	}
	// Large or poorly compressible rows can overflow the encoded file cap
	// despite the decoded estimate. Retry smaller contiguous ranges so the
	// complete period stays sorted and we never exceed the reader's file cap.
	if len(rows) < 2 || DirectLiveFallbackReason(err) != directFallbackFileSize {
		return nil, err
	}
	middle := len(rows) / 2
	left, err := c.stageImportParquetBatch(ctx, table, rows[:middle], partitions)
	if err != nil {
		return nil, err
	}
	right, err := c.stageImportParquetBatch(ctx, table, rows[middle:], partitions)
	if err != nil {
		return nil, err
	}
	return append(left, right...), nil
}
