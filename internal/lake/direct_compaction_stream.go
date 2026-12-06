package lake

import (
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

const (
	directClosedCompactionRowGroupRows = 131_072
	directClosedCompactionFileTarget   = 192 << 20
	directClosedCompactionFileLimit    = 256 << 20
	directClosedCompactionOutputLimit  = 512 << 20
	directCompactionBatchBytes         = 8 << 20
	directClosedCompactionPageBytes    = 256 << 10
)

// Records are appended in bounded batches. The buffered Parquet writer retains
// compressed column chunks until a row group is closed, not the decoded rows.
type directCompactionStream struct {
	columns          []directColumn
	schema           *arrow.Schema
	stats            []directColumnStats
	writer           *pqarrow.FileWriter
	sink             directParquetSink
	rows             int64
	rowGroupRows     int64
	groupRows        int64
	groupBytes       int64
	pendingPageBytes int64
	groupBreak       bool
}

func openDirectCompactionStream(columns []directColumn, sink directParquetSink, rowGroupRows int64) (*directCompactionStream, error) {
	fields := make([]arrow.Field, len(columns))
	for i, col := range columns {
		typ, err := directArrowType(col.kind)
		if err != nil {
			return nil, err
		}
		fields[i] = arrow.Field{Name: col.name, Type: typ, Nullable: col.nullable, Metadata: arrow.MetadataFrom(map[string]string{"PARQUET:field_id": strconv.FormatInt(int64(col.id), 10)})}
	}
	schema := arrow.NewSchema(fields, nil)
	if err := sink.reserve(4); err != nil {
		return nil, err
	}
	var extra []parquet.WriterProperty
	pendingPageBytes := int64(len(columns)) * (parquet.DefaultDataPageSize + parquet.DefaultDictionaryPageSizeLimit)
	if _, closed := sink.(*directCompactionDiskSink); closed {
		// Row-group compressed totals omit dictionaries and incomplete
		// pages. Cap those pending bytes even for very wide shadow schemas.
		extra = append(extra, parquet.WithDataPageSize(directClosedCompactionPageBytes), parquet.WithDictionaryPageSizeLimit(directClosedCompactionPageBytes))
		pendingPageBytes = int64(len(columns)) * 2 * directClosedCompactionPageBytes
	}
	writer, err := newDirectParquetWriter(schema, sink, directCompactionParquetWriterPropertiesWithRows(columns, rowGroupRows, extra...))
	if err != nil {
		return nil, err
	}
	return &directCompactionStream{columns: columns, schema: schema, stats: make([]directColumnStats, len(columns)), writer: writer, sink: sink, rowGroupRows: rowGroupRows, pendingPageBytes: pendingPageBytes}, nil
}

func (w *directCompactionStream) estimatedGroupBytes() int64 {
	return w.writer.RowGroupTotalCompressedBytes() + min(w.groupBytes, w.pendingPageBytes)
}

func compactionBatchBytes(rows [][]any) int64 {
	var bytes int64
	for _, row := range rows {
		bytes += directParquetRowBytes(row)
	}
	return bytes
}

func (w *directCompactionStream) closeGroup() error {
	if w.groupRows == 0 {
		return nil
	}
	w.writer.NewBufferedRowGroup()
	w.groupRows, w.groupBytes = 0, 0
	w.groupBreak = false
	return w.sink.sinkError()
}

func (w *directCompactionStream) appendRows(ctx context.Context, rows [][]any) error {
	for len(rows) > 0 {
		n := min(int(w.rowGroupRows-w.groupRows), len(rows))
		batchBytes := compactionBatchBytes(rows[:n])
		if w.groupRows > 0 && (w.groupBreak || n == 0 || w.groupBytes+batchBytes > 2<<30 || w.estimatedGroupBytes()+batchBytes > 160<<20) {
			if err := w.closeGroup(); err != nil {
				return err
			}
			continue
		}
		if err := w.appendRecord(ctx, rows[:n]); err != nil {
			return err
		}
		rows = rows[n:]
	}
	return nil
}

func (w *directCompactionStream) appendRecord(ctx context.Context, rows [][]any) error {
	builder := array.NewRecordBuilder(memory.DefaultAllocator, w.schema)
	defer builder.Release()
	builder.Reserve(len(rows))
	for _, row := range rows {
		if err := ctx.Err(); err != nil {
			return err
		}
		if len(row) != len(w.columns) {
			return errors.New("compaction output row does not match columns")
		}
		w.groupBytes += directParquetRowBytes(row)
		for i, value := range row {
			if value == nil {
				if !w.columns[i].nullable {
					return fmt.Errorf("compaction column %q requires a value", w.columns[i].name)
				}
				builder.Field(i).AppendNull()
				w.stats[i].nulls++
				continue
			}
			if err := appendDirectValue(builder.Field(i), value); err != nil {
				return err
			}
			w.stats[i].observe(value)
		}
	}
	record := builder.NewRecordBatch()
	defer record.Release()
	if err := errors.Join(w.writer.WriteBuffered(record), w.sink.sinkError()); err != nil {
		return err
	}
	w.rows += int64(len(rows))
	w.groupRows += int64(len(rows))
	return nil
}

func (w *directCompactionStream) finish() (directFile, error) {
	if err := errors.Join(w.writer.Close(), w.sink.sinkError()); err != nil {
		return directFile{}, err
	}
	meta, err := w.writer.FileMetadata()
	if err != nil {
		return directFile{}, err
	}
	for i := range w.stats {
		w.stats[i].formatBounds(w.columns[i].kind)
	}
	for i := 0; i < meta.NumRowGroups(); i++ {
		group := meta.RowGroup(i)
		for j := range w.columns {
			chunk, err := group.ColumnChunk(j)
			if err != nil {
				return directFile{}, err
			}
			w.stats[j].size += chunk.TotalCompressedSize()
		}
	}
	size, footer, err := w.sink.sizeAndFooter()
	if err != nil {
		return directFile{}, err
	}
	return directFile{rows: w.rows, stats: w.stats, size: size, groups: meta.NumRowGroups(), footer: footer}, nil
}

type directCompactionDiskSink struct {
	file     *os.File
	size     int64
	scratch  *directImportScratch
	err      error
	maxBytes int64 // zero retains the full closed-output limit
}

func (b *directCompactionDiskSink) reserve(n int) error {
	limit := int64(directClosedCompactionFileLimit)
	if b.maxBytes > 0 {
		limit = min(limit, b.maxBytes)
	}
	if int64(n) > limit {
		return directCompactionInputBudget("compaction output exceeds the closed event file limit")
	}
	return nil
}

func (b *directCompactionDiskSink) Write(p []byte) (int, error) {
	if b.err == nil {
		b.err = b.reserve(int(b.size) + len(p))
	}
	if b.err != nil {
		return 0, b.err
	}
	nbytes := int64(len(p))
	if b.scratch.bytes.Load()+nbytes > directClosedCompactionOutputLimit {
		b.err = directCompactionInputBudget("compaction exceeds closed event output scratch limit")
		return 0, b.err
	}
	n, err := b.file.Write(p)
	b.size += int64(n)
	b.scratch.bytes.Add(int64(n))
	b.err = err
	return n, err
}

func (b *directCompactionDiskSink) sinkError() error { return b.err }

func (b *directCompactionDiskSink) sizeAndFooter() (int64, int64, error) {
	var trailer [8]byte
	if b.size < 8 {
		return 0, 0, errors.New("truncated compaction Parquet output")
	}
	if _, err := b.file.ReadAt(trailer[:], b.size-8); err != nil {
		return 0, 0, err
	}
	if string(trailer[4:]) != "PAR1" {
		return 0, 0, errors.New("invalid compaction Parquet footer")
	}
	return b.size, int64(binary.LittleEndian.Uint32(trailer[:4])), nil
}

func (c *directCatalog) closedCompactionMarker() string {
	if c.compactionFileTarget > 0 && c.compactionFileTarget < directClosedCompactionFileTarget {
		return directClosedCompactionSmallMarker
	}
	return directClosedCompactionSortMarker
}

func (c *directCatalog) nameCompactionOutput(f directFile, table *directTable, partitions []string, tier int, keys []string, begin, lastSnapshot int64, attempt string) (directFile, error) {
	f, err := c.nameStagedParquet(f, table, partitions, false)
	if err != nil {
		return directFile{}, err
	}
	marker := ""
	if tier >= 2 {
		marker = c.closedCompactionMarker()
	}
	complete := false
	if c.compactionPersons != nil {
		index := len(table.columns) + 3 // row ID, snapshot ID, UTC day precede person_idx
		if index >= len(f.stats) {
			return directFile{}, errors.New("person output missing column statistics")
		}
		stat := f.stats[index]
		complete = stat.nulls == 0 && stat.hasNumber && int64(stat.minNumber^directSignBit) > 0
	}
	f.path = strings.TrimSuffix(f.path, ".parquet") + marker + c.personMarker(tier, complete) + directTypedPropertySuffix(keys) + fmt.Sprintf("-period-%d.parquet", tier)
	if attempt != "" {
		i := strings.LastIndexByte(f.path, '/') + 1 + len("ducklake-")
		f.path = f.path[:i] + attempt + "-" + f.path[i:]
	}
	f.uri, err = c.objectURI(table.path, f.path, true)
	if err != nil {
		return directFile{}, err
	}
	f.stats = f.stats[:len(table.columns)]
	f.begin = begin
	f.partialMax = sql.NullInt64{Int64: lastSnapshot, Valid: true}
	return f, nil
}

func (c *directCatalog) stageSmallEventCompaction(ctx context.Context, table *directTable, columns []directColumn, rows [][]any, partitions []string, materializer *directPropertyMaterializer, keys []string, properties, tier int, begin, lastSnapshot int64, attempt string) (directFile, error) {
	// The small path retains its existing shared in-memory staging limit.
	limit := int64(maxDirectStagedBytes)
	if c.bufferBudget != nil {
		limit = min(limit, c.stageLimit)
	}
	buf := directParquetBuffer{budget: c.bufferBudget, limit: int(limit - c.stagedCapacity)}
	defer buf.release()

	for i, key := range keys {
		columns = append(columns, directTypedPropertyColumn(i, key))
	}
	w, err := openDirectCompactionStream(columns, &buf, 100_000)
	if err != nil {
		return directFile{}, err
	}
	defer w.writer.Close()
	if err := materializer.materializeBatches(ctx, rows, properties, keys, directCompactionBatchBytes, func(batch [][]any) error { return w.appendRows(ctx, batch) }); err != nil {
		return directFile{}, err
	}
	f, err := w.finish()
	if err != nil {
		return directFile{}, err
	}
	f, err = c.nameCompactionOutput(f, table, partitions, tier, keys, begin, lastSnapshot, attempt)
	if err != nil {
		return directFile{}, err
	}
	f.data = buf.data
	c.stagedCapacity += int64(cap(buf.data))
	buf.data = nil
	return f, nil
}

func (c *directCatalog) compactionGroupRows() int64 {
	if c.compactionRowGroupRows > 0 {
		return int64(min(c.compactionRowGroupRows, 1_048_576))
	}
	return directClosedCompactionRowGroupRows
}

type directClosedOutput struct {
	sink   *directCompactionDiskSink
	stream *directCompactionStream
	period time.Time
}
