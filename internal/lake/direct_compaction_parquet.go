package lake

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"golang.org/x/sync/errgroup"
)

const (
	directCompactionReadWorkers = 4
)

// DuckLake uses DuckDB's reserved field IDs to recover row and snapshot IDs.
var directCompactionRowIDColumn = directColumn{id: 2147483540, name: "_ducklake_internal_row_id", kind: "int64"}

type directCompactionReadBudget struct {
	decoded, pages atomic.Int64
	inputBytes     int64
}

func (b *directCompactionReadBudget) limit() int64 {
	return cmp.Or(b.inputBytes, maxDirectParquetFileBytes)
}

func directCompactionParquetWriterProperties(table string, columns []directColumn) *parquet.WriterProperties {
	options := []parquet.WriterProperty{
		parquet.WithCompression(compress.Codecs.Zstd),
		parquet.WithCompressionLevel(1),
		parquet.WithMaxRowGroupLength(100_000),
		parquet.WithStats(true),
	}
	for _, col := range columns {
		switch col.name {
		case "uuid", "properties", "distinct_id", "message_id", "timestamp", "received_at":
			options = append(options, parquet.WithDictionaryFor(col.name, false))
			if table == "heads" && col.name == "received_at" && col.kind == "varchar" {
				options = append(options, parquet.WithEncodingFor(col.name, parquet.Encodings.DeltaByteArray))
			}
		case "id", "event_id", "timestamp_ms", "received_at_ms", "event_time", "pos", directCompactionRowIDColumn.name:
			if col.kind == "int64" || col.kind == "timestamptz" {
				options = append(options,
					parquet.WithDictionaryFor(col.name, false),
					parquet.WithEncodingFor(col.name, parquet.Encodings.DeltaBinaryPacked))
			}
		}
	}
	return parquet.NewWriterProperties(options...)
}

func (c *directCatalog) stageCompaction(ctx context.Context, inputs []directCompactionInput) (directFile, error) {
	if len(inputs) < 2 || inputs[0].table == nil {
		return directFile{}, directUnsupported(directFallbackLayout, "compaction requires at least two files of one table")
	}
	table := inputs[0].table
	partitions := inputs[0].partitions
	columns := append(slices.Clone(table.columns), directCompactionRowIDColumn, directDeleteSnapshotColumn)
	rowIDIndex := len(columns) - 2
	columns[len(columns)-1].nullable = false
	rowBytes := int64(directParquetCellBytes * len(columns))
	budget := directCompactionReadBudget{inputBytes: c.compactionInputBytes}
	limit := budget.limit()
	var rows, compressedBytes int64
	begin, lastSnapshot := inputs[0].begin, inputs[0].begin
	for _, input := range inputs {
		if input.table != table || !slices.Equal(input.partitions, partitions) || len(input.deletes) != 0 {
			return directFile{}, directUnsupported(directFallbackLayout, "compaction inputs differ in table, partition or deletion state")
		}
		if input.begin < 0 || input.partialMax.Valid && input.partialMax.Int64 < input.begin {
			return directFile{}, directUnsupported(directFallbackParquet, "invalid compaction input snapshot bounds")
		}
		if input.rows <= 0 || input.rows > limit/rowBytes-rows ||
			input.size <= 0 || input.size > limit-compressedBytes {
			return directFile{}, directUnsupported(directFallbackFileSize, "compaction exceeds the Parquet input limit")
		}
		rows += input.rows
		compressedBytes += input.size
		begin = min(begin, input.begin)
		lastSnapshot = max(lastSnapshot, input.begin)
		if input.partialMax.Valid {
			lastSnapshot = max(lastSnapshot, input.partialMax.Int64)
		}
	}

	budget.decoded.Store(rows * rowBytes)
	batches := make([][][]any, len(inputs))
	group, readCtx := errgroup.WithContext(ctx)
	group.SetLimit(directCompactionReadWorkers)
	for i, input := range inputs {
		group.Go(func() error {
			if err := readCtx.Err(); err != nil {
				return err
			}
			reader, err := c.fetchParquet(readCtx, input.uri, input.size)
			if err != nil {
				return err
			}
			defer reader.Close()
			batches[i], err = readCompactionParquet(readCtx, reader, input, columns, &budget)
			if err != nil {
				return fmt.Errorf("read compaction %s file %d: %w", table.name, input.id, err)
			}
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return directFile{}, err
	}
	merged := make([][]any, 0, rows)
	rowIDs := make(map[int64]struct{}, rows)
	for _, batch := range batches {
		for _, row := range batch {
			rowID := row[rowIDIndex].(int64)
			if _, found := rowIDs[rowID]; found {
				return directFile{}, directUnsupported(directFallbackParquet, "compaction inputs contain duplicate row IDs")
			}
			rowIDs[rowID] = struct{}{}
		}
		merged = append(merged, batch...)
	}

	eventTime := -1
	if table.name == "current_events" {
		eventTime = slices.IndexFunc(table.columns, func(column directColumn) bool { return column.name == "event_time" })
		if eventTime < 0 {
			return directFile{}, directUnsupported(directFallbackLayout, "event compaction requires event_time")
		}
	}
	slices.SortFunc(merged, func(a, b []any) int {
		if eventTime >= 0 {
			left, leftValid := a[eventTime].(time.Time)
			right, rightValid := b[eventTime].(time.Time)
			switch {
			case leftValid && rightValid:
				if comparison := left.Compare(right); comparison != 0 {
					return comparison
				}
			case leftValid:
				return -1
			case rightValid:
				return 1
			}
		}
		return cmp.Compare(a[rowIDIndex].(int64), b[rowIDIndex].(int64))
	})
	result, err := c.stageParquetWithProperties(ctx, table, columns, merged, partitions, false, directCompactionParquetWriterProperties(table.name, columns))
	if err != nil {
		return directFile{}, err
	}
	result.begin = begin
	result.partialMax = sql.NullInt64{Int64: lastSnapshot, Valid: true}
	result.stats = result.stats[:len(table.columns)]
	return result, nil
}

func readCompactionParquet(ctx context.Context, reader *file.Reader, input directCompactionInput, columns []directColumn, budget *directCompactionReadBudget) (rows [][]any, err error) {
	if err := validateCompactionParquet(reader, input, columns, budget); err != nil {
		return nil, err
	}
	defer func() {
		if cause := recover(); cause != nil {
			if cause != errDirectCompactionArrowBudget {
				panic(cause)
			}
			rows, err = nil, errDirectCompactionArrowBudget
		}
	}()
	rowIDIndex, snapshotIndex := len(columns)-2, len(columns)-1
	maxSnapshot := input.begin
	if input.partialMax.Valid {
		maxSnapshot = input.partialMax.Int64
	}
	rows = make([][]any, 0, input.rows)
	err = scanDirectParquet(ctx, reader, input.directFile, columns, nil, &directCompactionAllocator{limit: int(budget.limit()) / directCompactionReadWorkers}, func(row directReadRow) error {
		if row.Values[rowIDIndex] == nil {
			if row.Position > math.MaxInt64-input.rowIDStart.Int64 {
				return directUnsupported(directFallbackParquet, "compaction input row ID overflows")
			}
			row.Values[rowIDIndex] = input.rowIDStart.Int64 + row.Position
		}
		if row.Values[snapshotIndex] == nil {
			row.Values[snapshotIndex] = input.begin
		}
		rowID := row.Values[rowIDIndex].(int64)
		snapshot := row.Values[snapshotIndex].(int64)
		if rowID < 0 || snapshot < input.begin || snapshot > maxSnapshot {
			return directUnsupported(directFallbackParquet, "compaction input has an invalid row ID or snapshot ID")
		}
		var stringsBytes int64
		for _, value := range row.Values {
			if s, ok := value.(string); ok {
				stringsBytes += int64(len(s))
			}
		}
		if budget.decoded.Add(stringsBytes) > budget.limit() {
			return directUnsupported(directFallbackFileSize, "decoded compaction input exceeds the Parquet input limit")
		}
		for i, value := range row.Values {
			if s, ok := value.(string); ok {
				row.Values[i] = strings.Clone(s)
			}
		}
		rows = append(rows, row.Values)
		return nil
	})
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if errors.Is(err, ErrDirectLiveUnsupported) {
			return nil, err
		}
		return nil, directUnsupported(directFallbackParquet, err.Error())
	}
	return rows, nil
}

func validateCompactionParquet(reader *file.Reader, input directCompactionInput, columns []directColumn, budget *directCompactionReadBudget) error {
	expected := make(map[int32]directColumn, len(columns))
	for _, column := range columns {
		expected[column.id] = column
	}
	meta := reader.MetaData()
	for i := 0; i < meta.Schema.NumColumns(); i++ {
		node := meta.Schema.Column(i).SchemaNode()
		fieldID := node.FieldID()
		column, found := expected[fieldID]
		if !found || node.Name() != column.name || node.Parent() != meta.Schema.Root() {
			return directUnsupported(directFallbackParquet, fmt.Sprintf("unexpected compaction Parquet field %q (%d)", node.Name(), fieldID))
		}
		delete(expected, fieldID)
	}
	if input.rowIDStart.Valid && input.rowIDStart.Int64 >= 0 {
		delete(expected, directCompactionRowIDColumn.id)
	}
	if !input.partialMax.Valid {
		delete(expected, directDeleteSnapshotColumn.id)
	}
	if len(expected) != 0 {
		return directUnsupported(directFallbackParquet, "compaction Parquet file is missing required fields")
	}

	var uncompressedBytes int64
	for i := 0; i < meta.NumRowGroups(); i++ {
		group := meta.RowGroup(i)
		for j := 0; j < meta.Schema.NumColumns(); j++ {
			chunk, err := group.ColumnChunk(j)
			if err != nil {
				return err
			}
			if chunk.FilePath() != "" {
				return directUnsupported(directFallbackParquet, "compaction Parquet data is stored in an external file")
			}
			if _, err := compress.GetCodec(chunk.Compression()); err != nil {
				return directUnsupported(directFallbackParquet, err.Error())
			}
			for _, encoding := range chunk.Encodings() {
				switch encoding {
				case parquet.Encodings.Plain, parquet.Encodings.PlainDict, parquet.Encodings.RLE, parquet.Encodings.RLEDict,
					parquet.Encodings.DeltaBinaryPacked, parquet.Encodings.DeltaLengthByteArray, parquet.Encodings.ByteStreamSplit:
				case parquet.Encodings.DeltaByteArray:
					// Only the short receipt strings written by heads compaction
					// use prefix encoding. Do not widen the decoder to payloads.
					if input.table == nil || input.table.name != "heads" || meta.Schema.Column(j).SchemaNode().Name() != "received_at" {
						return directUnsupported(directFallbackParquet, "unsupported compaction DELTA_BYTE_ARRAY column")
					}
				default:
					return directUnsupported(directFallbackParquet, fmt.Sprintf("unsupported compaction Parquet encoding %v", encoding))
				}
			}
			size := chunk.TotalUncompressedSize()
			if size < 0 || size > budget.limit()-uncompressedBytes {
				return directUnsupported(directFallbackFileSize, "compaction Parquet pages exceed the input limit")
			}
			uncompressedBytes += size
		}
	}
	if budget.pages.Add(uncompressedBytes) > budget.limit() {
		return directUnsupported(directFallbackFileSize, "compaction Parquet pages exceed the input limit")
	}
	return nil
}

var errDirectCompactionArrowBudget = directUnsupported(directFallbackFileSize, "compaction Arrow buffers exceed the input limit")

// Arrow's allocator interface cannot return an error. Catch the budget
// sentinel at the reader boundary so a dictionary cannot expand unchecked.
type directCompactionAllocator struct {
	memory.GoAllocator
	allocated, limit int
}

func (a *directCompactionAllocator) Allocate(size int) []byte {
	if size > a.limit-a.allocated {
		panic(errDirectCompactionArrowBudget)
	}
	a.allocated += size
	return a.GoAllocator.Allocate(size)
}

func (a *directCompactionAllocator) Reallocate(size int, data []byte) []byte {
	if size <= cap(data) {
		return data[:size]
	}
	resized := a.Allocate(size)
	copy(resized, data)
	a.Free(data)
	return resized
}

func (a *directCompactionAllocator) Free(data []byte) {
	a.allocated -= cap(data)
}
