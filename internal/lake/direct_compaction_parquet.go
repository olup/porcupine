package lake

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/golang/snappy"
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
	readWorkers    int
}

func (b *directCompactionReadBudget) limit() int64 {
	return cmp.Or(b.inputBytes, maxDirectParquetFileBytes)
}

func (b *directCompactionReadBudget) arrowLimit() int {
	return int(b.limit()) / cmp.Or(b.readWorkers, directCompactionReadWorkers)
}

// A budget error may retry against a smaller selected set. Both staging paths
// discard the failed attempt (including its new reservations) before return.
var errDirectCompactionInputBudget = errors.New("compaction input budget exceeded")

func directCompactionInputBudget(details string) error {
	return fmt.Errorf("%w: %w", errDirectCompactionInputBudget, directUnsupported(directFallbackFileSize, details))
}

func directCompactionParquetWriterProperties(columns []directColumn) *parquet.WriterProperties {
	return directCompactionParquetWriterPropertiesWithRows(columns, 100_000)
}

func directCompactionParquetWriterPropertiesWithRows(columns []directColumn, rowGroupRows int64, extra ...parquet.WriterProperty) *parquet.WriterProperties {
	options := []parquet.WriterProperty{
		parquet.WithCompression(compress.Codecs.Zstd),
		parquet.WithCompressionLevel(1),
		parquet.WithMaxRowGroupLength(rowGroupRows),
		parquet.WithStats(true),
	}
	for _, col := range columns {
		switch col.name {
		case "uuid", "properties", "distinct_id", "message_id", "timestamp", "received_at":
			options = append(options, parquet.WithDictionaryFor(col.name, false))
		case "id", "event_id", "timestamp_ms", "received_at_ms", "event_time", "pos", directCompactionRowIDColumn.name:
			if col.kind == "int64" || col.kind == "timestamptz" {
				options = append(options,
					parquet.WithDictionaryFor(col.name, false),
					parquet.WithEncodingFor(col.name, parquet.Encodings.DeltaBinaryPacked))
			}
		}
	}
	return parquet.NewWriterProperties(append(options, extra...)...)
}

func (c *directCatalog) stageCompaction(ctx context.Context, inputs []directCompactionInput, tier int) ([]directFile, error) {
	return c.stageCompactionAttempt(ctx, inputs, tier, "")
}

// A claimed job reserves a namespace before decoding any input. Keep each
// output's distinct UUID and layout suffix inside that namespace.
func (c *directCatalog) stageCompactionAttempt(ctx context.Context, inputs []directCompactionInput, tier int, attempt string) (results []directFile, err error) {
	if len(inputs) == 0 || inputs[0].table == nil || (len(inputs) < 2 && inputs[0].table.name != "current_events") {
		return nil, directUnsupported(directFallbackLayout, "compaction requires event files or at least two files of another table")
	}
	table := inputs[0].table
	if table.name == "current_events" && tier >= 2 && tier <= 4 {
		return c.stageClosedCompaction(ctx, inputs, tier, attempt)
	}
	// Stage outputs transactionally. A failed small attempt has no published
	// files, so release only its reservations before reducing the input set.
	stagedBefore := c.stagedCapacity
	defer func() {
		if err != nil {
			if acquired := c.stagedCapacity - stagedBefore; acquired > 0 && c.bufferBudget != nil {
				c.bufferBudget.Release(acquired)
			}
			c.stagedCapacity = stagedBefore
			if table.name == "current_events" && DirectLiveFallbackReason(err) == directFallbackFileSize && !errors.Is(err, errDirectCompactionInputBudget) {
				err = fmt.Errorf("%w: %w", errDirectCompactionInputBudget, err)
			}
		}
	}()
	partitions := inputs[0].partitions
	columns := append(slices.Clone(table.columns), directCompactionRowIDColumn, directDeleteSnapshotColumn)
	rowIDIndex := len(columns) - 2
	columns[len(columns)-1].nullable = false
	rowBytes := int64(directParquetCellBytes * len(columns))
	workers := min(len(inputs), directCompactionReadWorkers)
	budget := directCompactionReadBudget{inputBytes: c.compactionInputBytes, readWorkers: workers}
	limit := budget.limit()
	var rows, compressedBytes int64
	begin, lastSnapshot := inputs[0].begin, inputs[0].begin
	for _, input := range inputs {
		if input.table != table || !slices.Equal(input.partitions, partitions) || len(input.deletes) != 0 {
			return nil, directUnsupported(directFallbackLayout, "compaction inputs differ in table, partition or deletion state")
		}
		if input.begin < 0 || input.partialMax.Valid && input.partialMax.Int64 < input.begin {
			return nil, directUnsupported(directFallbackParquet, "invalid compaction input snapshot bounds")
		}
		if input.rows <= 0 || input.rows > limit/rowBytes-rows ||
			input.size <= 0 || input.size > limit-compressedBytes {
			return nil, directCompactionInputBudget("compaction exceeds the Parquet input limit")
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
	trace := hostedCompactionTimingFrom(ctx)
	readStarted := time.Now()
	batches := make([][][]any, len(inputs))
	group, readCtx := errgroup.WithContext(ctx)
	group.SetLimit(workers)
	for i, input := range inputs {
		group.Go(func() error {
			if err := readCtx.Err(); err != nil {
				return err
			}
			started := time.Now()
			reader, err := c.fetchParquet(readCtx, input.uri, input.size)
			if trace != nil {
				trace.downloadWork.Add(int64(time.Since(started)))
			}
			if err != nil {
				if DirectLiveFallbackReason(err) == directFallbackFileSize {
					return fmt.Errorf("%w: %w", errDirectCompactionInputBudget, err)
				}
				return err
			}
			defer reader.Close()
			started = time.Now()
			batches[i], err = readCompactionParquet(readCtx, reader, input, columns, &budget)
			if trace != nil {
				trace.decodeWork.Add(int64(time.Since(started)))
			}
			if err != nil {
				return fmt.Errorf("read compaction %s file %d: %w", table.name, input.id, err)
			}
			return nil
		})
	}
	readErr := group.Wait()
	if trace != nil {
		trace.phases.Download += time.Since(readStarted)
	}
	if readErr != nil {
		return nil, readErr
	}
	mergeStarted := time.Now()
	if trace != nil {
		defer func() { trace.phases.Merge += time.Since(mergeStarted) }()
	}
	merged := make([][]any, 0, rows)
	rowIDs := make(map[int64]struct{}, rows)
	for _, batch := range batches {
		for _, row := range batch {
			rowID := row[rowIDIndex].(int64)
			if _, found := rowIDs[rowID]; found {
				return nil, directUnsupported(directFallbackParquet, "compaction inputs contain duplicate row IDs")
			}
			rowIDs[rowID] = struct{}{}
		}
		merged = append(merged, batch...)
	}

	batches = nil
	rowIDs = nil
	eventTime, eventName, properties := -1, -1, -1
	if table.name == "current_events" {
		eventTime = slices.IndexFunc(table.columns, func(column directColumn) bool { return column.name == "event_time" })
		eventName = slices.IndexFunc(table.columns, func(column directColumn) bool { return column.name == "event" })
		properties = slices.IndexFunc(table.columns, func(column directColumn) bool { return column.name == "properties" })
		if eventTime < 0 || eventName < 0 || tier < 1 || tier > 4 {
			return nil, directUnsupported(directFallbackLayout, "event compaction requires event and event_time and a recognized period")
		}
	}
	actor := personActorColumn(table.columns)
	if c.compactionPersons != nil && table.name == "current_events" {
		if actor < 0 {
			return nil, directUnsupported(directFallbackLayout, "person layout requires distinct_id")
		}
		if err := c.registerCompactionActors(ctx, merged, actor); err != nil {
			return nil, err
		}
	}
	var keys []string
	if properties >= 0 {
		keys = selectDirectTypedProperties(ctx, merged, properties, c.compactionPropertyMinShare, c.compactionPropertyMaxKeys)
	}
	periods := make(map[time.Time][][]any)
	for _, row := range merged {
		var period time.Time
		if eventTime >= 0 {
			at, ok := row[eventTime].(time.Time)
			if !ok || len(partitions) != 2 || strconv.Itoa(at.UTC().Year()) != partitions[0] || strconv.Itoa(int(at.UTC().Month())) != partitions[1] {
				return nil, directUnsupported(directFallbackLayout, "event time does not match the native partition")
			}
			period = directCompactionPeriod(at, tier)
		}
		periods[period] = append(periods[period], row)
	}
	clear(merged)
	var orderedPeriods []time.Time
	for period := range periods {
		orderedPeriods = append(orderedPeriods, period)
	}
	slices.SortFunc(orderedPeriods, time.Time.Compare)
	for _, period := range orderedPeriods {
		rows := periods[period]
		slices.SortFunc(rows, func(a, b []any) int {
			if eventTime >= 0 {
				if comparison := cmp.Compare(directSortEvent(a[eventName]), directSortEvent(b[eventName])); comparison != 0 {
					return comparison
				}
				if comparison := a[eventTime].(time.Time).Compare(b[eventTime].(time.Time)); comparison != 0 {
					return comparison
				}
			}
			return cmp.Compare(a[rowIDIndex].(int64), b[rowIDIndex].(int64))
		})
	}

	var materializer *directPropertyMaterializer
	if len(keys) > 0 {
		var err error
		materializer, err = openDirectPropertyMaterializer(ctx)
		if err != nil {
			return nil, err
		}
		defer materializer.close()
		keys, err = materializer.validateKeys(ctx, keys)
		if err != nil {
			return nil, err
		}
	}
	for _, period := range orderedPeriods {
		periodRows := periods[period]
		for start := 0; start < len(periodRows); {
			end, _ := directCompactionOutputChunk(periodRows, start, limit, eventTime >= 0)
			outputRows := periodRows[start:end]
			outputColumns := columns
			var suffix string
			if eventTime >= 0 {
				suffix = c.personMarker(tier, true) + fmt.Sprintf("-period-%d.parquet", tier)
			} else {
				suffix = fmt.Sprintf("-compact-%d.parquet", tier)
			}
			if eventTime >= 0 {
				outputColumns = append(slices.Clone(columns), directCompactionDayColumn)
				if c.compactionPersons != nil {
					outputColumns = append(outputColumns, directPersonColumn)
				}
				for i, row := range outputRows {
					outputRows[i] = append(row, directCompactionPeriod(row[eventTime].(time.Time), 2))
					if c.compactionPersons != nil {
						outputRows[i] = append(outputRows[i], c.resolvedCompactionPerson(row, actor))
					}
				}
			}
			if eventTime >= 0 {
				fitting := c.fitDirectPropertyKeys(table, partitions, suffix, keys, attempt)
				if len(fitting) != len(keys) {
					slog.Debug("typed property columns skipped", "reason", "object_key_budget", "count", len(keys)-len(fitting))
				}
				result, err := c.stageSmallEventCompaction(ctx, table, outputColumns, outputRows, partitions, materializer, fitting, properties, tier, begin, lastSnapshot, attempt)
				if errors.Is(err, errDirectPropertyMalformedJSON) && len(fitting) > 0 {
					result, err = c.stageSmallEventCompaction(ctx, table, outputColumns, outputRows, partitions, nil, nil, properties, tier, begin, lastSnapshot, attempt)
				}
				if err != nil {
					return nil, err
				}
				results = append(results, result)
				clear(periodRows[start:end])
				start = end
				continue
			}
			result, err := c.stageParquetWithProperties(ctx, table, outputColumns, outputRows, partitions, false, directCompactionParquetWriterProperties(outputColumns))
			if err != nil {
				return nil, err
			}
			result.path = strings.TrimSuffix(result.path, ".parquet") + suffix
			if attempt != "" {
				i := strings.LastIndexByte(result.path, '/') + 1 + len("ducklake-")
				result.path = result.path[:i] + attempt + "-" + result.path[i:]
			}
			result.uri, err = c.objectURI(table.path, result.path, true)
			if err != nil {
				return nil, err
			}
			result.begin = begin
			result.partialMax = sql.NullInt64{Int64: lastSnapshot, Valid: true}
			result.stats = result.stats[:len(table.columns)]
			results = append(results, result)
			clear(periodRows[start:end])
			start = end
		}
	}
	return results, nil
}

func directSortEvent(value any) string {
	name, _ := value.(string)
	return name
}

// Keep a period in one file where possible: splitting at half of the
// input budget makes small files more prevalent and can disable range reads.
// Leave eight MiB under the 64 MiB file cap for optional typed properties.
func directCompactionOutputChunk(rows [][]any, start int, limit int64, events bool) (end int, sourceBytes int64) {
	target := limit
	if events {
		target = min(target, int64(56<<20))
	}
	end = start
	for end < len(rows) {
		next := directCompactionRowBytes(rows[end])
		if events {
			next += directParquetCellBytes // private UTC-day value
		}
		if end > start && next > target-sourceBytes {
			break
		}
		sourceBytes += next
		end++
	}
	return end, sourceBytes
}

func directCompactionRowBytes(row []any) int64 {
	size := int64(len(row) * directParquetCellBytes)
	for _, value := range row {
		if text, ok := value.(string); ok {
			size += int64(len(text))
		}
	}
	return size
}

func directCompactionPeriod(at time.Time, tier int) time.Time {
	at = at.UTC()
	day := time.Date(at.Year(), at.Month(), at.Day(), 0, 0, 0, 0, time.UTC)
	month := time.Date(at.Year(), at.Month(), 1, 0, 0, 0, 0, time.UTC)
	switch tier {
	case 1:
		return day.Add(time.Duration(at.Hour()) * time.Hour)
	case 2:
		return day
	case 3:
		monday := day.AddDate(0, 0, -((int(day.Weekday()) + 6) % 7))
		if monday.Before(month) {
			return month
		}
		return monday
	default:
		return month
	}
}

func readCompactionParquet(ctx context.Context, reader *file.Reader, input directCompactionInput, columns []directColumn, budget *directCompactionReadBudget) (rows [][]any, err error) {
	rows = make([][]any, 0, input.rows)
	err = visitCompactionParquet(ctx, reader, input, columns, budget, budget.arrowLimit(), func(row []any) error {
		var stringsBytes int64
		for _, value := range row {
			if s, ok := value.(string); ok {
				stringsBytes += int64(len(s))
			}
		}
		if budget.decoded.Add(stringsBytes) > budget.limit() {
			return directCompactionInputBudget("decoded compaction input exceeds the Parquet input limit")
		}
		for i, value := range row {
			if s, ok := value.(string); ok {
				row[i] = strings.Clone(s)
			}
		}
		rows = append(rows, row)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return rows, nil
}

func visitCompactionParquet(ctx context.Context, reader *file.Reader, input directCompactionInput, columns []directColumn, budget *directCompactionReadBudget, arrowLimit int, visit func([]any) error) (err error) {
	if err := validateCompactionParquet(reader, input, columns, budget); err != nil {
		return err
	}
	defer func() {
		if cause := recover(); cause != nil {
			err = recoverDirectCompactionRead(cause)
		}
	}()
	rowIDIndex, snapshotIndex := len(columns)-2, len(columns)-1
	maxSnapshot := input.begin
	if input.partialMax.Valid {
		maxSnapshot = input.partialMax.Int64
	}
	var visitErr error
	err = scanDirectParquet(ctx, reader, input.directFile, columns, nil, &directCompactionAllocator{limit: arrowLimit}, func(row directReadRow) error {
		if row.Values[rowIDIndex] == nil {
			if !input.rowIDStart.Valid || input.rowIDStart.Int64 < 0 || row.Position > math.MaxInt64-input.rowIDStart.Int64 {
				return directUnsupported(directFallbackParquet, "compaction input row ID missing or overflows")
			}
			row.Values[rowIDIndex] = input.rowIDStart.Int64 + row.Position
		}
		if row.Values[snapshotIndex] == nil {
			if input.partialMax.Valid {
				return directUnsupported(directFallbackParquet, "compaction input snapshot missing")
			}
			row.Values[snapshotIndex] = input.begin
		}
		rowID := row.Values[rowIDIndex].(int64)
		snapshot := row.Values[snapshotIndex].(int64)
		if rowID < 0 || snapshot < input.begin || snapshot > maxSnapshot {
			return directUnsupported(directFallbackParquet, "compaction input has an invalid row ID or snapshot ID")
		}
		visitErr = visit(row.Values)
		return visitErr
	})
	if visitErr != nil {
		return visitErr
	}
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, ErrDirectLiveUnsupported) {
			return err
		}
		return directUnsupported(directFallbackParquet, err.Error())
	}
	return nil
}

func validateCompactionParquet(reader *file.Reader, input directCompactionInput, columns []directColumn, budget *directCompactionReadBudget) error {
	expected := make(map[int32]directColumn, len(columns))
	projected := make(map[int32]bool, len(columns))
	for _, column := range columns {
		expected[column.id] = column
		projected[column.id] = true
	}
	name := cmp.Or(input.path, input.uri)
	if directCompactionPeriodTier(name) > 0 {
		expected[directCompactionDayColumn.id] = directCompactionDayColumn
	}
	layout := parseDirectCompactionFilename(name)
	if layout.persons {
		expected[directPersonColumn.id] = directPersonColumn
	}
	if layout.bucketed {
		expected[directPersonBucketColumn.id] = directPersonBucketColumn
	}
	for i, key := range directTypedProperties(name) {
		column := directTypedPropertyColumn(i, key)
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
		if fieldID == directPersonColumn.id || fieldID == directPersonBucketColumn.id {
			descriptor := meta.Schema.Column(i)
			if descriptor.PhysicalType() != parquet.Types.Int64 || descriptor.MaxDefinitionLevel() != 1 ||
				descriptor.MaxRepetitionLevel() != 0 || !descriptor.LogicalType().Equals(schema.NewIntLogicalType(64, true)) {
				return directUnsupported(directFallbackParquet, "invalid person layout field")
			}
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
			fieldID := meta.Schema.Column(j).SchemaNode().FieldID()
			if layout.complete && fieldID == directPersonColumn.id {
				stats, err := chunk.Statistics()
				if err != nil {
					return err
				}
				ints, ok := stats.(*metadata.Int64Statistics)
				if !ok || !ints.HasNullCount() || ints.NullCount() != 0 || !ints.HasMinMax() || ints.Min() <= 0 {
					return directUnsupported(directFallbackParquet, "person layout completeness disagrees with file statistics")
				}
			}
			if layout.bucketed && fieldID == directPersonBucketColumn.id {
				stats, err := chunk.Statistics()
				if err != nil {
					return err
				}
				ints, ok := stats.(*metadata.Int64Statistics)
				if !ok || !ints.HasNullCount() || (ints.NullCount() != group.NumRows() &&
					(ints.NullCount() != 0 || !ints.HasMinMax() || ints.Min() < 0 || ints.Min() != ints.Max())) {
					return directUnsupported(directFallbackParquet, "person bucket crosses a row group boundary")
				}
			}
			if _, err := compress.GetCodec(chunk.Compression()); err != nil {
				return directUnsupported(directFallbackParquet, err.Error())
			}
			for _, encoding := range chunk.Encodings() {
				switch encoding {
				case parquet.Encodings.Plain, parquet.Encodings.PlainDict, parquet.Encodings.RLE, parquet.Encodings.RLEDict,
					parquet.Encodings.DeltaBinaryPacked, parquet.Encodings.DeltaLengthByteArray, parquet.Encodings.ByteStreamSplit:
				default:
					return directUnsupported(directFallbackParquet, fmt.Sprintf("unsupported compaction Parquet encoding %v", encoding))
				}
			}
			size := chunk.TotalUncompressedSize()
			if size < 0 {
				return directUnsupported(directFallbackParquet, "negative compaction Parquet chunk size")
			}
			// Typed shadow columns and UTC-day are not decoded during
			// compaction. Their compressed bytes have already been
			// charged to the input object budget.
			if !projected[meta.Schema.Column(j).SchemaNode().FieldID()] {
				continue
			}
			if size > budget.limit()-uncompressedBytes {
				return directCompactionInputBudget("compaction Parquet pages exceed the input limit")
			}
			uncompressedBytes += size
		}
	}
	if budget.pages.Add(uncompressedBytes) > budget.limit() {
		return directCompactionInputBudget("compaction Parquet pages exceed the input limit")
	}
	return nil
}

var errDirectCompactionSnappyDecode = directUnsupported(directFallbackParquet, "compaction Snappy page decode failed")

// Arrow v18's Snappy codec panics on errors returned by snappy.Decode.
// Preserve the selected inputs on these exact decoder sentinels; unrelated
// panics remain programmer errors, not an unsupported-data classification.
func recoverDirectCompactionRead(cause any) error {
	switch cause {
	case errDirectCompactionArrowBudget:
		return errDirectCompactionArrowBudget
	case snappy.ErrCorrupt, snappy.ErrTooLarge:
		return errDirectCompactionSnappyDecode
	default:
		panic(cause)
	}
}

var errDirectCompactionArrowBudget = directCompactionInputBudget("compaction Arrow buffers exceed the input limit")

// Arrow's allocator interface cannot return an error. Catch the budget
// sentinel at the reader boundary so a dictionary cannot expand unchecked.
type directCompactionAllocator struct {
	memory.GoAllocator
	allocated, limit int
	padding          int
}

func (a *directCompactionAllocator) Allocate(size int) []byte {
	if size < 0 || size > a.limit-a.allocated-a.padding {
		panic(errDirectCompactionArrowBudget)
	}
	allocated := size + a.padding
	a.allocated += allocated
	return a.GoAllocator.Allocate(allocated)[:size]
}

func (a *directCompactionAllocator) Reallocate(size int, data []byte) []byte {
	if size >= 0 && size <= cap(data)-a.padding {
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
