package lake

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/google/uuid"
	"github.com/olup/porcupine/internal/s3client"
	"golang.org/x/sync/semaphore"
)

const (
	maxDirectParquetFileBytes = 64 << 20
	maxDirectStagedBytes      = 64 << 20
	directParquetCellBytes    = 16 // Fixed-width values, string offsets, and validity bits.
)

func (c *directCatalog) stageDirectEvents(ctx context.Context, events []PreparedLakeProjection) ([]directFile, error) {
	return c.stageDirectEventsLayout(ctx, events, false)
}

func (c *directCatalog) stageDirectEventsLayout(ctx context.Context, events []PreparedLakeProjection, historical bool) ([]directFile, error) {
	if len(events) == 0 {
		return nil, nil
	}
	if historical && c.importScratch != nil {
		return c.stageHistoricalPeriodEvents(ctx, events)
	}
	heads := make([][]any, 0, len(events))
	byMonth := make(map[[2]string][][]any)
	for _, prepared := range events {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		heads = append(heads, directEventHeadRow(prepared))
		timestamp := prepared.timestamp.UTC()
		if timestamp.Year() < 1 || timestamp.Year() > 9999 {
			return nil, fmt.Errorf("%w: event occurrence year outside the supported partition range", ErrDirectLiveUnsupported)
		}
		month := [2]string{strconv.Itoa(timestamp.Year()), strconv.Itoa(int(timestamp.Month()))}
		byMonth[month] = append(byMonth[month], directEventRow(prepared))
	}
	if historical {
		slices.SortFunc(heads, func(a, b []any) int {
			return strings.Compare(a[0].(string), b[0].(string))
		})
	}
	var headFile directFile
	var err error
	if historical {
		table := c.tables["heads"]
		headFile, err = c.stageParquetWithProperties(ctx, table, table.columns, heads, nil, false, directCompactionParquetWriterProperties(table.columns))
	} else {
		headFile, err = c.stage(ctx, "heads", heads)
	}
	if err != nil {
		return nil, err
	}
	eventsTable := c.tables["current_events"]
	if eventsTable == nil || !eventsTable.year.valid || !eventsTable.month.valid || eventsTable.year.id != eventsTable.month.id {
		return nil, errors.New("direct live writer requires year and month partitions on current_events")
	}
	partitions := make([][2]string, 0, len(byMonth))
	for month := range byMonth {
		partitions = append(partitions, month)
	}
	slices.SortFunc(partitions, func(a, b [2]string) int {
		if a[0] != b[0] {
			return strings.Compare(a[0], b[0])
		}
		return strings.Compare(a[1], b[1])
	})
	files := []directFile{headFile}
	for _, month := range partitions {
		rows := byMonth[month]
		var props *parquet.WriterProperties
		if historical {
			slices.SortFunc(rows, func(a, b []any) int {
				if t := a[8].(time.Time).Compare(b[8].(time.Time)); t != 0 {
					return t
				}
				return cmp.Compare(a[0].(int64), b[0].(int64))
			})
			props = directCompactionParquetWriterProperties(eventsTable.columns)
		}
		f, err := c.stageParquetWithProperties(ctx, eventsTable, eventsTable.columns, rows, month[:], false, props)
		if err != nil {
			return nil, err
		}
		files = append(files, f)
	}
	return files, nil
}

func directEventHeadRow(prepared PreparedLakeProjection) []any {
	e := prepared.projection.Event
	return []any{liveEventText(e.UUID), e.ID, uint64(0), false, e.ReceivedAt}
}

func directEventRow(prepared PreparedLakeProjection) []any {
	e := prepared.projection.Event
	timestamp := prepared.timestamp.UTC()
	return []any{
		e.ID, liveEventText(e.ProjectID), liveEventText(e.UUID), liveEventText(e.Event),
		liveEventText(e.DistinctID), liveEventText(string(e.Properties)),
		e.Timestamp, timestamp.UnixMilli(), timestamp, e.ReceivedAt, prepared.received.UnixMilli(),
		uint64(0), liveEventText(e.SourceID), liveEventText(e.MessageID), liveEventText(e.EventType),
		liveEventText(string(e.Context)), boolToUint8(e.Imported), liveEventText(e.IdentitySnapshot), "",
	}
}

func (c *directCatalog) stage(ctx context.Context, name string, rows [][]any) (directFile, error) {
	table := c.tables[name]
	if table == nil || table.year.valid || table.month.valid {
		return directFile{}, fmt.Errorf("direct live writer cannot stage table %q as unpartitioned", name)
	}
	return c.stageParquet(ctx, table, table.columns, rows, nil, false)
}

func (c *directCatalog) stageParquet(ctx context.Context, table *directTable, columns []directColumn, rows [][]any, partitions []string, deletion bool) (directFile, error) {
	return c.stageParquetWithProperties(ctx, table, columns, rows, partitions, deletion, nil)
}

func (c *directCatalog) stageParquetWithProperties(ctx context.Context, table *directTable, columns []directColumn, rows [][]any, partitions []string, deletion bool, props *parquet.WriterProperties) (directFile, error) {
	if c.importScratch != nil {
		return c.stageImportScratchParquet(ctx, table, columns, rows, partitions, deletion, props)
	}
	limit := int64(maxDirectStagedBytes)
	if c.bufferBudget != nil {
		limit = min(limit, c.stageLimit)
	}
	buf := directParquetBuffer{budget: c.bufferBudget, limit: int(limit - c.stagedCapacity)}
	defer buf.release()
	var started time.Time
	if c.stats != nil && c.stats.timing != nil {
		started = time.Now()
	}
	f, err := encodeDirectParquet(ctx, columns, rows, &buf, props)
	if !started.IsZero() {
		c.stats.timing.Encode += time.Since(started)
	}
	if err != nil {
		return directFile{}, fmt.Errorf("encode %s Parquet: %w", table.name, err)
	}
	f, err = c.nameStagedParquet(f, table, partitions, deletion)
	if err != nil {
		return directFile{}, err
	}
	f.data = buf.data
	c.stagedCapacity += int64(cap(buf.data))
	buf.data = nil
	return f, nil
}

func (c *directCatalog) nameStagedParquet(f directFile, table *directTable, partitions []string, deletion bool) (directFile, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return directFile{}, err
	}
	f.table = table
	f.path = "ducklake-" + id.String()
	f.partitions = partitions
	if len(partitions) == 2 {
		f.path = "year=" + partitions[0] + "/month=" + partitions[1] + "/" + f.path
	}
	if deletion {
		f.path += "-delete"
	}
	f.path += ".parquet"
	f.uri, err = c.objectURI(table.path, f.path, true)
	if err != nil {
		return directFile{}, err
	}
	return f, nil
}

func (c *directCatalog) upload(ctx context.Context, f directFile, key string, opts ...func(*s3.Options)) error {
	var body io.ReadSeeker = bytes.NewReader(f.data)
	if f.scratchPath != "" {
		staged, err := os.Open(f.scratchPath)
		if err != nil {
			return err
		}
		defer staged.Close()
		stat, err := staged.Stat()
		if err != nil || !stat.Mode().IsRegular() || stat.Size() != f.size {
			return errors.New("invalid prepared import scratch object")
		}
		body = staged
	}
	_, err := c.remote.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(c.remote.Config.Bucket), Key: aws.String(key), Body: body,
		ContentLength: aws.Int64(f.size), IfNoneMatch: aws.String("*"),
	}, append([]func(*s3.Options){directSingleS3Attempt}, opts...)...)
	return err
}

func directArrowType(kind string) (arrow.DataType, error) {
	switch kind {
	case "varchar":
		return arrow.BinaryTypes.String, nil
	case "blob": // Private scratch sort projection.
		return arrow.BinaryTypes.Binary, nil
	case "boolean":
		return arrow.FixedWidthTypes.Boolean, nil
	case "int32":
		return arrow.PrimitiveTypes.Int32, nil
	case "int64":
		return arrow.PrimitiveTypes.Int64, nil
	case "uint64":
		return arrow.PrimitiveTypes.Uint64, nil
	case "uint8":
		return arrow.PrimitiveTypes.Uint8, nil
	case "timestamptz":
		return &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}, nil
	default:
		return nil, fmt.Errorf("unsupported DuckLake column type %q", kind)
	}
}

// ErrDirectBufferBusy indicates that another flush or compaction owns the
// buffer space. The caller can retry the same batch after that work returns.
var ErrDirectBufferBusy = errors.New("hosted direct Parquet staging memory is in use")

type directParquetBuffer struct {
	data   []byte
	budget *semaphore.Weighted
	limit  int
	err    error
}

func (b *directParquetBuffer) Write(p []byte) (int, error) {
	if b.err == nil {
		b.err = b.reserve(len(b.data) + len(p))
	}
	if b.err != nil {
		return 0, b.err
	}
	b.data = append(b.data, p...)
	return len(p), nil
}

func (b *directParquetBuffer) reserve(length int) error {
	if length > b.limit {
		return directUnsupported(directFallbackFileSize, "staged Parquet files exceed the direct batch byte limit")
	}
	if length <= cap(b.data) {
		return nil
	}
	capacity := min(b.limit, max(4096, 2*cap(b.data), length))
	if b.budget != nil && !b.budget.TryAcquire(int64(capacity)) {
		return ErrDirectBufferBusy
	}
	grown := make([]byte, len(b.data), capacity)
	copy(grown, b.data)
	b.release()
	b.data = grown
	return nil
}

func (b *directParquetBuffer) release() {
	if b.budget != nil && cap(b.data) != 0 {
		b.budget.Release(int64(cap(b.data)))
	}
	b.data = nil
}

func (c *directCatalog) releaseBuffers() {
	if c != nil && c.importScratch != nil {
		_ = os.RemoveAll(c.importScratch.dir)
		c.importScratch = nil
	}
	if c != nil && c.bufferBudget != nil && c.stagedCapacity != 0 {
		c.bufferBudget.Release(c.stagedCapacity)
		c.stagedCapacity = 0
	}
}

type directParquetSink interface {
	io.Writer
	reserve(int) error
	sinkError() error
	sizeAndFooter() (size, footer int64, err error)
}

func (b *directParquetBuffer) sinkError() error { return b.err }

func (b *directParquetBuffer) sizeAndFooter() (int64, int64, error) {
	if len(b.data) < 8 {
		return 0, 0, errors.New("truncated Parquet output")
	}
	return int64(len(b.data)), int64(binary.LittleEndian.Uint32(b.data[len(b.data)-8 : len(b.data)-4])), nil
}

func directParquetRowBytes(row []any) int64 {
	inputBytes := int64(directParquetCellBytes * len(row))
	for _, value := range row {
		if s, ok := value.(string); ok {
			inputBytes += int64(len(s))
		}
	}
	return inputBytes
}

func encodeDirectParquet(ctx context.Context, columns []directColumn, rows [][]any, buf directParquetSink, props *parquet.WriterProperties) (directFile, error) {
	if len(rows) == 0 || len(columns) == 0 {
		return directFile{}, errors.New("direct live writer must stage nonempty rows")
	}
	var inputBytes int64
	for _, row := range rows {
		inputBytes += directParquetRowBytes(row)
		if inputBytes > maxDirectParquetFileBytes {
			return directFile{}, directUnsupported(directFallbackFileSize, "Parquet source exceeds the direct file input limit")
		}
	}
	fields := make([]arrow.Field, len(columns))
	for i, col := range columns {
		typ, err := directArrowType(col.kind)
		if err != nil {
			return directFile{}, err
		}
		fields[i] = arrow.Field{Name: col.name, Type: typ, Nullable: col.nullable,
			Metadata: arrow.MetadataFrom(map[string]string{"PARQUET:field_id": strconv.FormatInt(int64(col.id), 10)})}
	}
	schema := arrow.NewSchema(fields, nil)
	builder := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer builder.Release()
	builder.Reserve(len(rows))
	stats := make([]directColumnStats, len(columns))
	for _, row := range rows {
		if err := ctx.Err(); err != nil {
			return directFile{}, err
		}
		if len(row) != len(columns) {
			return directFile{}, errors.New("direct live writer row does not match DuckLake columns")
		}
		for i, value := range row {
			if value == nil {
				if !columns[i].nullable {
					return directFile{}, fmt.Errorf("direct live writer column %q requires a value", columns[i].name)
				}
				builder.Field(i).AppendNull()
				stats[i].nulls++
				continue
			}
			if err := appendDirectValue(builder.Field(i), value); err != nil {
				return directFile{}, fmt.Errorf("direct live writer column %q: %w", columns[i].name, err)
			}
			stats[i].observe(value)
		}
	}
	for i := range stats {
		stats[i].formatBounds(columns[i].kind)
	}
	record := builder.NewRecordBatch()
	defer record.Release()
	// Arrow's constructor panics if it cannot write the four magic bytes.
	if err := buf.reserve(4); err != nil {
		return directFile{}, err
	}
	if props == nil {
		props = parquet.NewWriterProperties(parquet.WithCompression(compress.Codecs.Snappy))
	}
	writer, err := newDirectParquetWriter(schema, buf, props)
	if err != nil {
		return directFile{}, err
	}
	writeErr, closeErr := writer.Write(record), writer.Close()
	// The pinned Arrow writer can drop a sink error while closing the footer.
	if err := errors.Join(writeErr, closeErr, buf.sinkError()); err != nil {
		return directFile{}, err
	}
	meta, err := writer.FileMetadata()
	if err != nil {
		return directFile{}, err
	}
	for i := 0; i < meta.NumRowGroups(); i++ {
		group := meta.RowGroup(i)
		for j := range columns {
			chunk, err := group.ColumnChunk(j)
			if err != nil {
				return directFile{}, err
			}
			stats[j].size += chunk.TotalCompressedSize()
		}
	}
	size, footer, err := buf.sizeAndFooter()
	if err != nil {
		return directFile{}, err
	}
	f := directFile{rows: int64(len(rows)), stats: stats, size: size, groups: meta.NumRowGroups(), footer: footer}
	return f, nil
}

// The pinned Arrow constructor panics on failure to write the magic bytes.
// Propagate a real sink I/O failure without swallowing unrelated panics.
func newDirectParquetWriter(schema *arrow.Schema, sink directParquetSink, props *parquet.WriterProperties) (writer *pqarrow.FileWriter, err error) {
	defer func() {
		if cause := recover(); cause != nil {
			if cause != "failed to write magic number" || sink.sinkError() == nil {
				panic(cause)
			}
			err = sink.sinkError()
		}
	}()
	return pqarrow.NewFileWriter(schema, sink, props, pqarrow.DefaultWriterProps())
}

const directSignBit = 1 << 63

func (stat *directColumnStats) observe(value any) {
	switch v := value.(type) {
	case string:
		if stat.unknown {
			return
		}
		if len(v) > 1024 || strings.ContainsRune(v, 0) || !utf8.ValidString(v) {
			// Keep catalog statistics bounded. PostgreSQL text also cannot
			// hold NUL, which remains a valid Parquet string value.
			stat.unknown, stat.min, stat.max = true, nil, nil
			return
		}
		if stat.min == nil || v < *stat.min {
			stat.min = &v
		}
		if stat.max == nil || v > *stat.max {
			stat.max = &v
		}
	case int32:
		stat.observeNumber(uint64(int64(v)) ^ directSignBit)
	case int64:
		stat.observeNumber(uint64(v) ^ directSignBit)
	case uint64:
		stat.observeNumber(v)
	case uint8:
		stat.observeNumber(uint64(v))
	case time.Time:
		stat.observeNumber(uint64(v.UnixMicro()) ^ directSignBit)
	case bool:
		if v {
			stat.observeNumber(1)
		} else {
			stat.observeNumber(0)
		}
	}
}

func (stat *directColumnStats) observeNumber(value uint64) {
	if !stat.hasNumber || value < stat.minNumber {
		stat.minNumber = value
	}
	if !stat.hasNumber || value > stat.maxNumber {
		stat.maxNumber = value
	}
	stat.hasNumber = true
}

func (stat *directColumnStats) formatBounds(kind string) {
	if !stat.hasNumber {
		return
	}
	format := func(value uint64) string {
		switch kind {
		case "int32", "int64":
			return strconv.FormatInt(int64(value^directSignBit), 10)
		case "timestamptz":
			return time.UnixMicro(int64(value ^ directSignBit)).UTC().Format("2006-01-02 15:04:05.999999-07")
		case "boolean":
			return strconv.FormatUint(value, 10)
		default:
			return strconv.FormatUint(value, 10)
		}
	}
	minimum, maximum := format(stat.minNumber), format(stat.maxNumber)
	stat.min, stat.max = &minimum, &maximum
}

func appendDirectValue(builder array.Builder, value any) error {
	switch b := builder.(type) {
	case *array.StringBuilder:
		if v, ok := value.(string); ok {
			b.Append(v)
			return nil
		}
	case *array.BooleanBuilder:
		if v, ok := value.(bool); ok {
			b.Append(v)
			return nil
		}
	case *array.Int32Builder:
		if v, ok := value.(int32); ok {
			b.Append(v)
			return nil
		}
	case *array.Int64Builder:
		if v, ok := value.(int64); ok {
			b.Append(v)
			return nil
		}
	case *array.Uint64Builder:
		if v, ok := value.(uint64); ok {
			b.Append(v)
			return nil
		}
	case *array.Uint8Builder:
		if v, ok := value.(uint8); ok {
			b.Append(v)
			return nil
		}
	case *array.TimestampBuilder:
		if v, ok := value.(time.Time); ok {
			b.Append(arrow.Timestamp(v.UnixMicro()))
			return nil
		}
	}
	return fmt.Errorf("unexpected value type %T", value)
}

type directReadRow struct {
	Values   []any
	File     directFile
	Position int64
}

func (c *directCatalog) fetchParquet(ctx context.Context, uri string, size int64) (*file.Reader, error) {
	if size <= 0 || size > maxDirectParquetFileBytes {
		return nil, directUnsupported(directFallbackFileSize, fmt.Sprintf("unexpected Parquet file size %d", size))
	}
	key, ok := strings.CutPrefix(uri, "s3://"+c.remote.Config.Bucket+"/")
	if !ok || !strings.HasPrefix(uri, c.dataPath) {
		return nil, errors.New("Parquet object is outside the scoped project")
	}
	obj, err := c.remote.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(c.remote.Config.Bucket), Key: aws.String(key),
	}, s3client.ReadProgressOption(time.Duration(c.remote.Config.RequestTimeoutSeconds)*time.Second))
	if err != nil {
		return nil, analyticalS3Error(ctx)
	}
	body, err := io.ReadAll(io.LimitReader(obj.Body, size+1))
	err = errors.Join(err, obj.Body.Close())
	if err != nil {
		return nil, analyticalS3Error(ctx)
	}
	if int64(len(body)) != size {
		return nil, errors.New("direct live writer Parquet object does not match committed length")
	}
	return file.NewParquetReader(bytes.NewReader(body))
}

func directParquetValue(column arrow.Array, row int) (any, error) {
	if column.IsNull(row) {
		return nil, nil
	}
	switch c := column.(type) {
	case *array.String:
		return c.Value(row), nil
	case *array.Binary:
		return string(c.Value(row)), nil
	case *array.Boolean:
		return c.Value(row), nil
	case *array.Int32:
		return c.Value(row), nil
	case *array.Int64:
		return c.Value(row), nil
	case *array.Uint64:
		return c.Value(row), nil
	case *array.Uint8:
		return c.Value(row), nil
	case *array.Timestamp:
		typ := c.DataType().(*arrow.TimestampType)
		return c.Value(row).ToTime(typ.Unit).UTC(), nil
	default:
		return nil, fmt.Errorf("unexpected Go live Parquet type %s", c.DataType())
	}
}

func (c *directCatalog) scanParquet(ctx context.Context, f directFile, fields []directColumn, deleted map[int64]int64, visit func(directReadRow) error) error {
	p, err := c.fetchParquet(ctx, f.uri, f.size)
	if err != nil {
		return err
	}
	defer p.Close()
	err = scanDirectParquet(ctx, p, f, fields, deleted, memory.DefaultAllocator, visit)
	if errors.Is(err, arrow.ErrNotImplemented) {
		return directUnsupported(directFallbackParquet, err.Error())
	}
	return err
}

func scanDirectParquet(ctx context.Context, p *file.Reader, f directFile, fields []directColumn, deleted map[int64]int64, allocator memory.Allocator, visit func(directReadRow) error) error {
	if p.NumRows() != f.rows {
		return errors.New("direct live writer Parquet row count differs from catalog")
	}
	reader, err := pqarrow.NewFileReader(p, pqarrow.ArrowReadProperties{BatchSize: 4096}, allocator)
	if err != nil {
		return err
	}
	var indices []int
	byFieldID := make(map[int32]int)
	for i := 0; i < p.MetaData().Schema.NumColumns(); i++ {
		col := p.MetaData().Schema.Column(i)
		id := col.SchemaNode().FieldID()
		if _, duplicate := byFieldID[id]; duplicate || col.MaxRepetitionLevel() != 0 || col.MaxDefinitionLevel() > 1 {
			return directUnsupported(directFallbackParquet, fmt.Sprintf("duplicate or nested Parquet field ID %d", id))
		}
		byFieldID[id] = i
	}
	for _, field := range fields {
		if index, found := byFieldID[field.id]; found {
			indices = append(indices, index)
		} else if !f.allowsMissingColumn(field) {
			return directUnsupported(directFallbackParquet, fmt.Sprintf("Parquet column %s is missing (file snapshot %d, column begin %d, nullable %t, NULL initial default %t)",
				field.name, f.schemaSnapshot, field.begin, field.nullable, field.initialDefaultNull))
		}
	}
	if len(indices) == 0 {
		return directUnsupported(directFallbackParquet, "every projected field is absent from the Parquet file")
	}
	r, err := reader.GetRecordReader(ctx, indices, nil)
	if err != nil {
		return err
	}
	defer r.Release()
	byID := make(map[string]int, len(indices))
	for i, field := range r.Schema().Fields() {
		id, _ := field.Metadata.GetValue("PARQUET:field_id")
		byID[id] = i
	}
	selected := make([]int, len(fields))
	for i, field := range fields {
		idx, found := byID[strconv.FormatInt(int64(field.id), 10)]
		if !found {
			if !f.allowsMissingColumn(field) {
				return directUnsupported(directFallbackParquet, fmt.Sprintf("projected Parquet column %s is missing", field.name))
			}
			selected[i] = -1
			continue
		}
		actual := r.Schema().Field(idx).Type
		kind, err := directArrowType(field.kind)
		if err != nil || !arrow.TypeEqual(kind, actual) {
			return directUnsupported(directFallbackParquet, fmt.Sprintf("Parquet column %s has type %s", field.name, actual))
		}
		selected[i] = idx
	}
	var pos int64
	for r.Next() {
		record := r.RecordBatch()
		for i := 0; i < int(record.NumRows()); i++ {
			current := pos
			pos++
			if err := ctx.Err(); err != nil {
				return err
			}
			if _, removed := deleted[current]; removed {
				continue
			}
			values := make([]any, len(fields))
			for j, idx := range selected {
				if idx < 0 {
					continue
				}
				values[j], err = directParquetValue(record.Column(idx), i)
				if err != nil {
					return err
				}
				if values[j] == nil && !fields[j].nullable {
					return directUnsupported(directFallbackParquet, fmt.Sprintf("Parquet column %s contains NULL", fields[j].name))
				}
			}
			if err := visit(directReadRow{Values: values, File: f, Position: current}); err != nil {
				return err
			}
		}
	}
	if err := r.Err(); err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	if pos != f.rows {
		return errors.New("direct live writer Parquet scan ended early")
	}
	return nil
}

func (f directFile) allowsMissingColumn(column directColumn) bool {
	if column.id == directDeleteSnapshotColumn.id || column.id == directCompactionRowIDColumn.id {
		return true
	}
	// Hosted schema 4 added tenant_id with a NULL default. Initialization
	// writes the original guard and adds the column in one transaction.
	return f.table != nil && f.table.name == "hosted_write_guard" && column.name == "tenant_id" &&
		column.nullable && column.initialDefaultNull && f.schemaSnapshot <= column.begin
}
