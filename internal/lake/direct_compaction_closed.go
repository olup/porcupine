package lake

import (
	"bytes"
	"cmp"
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/maphash"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	duckdb "github.com/duckdb/duckdb-go/v2"
	"github.com/olup/porcupine/internal/s3client"
)

const (
	directClosedCompactionDecodedLimit           = 8 << 30
	directClosedCompactionSortDefaultBytes int64 = 128 << 20
	directClosedCompactionSortMaxBytes     int64 = 384 << 20
	directClosedCompactionArrowLimit             = 128 << 20
	directClosedCompactionFooterLimit            = 16 << 20
	directClosedCompactionFootersLimit           = 32 << 20
	directClosedCompactionSortMarker             = "-closed-v1"
	directClosedCompactionSmallMarker            = "-closed-small-v1"
)

type directClosedSort struct {
	db                               *sql.DB
	conn                             *sql.Conn
	columns                          []directColumn
	path                             string
	eventName, eventTime, properties int
	personIndex                      int
	types                            []string
	appenderTable                    bool
}

func openDirectClosedSort(ctx context.Context, dir string, columns []directColumn, memoryBytes int64) (*directClosedSort, error) {
	if memoryBytes == 0 {
		memoryBytes = directClosedCompactionSortDefaultBytes
	}
	if memoryBytes < directClosedCompactionSortDefaultBytes || memoryBytes > directClosedCompactionSortMaxBytes || memoryBytes%(1<<20) != 0 {
		return nil, errors.New("invalid closed compaction sort memory limit")
	}
	// Restrict DuckDB to the private scratch directory. COPY streams the
	// sorted relation to disk rather than materializing an unbounded
	// result in database/sql.
	db, err := sql.Open("duckdb", fmt.Sprintf("?threads=1&async_threads=0&memory_limit=%dMiB&%s", memoryBytes>>20, noExtensionAutoload))
	if err != nil {
		return nil, closedSortError(ctx, "open", err)
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		db.Close()
		return nil, closedSortError(ctx, "connect", err)
	}
	s := &directClosedSort{db: db, conn: conn, columns: slices.Clone(columns), path: filepath.Join(dir, "sorted.parquet"), eventName: -1, eventTime: -1, properties: -1, personIndex: -1}
	types := make([]string, len(columns))
	for i, col := range columns {
		switch col.name {
		case "event":
			s.eventName = i
		case "event_time":
			s.eventTime = i
		case "properties":
			s.properties = i
		case "person_idx":
			s.personIndex = i
		}
		var typ string
		switch col.kind {
		case "varchar":
			// BLOB preserves the original bytes even for legacy malformed
			// UTF-8 and compares in the same order as Go strings.
			typ = "BLOB"
			s.columns[i].kind = "blob"
		case "timestamptz":
			typ = "TIMESTAMPTZ"
		case "int64":
			typ = "BIGINT"
		case "int32":
			typ = "INTEGER"
		case "uint64":
			typ = "UBIGINT"
		case "uint8":
			typ = "UTINYINT"
		case "boolean":
			typ = "BOOLEAN"
		default:
			s.close()
			return nil, directUnsupported(directFallbackLayout, "unsupported compaction sort column type")
		}
		s.columns[i].name = fmt.Sprintf("c%d", i)
		types[i] = typ
	}
	if s.eventName < 0 || s.eventTime < 0 {
		s.close()
		return nil, directUnsupported(directFallbackLayout, "event compaction requires event and event_time columns")
	}
	settings := []string{
		"SET temp_directory=" + LakeLiteral(filepath.Join(dir, "spill")),
		"SET max_temp_directory_size='8GiB'",
		"SET allowed_directories=[" + LakeLiteral(dir+string(os.PathSeparator)) + "]",
		"SET enable_external_access=false",
		"SET preserve_insertion_order=true",
	}
	for _, statement := range settings {
		if _, err := conn.ExecContext(ctx, statement); err != nil {
			s.close()
			return nil, closedSortError(ctx, "initialize", err)
		}
	}
	s.types = types
	return s, nil
}

func (s *directClosedSort) close() {
	if s != nil && s.conn != nil {
		s.conn.Close()
		s.db.Close()
		s.conn = nil
	}
}

func closedSortError(ctx context.Context, stage string, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	var engine *duckdb.Error
	if errors.As(err, &engine) {
		if engine.Type == duckdb.ErrorTypeOutOfMemory {
			return directCompactionInputBudget("closed compaction external sort exceeds memory limit")
		}
		return fmt.Errorf("closed compaction sort %s failed (DuckDB error type %d)", stage, engine.Type)
	}
	return fmt.Errorf("closed compaction sort %s failed", stage)
}

func (s *directClosedSort) append(ctx context.Context, rows [][]any, tier int) error {
	if !s.appenderTable {
		cols := make([]string, len(s.columns))
		for i, col := range s.columns {
			cols[i] = col.name + " " + s.types[i]
		}
		if _, err := s.conn.ExecContext(ctx, "CREATE TEMP TABLE _pc_sort (period BIGINT,"+strings.Join(cols, ",")+")"); err != nil {
			return closedSortError(ctx, "initialize legacy append", err)
		}
		s.appenderTable = true
	}
	err := s.conn.Raw(func(raw any) error {
		app, err := duckdb.NewAppender(raw.(*duckdb.Conn), "temp", "main", "_pc_sort")
		if err != nil {
			return err
		}
		args := make([]driver.Value, len(s.columns)+1)
		for _, row := range rows {
			if err := ctx.Err(); err != nil {
				_ = app.Clear()
				_ = app.CloseWithCancel(ctx)
				return err
			}
			args[0] = directCompactionPeriod(row[s.eventTime].(time.Time), tier).UnixMicro()
			for i, value := range row {
				if text, ok := value.(string); ok {
					args[i+1] = []byte(text)
				} else {
					args[i+1] = value
				}
			}
			if err := app.AppendRow(args...); err != nil {
				_ = app.Clear()
				_ = app.CloseWithCancel(ctx)
				return err
			}
		}
		return app.CloseWithCancel(ctx)
	})
	if err != nil {
		return closedSortError(ctx, "append", err)
	}
	return nil
}

func (s *directClosedSort) sort(ctx context.Context) error {
	return s.sortProjection(ctx, "_pc_sort", "period")
}

type directClosedSource struct {
	path  string
	input directCompactionInput
}

func directClosedIdentifier(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

func (s *directClosedSort) sortInputs(ctx context.Context, sources []directClosedSource, columns []directColumn, tier int) error {
	// The owned-reader field-ID schema map gives every validated source
	// the same canonical projection. Missing reserved IDs become typed
	// NULLs and private shadow columns never enter the sort. In particular,
	// avoid a UNION branch (and native scan state) per selected file.
	schema, _, _ := queryOwnedColumns(columns)
	paths := make([]string, len(sources))
	metadata := make([]string, len(sources))
	for i, source := range sources {
		paths[i] = LakeLiteral(source.path)
		rowStart, begin := "NULL::BIGINT", "NULL::BIGINT"
		if source.input.rowIDStart.Valid {
			rowStart = strconv.FormatInt(source.input.rowIDStart.Int64, 10) + "::BIGINT"
		}
		if !source.input.partialMax.Valid {
			begin = strconv.FormatInt(source.input.begin, 10) + "::BIGINT"
		}
		metadata[i] = "(" + paths[i] + "," + rowStart + "," + begin + ")"
	}
	expressions := make([]string, len(columns))
	for i, col := range columns {
		expr := "source." + directClosedIdentifier(col.name)
		switch {
		case col.id == directCompactionRowIDColumn.id:
			// The Arrow preflight checks row_id_start and overflow for
			// every position before DuckDB reads the immutable objects.
			expr = "COALESCE(" + expr + ",metadata.row_start+source.file_row_number)"
		case col.id == directDeleteSnapshotColumn.id:
			expr = "COALESCE(" + expr + ",metadata.begin_snapshot)"
		case col.kind == "varchar":
			// encode returns the UTF-8 bytes verbatim. A VARCHAR::BLOB
			// cast instead interprets backslash escape sequences.
			expr = "encode(" + expr + ")"
		}
		expressions[i] = "CAST(" + expr + " AS " + s.types[i] + ") AS " + s.columns[i].name
	}
	scan := "read_parquet([" + strings.Join(paths, ",") + "],hive_partitioning=false,filename=true,file_row_number=true,schema=" + schema + ")"
	// Metadata is bounded by the selected file count, and references only
	// the trusted local paths downloaded by this attempt.
	projection := "(SELECT " + strings.Join(expressions, ",") + " FROM " + scan + " AS source JOIN (VALUES " + strings.Join(metadata, ",") + ") AS metadata(path,row_start,begin_snapshot) ON source.filename=metadata.path)"

	// Convert the physical microseconds to a timezone-naive UTC timestamp.
	// No session time zone or ICU extension affects period boundaries.
	at := "make_timestamp(epoch_us(" + s.columns[s.eventTime].name + "))"
	month := "date_trunc('month'," + at + ")"
	period := month
	switch tier {
	case 2:
		period = "date_trunc('day'," + at + ")"
	case 3:
		period = "greatest(" + month + ",date_trunc('week'," + at + "))"
	}
	return s.sortProjection(ctx, projection, period)
}

func (s *directClosedSort) sortProjection(ctx context.Context, relation, period string) error {
	names := make([]string, len(s.columns))
	ids := make([]string, len(s.columns))
	for i, col := range s.columns {
		names[i] = col.name
		ids[i] = fmt.Sprintf("%s:%d", col.name, col.id)
	}
	order := period + ",COALESCE(" + names[s.eventName] + ",''::BLOB),"
	if s.personIndex >= 0 {
		order += fmt.Sprintf("COALESCE(%s // %d,-1),", names[s.personIndex], directPersonBucketWidth)
	}
	query := "COPY (SELECT " + strings.Join(names, ",") + " FROM " + relation + " ORDER BY " + order + names[s.eventTime] + "," + names[len(names)-2] + ") TO " + LakeLiteral(s.path) +
		" (FORMAT PARQUET,COMPRESSION UNCOMPRESSED,ROW_GROUP_SIZE 8192,FIELD_IDS {" + strings.Join(ids, ",") + "})"
	if _, err := s.conn.ExecContext(ctx, query); err != nil {
		var engine *duckdb.Error
		if ctx.Err() == nil && strings.HasPrefix(relation, "(") && errors.As(err, &engine) {
			switch engine.Type {
			case duckdb.ErrorTypeConversion, duckdb.ErrorTypeNotImplemented, duckdb.ErrorTypeInvalidInput:
				return directUnsupported(directFallbackParquet, "closed compaction native Parquet decoder rejected validated input")
			}
		}
		return closedSortError(ctx, "order", err)
	}
	return nil
}

// The native reader and the validating Arrow reader are independent. Compare
// all original cells, including stable IDs and snapshots, again on the sorted
// stream. The randomized, order-independent fingerprint is a guard against
// decoder divergence; projection and exact contract tests establish parity.
type directClosedFingerprint struct {
	seed     maphash.Seed
	sum, xor uint64
}

func (f *directClosedFingerprint) add(row []any) (validUTF8 bool) {
	var h maphash.Hash
	h.SetSeed(f.seed)
	var word [8]byte
	put := func(v uint64) { binary.LittleEndian.PutUint64(word[:], v); _, _ = h.Write(word[:]) }
	validUTF8 = true
	for _, cell := range row {
		switch v := cell.(type) {
		case nil:
			h.WriteByte(0)
		case string:
			h.WriteByte(1)
			put(uint64(len(v)))
			h.WriteString(v)
			validUTF8 = validUTF8 && utf8.ValidString(v)
		case int32:
			h.WriteByte(2)
			put(uint64(v))
		case int64:
			h.WriteByte(3)
			put(uint64(v))
		case uint64:
			h.WriteByte(4)
			put(v)
		case uint8:
			h.WriteByte(5)
			h.WriteByte(v)
		case bool:
			h.WriteByte(6)
			if v {
				h.WriteByte(1)
			} else {
				h.WriteByte(0)
			}
		case time.Time:
			h.WriteByte(7)
			put(uint64(v.UnixMicro()))
		default:
			panic("unvalidated compaction type")
		}
	}
	hash := h.Sum64()
	f.sum += hash
	f.xor ^= hash
	return validUTF8
}

func validateClosedCompactionFooter(source *os.File, committedFooter int64) error {
	info, err := source.Stat()
	if err != nil {
		return err
	}
	if info.Size() < 12 {
		return directUnsupported(directFallbackParquet, "truncated compaction Parquet object")
	}
	var header [4]byte
	if _, err := source.ReadAt(header[:], 0); err != nil {
		return err
	}
	if string(header[:]) != "PAR1" {
		return directUnsupported(directFallbackParquet, "invalid compaction Parquet header")
	}
	var trailer [8]byte
	if _, err := source.ReadAt(trailer[:], info.Size()-8); err != nil {
		return err
	}
	size := int64(binary.LittleEndian.Uint32(trailer[:4]))
	if string(trailer[4:]) != "PAR1" || size <= 0 || size > info.Size()-12 || size > directClosedCompactionFooterLimit {
		return directUnsupported(directFallbackParquet, "invalid or oversized compaction Parquet footer")
	}
	// Native DuckLake records footer sizes with its own writer convention,
	// while direct writes store the metadata length from the trailer.
	// Accept metadata-only or metadata-plus-trailer, never another size.
	if committedFooter > 0 && committedFooter != size && committedFooter != size+8 {
		return directUnsupported(directFallbackParquet, "compaction Parquet footer differs from committed metadata")
	}
	return nil
}

func newClosedCompactionReader(source *os.File, committedFooter int64) (reader *file.Reader, err error) {
	if err := validateClosedCompactionFooter(source, committedFooter); err != nil {
		return nil, err
	}
	// The default reader eagerly allocates entire compressed column
	// chunks. Scratch reads can use a SectionReader and page buffers.
	// Arrow v18.5.1 decodes from its original page buffer after copying
	// into a bytes.Buffer. A short source read can cause Buffer.ReadFrom
	// to grow by bytes.MinRead before reading the page tail, leaving stale
	// bytes in the original backing array. Reserve that spare capacity
	// without changing the requested length; charge the full capacity.
	props := parquet.NewReaderProperties(&directCompactionAllocator{limit: directClosedCompactionArrowLimit, padding: bytes.MinRead})
	props.BufferedStreamEnabled = true
	defer func() {
		if cause := recover(); cause != nil {
			if cause != errDirectCompactionArrowBudget {
				panic(cause)
			}
			reader, err = nil, errDirectCompactionArrowBudget
		}
	}()
	return file.NewParquetReader(source, file.WithReadProps(props))
}

func (c *directCatalog) fetchClosedCompactionParquet(ctx context.Context, input directCompactionInput, dir string) (*file.Reader, string, error) {
	key, ok := strings.CutPrefix(input.uri, "s3://"+c.remote.Config.Bucket+"/")
	if !ok || !strings.HasPrefix(input.uri, c.dataPath) {
		return nil, "", errors.New("compaction Parquet object outside scoped project")
	}
	obj, err := c.remote.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(c.remote.Config.Bucket), Key: aws.String(key)}, directSingleS3Attempt, s3client.ReadProgressOption(time.Duration(c.remote.Config.RequestTimeoutSeconds)*time.Second))
	if err != nil {
		return nil, "", analyticalS3Error(ctx)
	}
	defer obj.Body.Close()
	out, err := os.CreateTemp(dir, "input-*.parquet")
	if err != nil {
		return nil, "", err
	}
	remove := true
	defer func() {
		if remove {
			out.Close()
			os.Remove(out.Name())
		}
	}()
	n, err := io.Copy(out, io.LimitReader(obj.Body, input.size+1))
	if err != nil {
		return nil, "", analyticalS3Error(ctx)
	}
	if n != input.size {
		return nil, "", errors.New("compaction Parquet object does not match committed length")
	}
	reader, err := newClosedCompactionReader(out, input.footer)
	if err != nil {
		if errors.Is(err, ErrDirectLiveUnsupported) {
			return nil, "", err
		}
		return nil, "", directUnsupported(directFallbackParquet, "invalid compaction Parquet object")
	}
	remove = false
	return reader, out.Name(), nil
}

func (c *directCatalog) stageClosedCompaction(ctx context.Context, inputs []directCompactionInput, tier int, attempt string) ([]directFile, error) {
	if c.importScratch == nil {
		return nil, errors.New("closed event compaction requires scratch")
	}
	table, partitions := inputs[0].table, inputs[0].partitions
	if len(partitions) != 2 {
		return nil, directUnsupported(directFallbackLayout, "closed event compaction requires year/month partition")
	}
	if len(inputs) > directClosedCompactionMaxFiles {
		return nil, directCompactionInputBudget("closed compaction exceeds input file count")
	}
	columns := append(slices.Clone(table.columns), directCompactionRowIDColumn, directDeleteSnapshotColumn)
	columns[len(columns)-1].nullable = false
	var rows, compressed int64
	begin, lastSnapshot := inputs[0].begin, inputs[0].begin
	for _, input := range inputs {
		if input.table != table || !slices.Equal(partitions, input.partitions) || len(input.deletes) != 0 {
			return nil, directUnsupported(directFallbackLayout, "closed compaction inputs differ in table, partition or deletion state")
		}
		if input.begin < 0 || input.partialMax.Valid && input.partialMax.Int64 < input.begin {
			return nil, directUnsupported(directFallbackParquet, "invalid closed compaction snapshot bounds")
		}
		if input.rows <= 0 || input.rows > directClosedCompactionMaxRows-rows || input.size <= 0 || input.size > directClosedCompactionInputBytes-compressed {
			return nil, directCompactionInputBudget("closed compaction exceeds input budget")
		}
		rows += input.rows
		compressed += input.size
		begin = min(begin, input.begin)
		lastSnapshot = max(lastSnapshot, input.begin)
		if input.partialMax.Valid {
			lastSnapshot = max(lastSnapshot, input.partialMax.Int64)
		}
	}
	sortDir, err := os.MkdirTemp(c.importScratch.dir, "sort-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(sortDir)
	actor := personActorColumn(columns)
	if c.compactionPersons != nil && actor < 0 {
		return nil, directUnsupported(directFallbackLayout, "person layout requires distinct_id")
	}
	sortColumns := columns
	if c.personBucketed(tier) {
		sortColumns = slices.Insert(slices.Clone(columns), len(columns)-2, directPersonColumn)
	}
	sorter, err := openDirectClosedSort(ctx, sortDir, sortColumns, c.compactionSortBytes)
	if err != nil {
		return nil, err
	}
	defer sorter.close()
	counter := newDirectPropertyCounter(c.compactionPropertyMinShare, c.compactionPropertyMaxKeys)
	var materializer *directPropertyMaterializer
	typed := sorter.properties >= 0 && c.compactionPropertyMaxKeys >= 0
	// A dense int64 list is capped by the planner's explicit row limit
	// (32 MB for four million rows), not by the cardinality of the data.
	rowIDs := make([]int64, 0, rows)
	var decodedBytes, footerBytes int64
	budget := directCompactionReadBudget{inputBytes: directClosedCompactionDecodedLimit, readWorkers: 1}
	rowIDIndex := len(columns) - 2
	fingerprint := directClosedFingerprint{seed: maphash.MakeSeed()}
	validUTF8 := true
	var visited int64
	var actors []string
	var actorBytes int
	registerActors := func() error {
		if len(actors) == 0 {
			return nil
		}
		err := c.compactionPersons.register(ctx, actors)
		clear(actors)
		actors = actors[:0]
		actorBytes = 0
		return err
	}
	visit := func(row []any) error {
		at, ok := row[sorter.eventTime].(time.Time)
		if !ok || strconv.Itoa(at.UTC().Year()) != partitions[0] || strconv.Itoa(int(at.UTC().Month())) != partitions[1] {
			return directUnsupported(directFallbackLayout, "event time does not match native partition")
		}
		n := directParquetRowBytes(row)
		decodedBytes += n
		if n > maxDirectParquetFileBytes || decodedBytes > directClosedCompactionDecodedLimit {
			return directCompactionInputBudget("closed compaction exceeds decoded input budget")
		}
		rowIDs = append(rowIDs, row[rowIDIndex].(int64))
		if !fingerprint.add(row) {
			validUTF8 = false
		}
		if typed {
			if err := counter.add(ctx, [][]any{row}, sorter.properties); err != nil {
				return err
			}
		}
		if c.compactionPersons != nil {
			if id, ok := row[actor].(string); ok {
				actors = append(actors, strings.Clone(id))
				actorBytes += len(id)
				if len(actors) >= personIndexBatch || actorBytes >= 8<<20 {
					if err := registerActors(); err != nil {
						return err
					}
				}
			}
		}
		visited++
		if visited%4096 == 0 {
			return c.checkClosedCompactionPressure()
		}
		return nil
	}
	trace := hostedCompactionTimingFrom(ctx)
	readStarted := time.Now()
	var readDone bool
	if trace != nil {
		defer func() {
			if !readDone {
				trace.phases.Download += time.Since(readStarted)
			}
		}()
	}
	sources := make([]directClosedSource, 0, len(inputs))
	for _, input := range inputs {
		if err := c.checkClosedCompactionPressure(); err != nil {
			return nil, err
		}
		started := time.Now()
		reader, path, err := c.fetchClosedCompactionParquet(ctx, input, sortDir)
		if trace != nil {
			trace.downloadWork.Add(int64(time.Since(started)))
		}
		if err != nil {
			return nil, err
		}
		footerBytes += int64(reader.MetaData().Size())
		if footerBytes > directClosedCompactionFootersLimit {
			reader.Close()
			return nil, directCompactionInputBudget("closed compaction selected footer metadata exceeds input limit")
		}
		sources = append(sources, directClosedSource{path: path, input: input})
		started = time.Now()
		err = visitCompactionParquet(ctx, reader, input, columns, &budget, directClosedCompactionArrowLimit, visit)
		if trace != nil {
			trace.decodeWork.Add(int64(time.Since(started)))
		}
		if err = errors.Join(err, reader.Close()); err != nil {
			return nil, err
		}
	}
	if err := registerActors(); err != nil {
		return nil, err
	}
	readDone = true
	if trace != nil {
		trace.phases.Download += time.Since(readStarted)
		mergeStarted := time.Now()
		defer func() { trace.phases.Merge += time.Since(mergeStarted) }()
	}
	if int64(len(rowIDs)) != rows {
		return nil, directUnsupported(directFallbackParquet, "closed compaction input row count mismatch")
	}
	slices.Sort(rowIDs)
	for i := 1; i < len(rowIDs); i++ {
		if rowIDs[i] == rowIDs[i-1] {
			return nil, directUnsupported(directFallbackParquet, "compaction inputs contain duplicate row IDs")
		}
	}
	rowIDs = nil
	var keys []string
	if typed {
		keys = counter.keys()
	}
	if err := c.checkClosedCompactionPressure(); err != nil {
		return nil, err
	}
	if validUTF8 && !c.personBucketed(tier) {
		err = sorter.sortInputs(ctx, sources, columns, tier)
	} else {
		// A legacy VARCHAR containing invalid UTF-8 may be unreadable by
		// DuckDB's Parquet scanner. Preserve bytes in the appender path.
		// Experimental buckets also use this path to attach the pinned
		// index before sorting rather than joining the event relation.
		err = c.sortClosedLegacyInputs(ctx, sorter, sources, columns, tier)
	}
	if err != nil {
		return nil, err
	}
	for _, source := range sources {
		if err := os.Remove(source.path); err != nil {
			return nil, err
		}
	}
	// Free the sort table and its external-sort workspace before opening
	// the separate bounded property engine and encoding.
	sorter.close()
	if err := c.checkClosedCompactionPressure(); err != nil {
		return nil, err
	}
	if len(keys) > 0 {
		materializer, err = openDirectClosedPropertyMaterializer(ctx)
		if err != nil {
			return nil, err
		}
		defer materializer.close()
		keys, err = materializer.validateKeys(ctx, keys)
		if err != nil {
			return nil, err
		}
		keys = c.fitDirectPropertyKeys(table, partitions, c.closedCompactionMarker()+c.personMarker(tier, true)+fmt.Sprintf("-period-%d.parquet", tier), keys, attempt)
	}
	target := c.compactionFileTarget
	if target == 0 {
		target = directClosedCompactionFileTarget
	}
	out, err := c.writeClosedCompaction(ctx, sorter, table, partitions, columns, keys, materializer, tier, begin, lastSnapshot, rows, target, &fingerprint, attempt)
	if errors.Is(err, errDirectPropertyMalformedJSON) && len(keys) > 0 {
		// Malformed stored JSON retains its original query-time behavior.
		// No partial shadow file is published or named in the output.
		return c.writeClosedCompaction(ctx, sorter, table, partitions, columns, nil, nil, tier, begin, lastSnapshot, rows, target, &fingerprint, attempt)
	}
	return out, err
}

func (c *directCatalog) sortClosedLegacyInputs(ctx context.Context, sorter *directClosedSort, sources []directClosedSource, columns []directColumn, tier int) error {
	actor := personActorColumn(columns)
	budget := directCompactionReadBudget{inputBytes: directClosedCompactionDecodedLimit, readWorkers: 1}
	var batch [][]any
	var batchBytes int64
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		if err := c.checkClosedCompactionPressure(); err != nil {
			return err
		}
		err := sorter.append(ctx, batch, tier)
		clear(batch)
		batch = batch[:0]
		batchBytes = 0
		return err
	}
	for _, source := range sources {
		if err := c.checkClosedCompactionPressure(); err != nil {
			return err
		}
		f, err := os.Open(source.path)
		if err != nil {
			return err
		}
		reader, err := newClosedCompactionReader(f, source.input.footer)
		if err != nil {
			f.Close()
			return err
		}
		err = visitCompactionParquet(ctx, reader, source.input, columns, &budget, directClosedCompactionArrowLimit, func(row []any) error {
			n := directParquetRowBytes(row)
			if len(batch) > 0 && batchBytes+n > directCompactionBatchBytes {
				if err := flush(); err != nil {
					return err
				}
			}
			for i, value := range row {
				if text, ok := value.(string); ok {
					row[i] = strings.Clone(text)
				}
			}
			if sorter.personIndex >= 0 {
				person := c.resolvedCompactionPerson(row, actor)
				row = slices.Insert(row, sorter.personIndex, person)
			}
			batch = append(batch, row)
			batchBytes += n
			return nil
		})
		if err = errors.Join(err, reader.Close()); err != nil {
			return err
		}
	}
	if err := flush(); err != nil {
		return err
	}
	return sorter.sort(ctx)
}

func (c *directCatalog) checkClosedCompactionPressure() error {
	if c.compactionCheckPressure != nil && c.compactionCheckPressure() {
		return ErrHostedEngineMemory
	}
	return nil
}

func (c *directCatalog) writeClosedCompaction(ctx context.Context, sorter *directClosedSort, table *directTable, partitions []string, columns []directColumn, keys []string, m *directPropertyMaterializer, tier int, begin, lastSnapshot, rows, fileTarget int64, expected *directClosedFingerprint, attempt string) (results []directFile, err error) {
	source, err := os.Open(sorter.path)
	if err != nil {
		return nil, err
	}
	reader, err := newClosedCompactionReader(source, 0)
	if err != nil {
		source.Close()
		return nil, err
	}
	defer reader.Close()
	var sinks []*directCompactionDiskSink
	defer func() {
		if err != nil {
			for _, sink := range sinks {
				sink.file.Close()
				os.Remove(sink.file.Name())
				c.importScratch.bytes.Add(-sink.size)
			}
		}
	}()
	defer func() {
		if cause := recover(); cause != nil {
			err = recoverDirectCompactionRead(cause)
			results = nil
		}
	}()
	outputColumns := append(slices.Clone(columns), directCompactionDayColumn)
	actor := personActorColumn(columns)
	if c.compactionPersons != nil {
		outputColumns = append(outputColumns, directPersonColumn)
	}
	if c.personBucketed(tier) {
		outputColumns = append(outputColumns, directPersonBucketColumn)
	}
	for i, key := range keys {
		outputColumns = append(outputColumns, directTypedPropertyColumn(i, key))
	}
	var active *directClosedOutput
	defer func() {
		if active != nil {
			active.stream.writer.Close()
			active.sink.file.Close()
		}
	}()
	open := func(period time.Time) error {
		f, err := os.CreateTemp(c.importScratch.dir, "output-*.parquet")
		if err != nil {
			return err
		}
		sink := &directCompactionDiskSink{file: f, scratch: c.importScratch}
		if c.compactionFileTarget > 0 {
			// A small output must still be claimable by a child at the
			// next tier even if the encoded rows expanded unexpectedly.
			sink.maxBytes = c.compactionFileTarget * 2
		}
		sinks = append(sinks, sink)
		stream, err := openDirectCompactionStream(outputColumns, sink, c.compactionGroupRows())
		if err != nil {
			f.Close()
			return err
		}
		active = &directClosedOutput{sink: sink, stream: stream, period: period}
		return nil
	}
	finish := func() error {
		if active == nil {
			return nil
		}
		f, err := active.stream.finish()
		err = errors.Join(err, active.sink.file.Close())
		if err != nil {
			return err
		}
		f, err = c.nameCompactionOutput(f, table, partitions, tier, keys, begin, lastSnapshot, attempt)
		if err != nil {
			return err
		}
		f.scratchPath = active.sink.file.Name()
		results = append(results, f)
		active = nil
		return nil
	}
	batchLimit := int64(directCompactionBatchBytes)
	if c.compactionFileTarget > 0 {
		batchLimit = min(batchLimit, c.compactionFileTarget/2)
	}
	var batch [][]any
	var batchBytes int64
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		if err := c.checkClosedCompactionPressure(); err != nil {
			return err
		}
		err := m.materializeBatches(ctx, batch, sorter.properties, keys, batchLimit, func(rows [][]any) error {
			if err := c.checkClosedCompactionPressure(); err != nil {
				return err
			}
			// A raw batch may produce many typed sub-batches. Rotate
			// here, not after the raw flush, before accepting the next
			// expanded batch. Keep slack for page headers and the footer.
			if active.stream.rows > 0 && active.sink.size+active.stream.estimatedGroupBytes()+compactionBatchBytes(rows) > fileTarget {
				period := active.period
				if err := finish(); err != nil {
					return err
				}
				if err := open(period); err != nil {
					return err
				}
			}
			return active.stream.appendRows(ctx, rows)
		})
		clear(batch)
		batch = batch[:0]
		batchBytes = 0
		return err
	}
	var actual directClosedFingerprint
	if expected != nil {
		actual.seed = expected.seed
	}
	var previousPeriod, previousTime time.Time
	var previousName string
	var previousID, previousBucket int64
	var visited int64
	err = scanDirectParquet(ctx, reader, directFile{rows: rows}, sorter.columns, nil, &directCompactionAllocator{limit: directClosedCompactionArrowLimit}, func(row directReadRow) error {
		// Scratch person is a derived value, never part of the canonical row.
		var person any
		if sorter.personIndex >= 0 {
			person = row.Values[sorter.personIndex]
			row.Values = slices.Delete(row.Values, sorter.personIndex, sorter.personIndex+1)
			if person != c.resolvedCompactionPerson(row.Values, actor) {
				return directUnsupported(directFallbackParquet, "closed compaction person differs from pinned mapping")
			}
		} else if c.compactionPersons != nil {
			person = c.resolvedCompactionPerson(row.Values, actor)
		}
		bucket := directPersonBucket(person)
		if expected != nil {
			actual.add(row.Values)
		}
		at := row.Values[sorter.eventTime].(time.Time)
		period := directCompactionPeriod(at, tier)
		name := directSortEvent(row.Values[sorter.eventName])
		rowID := row.Values[len(columns)-2].(int64)
		if visited > 0 {
			order := period.Compare(previousPeriod)
			if order == 0 {
				order = strings.Compare(name, previousName)
			}
			if order == 0 && c.personBucketed(tier) {
				order = cmp.Compare(bucket, previousBucket)
			}
			if order == 0 {
				order = at.Compare(previousTime)
			}
			if order == 0 {
				order = cmp.Compare(rowID, previousID)
			}
			if order <= 0 {
				return directUnsupported(directFallbackParquet, "closed compaction sorted rows are out of order")
			}
		}
		if active != nil && active.period == period && c.personBucketed(tier) &&
			(name != previousName || bucket != previousBucket) {
			if err := flush(); err != nil {
				return err
			}
			active.stream.groupBreak = true
		}
		previousPeriod, previousName, previousTime, previousID = period, name, at, rowID
		previousBucket = bucket
		visited++
		if active == nil || active.period != period {
			if err := flush(); err != nil {
				return err
			}
			if err := finish(); err != nil {
				return err
			}
			if err := open(period); err != nil {
				return err
			}
		}
		fields := append(row.Values, directCompactionPeriod(at, 2))
		if c.compactionPersons != nil {
			fields = append(fields, person)
		}
		if c.personBucketed(tier) {
			if person == nil {
				fields = append(fields, nil)
			} else {
				fields = append(fields, bucket)
			}
		}
		n := directParquetRowBytes(fields)
		if len(batch) > 0 && batchBytes+n > batchLimit {
			if err := flush(); err != nil {
				return err
			}
		}
		// Binary scratch strings are freshly allocated by the reader.
		batch = append(batch, fields)
		batchBytes += n
		return nil
	})
	if err != nil {
		return nil, err
	}
	if expected != nil && (actual.sum != expected.sum || actual.xor != expected.xor) {
		return nil, directUnsupported(directFallbackParquet, "compaction sorted rows differ from validated source")
	}
	if err := flush(); err != nil {
		return nil, err
	}
	if err := finish(); err != nil {
		return nil, err
	}
	var written int64
	for _, f := range results {
		written += f.rows
	}
	if written != rows {
		return nil, directUnsupported(directFallbackParquet, "closed compaction output row count mismatch")
	}
	return results, nil
}
