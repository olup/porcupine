package lake

import (
	"bytes"
	"cmp"
	"database/sql"
	"encoding/binary"
	"errors"
	"hash/maphash"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/golang/snappy"
)

func TestDirectClosedCompactionBufferedSnappyPage(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	// This incompressible PLAIN string data page straddles the Parquet
	// reader's 16KiB page-header buffer by fewer than bytes.MinRead bytes.
	// A correct buffered read must preserve the entire compressed tail.
	rng := rand.New(rand.NewSource(17))
	payload := make([]byte, 16_500)
	const alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	for i := range payload {
		payload[i] = alphabet[rng.Intn(len(alphabet))]
	}
	base := []directColumn{{id: 1, name: "properties", kind: "varchar"}}
	buf := directParquetBuffer{limit: maxDirectStagedBytes}
	f, err := encodeDirectParquet(ctx, base, [][]any{{string(payload)}}, &buf, parquet.NewWriterProperties(
		parquet.WithCompression(compress.Codecs.Snappy), parquet.WithDictionaryDefault(false), parquet.WithStats(false),
	))
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "snappy.parquet")
	if err := os.WriteFile(path, buf.data, 0600); err != nil {
		t.Fatal(err)
	}
	source, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := newClosedCompactionReader(source, f.footer)
	if err != nil {
		source.Close()
		t.Fatal(err)
	}
	defer reader.Close()
	chunk, err := reader.MetaData().RowGroup(0).ColumnChunk(0)
	if err != nil {
		t.Fatal(err)
	}
	if compressed := chunk.TotalCompressedSize(); compressed <= 16<<10 || compressed > (16<<10)+512 {
		t.Fatalf("fixture chunk not at short-read boundary: %d bytes", compressed)
	}
	columns := append(slices.Clone(base), directCompactionRowIDColumn, directDeleteSnapshotColumn)
	input := directCompactionInput{directFile: f, rowIDStart: sql.NullInt64{Int64: 8, Valid: true}}
	var visited int
	err = visitCompactionParquet(ctx, reader, input, columns, &directCompactionReadBudget{}, directClosedCompactionArrowLimit, func(row []any) error {
		visited++
		if !reflect.DeepEqual(row, []any{string(payload), int64(8), int64(0)}) {
			t.Fatal("Snappy page values changed")
		}
		return nil
	})
	if err != nil || visited != 1 {
		t.Fatalf("read %d buffered Snappy rows, error=%v", visited, err)
	}
	// Corrupt the known compressed PLAIN body while retaining the footer.
	// The codec's exact panic must become an unsupported-data error, not
	// terminate the maintenance runner or emit a partial replacement.
	plain := binary.LittleEndian.AppendUint32(nil, uint32(len(payload)))
	plain = append(plain, payload...)
	page := snappy.Encode(nil, plain)
	offset := bytes.Index(buf.data, page)
	if offset < 0 {
		t.Fatal("could not locate Snappy fixture page")
	}
	bad := slices.Clone(buf.data)
	for i := 0; i < 10; i++ {
		bad[offset+i] = 0xff
	}
	badPath := filepath.Join(t.TempDir(), "bad-snappy.parquet")
	if err := os.WriteFile(badPath, bad, 0600); err != nil {
		t.Fatal(err)
	}
	badSource, err := os.Open(badPath)
	if err != nil {
		t.Fatal(err)
	}
	badReader, err := newClosedCompactionReader(badSource, f.footer)
	if err != nil {
		badSource.Close()
		t.Fatal(err)
	}
	defer badReader.Close()
	err = visitCompactionParquet(ctx, badReader, input, columns, &directCompactionReadBudget{}, directClosedCompactionArrowLimit, func(row []any) error {
		t.Fatal("corrupt source emitted a row")
		return nil
	})
	if !errors.Is(err, errDirectCompactionSnappyDecode) || DirectLiveFallbackReason(err) != directFallbackParquet {
		t.Fatalf("corrupt page error = %v", err)
	}

}

func TestDirectCompactionAllocatorPaddingBounds(t *testing.T) {
	t.Parallel()
	a := &directCompactionAllocator{limit: 2048, padding: bytes.MinRead}
	data := a.Allocate(64)
	if len(data) != 64 || cap(data) != 64+bytes.MinRead || a.allocated != cap(data) {
		t.Fatal("initial buffer padding not charged")
	}
	data[0] = 17
	data = a.Reallocate(128, data)
	if len(data) != 128 || cap(data) != 128+bytes.MinRead || a.allocated != cap(data) || data[0] != 17 {
		t.Fatal("expanded buffer lost capacity or contents")
	}
	data = a.Reallocate(32, data)
	if len(data) != 32 || a.allocated != cap(data) || cap(data)-len(data) < bytes.MinRead {
		t.Fatal("shrunk buffer lost padding accounting")
	}
	a.Free(data)
	if a.allocated != 0 {
		t.Fatal("allocator leaked reserved padding")
	}
	defer func() {
		if got := recover(); got != errDirectCompactionArrowBudget {
			t.Fatalf("invalid allocation panic=%v", got)
		}
	}()
	a.Allocate(a.limit - a.padding + 1)
}

func TestDirectCompactionReadRecoveryDoesNotSwallowOtherPanics(t *testing.T) {
	t.Parallel()
	const cause = "unexpected failure"
	defer func() {
		if got := recover(); got != cause {
			t.Fatalf("unrelated panic=%v", got)
		}
	}()
	recoverDirectCompactionRead(cause)
}

func TestDirectClosedCompactionSortMemoryBound(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	columns := []directColumn{
		{id: 1, name: "event", kind: "varchar"},
		{id: 2, name: "event_time", kind: "timestamptz"},
	}
	for _, bytes := range []int64{-1, 64 << 20, (128 << 20) + 1, 385 << 20} {
		if sorter, err := openDirectClosedSort(ctx, t.TempDir(), columns, bytes); err == nil {
			sorter.close()
			t.Fatalf("accepted invalid memory limit %d", bytes)
		}
	}
	for _, tc := range []struct {
		bytes int64
		want  string
	}{{0, "128.0 MiB"}, {256 << 20, "256.0 MiB"}, {directClosedCompactionSortMaxBytes, "384.0 MiB"}} {
		sorter, err := openDirectClosedSort(ctx, t.TempDir(), columns, tc.bytes)
		if err != nil {
			t.Fatal(err)
		}
		var got string
		err = sorter.conn.QueryRowContext(ctx, "SELECT current_setting('memory_limit')").Scan(&got)
		sorter.close()
		if err != nil || got != tc.want {
			t.Fatalf("memory setting=%q, want %q, error=%v", got, tc.want, err)
		}
	}
}

func TestDirectClosedCompactionSortPreservesPhysicalTypes(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	columns := []directColumn{
		{id: 1, name: "event", kind: "varchar", nullable: true},
		{id: 2, name: "event_time", kind: "timestamptz"},
		{id: 3, name: "properties", kind: "varchar", nullable: true},
		{id: 4, name: "i32", kind: "int32"},
		{id: 5, name: "i64", kind: "int64"},
		{id: 6, name: "u64", kind: "uint64"},
		{id: 7, name: "u8", kind: "uint8"},
		{id: 8, name: "bool", kind: "boolean"},
		directCompactionRowIDColumn, directDeleteSnapshotColumn,
	}
	at := time.Date(1969, 12, 31, 23, 59, 59, 999999000, time.UTC)
	row := func(name, properties any, t time.Time, id int64) []any {
		return []any{name, t, properties, int32(math.MinInt32), int64(math.MinInt64), uint64(math.MaxUint64), uint8(math.MaxUint8), id%2 == 0, id, int64(7)}
	}
	// Byte ordering includes a NULL and empty-string tie, NUL, and a
	// malformed UTF-8 legacy value. BLOB scratch representation must not
	// normalize the original VARCHAR or its arbitrary JSON bytes.
	want := [][]any{
		row(nil, "\x00\xff", at, 0),
		row("", nil, at, 1),
		row("\x00", "{\"z\":1}", at, 2),
		row("é", "{\"z\":2}", at.Add(-time.Microsecond), 3),
		row("é", "", at, 4),
		row("\xff", nil, at, 5),
	}
	sorter, err := openDirectClosedSort(ctx, t.TempDir(), columns, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer sorter.close()
	if err := sorter.append(ctx, [][]any{want[5], want[4], want[1]}, 4); err != nil {
		t.Fatal(err)
	}
	if err := sorter.append(ctx, [][]any{want[3], want[2], want[0]}, 4); err != nil {
		t.Fatal(err)
	}
	if err := sorter.sort(ctx); err != nil {
		t.Fatal(err)
	}
	sorter.close()
	source, err := os.Open(sorter.path)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := newClosedCompactionReader(source, 0)
	if err != nil {
		source.Close()
		t.Fatal(err)
	}
	defer reader.Close()
	var got [][]any
	err = scanDirectParquet(ctx, reader, directFile{rows: int64(len(want))}, sorter.columns, nil, memory.DefaultAllocator, func(row directReadRow) error {
		got = append(got, row.Values)
		return nil
	})
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("sorted rows=%#v, want=%#v error=%v", got, want, err)
	}
}

func TestDirectClosedCompactionSortReadsValidatedParquet(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	dir := t.TempDir()
	columns := []directColumn{
		{id: 1, name: "event", kind: "varchar", nullable: true},
		{id: 2, name: "event_time", kind: "timestamptz"},
		{id: 3, name: "properties", kind: "varchar", nullable: true},
		{id: 4, name: "i32", kind: "int32"},
		{id: 5, name: "i64", kind: "int64"},
		{id: 6, name: "u64", kind: "uint64"},
		{id: 7, name: "u8", kind: "uint8"},
		{id: 8, name: "bool", kind: "boolean"},
		directCompactionRowIDColumn, directDeleteSnapshotColumn,
	}
	rowIDIndex := len(columns) - 2
	columns[rowIDIndex].nullable = true // Helper also covers legal nullable metadata defaults.
	day := time.Date(1969, 11, 1, 0, 0, 0, 0, time.UTC)
	later := time.Date(1969, 11, 30, 23, 59, 59, 999999000, time.UTC)
	row := func(event, props any, time time.Time, id, snap int64) []any {
		return []any{event, time, props, int32(math.MinInt32), int64(math.MinInt64), uint64(math.MaxUint64), uint8(math.MaxUint8), id%2 == 0, id, snap}
	}
	want := [][]any{
		row("z\\x00", "\\xFF", later, 100, 17),
		row("é", "café", day.Add(time.Microsecond), 101, 17),
		row(nil, "", day, 102, 17),
		row("", nil, day, 4, 7),
		row("\x00", "utf8\x00", day.AddDate(0, 0, 7), 7, 10),
		row("a", "{\"plan\":\"free\"}", day.AddDate(0, 0, 6), 9, 7),
		row("default", nil, day, 500, 22),
	}
	raw := make([][]any, 3)
	for i := range raw {
		raw[i] = want[i][:rowIDIndex]
	}
	compactColumns := append(slices.Clone(columns), directCompactionDayColumn, directTypedPropertyColumn(0, "plan"))
	compact := make([][]any, 3)
	for i := range compact {
		r := want[i+3]
		compact[i] = append(slices.Clone(r), directCompactionPeriod(r[1].(time.Time), 2), "irrelevant")
	}
	makeSource := func(path string, sourceColumns []directColumn, rows [][]any, begin int64, rowStart, maxSnap sql.NullInt64) directClosedSource {
		t.Helper()
		buf := directParquetBuffer{limit: maxDirectStagedBytes}
		f, err := encodeDirectParquet(ctx, sourceColumns, rows, &buf, nil)
		if err != nil {
			t.Fatal(err)
		}
		fullPath := filepath.Join(dir, path)
		if err := os.WriteFile(fullPath, buf.data, 0600); err != nil {
			t.Fatal(err)
		}
		f.path, f.begin = path, begin
		input := directCompactionInput{directFile: f, rowIDStart: rowStart, partialMax: maxSnap}
		source, err := os.Open(fullPath)
		if err != nil {
			t.Fatal(err)
		}
		reader, err := newClosedCompactionReader(source, f.footer)
		if err != nil {
			source.Close()
			t.Fatal(err)
		}
		defer reader.Close()
		budget := directCompactionReadBudget{}
		if err := visitCompactionParquet(ctx, reader, input, columns, &budget, directClosedCompactionArrowLimit, func(row []any) error { return nil }); err != nil {
			t.Fatal(err)
		}
		return directClosedSource{path: fullPath, input: input}
	}
	nullable := slices.Clone(want[6])
	nullable[rowIDIndex], nullable[rowIDIndex+1] = nil, nil
	sources := []directClosedSource{
		makeSource("raw.parquet", columns[:rowIDIndex], raw, 17, sql.NullInt64{Int64: 100, Valid: true}, sql.NullInt64{}),
		makeSource("ducklake-0192d438-4775-7b8f-a5cc-113457906334-closed-v1-props-v1-cGxhbg-period-2.parquet", compactColumns, compact, 7, sql.NullInt64{}, sql.NullInt64{Int64: 10, Valid: true}),
		makeSource("nullable-metadata.parquet", columns, [][]any{nullable}, 22, sql.NullInt64{Int64: 500, Valid: true}, sql.NullInt64{}),
	}
	for _, tier := range []int{2, 3, 4} {
		sorter, err := openDirectClosedSort(ctx, dir, columns, 0)
		if err != nil {
			t.Fatal(err)
		}
		if err := sorter.sortInputs(ctx, sources, columns, tier); err != nil {
			sorter.close()
			t.Fatal(err)
		}
		if sorter.appenderTable {
			t.Fatal("direct COPY path allocated an appender table")
		}
		sorter.close()
		f, err := os.Open(sorter.path)
		if err != nil {
			t.Fatal(err)
		}
		reader, err := newClosedCompactionReader(f, 0)
		if err != nil {
			f.Close()
			t.Fatal(err)
		}
		var got [][]any
		err = scanDirectParquet(ctx, reader, directFile{rows: int64(len(want))}, sorter.columns, nil, memory.DefaultAllocator, func(row directReadRow) error {
			got = append(got, row.Values)
			return nil
		})
		reader.Close()
		if err != nil {
			t.Fatal(err)
		}
		expect := slices.Clone(want)
		slices.SortFunc(expect, func(a, b []any) int {
			at, bt := a[1].(time.Time), b[1].(time.Time)
			if n := directCompactionPeriod(at, tier).Compare(directCompactionPeriod(bt, tier)); n != 0 {
				return n
			}
			if n := strings.Compare(directSortEvent(a[0]), directSortEvent(b[0])); n != 0 {
				return n
			}
			if n := at.Compare(bt); n != 0 {
				return n
			}
			return cmp.Compare(a[rowIDIndex].(int64), b[rowIDIndex].(int64))
		})
		if !reflect.DeepEqual(got, expect) {
			t.Fatalf("tier %d: got %#v, want %#v", tier, got, expect)
		}
		if err := os.Remove(sorter.path); err != nil {
			t.Fatal(err)
		}
	}
}

func TestDirectClosedCompactionFingerprintCanonicalCells(t *testing.T) {
	t.Parallel()
	seed := maphash.MakeSeed()
	row := []any{nil, "", "ab", "c", int32(3), int64(4), uint64(5), uint8(6), false, time.UnixMicro(-1), int64(42), int64(99)}
	another := []any{"different"}
	var original = directClosedFingerprint{seed: seed}
	if !original.add(row) {
		t.Fatal("valid row classified as legacy malformed")
	}
	original.add(another)
	var reordered = directClosedFingerprint{seed: seed}
	reordered.add(another)
	reordered.add(row)
	if original != reordered {
		t.Fatal("row reordering changed fingerprint")
	}
	for i, value := range []any{"", nil, "a", "bc", int64(3), uint64(4), int64(5), uint64(6), true, time.UnixMicro(0), int64(43), int64(98)} {
		mutated := slices.Clone(row)
		mutated[i] = value
		candidate := directClosedFingerprint{seed: seed}
		candidate.add(mutated)
		candidate.add(another)
		if original == candidate {
			t.Fatalf("field %d modification not detected", i)
		}
	}
	legacy := directClosedFingerprint{seed: seed}
	if legacy.add([]any{"\xFF"}) {
		t.Fatal("invalid UTF-8 not detected")
	}
}

func TestDirectCompactionStreamExactRowGroups(t *testing.T) {
	t.Parallel()
	catalog := directCatalog{}
	if catalog.compactionGroupRows() != 1_048_576 {
		t.Fatal("unexpected default row group")
	}
	catalog.compactionRowGroupRows = 32_768
	if catalog.compactionGroupRows() != 32_768 {
		t.Fatal("small runner row group override not honored")
	}
	catalog.compactionRowGroupRows = 2_097_152
	if catalog.compactionGroupRows() != 1_048_576 {
		t.Fatal("row group maximum not enforced")
	}

	ctx := t.Context()
	column := directColumn{id: 1, name: "event", kind: "varchar"}
	sink := directParquetBuffer{limit: maxDirectStagedBytes}
	stream, err := openDirectCompactionStream([]directColumn{column}, &sink, 3)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.writer.Close()
	for _, batch := range [][][]any{{{"a"}, {"b"}}, {{"c"}, {"d"}}, {{"e"}, {"f"}, {"g"}}} {
		if err := stream.appendRows(ctx, batch); err != nil {
			t.Fatal(err)
		}
	}
	out, err := stream.finish()
	if err != nil {
		t.Fatal(err)
	}
	if out.rows != 7 || out.groups != 3 || out.stats[0].min == nil || *out.stats[0].min != "a" || *out.stats[0].max != "g" {
		t.Fatalf("unexpected streaming output: %+v", out)
	}
}

func TestDirectClosedCompactionRotatesExpandedBatches(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	const dataPath = "s3://fixture/projects/a/"
	table := &directTable{name: "current_events", path: dataPath + "main/current_events/", columns: []directColumn{
		{id: 1, name: "event", kind: "varchar"},
		{id: 2, name: "event_time", kind: "timestamptz"},
		{id: 3, name: "properties", kind: "varchar"},
	}}
	catalog := &directCatalog{dataPath: dataPath, compactionRowGroupRows: 128}
	if err := catalog.enableImportScratch(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	defer catalog.releaseBuffers()
	columns := append(slices.Clone(table.columns), directCompactionRowIDColumn, directDeleteSnapshotColumn)
	at := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	value := strings.Repeat("v", 2048)
	raw := "{\"x\":\"" + value + "\"}"
	const count = 1200
	rows := make([][]any, count)
	for i := range rows {
		rows[i] = []any{"event", at, raw, int64(i), int64(7)}
	}
	// All source rows fit one raw flush, but overlap in the selected JSON
	// paths makes materialization emit multiple typed sub-batches.
	if n := compactionBatchBytes(rows); n >= directCompactionBatchBytes {
		t.Fatalf("fixture has %d raw bytes", n)
	}
	sorter, err := openDirectClosedSort(ctx, t.TempDir(), columns, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer sorter.close()
	if err := sorter.append(ctx, rows, 4); err != nil {
		t.Fatal(err)
	}
	if err := sorter.sort(ctx); err != nil {
		t.Fatal(err)
	}
	sorter.close()
	m, err := openDirectPropertyMaterializer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer m.close()
	keys := []string{"x", "$.x", "/x"}
	files, err := catalog.writeClosedCompaction(ctx, sorter, table, []string{"2026", "12"}, columns, keys, m, 4, 7, 7, count, 2<<20, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(files) < 2 {
		t.Fatalf("expected rotation inside one raw batch, got %d output", len(files))
	}
	fields := append(slices.Clone(columns), directCompactionDayColumn)
	for i, key := range keys {
		fields = append(fields, directTypedPropertyColumn(i, key))
	}
	var visited int64
	for _, out := range files {
		if err := out.validateStagedObject(); err != nil {
			t.Fatal(err)
		}
		if got := directTypedProperties(out.path); !slices.Equal(got, keys) {
			t.Fatalf("typed columns %v, want %v", got, keys)
		}
		f, err := os.Open(out.scratchPath)
		if err != nil {
			t.Fatal(err)
		}
		reader, err := newClosedCompactionReader(f, out.footer)
		if err != nil {
			f.Close()
			t.Fatal(err)
		}
		err = scanDirectParquet(ctx, reader, out, fields, nil, memory.DefaultAllocator, func(row directReadRow) error {
			want := []any{"event", at, raw, visited, int64(7), at, value, value, value}
			if !reflect.DeepEqual(row.Values, want) {
				t.Fatalf("expanded row %d differs", visited)
			}
			visited++
			return nil
		})
		reader.Close()
		if err != nil {
			t.Fatal(err)
		}
	}
	if visited != count {
		t.Fatalf("visited %d of %d rows", visited, count)
	}
}

func TestDirectClosedCompactionRejectsInvalidFooterBeforeDecoding(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		declared  uint32
		magic     string
		length    int64
		committed int64
	}{
		{"trailer invalid", 1, "PARE", 13, 0},
		{"past file beginning", 10, "PAR1", 13, 0},
		{"oversized metadata", directClosedCompactionFooterLimit + 1, "PAR1", directClosedCompactionFooterLimit + 13, 0},
		{"catalog size mismatch", 1, "PAR1", 13, 42},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, err := os.CreateTemp(t.TempDir(), "footer-")
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			if err := f.Truncate(tc.length); err != nil {
				t.Fatal(err)
			}
			if _, err := f.WriteAt([]byte("PAR1"), 0); err != nil {
				t.Fatal(err)
			}
			var trailer [8]byte
			binary.LittleEndian.PutUint32(trailer[:4], tc.declared)
			copy(trailer[4:], tc.magic)
			if _, err := f.WriteAt(trailer[:], tc.length-8); err != nil {
				t.Fatal(err)
			}
			if _, err := newClosedCompactionReader(f, tc.committed); DirectLiveFallbackReason(err) != directFallbackParquet {
				t.Fatalf("reader error=%v", err)
			}
		})
	}
}
