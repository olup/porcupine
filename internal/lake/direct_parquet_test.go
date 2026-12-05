package lake

import (
	"bytes"
	"database/sql"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
)

func TestDirectParquetMissingHostedGuardTenant(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, table, column   string
		fileSnapshot          int64
		nullable, nullDefault bool
		want                  bool
	}{
		{"older migration", "hosted_write_guard", "tenant_id", 9, true, true, true},
		{"same transaction", "hosted_write_guard", "tenant_id", 10, true, true, true},
		{"later file", "hosted_write_guard", "tenant_id", 11, true, true, false},
		{"required column", "hosted_write_guard", "tenant_id", 10, false, true, false},
		{"non-null initial default", "hosted_write_guard", "tenant_id", 10, true, false, false},
		{"another column", "hosted_write_guard", "source_id", 10, true, true, false},
		{"another table", "current_events", "tenant_id", 10, true, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			file := directFile{table: &directTable{name: tc.table}, schemaSnapshot: tc.fileSnapshot}
			column := directColumn{name: tc.column, begin: 10, nullable: tc.nullable, initialDefaultNull: tc.nullDefault}
			if got := file.allowsMissingColumn(column); got != tc.want {
				t.Fatalf("allowsMissingColumn() = %t, want %t", got, tc.want)
			}
		})
	}
}

func TestDirectParquetRoundTrip(t *testing.T) {
	t.Parallel()
	before := time.Date(1969, 12, 1, 0, 0, 0, 123000, time.UTC)
	after := time.Date(2026, 12, 1, 0, 0, 0, 123000, time.UTC)
	plain, dictionary, delta := parquet.Encodings.Plain, parquet.Encodings.RLEDict, parquet.Encodings.DeltaBinaryPacked
	fixtures := []struct {
		column   directColumn
		encoding parquet.Encoding
		values   [3]any
	}{
		// All current_events columns, plus heads, delete and reserved compaction fields.
		{directColumn{id: 1, name: "id", kind: "int64", nullable: true}, delta, [3]any{int64(math.MinInt64), int64(math.MaxInt64), nil}},
		{directColumn{id: 2, name: "project_id", kind: "varchar", nullable: true}, dictionary, [3]any{"project-a", "project-a", nil}},
		{directColumn{id: 3, name: "uuid", kind: "varchar"}, plain, [3]any{"uuid-001", "uuid-002", "uuid-003"}},
		{directColumn{id: 4, name: "event", kind: "varchar", nullable: true}, dictionary, [3]any{"purchase", "", nil}},
		{directColumn{id: 5, name: "distinct_id", kind: "varchar", nullable: true}, plain, [3]any{"visitor-1", "visitor-2", nil}},
		{directColumn{id: 6, name: "properties", kind: "varchar", nullable: true}, plain, [3]any{`{"action":"purchase","amount":15}`, `{"action":"browse","name":"élan"}`, nil}},
		{directColumn{id: 7, name: "timestamp", kind: "varchar", nullable: true}, plain, [3]any{before.Format(time.RFC3339Nano), after.Format(time.RFC3339Nano), nil}},
		{directColumn{id: 8, name: "timestamp_ms", kind: "int64", nullable: true}, delta, [3]any{before.UnixMilli(), after.UnixMilli(), nil}},
		{directColumn{id: 9, name: "event_time", kind: "timestamptz", nullable: true}, delta, [3]any{before, after, nil}},
		{directColumn{id: 10, name: "received_at", kind: "varchar", nullable: true}, plain, [3]any{after.Format(time.RFC3339Nano), before.Format(time.RFC3339Nano), nil}},
		{directColumn{id: 11, name: "received_at_ms", kind: "int64", nullable: true}, delta, [3]any{after.UnixMilli(), before.UnixMilli(), nil}},
		{directColumn{id: 12, name: "revision", kind: "uint64", nullable: true}, dictionary, [3]any{uint64(0), uint64(math.MaxUint64), nil}},
		{directColumn{id: 13, name: "source_id", kind: "varchar", nullable: true}, dictionary, [3]any{"source-a", "source-b", nil}},
		{directColumn{id: 14, name: "message_id", kind: "varchar", nullable: true}, plain, [3]any{"message-a", "message-b", nil}},
		{directColumn{id: 15, name: "event_type", kind: "varchar", nullable: true}, dictionary, [3]any{"track", "identify", nil}},
		{directColumn{id: 16, name: "context", kind: "varchar", nullable: true}, dictionary, [3]any{`{"page":"/home"}`, "{}", nil}},
		{directColumn{id: 17, name: "is_imported", kind: "uint8", nullable: true}, dictionary, [3]any{uint8(0), uint8(math.MaxUint8), nil}},
		{directColumn{id: 18, name: "identity_snapshot", kind: "varchar", nullable: true}, dictionary, [3]any{`{"version":1}`, `{"version":2}`, nil}},
		{directColumn{id: 19, name: "original_snapshot", kind: "varchar", nullable: true}, dictionary, [3]any{"{}", "{}", nil}},
		{directColumn{id: 20, name: "event_id", kind: "int64", nullable: true}, delta, [3]any{int64(2), int64(1), nil}},
		{directColumn{id: 21, name: "is_deleted", kind: "boolean", nullable: true}, plain, [3]any{false, true, nil}},
		{directColumn{id: 22, name: "proof_version", kind: "int32", nullable: true}, dictionary, [3]any{int32(math.MinInt32), int32(math.MaxInt32), nil}},
		{directDeleteColumns[0], dictionary, [3]any{"file.parquet", "file.parquet", "file.parquet"}},
		{directDeleteColumns[1], delta, [3]any{int64(0), int64(3), int64(9)}},
		{directCompactionRowIDColumn, delta, [3]any{int64(100), int64(101), int64(102)}},
		{directDeleteSnapshotColumn, dictionary, [3]any{int64(4), int64(5), nil}},
	}
	columns := make([]directColumn, 0, len(fixtures))
	want := make([][]any, 3)
	for _, fixture := range fixtures {
		columns = append(columns, fixture.column)
		for i, value := range fixture.values {
			want[i] = append(want[i], value)
		}
	}
	// Every live staged file uses this same stageParquet path. Compare the bytes
	// and catalog metadata with the original Snappy/default encoder settings.
	const dataPath = "s3://fixture/project/"
	catalog := &directCatalog{dataPath: dataPath}
	table := &directTable{name: "current_events", path: dataPath + "current_events/"}
	live, err := catalog.stageParquet(t.Context(), table, columns, want, []string{"2026", "12"}, false)
	if err != nil {
		t.Fatal(err)
	}
	assertLiveParquetMatchesMain(t, live, columns, want)

	props := directCompactionParquetWriterProperties(table.name, columns)
	if props.MaxRowGroupLength() != 100_000 || props.CompressionLevel() != 1 {
		t.Fatalf("writer row group limit=%d compression level=%d", props.MaxRowGroupLength(), props.CompressionLevel())
	}
	buf := directParquetBuffer{limit: maxDirectStagedBytes}
	f, err := encodeDirectParquet(t.Context(), columns, want, &buf, props)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := file.NewParquetReader(bytes.NewReader(buf.data))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	var got [][]any
	err = scanDirectParquet(t.Context(), reader, f, columns, nil, memory.DefaultAllocator, func(row directReadRow) error {
		got = append(got, row.Values)
		return nil
	})
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("Parquet rows = %#v, error = %v, want %#v", got, err, want)
	}
	if f.size != int64(len(buf.data)) || f.footer <= 0 || f.groups != reader.NumRowGroups() {
		t.Fatalf("invalid catalog file metadata: size=%d footer=%d groups=%d", f.size, f.footer, f.groups)
	}
	for i, column := range columns {
		var compressed, nulls int64
		for j := range reader.NumRowGroups() {
			meta := reader.MetaData()
			field := meta.Schema.Column(i).SchemaNode()
			if field.Name() != column.name || field.FieldID() != column.id {
				t.Fatalf("column %s, field=%s field id=%d", column.name, field.Name(), field.FieldID())
			}
			chunk, err := meta.RowGroup(j).ColumnChunk(i)
			if err != nil {
				t.Fatal(err)
			}
			if chunk.Compression() != compress.Codecs.Zstd {
				t.Fatalf("column %s encoded with %v, want Zstd", column.name, chunk.Compression())
			}
			encoding := fixtures[i].encoding
			if !slices.Contains(chunk.Encodings(), encoding) || chunk.HasDictionaryPage() != (encoding == dictionary) {
				t.Fatalf("column %s: encodings %v, dictionary=%t, want %v", column.name, chunk.Encodings(), chunk.HasDictionaryPage(), encoding)
			}
			stats, err := chunk.Statistics()
			if err != nil || stats == nil || !stats.HasMinMax() || !stats.HasNullCount() {
				t.Fatalf("column %s missing Parquet statistics: %v, %v", column.name, stats, err)
			}
			compressed += chunk.TotalCompressedSize()
			nulls += stats.NullCount()
		}
		stats := f.stats[i]
		var wantNulls int64
		if column.nullable {
			wantNulls = 1
		}
		if stats.size != compressed || compressed <= 0 || stats.nulls != wantNulls || nulls != wantNulls || stats.min == nil || stats.max == nil {
			t.Fatalf("column %s: invalid catalog or Parquet statistics: %+v, compressed=%d nulls=%d", column.name, stats, compressed, nulls)
		}
	}

	// The native reader must be able to read every newly selected encoding.
	path := filepath.Join(t.TempDir(), "direct.parquet")
	if err := os.WriteFile(path, buf.data, 0600); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var count, minID, maxID, minTimestamp, maxTimestamp int64
	var properties string
	err = db.QueryRowContext(t.Context(), `SELECT count(*), min(id), max(id),
 epoch_us(min(event_time)), epoch_us(max(event_time)), max(properties) FILTER (WHERE uuid='uuid-001')
FROM read_parquet(?)`, path).Scan(&count, &minID, &maxID, &minTimestamp, &maxTimestamp, &properties)
	if err != nil || count != int64(len(want)) || minID != math.MinInt64 || maxID != math.MaxInt64 ||
		minTimestamp != before.UnixMicro() || maxTimestamp != after.UnixMicro() || properties != fixtures[5].values[0] {
		t.Fatalf("DuckDB roundtrip: count=%d ids=%d..%d timestamps=%d..%d properties=%q error=%v", count, minID, maxID, minTimestamp, maxTimestamp, properties, err)
	}
}

func assertLiveParquetMatchesMain(t *testing.T, live directFile, columns []directColumn, rows [][]any) {
	t.Helper()
	ref := directParquetBuffer{limit: maxDirectStagedBytes}
	main, err := encodeDirectParquet(t.Context(), columns, rows, &ref, parquet.NewWriterProperties(parquet.WithCompression(compress.Codecs.Snappy)))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(live.data, ref.data) {
		t.Fatal("live Parquet differs from the original Snappy/default writer")
	}
	if live.size != main.size || live.rows != main.rows || live.footer != main.footer || live.groups != main.groups || !reflect.DeepEqual(live.stats, main.stats) {
		t.Fatal("live Parquet catalog metadata differs from the original writer")
	}
}

func TestDirectParquetLiveAndCompactionRowGroups(t *testing.T) {
	t.Parallel()
	columns := []directColumn{{id: 1, name: "event_id", kind: "int64"}}
	rows := make([][]any, 100_001)
	for i := range rows {
		rows[i] = []any{int64(i)}
	}
	const dataPath = "s3://fixture/project/"
	table := &directTable{name: "heads", path: dataPath + "heads/", columns: columns}
	catalog := &directCatalog{dataPath: dataPath, tables: map[string]*directTable{"heads": table}}
	live, err := catalog.stage(t.Context(), "heads", rows)
	if err != nil {
		t.Fatal(err)
	}
	assertLiveParquetMatchesMain(t, live, columns, rows)

	if live.groups != 1 {
		t.Fatalf("live row groups = %d, want 1", live.groups)
	}
	compacted, err := catalog.stageParquetWithProperties(t.Context(), table, columns, rows, nil, false, directCompactionParquetWriterProperties(table.name, columns))
	if err != nil {
		t.Fatal(err)
	}
	if compacted.groups != 2 {
		t.Fatalf("compaction row groups = %d, want 2", compacted.groups)
	}

	deleteRows := [][]any{{live.uri, int64(0)}, {live.uri, int64(2)}}
	deletion, err := catalog.stageParquet(t.Context(), table, directDeleteColumns, deleteRows, nil, true)
	if err != nil {
		t.Fatal(err)
	}
	assertLiveParquetMatchesMain(t, deletion, directDeleteColumns, deleteRows)
}

func TestDirectParquetRejectsEncryptedCatalog(t *testing.T) {
	t.Parallel()
	key := ProjectWriteKey{SourceID: "source", ProjectID: "project"}
	scope := HostedProjectScope{Key: key, CatalogID: SharedNativeCatalogID(key.SourceID, key.ProjectID)}
	store := &DuckLakeStore{
		Config:        DuckLakeConfig{SharedSourceID: key.SourceID, Encrypted: true},
		SharedCatalog: new(sql.DB),
		Remote:        &DuckLakeObjectStore{},
	}
	if _, err := newDirectCatalog(store, scope, nil); DirectLiveFallbackReason(err) != directFallbackEncrypted {
		t.Fatalf("encrypted store: expected direct writer fallback, got %v", err)
	}
	options := directCatalogOptions{
		version:   sql.NullString{String: "1.1", Valid: true},
		dataPath:  sql.NullString{String: "s3://fixture/project/", Valid: true},
		encrypted: sql.NullString{String: "true", Valid: true},
		inlining:  sql.NullString{String: "0", Valid: true},
	}
	if err := options.validate(options.dataPath.String); DirectLiveFallbackReason(err) != directFallbackEncrypted {
		t.Fatalf("encrypted catalog: expected direct writer fallback, got %v", err)
	}
}
