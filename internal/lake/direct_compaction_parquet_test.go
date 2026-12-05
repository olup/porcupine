package lake

import (
	"bytes"
	"context"
	"crypto/sha512"
	"database/sql"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
)

func TestDirectCompactionParquetPreservesSortedRows(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	at := time.Date(2026, 12, 1, 0, 0, 0, 123000, time.UTC)
	later := at.Add(time.Microsecond)
	inputColumns := []directColumn{
		{id: 1, name: "event_time", kind: "timestamptz", nullable: true},
		{id: 2, name: "properties", kind: "varchar", nullable: true},
	}
	columns := append(slices.Clone(inputColumns), directCompactionRowIDColumn, directDeleteSnapshotColumn)
	const dataPath = "s3://fixture/projects/a/"
	table := &directTable{id: 7, name: "current_events", path: dataPath + "main/current_events/", columns: inputColumns}
	partitions := []string{"2026", "12"}
	inputs := []struct {
		rows                   [][]any
		columns                []directColumn
		begin                  int64
		rowIDStart, partialMax sql.NullInt64
	}{
		{[][]any{{later, "z"}, {at, "a"}, {nil, nil}}, inputColumns, 15, sql.NullInt64{Int64: 100, Valid: true}, sql.NullInt64{}},
		{[][]any{{later, "a", int64(21), int64(11)}, {at, "z", int64(18), int64(7)}}, columns, 7,
			sql.NullInt64{Int64: 15, Valid: true}, sql.NullInt64{Int64: 11, Valid: true}},
	}
	objects := map[string][]byte{}
	var sourced []directCompactionInput
	for i, input := range inputs {
		buf := directParquetBuffer{limit: maxDirectStagedBytes}
		props := directCompactionParquetWriterProperties(table.name, input.columns)
		if i == 0 {
			// Live files and older compaction outputs use Snappy.
			props = parquet.NewWriterProperties(parquet.WithCompression(compress.Codecs.Snappy))
		}
		f, err := encodeDirectParquet(ctx, input.columns, input.rows, &buf, props)
		data := buf.data
		if err != nil {
			t.Fatal(err)
		}
		f.id, f.table, f.partitions, f.begin = int64(i), table, partitions, input.begin
		f.uri = table.path + "year=2026/month=12/input-" + string(rune('a'+i)) + ".parquet"
		objects["/"+strings.TrimPrefix(f.uri, "s3://")] = data
		sourced = append(sourced, directCompactionInput{directFile: f, rowIDStart: input.rowIDStart, partialMax: input.partialMax})
	}
	var getCount atomic.Int64
	allRequested := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, found := objects[r.URL.Path]
		if r.Method != http.MethodGet || !found {
			t.Errorf("unexpected S3 request %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
			return
		}
		if getCount.Add(1) == int64(len(sourced)) {
			close(allRequested)
		}
		select {
		case <-r.Context().Done():
			return
		case <-allRequested:
		}
		_, _ = w.Write(data)
	}))
	t.Cleanup(server.Close)
	cfg := DuckLakeS3Config{
		Bucket: "fixture", Prefix: "projects", Region: "fixture", Endpoint: server.URL, UsePathStyle: true,
		AccessKeyID: "fixture-access", SecretAccessKey: "fixture-secret", RequestTimeoutSeconds: 5,
	}
	client, transport, err := NewNativeS3Client(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(transport.CloseIdleConnections)
	catalog := &directCatalog{dataPath: dataPath, remote: &DuckLakeObjectStore{Config: cfg, client: client}}
	result, err := catalog.stageCompaction(ctx, sourced)
	if err != nil {
		t.Fatal(err)
	}
	if result.rows != 5 || result.begin != 7 || result.rowIDStart.Valid || result.partialMax != (sql.NullInt64{Int64: 15, Valid: true}) {
		t.Fatalf("unexpected output metadata, rows=%d begin=%d row_id_start=%v partial_max=%v", result.rows, result.begin, result.rowIDStart, result.partialMax)
	}
	if !slices.Equal(result.partitions, partitions) || !strings.HasPrefix(result.uri, table.path+"year=2026/month=12/") {
		t.Fatalf("unexpected output partition %v %q", result.partitions, result.uri)
	}
	if len(result.stats) != len(inputColumns) || result.size != int64(len(result.data)) || result.footer <= 0 || result.groups != 1 {
		t.Fatalf("unexpected output size, footer, stats or row groups")
	}
	for i, stat := range result.stats {
		if stat.size <= 0 || stat.nulls != 1 || stat.min == nil || stat.max == nil {
			t.Fatalf("unexpected output stats for %s: %+v", inputColumns[i].name, stat)
		}
	}
	if got := result.stats[1]; *got.min != "a" || *got.max != "z" {
		t.Fatalf("unexpected properties range %q to %q", *got.min, *got.max)
	}

	reader, err := file.NewParquetReader(bytes.NewReader(result.data))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	for i, column := range columns {
		chunk, err := reader.MetaData().RowGroup(0).ColumnChunk(i)
		if err != nil {
			t.Fatal(err)
		}
		if chunk.Compression() != compress.Codecs.Zstd {
			t.Fatalf("compacted column %s encoded with %v, want Zstd", column.name, chunk.Compression())
		}
	}
	var got [][]any
	err = scanDirectParquet(ctx, reader, result, columns, nil, memory.DefaultAllocator, func(row directReadRow) error {
		got = append(got, row.Values)
		return nil
	})
	want := [][]any{
		{at, "z", int64(18), int64(7)},
		{at, "a", int64(101), int64(15)},
		{later, "a", int64(21), int64(11)},
		{later, "z", int64(100), int64(15)},
		{nil, nil, int64(102), int64(15)},
	}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("compacted rows=%v, error=%v, want %v", got, err, want)
	}
}

func TestDirectCompactionParquetUnsupportedInput(t *testing.T) {
	t.Parallel()
	column := directColumn{id: 1, name: "uuid", kind: "varchar", nullable: true}
	changedType := directColumn{id: column.id, name: column.name, kind: "int32"}
	unrecognized := directColumn{id: 2, name: "unknown", kind: "varchar"}
	columns := []directColumn{column, directCompactionRowIDColumn, directDeleteSnapshotColumn}
	for _, tt := range []struct {
		name                   string
		source                 []directColumn
		rows                   [][]any
		rowIDStart, partialMax sql.NullInt64
		budgetUsed             int64
		want                   string
	}{
		{"missing row ids", []directColumn{column}, [][]any{{"a"}}, sql.NullInt64{}, sql.NullInt64{}, 0, directFallbackParquet},
		{"missing snapshots", []directColumn{column}, [][]any{{"a"}}, sql.NullInt64{Valid: true}, sql.NullInt64{Int64: 11, Valid: true}, 0, directFallbackParquet},
		{"unexpected field", []directColumn{column, unrecognized}, [][]any{{"a", "b"}}, sql.NullInt64{Valid: true}, sql.NullInt64{}, 0, directFallbackParquet},
		{"changed type", []directColumn{changedType}, [][]any{{int32(1)}}, sql.NullInt64{Valid: true}, sql.NullInt64{}, 0, directFallbackParquet},
		{"row id overflow", []directColumn{column}, [][]any{{"a"}, {"b"}}, sql.NullInt64{Int64: math.MaxInt64, Valid: true}, sql.NullInt64{}, 0, directFallbackParquet},
		{"snapshot outside bounds", columns, [][]any{{"a", int64(10), int64(12)}}, sql.NullInt64{}, sql.NullInt64{Int64: 11, Valid: true}, 0, directFallbackParquet},
		{"decoded limit", []directColumn{column}, [][]any{{"large"}}, sql.NullInt64{Valid: true}, sql.NullInt64{}, maxDirectParquetFileBytes - 1, directFallbackFileSize},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			buf := directParquetBuffer{limit: maxDirectStagedBytes}
			f, err := encodeDirectParquet(ctx, tt.source, tt.rows, &buf, parquet.NewWriterProperties(parquet.WithCompression(compress.Codecs.Snappy)))
			data := buf.data
			if err != nil {
				t.Fatal(err)
			}
			reader, err := file.NewParquetReader(bytes.NewReader(data))
			if err != nil {
				t.Fatal(err)
			}
			defer reader.Close()
			f.begin = 7
			input := directCompactionInput{directFile: f, rowIDStart: tt.rowIDStart, partialMax: tt.partialMax}
			var budget directCompactionReadBudget
			budget.decoded.Store(tt.budgetUsed)
			if _, err := readCompactionParquet(ctx, reader, input, columns, &budget); DirectLiveFallbackReason(err) != tt.want {
				t.Fatalf("error %v, want fallback reason %q", err, tt.want)
			}
		})
	}
}

func TestDirectCompactionParquetReadsDuckDBEncoding(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	path := filepath.Join(t.TempDir(), "native.parquet")
	_, err = db.ExecContext(ctx, `
COPY (
	SELECT
		range::BIGINT AS id,
		range::UBIGINT AS version,
		(range % 256)::UTINYINT AS event_kind,
		TIMESTAMPTZ '2026-01-01 00:00:00+00' + range * INTERVAL 1 MICROSECOND AS event_time,
		CASE WHEN range % 7 <> 0 THEN repeat('a', (range % 11)::INTEGER) END AS properties,
		(range * 2)::BIGINT AS _ducklake_internal_row_id,
		(10 + range % 2)::BIGINT AS _ducklake_internal_snapshot_id
	FROM range(5000)
) TO `+LakeLiteral(path)+` (
	FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 2048,
	FIELD_IDS {id: 1, version: 2, event_kind: 3, event_time: 4, properties: 5,
		_ducklake_internal_row_id: 2147483540, _ducklake_internal_snapshot_id: 2147483539}
)`)
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := file.NewParquetReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if reader.NumRowGroups() < 2 {
		t.Fatal("fixture requires multiple DuckDB Parquet row groups")
	}
	columns := []directColumn{
		{id: 1, name: "id", kind: "int64"},
		{id: 2, name: "version", kind: "uint64"},
		{id: 3, name: "event_kind", kind: "uint8"},
		{id: 4, name: "event_time", kind: "timestamptz"},
		{id: 5, name: "properties", kind: "varchar", nullable: true},
		directCompactionRowIDColumn, directDeleteSnapshotColumn,
	}
	input := directCompactionInput{
		directFile: directFile{begin: 10, rows: 5000},
		partialMax: sql.NullInt64{Int64: 11, Valid: true},
	}
	var budget directCompactionReadBudget
	got, err := readCompactionParquet(ctx, reader, input, columns, &budget)
	if err != nil || len(got) != 5000 {
		t.Fatalf("read %d DuckDB rows, error %v", len(got), err)
	}
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for id, row := range got {
		var properties any
		if id%7 != 0 {
			properties = strings.Repeat("a", id%11)
		}
		want := []any{int64(id), uint64(id), uint8(id % 256), at.Add(time.Duration(id) * time.Microsecond), properties, int64(id * 2), int64(10 + id%2)}
		if !reflect.DeepEqual(row, want) {
			t.Fatalf("DuckDB row %d=%#v, want %#v", id, row, want)
		}
	}
}

func TestDirectCompactionParquetBoundsDictionaryExpansion(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	column := directColumn{id: 1, name: "properties", kind: "varchar"}
	payload := strings.Repeat("a", 32<<10)
	rows := make([][]any, (maxDirectParquetFileBytes/directCompactionReadWorkers)/len(payload))
	for i := range rows {
		rows[i] = []any{payload}
	}
	buf := directParquetBuffer{limit: maxDirectStagedBytes}
	// Live and native writers can produce large dictionary expansion even
	// when the compaction writer skips the dictionary for properties.
	props := parquet.NewWriterProperties(parquet.WithCompression(compress.Codecs.Snappy))
	f, err := encodeDirectParquet(ctx, []directColumn{column}, rows, &buf, props)
	data := buf.data
	if err != nil {
		t.Fatal(err)
	}
	reader, err := file.NewParquetReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	columns := []directColumn{column, directCompactionRowIDColumn, directDeleteSnapshotColumn}
	input := directCompactionInput{directFile: f, rowIDStart: sql.NullInt64{Valid: true}}
	var budget directCompactionReadBudget
	got, err := readCompactionParquet(ctx, reader, input, columns, &budget)
	if len(got) != 0 || err != errDirectCompactionArrowBudget {
		t.Fatalf("read %d rows from oversized Arrow batch, error %v", len(got), err)
	}
}

func TestDirectCompactionParquetHeadsDeltaEncoding(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	headColumns := []directColumn{
		{id: 1, name: "uuid", kind: "varchar", nullable: true},
		{id: 2, name: "event_id", kind: "int64", nullable: true},
		{id: 3, name: "revision", kind: "uint64", nullable: true},
		{id: 4, name: "is_deleted", kind: "boolean", nullable: true},
		{id: 5, name: "received_at", kind: "varchar", nullable: true},
	}
	columns := append(slices.Clone(headColumns), directCompactionRowIDColumn, directDeleteSnapshotColumn)
	const (
		rowCount   = 8192
		begin      = 7
		rowIDStart = 100
	)
	want := make([][]any, rowCount)
	liveRows := make([][]any, rowCount)
	at := time.Date(2026, 12, 1, 0, 0, 0, 123456789, time.UTC)
	legacy := map[int]string{
		0:    "5f5d190b-8b0a-4819-9bc3-a6f969038281",
		1:    "5F5D190B-8B0A-4819-9BC3-A6F969038281",
		2:    "legacy/雪",
		3:    "legacy/雪❄",
		4:    "porcupine-ingest-v1:" + strings.Repeat("Z", 108),
		4095: strings.Repeat("a", 128),
		4096: strings.Repeat("a", 127) + "b",
		8191: "porcupine-import-person-v1:" + strings.Repeat("a", 128),
	}
	for i := range want {
		id := fmt.Sprintf("%s%x", SourceEventUUIDPrefix, sha512.Sum512([]byte(fmt.Sprint(i))))
		if alternate, ok := legacy[i]; ok {
			id = alternate
		}
		revision := uint64(0)
		if i%101 == 0 {
			revision = 1
		}
		row := []any{id, int64(i + 1), revision, i%101 == 0,
			at.Add(time.Duration(i) * 1000 * time.Microsecond).Format(time.RFC3339Nano)}
		switch i {
		case 2:
			row[4] = "legacy/雪"
		case 3:
			row[4] = "legacy/雪❄"
		case 4:
			row[4] = nil
		case 5:
			row[4] = ""
		}
		liveRows[i] = row
		want[i] = append(slices.Clone(row), int64(rowIDStart+i), int64(begin))
	}
	var candidate []byte
	for i, arm := range []struct {
		name    string
		columns []directColumn
		rows    [][]any
		props   *parquet.WriterProperties
	}{
		{"live-snappy", headColumns, liveRows, parquet.NewWriterProperties(parquet.WithCompression(compress.Codecs.Snappy))},
		{"plain-zstd", columns, want, directCompactionParquetWriterProperties("current_events", columns)},
		{"delta-zstd", columns, want, directCompactionParquetWriterProperties("heads", columns)},
	} {
		buf := directParquetBuffer{limit: maxDirectStagedBytes}
		f, err := encodeDirectParquet(ctx, arm.columns, arm.rows, &buf, arm.props)
		if err != nil {
			t.Fatalf("%s encode: %v", arm.name, err)
		}
		t.Logf("synthetic heads %s: %d bytes, %.3f bytes/row; uuid %d, received_at %d compressed column bytes", arm.name, f.size, float64(f.size)/rowCount, f.stats[0].size, f.stats[4].size)
		reader, err := file.NewParquetReader(bytes.NewReader(buf.data))
		if err != nil {
			t.Fatal(err)
		}
		input := directCompactionInput{directFile: f, rowIDStart: sql.NullInt64{Int64: rowIDStart, Valid: i == 0}, partialMax: sql.NullInt64{Int64: begin, Valid: i > 0}}
		input.begin = begin
		input.table = &directTable{name: "heads", columns: headColumns}
		var budget directCompactionReadBudget
		got, err := readCompactionParquet(ctx, reader, input, columns, &budget)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("%s exact compaction read: %d rows, error=%v", arm.name, len(got), err)
		}
		if i == 2 {
			for columnIndex, encoding := range map[int]parquet.Encoding{0: parquet.Encodings.Plain, 4: parquet.Encodings.DeltaByteArray} {
				for j := range reader.NumRowGroups() {
					chunk, err := reader.MetaData().RowGroup(j).ColumnChunk(columnIndex)
					if err != nil {
						t.Fatal(err)
					}
					if !slices.Contains(chunk.Encodings(), encoding) || chunk.HasDictionaryPage() {
						t.Fatalf("compacted %s encodings %v", columns[columnIndex].name, chunk.Encodings())
					}
				}
			}
			candidate = buf.data
		}
		reader.Close()
	}
	// DuckLake's native fallback uses DuckDB. Verify every column and the
	// exact text predicate (including upper-case and arbitrary UUIDs).
	path := filepath.Join(t.TempDir(), "heads.parquet")
	if err := os.WriteFile(path, candidate, 0600); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	rows, err := db.QueryContext(ctx, "SELECT uuid,event_id,revision,is_deleted,received_at,_ducklake_internal_row_id,_ducklake_internal_snapshot_id FROM read_parquet(?) ORDER BY event_id", path)
	if err != nil {
		t.Fatal(err)
	}
	for i := range want {
		if !rows.Next() {
			t.Fatalf("native head row %d unavailable: %v", i, rows.Err())
		}
		var uuid string
		var received sql.NullString
		var eventID, rowID, snapshotID int64
		var revision uint64
		var deleted bool
		if err := rows.Scan(&uuid, &eventID, &revision, &deleted, &received, &rowID, &snapshotID); err != nil {
			t.Fatal(err)
		}
		var receivedValue any
		if received.Valid {
			receivedValue = received.String
		}
		got := []any{uuid, eventID, revision, deleted, receivedValue, rowID, snapshotID}
		if !reflect.DeepEqual(got, want[i]) {
			t.Fatalf("native head %d=%#v, want %#v", i, got, want[i])
		}
	}
	if rows.Next() || rows.Err() != nil {
		t.Fatalf("unexpected extra row or error: %v", rows.Err())
	}
	rows.Close()
	for i, uuid := range legacy {
		var eventID int64
		if err := db.QueryRowContext(ctx, "SELECT event_id FROM read_parquet(?) WHERE uuid=?", path, uuid).Scan(&eventID); err != nil || eventID != int64(i+1) {
			t.Fatalf("native exact lookup %q: id=%d err=%v", uuid, eventID, err)
		}
	}
}
