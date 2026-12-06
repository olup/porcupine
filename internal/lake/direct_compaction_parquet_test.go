package lake

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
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
	"golang.org/x/sync/semaphore"
)

func TestDirectCompactionParquetPreservesSortedRows(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	at := time.Date(2026, 12, 1, 0, 0, 0, 123000, time.UTC)
	later := at.Add(time.Microsecond)
	nextHour := at.Add(time.Hour)
	inputColumns := []directColumn{
		{id: 1, name: "event_time", kind: "timestamptz", nullable: true},
		{id: 2, name: "properties", kind: "varchar", nullable: true},
		{id: 3, name: "event", kind: "varchar"},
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
		{[][]any{{later, `{"$current_url":"https://example.com","plan":"z"}`, "b"}, {at, `{"$current_url":"https://example.com","plan":"a"}`, "b"}, {at, nil, "c"}, {nextHour, `{"other":"late"}`, "a"}}, inputColumns, 15, sql.NullInt64{Int64: 100, Valid: true}, sql.NullInt64{}},
		{[][]any{{later, `{"$current_url":"https://example.com","plan":"a"}`, "a", int64(21), int64(11)}, {at, `{"$current_url":"https://example.com","plan":"z"}`, "a", int64(18), int64(7)}}, columns, 7,
			sql.NullInt64{Int64: 15, Valid: true}, sql.NullInt64{Int64: 11, Valid: true}},
	}
	objects := map[string][]byte{}
	var sourced []directCompactionInput
	for i, input := range inputs {
		buf := directParquetBuffer{limit: maxDirectStagedBytes}
		props := directCompactionParquetWriterProperties(input.columns)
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
	catalog := &directCatalog{dataPath: dataPath, remote: &DuckLakeObjectStore{Config: cfg, client: client}, compactionPropertyMinShare: .5}
	const attempt = "0192d438-4775-7b8f-a5cc-113457906334"
	results, err := catalog.stageCompactionAttempt(ctx, sourced, 1, attempt)
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 2 {
		t.Fatalf("got %d period outputs", len(results))
	}
	prefix := table.path + "year=2026/month=12/ducklake-" + attempt + "-"
	for _, result := range results {
		if !strings.HasPrefix(result.uri, prefix) || !validDirectUploadSuffix(result.path) {
			t.Fatalf("invalid reserved attempt output %q", result.uri)
		}
	}
	if results[0].uri == results[1].uri {
		t.Fatal("attempt outputs reused an immutable object key")
	}
	split := results[1]
	if split.rows != 1 || !slices.Equal(split.partitions, partitions) || split.begin != 7 || split.partialMax.Int64 != 15 {
		t.Fatalf("unexpected split file row count or metadata: %+v", split)
	}
	splitReader, err := file.NewParquetReader(bytes.NewReader(split.data))
	if err != nil {
		t.Fatal(err)
	}
	defer splitReader.Close()
	var splitBudget directCompactionReadBudget
	splitRows, err := readCompactionParquet(ctx, splitReader, directCompactionInput{directFile: split, rowIDStart: split.rowIDStart, partialMax: split.partialMax}, columns, &splitBudget)
	splitWant := [][]any{{nextHour, `{"other":"late"}`, "a", int64(103), int64(15)}}
	if err != nil || !reflect.DeepEqual(splitRows, splitWant) {
		t.Fatalf("recompaction of later period got %#v, want %#v (error=%v)", splitRows, splitWant, err)
	}
	result := results[0]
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
		var nulls int64
		if i == 1 {
			nulls = 1
		}
		if stat.size <= 0 || stat.nulls != nulls || stat.min == nil || stat.max == nil {
			t.Fatalf("unexpected output stats for %s: %+v", inputColumns[i].name, stat)
		}
	}
	if got := result.stats[1]; *got.min != `{"$current_url":"https://example.com","plan":"a"}` || *got.max != `{"$current_url":"https://example.com","plan":"z"}` {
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
	if !slices.Equal(directTypedProperties(result.path), []string{"plan"}) || directCompactionPeriodTier(result.path) != 1 {
		t.Fatalf("unexpected output marker %q", result.path)
	}
	outputColumns := append(slices.Clone(columns), directCompactionDayColumn, directTypedPropertyColumn(0, "plan"))
	var got [][]any
	err = scanDirectParquet(ctx, reader, result, outputColumns, nil, memory.DefaultAllocator, func(row directReadRow) error {
		got = append(got, row.Values)
		return nil
	})
	day := directCompactionPeriod(at, 2)
	want := [][]any{
		{at, `{"$current_url":"https://example.com","plan":"z"}`, "a", int64(18), int64(7), day, "z"},
		{later, `{"$current_url":"https://example.com","plan":"a"}`, "a", int64(21), int64(11), day, "a"},
		{at, `{"$current_url":"https://example.com","plan":"a"}`, "b", int64(101), int64(15), day, "a"},
		{later, `{"$current_url":"https://example.com","plan":"z"}`, "b", int64(100), int64(15), day, "z"},
		{at, nil, "c", int64(102), int64(15), day, nil},
	}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("compacted rows=%v, error=%v, want %v", got, err, want)
	}
	// A failed small attempt that staged its first period must release
	// only that attempt's reservation and allow the caller to shrink.
	const prior = 1024
	mem := semaphore.NewWeighted(maxDirectStagedBytes)
	if !mem.TryAcquire(prior) {
		t.Fatal("cannot allocate prior unit reservation")
	}
	retryCatalog := &directCatalog{
		dataPath: catalog.dataPath, remote: catalog.remote,
		compactionPropertyMinShare: .5, bufferBudget: mem,
		stagedCapacity: prior, stageLimit: prior + int64(cap(results[0].data)) + 1,
	}
	_, err = retryCatalog.stageCompaction(ctx, sourced, 1)
	if !errors.Is(err, errDirectCompactionInputBudget) || retryCatalog.stagedCapacity != prior {
		t.Fatalf("failed staging attempt not rolled back: capacity=%d err=%v", retryCatalog.stagedCapacity, err)
	}
	if !mem.TryAcquire(maxDirectStagedBytes - prior) {
		t.Fatal("staging attempt leaked shared buffer reservation")
	}
	mem.Release(maxDirectStagedBytes)

	// A closed period uses the scratch-backed external sorter rather than
	// the small path; it combines the two hours, preserves IDs/snapshots,
	// and appends all typed keys to every row across multiple row groups.
	if err := catalog.enableImportScratch(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	defer catalog.releaseBuffers()
	catalog.compactionRowGroupRows = 2
	closed, err := catalog.stageCompactionAttempt(ctx, sourced, 2, attempt)
	if err != nil || len(closed) != 1 {
		t.Fatalf("closed compaction results=%d err=%v", len(closed), err)
	}
	output := closed[0]
	if output.scratchPath == "" || len(output.data) != 0 || output.rows != 6 || output.groups != 3 ||
		output.begin != 7 || output.partialMax != (sql.NullInt64{Int64: 15, Valid: true}) ||
		directCompactionPeriodTier(output.path) != 2 || !strings.Contains(output.path, "-closed-v1") {
		t.Fatalf("unexpected closed file metadata: %+v", output)
	}
	if err := output.validateStagedObject(); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(output.uri, prefix) || !validDirectUploadSuffix(output.path) ||
		!directUploadPrefixOwns(strings.TrimPrefix(prefix, "s3://fixture/"), strings.TrimPrefix(output.uri, "s3://fixture/")) ||
		!slices.Equal(directTypedProperties(output.path), []string{"plan"}) {
		t.Fatalf("closed marker: %q", output.path)
	}
	staged, err := os.Open(output.scratchPath)
	if err != nil {
		t.Fatal(err)
	}
	closedReader, err := file.NewParquetReader(staged)
	if err != nil {
		staged.Close()
		t.Fatal(err)
	}
	defer closedReader.Close()
	var closedRows [][]any
	err = scanDirectParquet(ctx, closedReader, output, outputColumns, nil, memory.DefaultAllocator, func(row directReadRow) error {
		closedRows = append(closedRows, row.Values)
		return nil
	})
	closedWant := slices.Clone(want)
	closedWant = slices.Insert(closedWant, 2, []any{nextHour, `{"other":"late"}`, "a", int64(103), int64(15), day, nil})
	if err != nil || !reflect.DeepEqual(closedRows, closedWant) {
		t.Fatalf("closed rows=%#v, want=%#v err=%v", closedRows, closedWant, err)
	}
	// A low-workspace output has the same physical coverage and path
	// validity but advertises itself as eligible for a future full upgrade.
	catalog.compactionFileTarget = 8 << 20
	small, err := catalog.stageCompactionAttempt(ctx, sourced, 2, attempt)
	if err != nil || len(small) != 1 || !strings.Contains(small[0].path, directClosedCompactionSmallMarker) ||
		!validDirectUploadSuffix(small[0].path) || !slices.Equal(directTypedProperties(small[0].path), []string{"plan"}) {
		t.Fatalf("small-workspace output has invalid layout or marker: %v %v", small, err)
	}
	catalog.compactionFileTarget = 0
	// The identical selected object twice must be rejected, even if the
	// duplicate row IDs sort into different output positions or periods.
	duplicates := []directCompactionInput{sourced[0], sourced[0]}
	_, err = catalog.stageCompaction(ctx, duplicates, 2)
	if err == nil || !strings.Contains(err.Error(), "duplicate row IDs") {
		t.Fatalf("duplicate IDs: %v", err)
	}
	catalog.compactionCheckPressure = func() bool { return true }
	_, err = catalog.stageCompaction(ctx, sourced, 2)
	if !errors.Is(err, ErrHostedEngineMemory) {
		t.Fatalf("pressure=%v", err)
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
			_, err = readCompactionParquet(ctx, reader, input, columns, &budget)
			if DirectLiveFallbackReason(err) != tt.want {
				t.Fatalf("error %v, want fallback reason %q", err, tt.want)
			}
			if errors.Is(err, errDirectCompactionInputBudget) != (tt.want == directFallbackFileSize) {
				t.Fatalf("invalid classification of read error %v", err)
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
	if len(got) != 0 || err != errDirectCompactionArrowBudget || !errors.Is(err, errDirectCompactionInputBudget) {
		t.Fatalf("read %d rows from oversized Arrow batch, error %v", len(got), err)
	}
}

func TestDirectCompactionPeriodBoundaries(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, time.December, 1, 5, 59, 59, 999999000, time.FixedZone("offset", 1800))
	want := []time.Time{
		time.Date(2026, time.December, 1, 5, 0, 0, 0, time.UTC),
		time.Date(2026, time.December, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2026, time.December, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2026, time.December, 1, 0, 0, 0, 0, time.UTC),
	}
	for i, expected := range want {
		if got := directCompactionPeriod(at, i+1); got != expected {
			t.Fatalf("tier %d period = %s, want %s", i+1, got, expected)
		}
	}
	monday := time.Date(2026, time.December, 7, 0, 0, 0, 0, time.UTC)
	if before := directCompactionPeriod(monday.Add(-time.Microsecond), 3); before != want[2] || directCompactionPeriod(monday, 3) != monday {
		t.Fatalf("week transition at %s", monday)
	}
}

func TestDirectCompactionTypedPropertiesExact(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	// The actual comparison includes SQL NULL, missing and null JSON,
	// strings, exact numbers, booleans, nesting, unicode, pointer/path
	// interpretations, duplicates and SQL-escaped property names.
	properties := []any{
		`{"plan":null,"nested":{"b": [1, 2], "a":false},"a.b":"literal","a":{"b":"nested"},"quoted'key":"café","$":"path","/a":"pointer","number":1e+03}`,
		`{"plan":"\u0000\n\"","nested":[false,true],"quoted'key":true,"a.b":123.45,"number":-0}`,
		`{"plan":"first","plan":"second","quoted'key":null,"number":9007199254740993}`,
		`{"plan":false,"nested":null}`,
		`{}`,
		nil,
	}
	var rows [][]any
	for _, raw := range properties {
		rows = append(rows, []any{raw})
	}
	keys := []string{"plan", "nested", "a.b", "quoted'key", "number", "$", "/a"}
	materializer, err := openDirectPropertyMaterializer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer materializer.close()
	candidates := append(slices.Clone(keys), "$current_url", "$.*")
	valid, err := materializer.validateKeys(ctx, candidates)
	if err != nil || !slices.Equal(valid, keys) {
		t.Fatalf("unexpected validated exact paths %v, error %v", valid, err)
	}
	typed, gotKeys, err := materializer.materialize(ctx, rows, 0, valid, 1<<20)
	if err != nil || !slices.Equal(keys, gotKeys) {
		t.Fatalf("typed keys = %v, error = %v, want %v", gotKeys, err, keys)
	}
	db, err := sql.Open("duckdb", "?threads=1")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for i, raw := range properties {
		for j, key := range gotKeys {
			var want sql.NullString
			if err := db.QueryRowContext(ctx, "SELECT ?::VARCHAR->>?::VARCHAR", raw, key).Scan(&want); err != nil {
				t.Fatal(err)
			}
			var expected any
			if want.Valid {
				expected = want.String
			}
			if got := typed[i][j+1]; got != expected {
				t.Fatalf("property %q in row %v = %#v, want %#v", key, raw, got, expected)
			}
		}
	}
	if got := selectDirectTypedProperties(ctx, rows, 0, .5, 2); !slices.Equal(got, []string{"plan", "nested"}) {
		t.Fatalf("frequent capped keys = %v", got)
	}
	if keys := selectDirectTypedProperties(ctx, rows, 0, .01, -1); len(keys) != 0 {
		t.Fatalf("disabled typed properties returned %v", keys)
	}
	bad := [][]any{{`{bad json`}}
	if _, keys, err := materializer.materialize(ctx, bad, 0, []string{"plan"}, 1<<20); err != nil || len(keys) > 0 {
		t.Fatalf("malformed JSON must keep JSON fallback: keys=%v, err=%v", keys, err)
	}
}

func TestDirectCompactionFilenameMetadata(t *testing.T) {
	t.Parallel()
	base := "year=2026/month=12/ducklake-0192d438-4775-7b8f-a5cc-113457906334"
	keys := []string{"plan", "a.b", "quoted'key", "ça"}
	name := base + directTypedPropertySuffix(keys) + "-period-3.parquet"
	if got := directTypedProperties(name); !slices.Equal(got, keys) || directCompactionPeriodTier(name) != 3 {
		t.Fatalf("decoded %q as %v", name, got)
	}
	attemptBase := base + "-0192d438-4775-7b8f-a5cc-113457906335"
	attemptName := attemptBase + directTypedPropertySuffix(keys) + "-period-3.parquet"
	if got := directTypedProperties(attemptName); !slices.Equal(got, keys) || directCompactionPeriodTier(attemptName) != 3 || !validDirectUploadSuffix(attemptName) {
		t.Fatalf("decoded attempt output %q as %v", attemptName, got)
	}
	for _, bad := range []string{
		base + "-0192d438-4775-4b8f-a5cc-113457906335-period-3.parquet",
		attemptBase + "-0192d438-4775-7b8f-a5cc-113457906336-period-3.parquet",
		base + "-props-v2-cGxhbg-period-3.parquet",
		base + "-props-v1-cGxhbg=.cGxhbg-period-3.parquet",
		base + "-props-v1-cGxhbg.cGxhbg-period-3.parquet",
		base + "-props-v1-AA-period-3.parquet",
		base + "-period-5.parquet",
		strings.ReplaceAll(name, "-7b8f-", "-4b8f-"),
	} {
		if got := directCompactionPeriodTier(bad); got != 0 {
			t.Fatalf("recognized unsupported filename %q: tier %d", bad, got)
		}
	}
}

func TestClaimedCompactionTypedPropertyKeyBudget(t *testing.T) {
	t.Parallel()
	const dataPath = "s3://fixture/projects/a/"
	c := &directCatalog{dataPath: dataPath, remote: &DuckLakeObjectStore{Config: DuckLakeS3Config{Bucket: "fixture"}}}
	table := &directTable{path: dataPath + "main/current_events/"}
	parts := []string{"2026", "12"}
	const attempt = "0192d438-4775-7b8f-a5cc-113457906334"
	keys := []string{strings.Repeat("a", 640), strings.Repeat("b", 20)}
	before := c.fitDirectPropertyKeys(table, parts, "-period-1.parquet", keys, "")
	after := c.fitDirectPropertyKeys(table, parts, "-period-1.parquet", keys, attempt)
	if len(before) != 2 || len(after) != 1 || after[0] != keys[0] {
		t.Fatalf("before=%d after=%d: attempt prefix must consume object key space", len(before), len(after))
	}
}

// Register a normal native file, replace its physical row representation with
// the compact writer's extra fields, and read through DuckLake without using
// the owned query view. This checks field-ID projection, not only read_parquet.
func TestDirectCompactionNativeDuckLakeIgnoresExtraColumns(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, err := openDuckDB(ctx, "?threads=1", "ducklake")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	dir := t.TempDir()
	dataPath, metadataPath := filepath.Join(dir, "data")+string(os.PathSeparator), filepath.Join(dir, "meta.db")
	exec := func(statement string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	exec("LOAD ducklake")
	attach := "ATTACH " + LakeLiteral("ducklake:"+metadataPath) + " AS lake (DATA_INLINING_ROW_LIMIT 0, DATA_PATH " + LakeLiteral(dataPath) + ")"
	exec(attach)
	exec("CREATE TABLE lake.current_events (event_time TIMESTAMPTZ, properties VARCHAR)")
	exec(`INSERT INTO lake.current_events VALUES (TIMESTAMPTZ '2026-12-01 12:00:00.123456+00', '{"plan":"paid"}')`)
	var nativePath string
	if err := filepath.WalkDir(dataPath, func(name string, entry os.DirEntry, err error) error {
		if err == nil && !entry.IsDir() && strings.HasSuffix(name, ".parquet") {
			nativePath = name
		}
		return err
	}); err != nil || nativePath == "" {
		t.Fatalf("native Parquet path = %q, %v", nativePath, err)
	}
	data, err := os.ReadFile(nativePath)
	if err != nil {
		t.Fatal(err)
	}
	p, err := file.NewParquetReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	columns := []directColumn{}
	for i := 0; i < p.MetaData().Schema.NumColumns(); i++ {
		node := p.MetaData().Schema.Column(i).SchemaNode()
		kind := map[string]string{"event_time": "timestamptz", "properties": "varchar"}[node.Name()]
		if kind == "" {
			t.Fatalf("unexpected native column %s", node.Name())
		}
		columns = append(columns, directColumn{id: node.FieldID(), name: node.Name(), kind: kind, nullable: true})
	}
	p.Close()
	exec("DETACH lake")
	exec("ATTACH " + LakeLiteral(metadataPath) + " AS meta")
	var begin, rowID, committedFooter int64
	if err := db.QueryRowContext(ctx, "SELECT begin_snapshot,row_id_start,footer_size FROM meta.main.ducklake_data_file").Scan(&begin, &rowID, &committedFooter); err != nil {
		t.Fatal(err)
	}
	native, err := os.Open(nativePath)
	if err != nil {
		t.Fatal(err)
	}
	if err := validateClosedCompactionFooter(native, committedFooter); err != nil {
		native.Close()
		t.Fatal(err)
	}
	native.Close()
	at := time.Date(2026, 12, 1, 12, 0, 0, 123456000, time.UTC)
	columns = append(columns, directCompactionRowIDColumn, directDeleteSnapshotColumn, directCompactionDayColumn, directPersonColumn, directPersonBucketColumn, directTypedPropertyColumn(0, "plan"))
	buf := directParquetBuffer{limit: maxDirectStagedBytes}
	output, err := encodeDirectParquet(ctx, columns, [][]any{{at, `{"plan":"paid"}`, rowID, begin, directCompactionPeriod(at, 2), int64(1), int64(0), "paid"}}, &buf, directCompactionParquetWriterProperties(columns))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(nativePath, buf.data, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, "UPDATE meta.main.ducklake_data_file SET file_size_bytes=?,footer_size=?,row_group_count=?,row_id_start=NULL,partial_max=?", output.size, output.footer, output.groups, begin); err != nil {
		t.Fatal(err)
	}
	exec("DETACH meta")
	exec(attach)
	var gotTime time.Time
	var plan, gotRaw string
	if err := db.QueryRowContext(ctx, "SELECT event_time,properties,properties->>'plan' FROM lake.current_events").Scan(&gotTime, &gotRaw, &plan); err != nil || !gotTime.Equal(at) || gotRaw != `{"plan":"paid"}` || plan != "paid" {
		t.Fatalf("native fallback = %s,%s,%s, error=%v", gotTime, gotRaw, plan, err)
	}
}

func TestDirectCompactionOutputChunkBudget(t *testing.T) {
	t.Parallel()
	// Shared synthetic rows exercise decoded-byte accounting without
	// allocating or writing a 65k-row physical file on the test machine.
	const n = 65_000
	row := []any{strings.Repeat("x", 768)}
	rows := make([][]any, n)
	for i := range rows {
		rows[i] = row
	}
	end, size := directCompactionOutputChunk(rows, 0, maxDirectParquetFileBytes, true)
	want := int64(n) * (directCompactionRowBytes(row) + directParquetCellBytes)
	if end != n || size != want {
		t.Fatalf("period output chunk = %d rows, %d bytes; want %d rows, %d bytes", end, size, n, want)
	}
	// The private day is included in the budget, leaving room for the
	// frequent plan column even on a period near the desired file size.
	if extra := min(int64(maxDirectParquetFileBytes)-size, int64(maxDirectParquetFileBytes/4)); extra < int64(n)*int64(directParquetCellBytes+len("paid")) {
		t.Fatalf("typed property budget = %d, insufficient for plan", extra)
	}
	end, size = directCompactionOutputChunk(rows, 0, 32<<20, true)
	if end == n || size > 32<<20 || size+directCompactionRowBytes(row)+directParquetCellBytes <= 32<<20 {
		t.Fatalf("restricted output chunk = %d rows, %d bytes", end, size)
	}
	largeRow := []any{strings.Repeat("x", 1024)}
	for i := range rows {
		rows[i] = largeRow
	}
	end, size = directCompactionOutputChunk(rows, 0, maxDirectParquetFileBytes, true)
	if end == n || size > 56<<20 || size+directCompactionRowBytes(largeRow)+directParquetCellBytes <= 56<<20 {
		t.Fatalf("large output chunk = %d rows, %d bytes", end, size)
	}
	headsEnd, headsSize := directCompactionOutputChunk(rows, 0, maxDirectParquetFileBytes, false)
	if headsEnd <= end || headsSize > maxDirectParquetFileBytes || headsSize+directCompactionRowBytes(largeRow) <= maxDirectParquetFileBytes {
		t.Fatalf("head output chunk unexpectedly changed = %d rows, %d bytes", headsEnd, headsSize)
	}
}

func TestDirectCompactionInputBudgetClassification(t *testing.T) {
	t.Parallel()
	table := &directTable{name: "current_events", columns: []directColumn{{id: 1, name: "event", kind: "varchar"}}}
	inputs := []directCompactionInput{
		{directFile: directFile{table: table, rows: 2, size: 10}},
		{directFile: directFile{table: table, rows: 2, size: 10}},
	}
	c := &directCatalog{compactionInputBytes: 144}
	outputs, err := c.stageCompaction(t.Context(), inputs, 1)
	if len(outputs) != 0 || c.stagedCapacity != 0 || !errors.Is(err, errDirectCompactionInputBudget) || DirectLiveFallbackReason(err) != directFallbackFileSize {
		t.Fatalf("preflight output=%v memory=%d error=%v", outputs, c.stagedCapacity, err)
	}
	// A staging size error has the same fallback reason, but is not safe
	// to retry as an input-set reduction.
	buf := directParquetBuffer{limit: 1}
	if err := buf.reserve(4); DirectLiveFallbackReason(err) != directFallbackFileSize || errors.Is(err, errDirectCompactionInputBudget) {
		t.Fatalf("staged output budget misclassified as input failure: %v", err)
	}
}

func TestDirectCompactionInputBudgetReaderConcurrency(t *testing.T) {
	t.Parallel()
	for workers := 1; workers <= directCompactionReadWorkers; workers++ {
		budget := directCompactionReadBudget{inputBytes: maxDirectParquetFileBytes, readWorkers: workers}
		if got, want := budget.arrowLimit(), maxDirectParquetFileBytes/workers; got != want {
			t.Fatalf("%d readers get %d bytes, want %d", workers, got, want)
		}
	}
}

func TestDirectCompactionInputBudgetIgnoresUnprojectedShadowPages(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	base := []directColumn{{id: 1, name: "properties", kind: "varchar"}, directCompactionRowIDColumn, directDeleteSnapshotColumn}
	columns := append(slices.Clone(base), directCompactionDayColumn, directTypedPropertyColumn(0, "plan"))
	plan := strings.Repeat("x", 32<<10)
	properties := `{"plan":"` + plan + `"}`
	at := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	buf := directParquetBuffer{limit: maxDirectStagedBytes}
	f, err := encodeDirectParquet(ctx, columns, [][]any{{properties, int64(1), int64(1), at, plan}}, &buf, directCompactionParquetWriterProperties(columns))
	if err != nil {
		t.Fatal(err)
	}
	reader, err := file.NewParquetReader(bytes.NewReader(buf.data))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	var projectedPages int64
	for i := range base {
		chunk, err := reader.MetaData().RowGroup(0).ColumnChunk(i)
		if err != nil {
			t.Fatal(err)
		}
		projectedPages += chunk.TotalUncompressedSize()
	}
	f.path = "ducklake-0192d438-4775-7b8f-a5cc-113457906334" + directTypedPropertySuffix([]string{"plan"}) + "-period-4.parquet"
	input := directCompactionInput{directFile: f, partialMax: sql.NullInt64{Int64: 1, Valid: true}}
	budget := directCompactionReadBudget{inputBytes: projectedPages}
	if err := validateCompactionParquet(reader, input, base, &budget); err != nil || budget.pages.Load() != projectedPages {
		t.Fatalf("projected pages budget=%d, error=%v, want %d", budget.pages.Load(), err, projectedPages)
	}
	if err := validateCompactionParquet(reader, input, base, &budget); !errors.Is(err, errDirectCompactionInputBudget) {
		t.Fatalf("aggregate pages limit error=%v, want input budget sentinel", err)
	}
}

func TestDirectCompactionTypedPropertiesYearFixture(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	const n = 2048
	rows := make([][]any, n)
	for i := range rows {
		rows[i] = []any{fmt.Sprintf(`{"$current_url":"https://shop.example.com/products/%06d?variant=%d","amount":12.5,"browser":"Chrome","country":"FR","device":"Mobile","language":"fr","plan":"%s","referrer":"direct","screen_width":1920,"session_id":"year-1-%d"}`, i, i%4, []string{"free", "pro", "enterprise"}[i%3], i)}
	}
	keys := selectDirectTypedProperties(ctx, rows, 0, .01, 50)
	m, err := openDirectPropertyMaterializer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer m.close()
	valid, err := m.validateKeys(ctx, keys)
	if err != nil || slices.Contains(valid, "$current_url") || len(valid) != len(keys)-1 {
		t.Fatalf("year-like fixture validated %v, selected %v, error %v", valid, keys, err)
	}
	typed, got, err := m.materialize(ctx, rows, 0, valid, 8<<20)
	iPlan := slices.Index(got, "plan")
	if err != nil || iPlan < 0 || !slices.Contains(got, "country") {
		t.Fatalf("year-like fixture plan/country is absent: selected %v, materialized %v, error %v", keys, got, err)
	}
	for i := range typed {
		if want := []string{"free", "pro", "enterprise"}[i%3]; typed[i][1+iPlan] != want {
			t.Fatalf("row %d: plan = %v, want %q", i, typed[i][1+iPlan], want)
		}
	}
}

func TestDirectCompactionTypedPropertiesSystemError(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	m, err := openDirectPropertyMaterializer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer m.close()
	if _, err := m.conn.ExecContext(ctx, "DROP TABLE _pc_shred"); err != nil {
		t.Fatal(err)
	}
	secret := "fixture-confidential-property"
	rows := [][]any{{`{"plan":"` + secret + `"}`}}
	if _, keys, err := m.materialize(ctx, rows, 0, []string{"plan"}, 1<<20); err == nil || len(keys) != 0 || strings.Contains(err.Error(), secret) || !strings.Contains(err.Error(), "typed property extract batch failed") {
		t.Fatalf("system error silently swallowed or not sanitized: keys=%v error=%v", keys, err)
	}
}
