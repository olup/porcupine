package lake

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/olup/porcupine/internal/event"
)

func newPeriodParquetCatalog(t *testing.T) *directCatalog {
	t.Helper()
	const dataPath = "s3://fixture/project/"
	columns := func(names, kinds []string) []directColumn {
		result := make([]directColumn, len(names))
		for i, name := range names {
			result[i] = directColumn{id: int32(i + 1), name: name, kind: kinds[i]}
		}
		return result
	}
	heads := &directTable{name: "heads", path: dataPath + "heads/", columns: columns(
		[]string{"uuid", "event_id", "revision", "is_deleted", "received_at"},
		[]string{"varchar", "int64", "uint64", "boolean", "varchar"},
	)}
	events := &directTable{name: "current_events", path: dataPath + "current_events/", columns: columns(
		[]string{"id", "project_id", "uuid", "event", "distinct_id", "properties", "timestamp", "timestamp_ms", "event_time", "received_at", "received_at_ms", "revision", "source_id", "message_id", "event_type", "context", "is_imported", "identity_snapshot", "original_snapshot"},
		[]string{"int64", "varchar", "varchar", "varchar", "varchar", "varchar", "varchar", "int64", "timestamptz", "varchar", "int64", "uint64", "varchar", "varchar", "varchar", "varchar", "uint8", "varchar", "varchar"},
	), year: directPartition{id: 5, valid: true}, month: directPartition{id: 5, valid: true}}
	c := &directCatalog{dataPath: dataPath, tables: map[string]*directTable{"heads": heads, "current_events": events}}
	if err := c.enableImportScratch(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.releaseBuffers)
	return c
}

func periodParquetProjection(t *testing.T, id int64, month time.Month, day int, uuid string) PreparedLakeProjection {
	t.Helper()
	e := event.Event{
		ID: id, ProjectID: "project", UUID: uuid, Event: "session", DistinctID: "person",
		Properties: []byte(fmt.Sprintf(`{"row":%d}`, id)), Context: []byte("{}"), Imported: true,
		Timestamp:  time.Date(2001, month, day, 1, 2, 3, 123456000, time.UTC).Format(time.RFC3339Nano),
		ReceivedAt: "2026-12-05T00:00:00Z",
	}
	p, err := PrepareLakeProjection(EventProjection{Event: e})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestHistoricalPeriodParquetScratch(t *testing.T) {
	t.Parallel()
	c := newPeriodParquetCatalog(t)
	events := []PreparedLakeProjection{
		periodParquetProjection(t, 1, time.February, 8, "e"),
		periodParquetProjection(t, 2, time.January, 4, "d"),
		periodParquetProjection(t, 3, time.February, 8, "a"),
		periodParquetProjection(t, 4, time.January, 1, "c"),
		periodParquetProjection(t, 5, time.January, 4, "b"),
	}
	// A deliberately low decoded cap forces a split inside January without
	// allocating large fixtures. The split must preserve total period order.
	byteLimit := directParquetRowBytes(directEventRow(events[0])) * 2
	files, err := c.stageHistoricalPeriodEventsWithLimit(t.Context(), events, byteLimit)
	if err != nil {
		t.Fatal(err)
	}
	partitions := make([][]string, 0, len(files))
	var heads []string
	var ids []int64
	var bytes int64
	for _, f := range files {
		if err := f.validateStagedObject(); err != nil {
			t.Fatal(err)
		}
		if f.scratchPath == "" || len(f.data) != 0 || f.rows <= 0 || f.footer <= 0 || f.groups != 1 {
			t.Fatalf("invalid staged scratch metadata: %+v", f)
		}
		bytes += f.size
		out, err := os.Open(f.scratchPath)
		if err != nil {
			t.Fatal(err)
		}
		r, err := file.NewParquetReader(out)
		if err != nil {
			out.Close()
			t.Fatal(err)
		}
		chunk, err := r.MetaData().RowGroup(0).ColumnChunk(0)
		if err != nil || chunk.Compression() != compress.Codecs.Zstd {
			t.Fatalf("scratch Parquet compression: %v", err)
		}
		if f.table.name == "current_events" {
			partitions = append(partitions, f.partitions)
		}
		err = scanDirectParquet(t.Context(), r, f, f.table.columns, nil, memory.DefaultAllocator, func(row directReadRow) error {
			if f.table.name == "heads" {
				heads = append(heads, row.Values[0].(string))
			} else {
				ids = append(ids, row.Values[0].(int64))
				eventTime := row.Values[8].(time.Time)
				if f.partitions[0] != fmt.Sprint(eventTime.Year()) || f.partitions[1] != fmt.Sprint(int(eventTime.Month())) {
					t.Fatalf("event time %v outside partition %v", eventTime, f.partitions)
				}
			}
			return nil
		})
		r.Close()
		if err != nil {
			t.Fatal(err)
		}
	}
	if !reflect.DeepEqual(partitions, [][]string{{"2001", "1"}, {"2001", "1"}, {"2001", "2"}}) {
		t.Fatalf("partitions = %v", partitions)
	}
	if !slices.Equal(heads, []string{"a", "b", "c", "d", "e"}) || !slices.Equal(ids, []int64{4, 2, 5, 1, 3}) {
		t.Fatalf("sorted heads=%v events=%v", heads, ids)
	}
	if c.importScratch.bytes.Load() != bytes || c.stagedCapacity != 0 {
		t.Fatalf("scratch=%d (want %d) memory=%d", c.importScratch.bytes.Load(), bytes, c.stagedCapacity)
	}
	dir := c.importScratch.dir
	c.releaseBuffers()
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("scratch survived release: %v", err)
	}
	for _, f := range files {
		if err := f.validateStagedObject(); err == nil {
			t.Fatal("released scratch considered uploadable")
		}
	}
}

func TestHistoricalPeriodParquetScratchCapacity(t *testing.T) {
	t.Parallel()
	c := newPeriodParquetCatalog(t)
	// Exercise both failure to write the magic bytes (Arrow's constructor
	// would panic) and exhaustion partway through encoded pages/footer.
	events := []PreparedLakeProjection{periodParquetProjection(t, 1, time.January, 1, "a")}
	for _, limit := range []int64{3, 128} {
		c.importScratch.limit = limit
		if _, err := c.stageHistoricalPeriodEvents(t.Context(), events); !errors.Is(err, ErrImportBatchCapacity) {
			t.Fatalf("scratch capacity error with %d bytes: %v", limit, err)
		}
		entries, err := os.ReadDir(c.importScratch.dir)
		if err != nil || len(entries) != 0 || c.importScratch.bytes.Load() != 0 {
			t.Fatalf("scratch failure left files or capacity: %d %v %v", c.importScratch.bytes.Load(), entries, err)
		}
	}
	// Cancel before creating another object.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := c.stageHistoricalPeriodEvents(ctx, events); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestHistoricalPeriodParquetScratchPUT(t *testing.T) {
	t.Parallel()
	c := newPeriodParquetCatalog(t)
	events := []PreparedLakeProjection{periodParquetProjection(t, 1, time.January, 1, "a")}
	files, err := c.stageHistoricalPeriodEvents(t.Context(), events)
	if err != nil {
		t.Fatal(err)
	}
	keyed := make(map[string][]byte)
	var keys []string
	for i, f := range files {
		key := fmt.Sprintf("object-%d.parquet", i)
		got, err := os.ReadFile(f.scratchPath)
		if err != nil {
			t.Fatal(err)
		}
		keyed["/bucket/"+key] = got
		keys = append(keys, key)
	}
	var puts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		want, found := keyed[r.URL.Path]
		body, err := io.ReadAll(r.Body)
		if r.Method != http.MethodPut || !found || err != nil || !bytes.Equal(body, want) ||
			r.ContentLength != int64(len(want)) || r.Header.Get("If-None-Match") != "*" {
			t.Error("incorrect immutable scratch PUT", r.Method, len(body), err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		puts.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	remote, err := newDuckLakeObjectStore(t.Context(), DuckLakeS3Config{
		Bucket: "bucket", Prefix: "archive", Region: "us-east-1", Endpoint: server.URL, RequestTimeoutSeconds: 5,
		AccessKeyID: "test-id", SecretAccessKey: "test-secret", UsePathStyle: true,
	}, "53618192-534e-44cd-8faf-d47d100b138c")
	if err != nil {
		t.Fatal(err)
	}
	defer remote.transport.CloseIdleConnections()
	c.remote = remote
	upload := &directGroupUpload{catalog: c, files: files, intent: directUploadIntent{Keys: keys}, putCtx: t.Context(), results: make([]directGroupPUTResult, len(files))}
	store := &DuckLakeStore{directPUTSlots: make(chan struct{}, 2)}
	store.runDirectGroupPUTs([]*directGroupUpload{upload})
	upload.recordPUTs(&DirectLiveCycleStats{})
	if upload.err != nil || len(upload.intent.Uploaded) != len(files) || int(puts.Load()) != len(files) {
		t.Fatalf("scratch files were not uploaded: %v %+v %d", upload.err, upload.intent, puts.Load())
	}
}

func TestHistoricalPeriodParquetStartupReset(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	c := &directCatalog{}
	if err := c.enableImportScratch(root); err != nil {
		t.Fatal(err)
	}
	stale := filepath.Join(c.importScratch.dir, "crashed.parquet")
	if err := os.WriteFile(stale, []byte("abandoned payload"), 0600); err != nil {
		t.Fatal(err)
	}
	unrelated := filepath.Join(root, "not-import-scratch")
	if err := os.WriteFile(unrelated, []byte("preserve"), 0600); err != nil {
		t.Fatal(err)
	}
	// Simulate a previous process abandoning its scratch before release.
	s, err := NewDuckLake(DuckLakeConfig{Directory: root, MemoryLimitMB: 128, Threads: 1, MaxOpenProjects: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := os.Stat(stale); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("startup retained abandoned import scratch", err)
	}
	if data, err := os.ReadFile(unrelated); err != nil || string(data) != "preserve" {
		t.Fatal("startup removed non-scratch data", err)
	}
}
