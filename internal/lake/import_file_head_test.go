package lake

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
)

func TestSharedPostgresImportFileHeadLookup(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, _ := registryTestDB(t)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := tx.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	// Only the catalog relations used by the pinned direct reader are needed.
	exec(`CREATE SCHEMA meta;
CREATE TABLE meta.ducklake_data_file(
 data_file_id bigint, table_id bigint, path text, path_is_relative boolean,
 record_count bigint, file_size_bytes bigint, begin_snapshot bigint, end_snapshot bigint,
 file_format text, encryption_key text, mapping_id bigint, partial_max bigint);
CREATE TABLE meta.ducklake_file_column_stats(
 data_file_id bigint, table_id bigint, column_id bigint, min_value text, max_value text,
 min_is_exact boolean, max_is_exact boolean);
CREATE TABLE meta.ducklake_delete_file(
 data_file_id bigint, table_id bigint, delete_file_id bigint, path text, path_is_relative boolean,
 delete_count bigint, file_size_bytes bigint, format text, encryption_key text,
 begin_snapshot bigint, end_snapshot bigint);`)
	const dataPath = "s3://fixture/project/"
	table := &directTable{
		id: 7, name: "import_file_heads", path: dataPath + "import_file_heads/",
		columns: []directColumn{
			{id: 1, name: "job_id", kind: "varchar"}, {id: 2, name: "file_id", kind: "varchar"},
			{id: 3, name: "manifest_sha256", kind: "varchar"}, {id: 4, name: "source_id", kind: "varchar"},
			{id: 5, name: "format", kind: "varchar"}, {id: 6, name: "effect_seq", kind: "int64"},
			{id: 7, name: "checkpoint_json", kind: "varchar"},
		},
	}
	c := &directCatalog{tx: tx, meta: "meta", dataPath: dataPath,
		snapshot: directSnapshot{id: 5}, tables: map[string]*directTable{table.name: table}}
	var mu sync.Mutex
	objects := map[string][]byte{}
	row := func(job, file string) []any { return []any{job, file, "digest", "source", "native", int64(1), "{}"} }
	seed := func(id int64, rows ...[]any) string {
		t.Helper()
		f, err := c.stage(ctx, table.name, rows)
		if err != nil {
			t.Fatal(err)
		}
		exec(`INSERT INTO meta.ducklake_data_file VALUES($1,7,$2,true,$3,$4,1,NULL,'parquet',NULL,NULL,NULL)`, id, f.path, f.rows, f.size)
		for i, stat := range f.stats[:2] {
			exec(`INSERT INTO meta.ducklake_file_column_stats VALUES($1,7,$2,$3,$4,true,true)`,
				id, table.columns[i].id, *stat.min, *stat.max)
		}
		path := "/" + strings.TrimPrefix(f.uri, "s3://")
		mu.Lock()
		objects[path] = f.data
		mu.Unlock()
		return path
	}
	target := seed(1, row("job", "other"), row("job", "target"))
	unrelated := seed(2, row("job", "unrelated"))
	neighbor := seed(3, row("neighbor", "target"))
	gets := map[string]int{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		data, found := objects[r.URL.Path]
		if r.Method != http.MethodGet || !found {
			t.Errorf("unexpected object request %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
			return
		}
		gets[r.URL.Path]++
		_, _ = w.Write(data)
	}))
	t.Cleanup(server.Close)
	cfg := DuckLakeS3Config{Bucket: "fixture", Prefix: "project", Region: "fixture", Endpoint: server.URL,
		UsePathStyle: true, AccessKeyID: "fixture-access", SecretAccessKey: "fixture-secret", RequestTimeoutSeconds: 5}
	client, transport, err := NewNativeS3Client(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(transport.CloseIdleConnections)
	c.remote = &DuckLakeObjectStore{Config: cfg, client: client}

	input := ImportChunkInput{Key: ImportChunkKey{JobID: "job", FileID: "target"},
		ManifestSHA256: "digest", Format: "native", SourceID: "source", Previous: ImportFileCheckpoint{Generation: 1}}
	outcome := ImportChunkOutcome{Next: ImportFileCheckpoint{Generation: 2, Offset: 100}}
	deletes := make(directDeletions)
	f, err := c.stageImportFileHead(ctx, input, outcome, 2, deletes)
	if err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	requestsOK := gets[target] == 1 && gets[unrelated] == 0 && gets[neighbor] == 1
	mu.Unlock()
	if !requestsOK {
		t.Fatal("file-ID lookup did not prune the other file in the same job")
	}
	if len(deletes) != 1 || !slices.Equal(deletes[1].positions, []int64{1}) {
		t.Fatal("file-head lookup replaced rows outside the exact job/file pair", deletes)
	}
	raw, err := json.Marshal(outcome.Next)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := file.NewParquetReader(bytes.NewReader(f.data))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	var got [][]any
	if err := scanDirectParquet(ctx, reader, f, table.columns, nil, memory.DefaultAllocator, func(row directReadRow) error {
		got = append(got, row.Values)
		return nil
	}); err != nil || !reflect.DeepEqual(got, [][]any{{"job", "target", "digest", "source", "native", int64(2), string(raw)}}) {
		t.Fatal("incorrect replacement checkpoint", got, err)
	}
	// A cursor from another job cannot satisfy the required predecessor.
	missing := input
	missing.Key.JobID = "missing"
	if _, err := c.stageImportFileHead(ctx, missing, outcome, 2, make(directDeletions)); !errors.Is(err, ErrImportPreparationStale) {
		t.Fatal("missing exact cursor was accepted", err)
	}
	// An initial cursor cannot overwrite an existing one.
	initial := input
	initial.Previous.Generation = 0
	if _, err := c.stageImportFileHead(ctx, initial, outcome, 2, make(directDeletions)); !errors.Is(err, ErrImportChunkConflict) {
		t.Fatal("initial cursor overwrote a predecessor", err)
	}
	// A second visible row with the same job/file pair still conflicts.
	seed(4, row("job", "target"))
	if _, err := c.stageImportFileHead(ctx, input, outcome, 2, make(directDeletions)); !errors.Is(err, ErrImportChunkConflict) {
		t.Fatal("duplicate cursor rows were accepted", err)
	}
}
