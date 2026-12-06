package output

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	eventapi "github.com/olup/porcupine/internal/event"
	"github.com/olup/porcupine/internal/exportstore"
	lakeapi "github.com/olup/porcupine/internal/lake"
)

type exportTestS3 struct {
	mu                         sync.Mutex
	seq                        int
	parts                      map[string][][]byte
	uploadKeys                 map[string]string
	objects                    map[string][]byte
	aborts, deletes, completes int
	onComplete                 func()
	failComplete, failDelete   bool
}

func (f *exportTestS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/xml")
	f.mu.Lock()
	if f.parts == nil {
		f.parts = map[string][][]byte{}
		f.objects = map[string][]byte{}
		f.uploadKeys = map[string]string{}
	}
	switch {
	case r.Method == "GET" && r.URL.Query().Has("versions"):
		prefix := r.URL.Query().Get("prefix")
		var versions strings.Builder
		versions.WriteString(`<ListVersionsResult><IsTruncated>false</IsTruncated>`)
		for object := range f.objects {
			_, key, _ := strings.Cut(strings.TrimPrefix(object, "/"), "/")
			if strings.HasPrefix(key, prefix) {
				fmt.Fprintf(&versions, `<Version><Key>%s</Key><VersionId>null</VersionId></Version>`, key)
			}
		}
		versions.WriteString(`</ListVersionsResult>`)
		f.mu.Unlock()
		io.WriteString(w, versions.String())
	case r.Method == "GET" && r.URL.Query().Has("uploads"):
		prefix := r.URL.Query().Get("prefix")
		var uploads strings.Builder
		uploads.WriteString(`<ListMultipartUploadsResult><IsTruncated>false</IsTruncated>`)
		for id, key := range f.uploadKeys {
			if strings.HasPrefix(key, prefix) {
				fmt.Fprintf(&uploads, `<Upload><Key>%s</Key><UploadId>%s</UploadId></Upload>`, key, id)
			}
		}
		uploads.WriteString(`</ListMultipartUploadsResult>`)
		f.mu.Unlock()
		io.WriteString(w, uploads.String())
	case r.Method == "GET" && r.URL.Query().Has("uploadId"):
		_, exists := f.parts[r.URL.Query().Get("uploadId")]
		f.mu.Unlock()
		if !exists {
			w.WriteHeader(404)
			io.WriteString(w, `<Error><Code>NoSuchUpload</Code></Error>`)
			return
		}
		io.WriteString(w, `<ListPartsResult><IsTruncated>false</IsTruncated></ListPartsResult>`)
	case r.Method == "POST" && r.URL.Query().Has("uploads"):
		f.seq++
		id := fmt.Sprintf("upload-%d", f.seq)
		f.parts[id] = nil
		_, key, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
		f.uploadKeys[id] = key
		f.mu.Unlock()
		fmt.Fprintf(w, `<InitiateMultipartUploadResult><UploadId>%s</UploadId></InitiateMultipartUploadResult>`, id)
	case r.Method == "PUT":
		body, _ := io.ReadAll(r.Body)
		id := r.URL.Query().Get("uploadId")
		f.parts[id] = append(f.parts[id], body)
		f.mu.Unlock()
		w.Header().Set("ETag", `"part"`)
	case r.Method == "POST":
		f.completes++
		id := r.URL.Query().Get("uploadId")
		f.objects[r.URL.Path] = bytes.Join(f.parts[id], nil)
		delete(f.parts, id)
		delete(f.uploadKeys, id)
		hook, fail := f.onComplete, f.failComplete
		f.mu.Unlock()
		if hook != nil {
			hook()
		}
		if fail {
			w.WriteHeader(403)
			io.WriteString(w, `<Error><Code>AccessDenied</Code><Message>private store error</Message></Error>`)
			return
		}
		io.WriteString(w, `<CompleteMultipartUploadResult><ETag>"completed"</ETag></CompleteMultipartUploadResult>`)
	case r.Method == "DELETE" && r.URL.Query().Has("uploadId"):
		f.aborts++
		delete(f.parts, r.URL.Query().Get("uploadId"))
		delete(f.uploadKeys, r.URL.Query().Get("uploadId"))
		f.mu.Unlock()
		w.WriteHeader(204)
	case r.Method == "DELETE":
		f.deletes++
		fail := f.failDelete
		if !fail {
			delete(f.objects, r.URL.Path)
		}
		f.mu.Unlock()
		if fail {
			w.WriteHeader(403)
			io.WriteString(w, `<Error><Code>AccessDenied</Code></Error>`)
		} else {
			w.WriteHeader(204)
		}
	default:
		f.mu.Unlock()
		w.WriteHeader(400)
	}
}

func TestExportSinkGzipChunksTypedJSONAndChecksums(t *testing.T) {
	t.Parallel()
	fake := &exportTestS3{}
	s, job := exportWorkerFixture(t, fake)
	s.config.FileBytes = 42
	sink := newExportSink(context.Background(), s, job)
	columns := []lakeapi.AnalyticsResultColumn{{Name: "id", Type: "UInt64"}, {Name: "note", Type: "String"}}
	if err := sink.setColumns(columns); err != nil {
		t.Fatal(err)
	}
	for _, row := range [][]json.RawMessage{{json.RawMessage(`"18446744073709551615"`), json.RawMessage(`"<first>"`)}, {json.RawMessage(`"2"`), json.RawMessage(`"second"`)}} {
		if err := sink.writeRow(row); err != nil {
			t.Fatal(err)
		}
	}
	if err := sink.finish(); err != nil {
		t.Fatal(err)
	}
	artifacts, err := s.exportArtifacts(context.Background(), job.ID, job.AttemptID)
	if err != nil {
		t.Fatal(err)
	}
	if len(artifacts) != 2 || sink.rows != 2 {
		t.Fatal("sink did not rotate at row boundaries")
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	for _, artifact := range artifacts {
		body := fake.objects["/private-exports/isolated/"+artifact.Key]
		digest := sha256.Sum256(body)
		if artifact.SHA256 != hex.EncodeToString(digest[:]) || artifact.Bytes != int64(len(body)) || artifact.Rows != 1 || !artifact.Complete {
			t.Fatal("compressed manifest statistics mismatch")
		}
		reader, err := gzip.NewReader(bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		decoded, err := io.ReadAll(reader)
		reader.Close()
		if err != nil {
			t.Fatal(err)
		}
		if artifact.DecodedBytes != int64(len(decoded)) || !json.Valid(bytes.TrimSpace(decoded)) {
			t.Fatal("invalid JSONL or decoded byte count")
		}
	}
}

func TestExportSinkCSVHeaderEveryChunkAndEmptyResults(t *testing.T) {
	t.Parallel()
	fake := &exportTestS3{}
	s, job := exportWorkerFixture(t, fake)
	job.Format = "csv"
	s.config.FileBytes = 1
	sink := newExportSink(context.Background(), s, job)
	if err := sink.setColumns([]lakeapi.AnalyticsResultColumn{{Name: "value", Type: "String"}}); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := sink.writeRow([]json.RawMessage{json.RawMessage(`"comma, newline\nquote\""`)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := sink.finish(); err != nil {
		t.Fatal(err)
	}
	fake.mu.Lock()
	bodies := []string{}
	for _, body := range fake.objects {
		reader, _ := gzip.NewReader(bytes.NewReader(body))
		data, _ := io.ReadAll(reader)
		reader.Close()
		bodies = append(bodies, string(data))
	}
	fake.mu.Unlock()
	if len(bodies) != 2 {
		t.Fatal("CSV files did not rotate")
	}
	for _, body := range bodies {
		records, err := csv.NewReader(strings.NewReader(body)).ReadAll()
		if err != nil || len(records) != 2 || records[0][0] != "value" || records[1][0] != "comma, newline\nquote\"" {
			t.Fatal("CSV header/escaping failed", err)
		}
	}
	// An empty export still produces one valid gzip file, containing the CSV header.
	job.AttemptID = eventapi.NewID()
	sink = newExportSink(context.Background(), s, job)
	sink.setColumns([]lakeapi.AnalyticsResultColumn{{Name: "value", Type: "String"}})
	if err := sink.finish(); err != nil {
		t.Fatal(err)
	}
	if sink.files != 1 || sink.rows != 0 || sink.decoded != int64(len("value\n")) {
		t.Fatal("empty CSV export lost its header")
	}
}

func TestExportSinkRejectsOutputAndColumnAmbiguity(t *testing.T) {
	t.Parallel()
	s, job := exportWorkerFixture(t, &exportTestS3{})
	sink := newExportSink(context.Background(), s, job)
	if err := sink.setColumns([]lakeapi.AnalyticsResultColumn{{Name: "duplicate"}, {Name: "duplicate"}}); err == nil {
		t.Fatal("ambiguous JSONL columns accepted")
	}
	s.config.MaxOutputBytes = 5
	sink = newExportSink(context.Background(), s, job)
	sink.setColumns([]lakeapi.AnalyticsResultColumn{{Name: "value"}})
	if err := sink.writeRow([]json.RawMessage{json.RawMessage(`"long value"`)}); err != errExportOutputLimit {
		t.Fatal("output was truncated instead of rejected", err)
	}
	artifacts, _ := s.exportArtifacts(context.Background(), job.ID, job.AttemptID)
	if len(artifacts) != 1 || artifacts[0].Complete {
		t.Fatal("oversized output was published")
	}
}

func TestExportSinkStandaloneProgressCadence(t *testing.T) {
	t.Parallel()
	s, job := exportWorkerFixture(t, &exportTestS3{})
	checkExportSinkProgressCadence(t, s, job, 1000, 1)
}

func TestSharedPostgresExportSinkProgressCadence(t *testing.T) {
	t.Parallel()
	db, err := sql.Open("pgx", pipelinePostgresDSN(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	_, err = db.ExecContext(t.Context(), `CREATE TABLE projects(id TEXT PRIMARY KEY);
INSERT INTO projects VALUES ('project');
`+ExportPostgresSchemaV1+`
INSERT INTO export_jobs(id,project_id,actor_id,sql,parameters,format,idempotency_hash,request_hash,state,attempt_id,lease_until,snapshot_catalog_id,snapshot_version,created_at)
VALUES('job','project','reader','','{}','jsonl','key','request','running','attempt',clock_timestamp()+interval '15 seconds','catalog',1,'now');`)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(&exportTestS3{})
	t.Cleanup(server.Close)
	config := ExportConfig{BandwidthBytesPerSecond: 100 << 20, S3: exportstore.Config{Region: "us-east-1", Bucket: "private-exports", Prefix: "isolated", Endpoint: server.URL, AccessKeyID: "key", SecretAccessKey: "secret", UsePathStyle: true}}
	s, err := newExports(ExportDependencies{}, db, exportSnapshotFixture{}, &config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	job := storedExport{ExportJob: ExportJob{ID: "job", ProjectID: "project", Format: "jsonl", State: ExportRunning}, AttemptID: "attempt"}
	checkExportSinkProgressCadence(t, s, job, 0, 0)
}

func checkExportSinkProgressCadence(t *testing.T, s *ExportJobs, job storedExport, rowsAtThousand int64, filesAtThousand int) {
	t.Helper()
	s.config.FileBytes = 1 << 20
	sink := newExportSink(t.Context(), s, job)
	if err := sink.setColumns([]lakeapi.AnalyticsResultColumn{{Name: "value"}}); err != nil {
		t.Fatal(err)
	}
	writeRow := func() {
		t.Helper()
		if err := sink.writeRow([]json.RawMessage{json.RawMessage(`"value"`)}); err != nil {
			t.Fatal(err)
		}
	}
	checkProgress := func(wantRows int64, wantFiles int) {
		t.Helper()
		var rows int64
		var files int
		err := s.db.QueryRowContext(t.Context(), `SELECT rows,file_count FROM export_jobs WHERE id=$1`, job.ID).Scan(&rows, &files)
		if err != nil || rows != wantRows || files != wantFiles {
			t.Fatalf("persisted progress: rows=%d files=%d, want %d/%d: %v", rows, files, wantRows, wantFiles, err)
		}
	}
	// Simulate a burst with no elapsed checkpoint interval, even if the test
	// runner pauses. The standalone row threshold must still take effect.
	sink.lastProgress = time.Now().Add(time.Hour)
	for range 1000 {
		writeRow()
	}
	checkProgress(rowsAtThousand, filesAtThousand)
	// A non-multiple of 1000 triggers a checkpoint when the interval elapses.
	sink.lastProgress = time.Now().Add(-time.Second)
	writeRow()
	checkProgress(1001, 1)

	sink.lastProgress = time.Now().Add(time.Hour)
	writeRow()
	checkProgress(1001, 1)

	// Completing a file must persist the artifact and counters regardless of time.
	if err := sink.completeFile(); err != nil {
		t.Fatal(err)
	}
	checkProgress(1002, 1)
	artifacts, err := s.exportArtifacts(t.Context(), job.ID, job.AttemptID)
	if err != nil || len(artifacts) != 1 || !artifacts[0].Complete || artifacts[0].Rows != 1002 || artifacts[0].SHA256 == "" {
		t.Fatalf("file checkpoints: %+v, %v", artifacts, err)
	}
	sink.lastProgress = time.Now().Add(time.Hour)
	writeRow()
	checkProgress(1002, 1)
	if err := sink.finish(); err != nil {
		t.Fatal(err)
	}
	checkProgress(1003, 2)
	artifacts, err = s.exportArtifacts(t.Context(), job.ID, job.AttemptID)
	if err != nil || len(artifacts) != 2 || !artifacts[1].Complete || artifacts[1].Rows != 1 || artifacts[1].SHA256 == "" {
		t.Fatalf("final checkpoints: %+v, %v", artifacts, err)
	}
	var compressed, decoded int64
	err = s.db.QueryRowContext(t.Context(), `SELECT bytes,decoded_bytes FROM export_jobs WHERE id=$1`, job.ID).Scan(&compressed, &decoded)
	if err != nil || compressed != sink.compressed || decoded != sink.decoded {
		t.Fatalf("persisted byte progress: compressed=%d decoded=%d, want %d/%d: %v", compressed, decoded, sink.compressed, sink.decoded, err)
	}
}
