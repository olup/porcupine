package lake

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
)

func TestDirectParquetReadTimeoutTracksProgress(t *testing.T) {
	t.Parallel()
	testDirectParquetReadTimeoutTracksProgress(t, false)
}

func TestDirectClosedCompactionReadTimeoutTracksProgress(t *testing.T) {
	t.Parallel()
	testDirectParquetReadTimeoutTracksProgress(t, true)
}

func testDirectParquetReadTimeoutTracksProgress(t *testing.T, closed bool) {
	t.Helper()
	columns := []directColumn{{id: 1, name: "value", kind: "varchar"}}
	buf := directParquetBuffer{limit: maxDirectStagedBytes}
	_, err := encodeDirectParquet(t.Context(), columns, [][]any{{"kept"}}, &buf, parquet.NewWriterProperties())
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"progress", "stall", "caller_deadline"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Length", strconv.Itoa(len(buf.data)))
				chunk := len(buf.data) / 4
				for pos := 0; pos < len(buf.data); {
					end := min(len(buf.data), pos+chunk)
					_, _ = w.Write(buf.data[pos:end])
					w.(http.Flusher).Flush()
					pos = end
					if pos == len(buf.data) {
						return
					}
					if name != "progress" {
						<-r.Context().Done()
						return
					}
					select {
					case <-time.After(400 * time.Millisecond):
					case <-r.Context().Done():
						return
					}
				}
			}))
			defer server.Close()
			cfg := DuckLakeS3Config{Bucket: "fixture", Prefix: "projects", Region: "us-east-1",
				Endpoint: server.URL, UsePathStyle: true, AccessKeyID: "fixture-access",
				SecretAccessKey: "fixture-secret", RequestTimeoutSeconds: 1}
			client, transport, err := NewNativeS3Client(t.Context(), cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer transport.CloseIdleConnections()
			timeout := 4 * time.Second
			if name == "caller_deadline" {
				timeout = 100 * time.Millisecond
			}
			ctx, cancel := context.WithTimeout(t.Context(), timeout)
			defer cancel()
			catalog := &directCatalog{dataPath: "s3://fixture/projects/a/",
				remote: &DuckLakeObjectStore{Config: cfg, client: client}}
			var reader *file.Reader
			if closed {
				reader, _, err = catalog.fetchClosedCompactionParquet(ctx, directCompactionInput{directFile: directFile{uri: catalog.dataPath + "test.parquet", size: int64(len(buf.data))}}, t.TempDir())
			} else {
				reader, err = catalog.fetchParquet(ctx, catalog.dataPath+"test.parquet", int64(len(buf.data)))
			}
			if reader != nil {
				defer reader.Close()
			}
			switch name {
			case "progress":
				if err != nil || reader == nil || reader.NumRows() != 1 {
					t.Fatalf("progressing Parquet body was not read: %v", err)
				}
			case "stall":
				if !errors.Is(err, ErrAnalyticalS3Unavailable) || ctx.Err() != nil {
					t.Fatalf("stalled read must fail before caller deadline: %v (context: %v)", err, ctx.Err())
				}
			case "caller_deadline":
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("caller deadline did not cancel stalled read: %v", err)
				}
			}
		})
	}
}
