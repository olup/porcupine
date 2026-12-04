package porcupine

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/olup/porcupine/internal/acceptance"
	eventapi "github.com/olup/porcupine/internal/event"
	"github.com/olup/porcupine/internal/importer"
	lakeapi "github.com/olup/porcupine/internal/lake"
)

// This opt-in journey uses the ordinary source HTTP and hosted acceptance paths.
// Run each candidate in a fresh test process for comparable peak RSS numbers.
func TestDuckLakeS3SharedPostgresImportBatchBenchmark(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	if os.Getenv("PORCUPINE_IMPORT_BENCH") != "1" {
		t.Skip("set PORCUPINE_IMPORT_BENCH=1 for the bounded source benchmark")
	}
	sizeMiB := importBenchInteger(t, "PORCUPINE_IMPORT_BENCH_MIB", 100)
	batchMiB := importBenchInteger(t, "PORCUPINE_IMPORT_BENCH_BATCH_MIB", 16)
	if sizeMiB < 100 || batchMiB != 8 && batchMiB != 16 && batchMiB != 32 {
		t.Fatal("benchmark needs at least100MiB and batch8/16/32MiB")
	}
	fixture := nativeS3Fixture(t)
	target, err := url.Parse(fixture.storage.Endpoint)
	if err != nil {
		t.Fatal(err)
	}
	var requestMu sync.Mutex
	requests := map[string]int64{}
	proxy := httputil.NewSingleHostReverseProxy(target)
	proxyHost := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestMu.Lock()
		requests[r.Method]++
		requestMu.Unlock()
		proxy.ServeHTTP(w, r)
	}))
	defer proxyHost.Close()
	fixture.storage.Endpoint = proxyHost.URL
	dsn := sharedPostgresDSN(t)
	config := lakeapi.DuckLakeConfig{Directory: t.TempDir(), PostgresURL: dsn, S3: &fixture.storage, MemoryLimitMB: 512, Threads: 1, MaxOpenProjects: 2, MaintenanceInterval: 24 * time.Hour, CleanupGrace: 10 * 24 * time.Hour, RestoreWindow: 24 * time.Hour, RestoreMaxReaderTime: time.Hour, RestoreSafetyMargin: time.Hour}
	service, err := Open(Config{Profile: ProfileHosted, AcceptanceMode: AcceptanceModeBuffered, BootstrapToken: adminToken, Shared: &SharedConfig{DatabaseURL: dsn}, DuckLake: &config})
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()
	service.hosted.stopRecovery()
	<-service.hosted.recoveryDone
	service.hosted.stopRecovery = nil
	policy := importer.DefaultBatchPolicy()
	policy.MaxDecodedBytes = int64(batchMiB) << 20
	service.imports.batchPolicyOverride = &policy
	projectID, _ := project(t, service)
	_, token := key(t, service, []string{"imports:write", "events:write", "events:read"}, []string{projectID})
	source := importBenchSource{rows: (int64(sizeMiB)<<20)/6144 + 1}
	var blocks []importer.SourceBlock
	var encodedBytes int64
	source.frames(t, func(block importer.SourceBlock, _ []byte) {
		blocks = append(blocks, block)
		encodedBytes += block.EncodedBytes
	})
	digest, err := importer.SourceBlocksSHA256(blocks)
	if err != nil {
		t.Fatal(err)
	}
	manifest := importer.SourceManifest{FramingVersion: importer.SourceFramingVersion, Codec: importer.SourceCodec, Format: "posthog", Files: []importer.SourceFile{{Path: "events.jsonl", Kind: "events", EncodedBytes: encodedBytes, DecodedBytes: source.rows * 6144, BlockCount: int64(len(blocks)), BlocksSHA256: digest}}}
	job := importTestCreate(t, service, projectID, token, "benchmark", manifest)
	uploadStarted := time.Now()
	source.frames(t, func(block importer.SourceBlock, encoded []byte) {
		importTestPut(t, service, projectID, job, job.Files[0], token, block, encoded, 200)
	})
	uploadSeconds := time.Since(uploadStarted).Seconds()
	staged := importTestJob(t, importTestRequest(t, service, "GET", importTestBase(projectID, job.ID), token, nil, nil, 200))
	if staged.Counts.Rows != 0 || staged.Source.UploadedEncodedBytes != encodedBytes {
		t.Fatal("source staging changed acceptance or encoded bytes")
	}
	importTestSubmit(t, service, projectID, token, job)
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	liveCtx, stopLive := context.WithCancel(t.Context())
	defer stopLive()
	liveDone := make(chan importBenchLiveResult, 1)
	go importBenchLive(liveCtx, service, projectID, liveDone)
	started := time.Now()
	var latencies []float64
	var busyRetries int64
	for {
		if time.Since(started) > 30*time.Minute {
			t.Fatal("benchmark processing exceeded30minutes")
		}
		now := time.Now()
		if _, err := service.imports.runImportQuantum(t.Context(), projectID); err != nil {
			if errors.Is(err, lakeapi.ErrProjectWriteBusy) {
				busyRetries++
				time.Sleep(20 * time.Millisecond)
				continue
			}
			t.Fatal(err)
		}
		latencies = append(latencies, time.Since(now).Seconds())
		job = importTestJob(t, importTestRequest(t, service, "GET", importTestBase(projectID, job.ID), token, nil, nil, 200))
		if job.Processing.Complete {
			break
		}
		if time.Since(started) > 30*time.Minute {
			t.Fatal("benchmark processing exceeded30minutes")
		}
	}
	elapsed := time.Since(started).Seconds()
	stopLive()
	live := <-liveDone
	if live.err != nil {
		t.Fatal("competing live flush failed", live.err)
	}
	runtime.ReadMemStats(&after)
	expected := source.counts()
	if job.Counts != expected || !job.Delivery.Ready {
		t.Fatalf("benchmark classification differs: got%+v want%+v delivery%+v", job.Counts, expected, job.Delivery)
	}
	var commits, proofBytes, maxProofBytes, storedProofBytes int64
	err = service.control.QueryRow(`SELECT count(*),coalesce(sum(octet_length(evidence_json)),0),coalesce(max(octet_length(evidence_json)),0),coalesce(sum(pg_column_size(evidence_json)),0) FROM pc_native_hosted_proofs WHERE project_id=$1 AND kind='import'`, projectID).Scan(&commits, &proofBytes, &maxProofBytes, &storedProofBytes)
	if err != nil {
		t.Fatal(err)
	}
	if commits != int64(len(latencies)) {
		t.Fatalf("native proof count%d differs from processing quanta%d", commits, len(latencies))
	}
	result, err := service.analyticsQuery(t.Context(), queryInput(projectID, "SELECT count(*) AS total,count(DISTINCT uuid) AS unique_ids FROM events WHERE is_imported=1"))
	if err != nil {
		t.Fatal(err)
	}
	row := result.Body.Result.Data[0]
	var total, unique string
	_ = json.Unmarshal(row["total"], &total)
	_ = json.Unmarshal(row["unique_ids"], &unique)
	visible := expected.Accepted - expected.Unresolved // Only neutralized $set rows are unresolved in this fixture.
	if total != strconv.FormatInt(visible, 10) || unique != total {
		t.Fatalf("SQL imported identity counts differ: total%s unique%s expected%d", total, unique, visible)
	}
	var files int64
	pages := s3.NewListObjectsV2Paginator(fixture.client, &s3.ListObjectsV2Input{Bucket: aws.String(fixture.storage.Bucket), Prefix: aws.String(fixture.storage.Prefix)})
	for pages.HasMorePages() {
		page, e := pages.NextPage(t.Context())
		if e != nil {
			t.Fatal(e)
		}
		for _, object := range page.Contents {
			if strings.HasSuffix(aws.ToString(object.Key), ".parquet") {
				files++
			}
		}
	}
	sort.Float64s(latencies)
	var usage syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &usage)
	peakRSS := usage.Maxrss
	if runtime.GOOS != "darwin" {
		peakRSS *= 1024
	}
	requestMu.Lock()
	requestSnapshot := make(map[string]int64, len(requests))
	for method, n := range requests {
		requestSnapshot[method] = n
	}
	requestMu.Unlock()
	report := map[string]any{"decoded_bytes": source.rows * 6144, "encoded_wire_bytes": encodedBytes, "raw_to_gzip_ratio": float64(source.rows*6144) / float64(encodedBytes), "source_blocks": len(blocks), "batch_mib": batchMiB, "duckdb_memory_mib": 512, "upload_seconds": uploadSeconds, "processing_seconds": elapsed, "rows_per_second": float64(source.rows) / elapsed, "counts": job.Counts, "native_commits": commits, "quantum_p50_seconds": latencies[len(latencies)/2], "quantum_p95_seconds": latencies[min(len(latencies)-1, len(latencies)*95/100)], "proof_json_bytes": proofBytes, "proof_max_json_bytes": maxProofBytes, "proof_stored_bytes": storedProofBytes, "parquet_files": files, "go_total_alloc_bytes": after.TotalAlloc - before.TotalAlloc, "go_allocations": after.Mallocs - before.Mallocs, "go_heap_end_bytes": after.HeapAlloc, "process_peak_rss_bytes": peakRSS, "s3_requests": requestSnapshot, "acceptance_failure_retries": 0, "import_coordinator_busy_retries": busyRetries, "live_coordinator_busy_retries": live.busyRetries, "sdk_retries": "included in S3 request counts; not separately classified", "queue": "hosted native acceptance; no journal queue", "competing_load": "one same-project live native flush every250ms, serialized by normal project coordinator", "live_flushes": len(live.latencies)}
	if len(live.latencies) > 0 {
		sort.Float64s(live.latencies)
		report["live_flush_p95_seconds"] = live.latencies[min(len(live.latencies)-1, len(live.latencies)*95/100)]
	}
	if raw, e := os.ReadFile("/sys/fs/cgroup/memory.peak"); e == nil {
		report["cgroup_memory_peak_bytes"] = strings.TrimSpace(string(raw))
	}
	if raw, e := os.ReadFile("/sys/fs/cgroup/memory.max"); e == nil {
		report["cgroup_memory_max_bytes"] = strings.TrimSpace(string(raw))
	}
	encoded, _ := json.Marshal(report)
	t.Logf("IMPORT_BENCHMARK %s", encoded)
	if path := os.Getenv("PORCUPINE_IMPORT_BENCH_REPORT"); path != "" {
		if err := os.WriteFile(path, append(encoded, '\n'), 0600); err != nil {
			t.Fatal(err)
		}
	}
}

type importBenchLiveResult struct {
	latencies   []float64
	busyRetries int64
	err         error
}

func importBenchLive(ctx context.Context, service *Service, project string, done chan<- importBenchLiveResult) {
	result := importBenchLiveResult{}
	defer func() { done <- result }()
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for index := 0; ; index++ {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		at := time.Now().UTC()
		event := eventapi.Event{ProjectID: project, UUID: fmt.Sprintf("benchmark-live-%d", index), Event: "competing_live", DistinctID: "live-customer", Properties: json.RawMessage(`{"value":1}`), Context: json.RawMessage(`{}`), Timestamp: at.Format(time.RFC3339Nano), ReceivedAt: at.Format(time.RFC3339Nano)}
		batch := acceptance.FlushBatch{ID: fmt.Sprintf("benchmark-live-%d", index), ProjectID: project, Events: []acceptance.BufferedEvent{{Input: acceptance.Input{Event: event}, AdmittedAt: at}}}
		start := time.Now()
		for {
			if err := service.hosted.flusher.FlushLive(ctx, batch); err != nil {
				if errors.Is(err, lakeapi.ErrProjectWriteBusy) && ctx.Err() == nil {
					result.busyRetries++
					select {
					case <-ctx.Done():
						return
					case <-time.After(20 * time.Millisecond):
					}
					continue
				}
				if ctx.Err() == nil {
					result.err = err
				}
				return
			}
			break
		}
		result.latencies = append(result.latencies, time.Since(start).Seconds())
	}
}

func importBenchInteger(t *testing.T, name string, fallback int) int {
	t.Helper()
	raw := os.Getenv(name)
	if raw == "" {
		return fallback
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		t.Fatalf("invalid%s", name)
	}
	return n
}

type importBenchSource struct{ rows int64 }
type importBenchReader struct {
	source  importBenchSource
	index   int64
	pending []byte
}

func (s importBenchSource) counts() importer.ImportCounts {
	var counts importer.ImportCounts
	for i := int64(0); i < s.rows; i++ {
		counts.Rows++
		switch {
		case i > 0 && i%503 == 0:
			counts.Invalid++
		case i > 0 && i%101 == 0:
			counts.Accepted++
			counts.Unresolved++
		case i > 0 && i%113 == 0:
			counts.Duplicates++
		default:
			counts.Accepted++
		}
	}
	return counts
}
func (r *importBenchReader) Read(p []byte) (int, error) {
	if len(r.pending) == 0 {
		if r.index == r.source.rows {
			return 0, io.EOF
		}
		r.pending = importBenchRow(r.index)
		r.index++
	}
	n := copy(p, r.pending)
	r.pending = r.pending[n:]
	return n, nil
}
func importBenchRow(index int64) []byte {
	id := sha256.Sum256([]byte(fmt.Sprint(index)))
	uuid := hex.EncodeToString(id[:])
	name := "archived_purchase"
	if index > 0 && index%503 == 0 {
		uuid = ""
	} else if index > 0 && index%101 == 0 {
		name = "$set"
	} else if index > 0 && index%113 == 0 {
		first := sha256.Sum256([]byte("0"))
		uuid = hex.EncodeToString(first[:])
	}
	var entropy strings.Builder
	for i := 0; i < 32; i++ {
		digest := sha256.Sum256([]byte(fmt.Sprintf("%d/%d", index, i)))
		entropy.WriteString(hex.EncodeToString(digest[:]))
	}
	row := map[string]any{"uuid": uuid, "event": name, "distinct_id": fmt.Sprintf("customer-%d", index%128), "timestamp": "2020-01-02T03:04:05.123456789Z", "properties": map[string]any{"amount": 42, "currency": "EUR", "tags": []string{"archive", "benchmark"}, "context": map[string]any{"device": "desktop", "campaign": "winter"}, "payload": entropy.String(), "padding": ""}}
	raw, _ := json.Marshal(row)
	row["properties"].(map[string]any)["padding"] = strings.Repeat("x", 6143-len(raw))
	raw, _ = json.Marshal(row)
	return append(raw, '\n')
}
func (s importBenchSource) frames(t *testing.T, visit func(importer.SourceBlock, []byte)) {
	t.Helper()
	reader := &importBenchReader{source: s}
	decoded := make([]byte, importer.SourceBlockBytes)
	for ordinal := int64(0); ; ordinal++ {
		n, err := io.ReadFull(reader, decoded)
		if err == io.EOF {
			return
		}
		if err != nil && err != io.ErrUnexpectedEOF {
			t.Fatal(err)
		}
		var compressed bytes.Buffer
		writer, e := gzip.NewWriterLevel(&compressed, gzip.BestSpeed)
		if e != nil {
			t.Fatal(e)
		}
		writer.Header.OS = 255
		if _, e = writer.Write(decoded[:n]); e != nil {
			t.Fatal(e)
		}
		if e = writer.Close(); e != nil {
			t.Fatal(e)
		}
		block := importer.SourceBlock{Ordinal: ordinal, Encoding: "gzip", EncodedBytes: int64(compressed.Len()), DecodedBytes: int64(n), EncodedSHA256: importTestSHA(compressed.Bytes()), DecodedSHA256: importTestSHA(decoded[:n])}
		visit(block, compressed.Bytes())
		if err == io.ErrUnexpectedEOF {
			return
		}
	}
}
