package porcupine

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/importer"
	"github.com/olup/porcupine/internal/importsource"
)

func importTestSHA(data []byte) string { sum := sha256.Sum256(data); return hex.EncodeToString(sum[:]) }
func importTestRow(uuid string) []byte {
	raw, _ := json.Marshal(map[string]any{"uuid": uuid, "event": "imported purchase", "distinct_id": "customer", "timestamp": "2020-01-02T03:04:05Z", "properties": map[string]any{"amount": 42}})
	return append(raw, '\n')
}
func importTestRequest(t *testing.T, s *Service, method, path, token string, data []byte, headers map[string]string, status int) *httptest.ResponseRecorder {
	t.Helper()
	r := httptest.NewRequest(method, path, bytes.NewReader(data))
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	if method == "PUT" {
		r.Header.Set("Content-Type", "application/octet-stream")
	} else if len(data) > 0 {
		r.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		r.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(importTestResponseWriter{w}, r)
	if w.Code != status {
		t.Fatalf("%s %s got %d want %d: %s", method, path, w.Code, status, w.Body.String())
	}
	return w
}
func importTestJob(t *testing.T, w *httptest.ResponseRecorder) ImportJob {
	t.Helper()
	var job ImportJob
	if err := json.Unmarshal(w.Body.Bytes(), &job); err != nil {
		t.Fatal(err)
	}
	return job
}
func importTestCreate(t *testing.T, s *Service, project, token, key string, manifest importer.SourceManifest) ImportJob {
	t.Helper()
	data, _ := json.Marshal(map[string]any{"idempotency_key": key, "manifest": manifest, "execution_ttl_seconds": 3600})
	return importTestJob(t, importTestRequest(t, s, "POST", "/api/v1/projects/"+project+"/imports", token, data, nil, 201))
}
func importTestBase(project, job string) string {
	return "/api/v1/projects/" + project + "/imports/" + job
}
func importTestHeaders(block importer.SourceBlock) map[string]string {
	return map[string]string{"X-Import-Encoding": block.Encoding, "X-Import-Encoded-Bytes": fmt.Sprint(block.EncodedBytes), "X-Import-Decoded-Bytes": fmt.Sprint(block.DecodedBytes), "X-Import-Encoded-SHA256": block.EncodedSHA256, "X-Import-Decoded-SHA256": block.DecodedSHA256}
}
func importTestPut(t *testing.T, s *Service, project string, job ImportJob, file ImportFile, token string, block importer.SourceBlock, data []byte, status int) *httptest.ResponseRecorder {
	t.Helper()
	return importTestRequest(t, s, "PUT", importTestBase(project, job.ID)+"/files/"+file.ID+"/blocks/"+fmt.Sprint(block.Ordinal), token, data, importTestHeaders(block), status)
}
func importTestSource(t *testing.T, format, path, kind string, data []byte) (importer.SourceManifest, importer.SourceBlock) {
	t.Helper()
	block := importer.SourceBlock{Ordinal: 0, Encoding: "identity", EncodedBytes: int64(len(data)), DecodedBytes: int64(len(data)), EncodedSHA256: importTestSHA(data), DecodedSHA256: importTestSHA(data)}
	blocks := []importer.SourceBlock{}
	if len(data) > 0 {
		blocks = append(blocks, block)
	}
	digest, err := importer.SourceBlocksSHA256(blocks)
	if err != nil {
		t.Fatal(err)
	}
	manifest := importer.SourceManifest{FramingVersion: importer.SourceFramingVersion, Codec: "identity-v1", Format: format, Files: []importer.SourceFile{{Path: path, Kind: kind, EncodedBytes: int64(len(data)), DecodedBytes: int64(len(data)), BlockCount: int64(len(blocks)), BlocksSHA256: digest}}}
	return manifest, block
}
func importTestManifest(t *testing.T, format string, files map[string][]byte) (importer.SourceManifest, map[string][]importer.SourceBlock) {
	t.Helper()
	manifest := importer.SourceManifest{FramingVersion: importer.SourceFramingVersion, Codec: "identity-v1", Format: format}
	all := map[string][]importer.SourceBlock{}
	for path, data := range files {
		blocks := []importer.SourceBlock{}
		for offset := int64(0); offset < int64(len(data)); offset += importer.SourceBlockBytes {
			part := data[offset:min(offset+importer.SourceBlockBytes, int64(len(data)))]
			blocks = append(blocks, importer.SourceBlock{Ordinal: int64(len(blocks)), Encoding: "identity", EncodedBytes: int64(len(part)), DecodedBytes: int64(len(part)), EncodedSHA256: importTestSHA(part), DecodedSHA256: importTestSHA(part)})
		}
		digest, err := importer.SourceBlocksSHA256(blocks)
		if err != nil {
			t.Fatal(err)
		}
		kind := "events"
		if strings.HasPrefix(path, "persons") {
			kind = "persons"
		}
		manifest.Files = append(manifest.Files, importer.SourceFile{Path: path, Kind: kind, EncodedBytes: int64(len(data)), DecodedBytes: int64(len(data)), BlockCount: int64(len(blocks)), BlocksSHA256: digest})
		all[path] = blocks
	}
	normalized, err := importer.NormalizeSourceManifest(manifest)
	if err != nil {
		t.Fatal(err)
	}
	return normalized, all
}
func importTestSubmit(t *testing.T, s *Service, project, token string, job ImportJob) ImportJob {
	t.Helper()
	return importTestJob(t, importTestRequest(t, s, "POST", importTestBase(project, job.ID)+"/submit", token, nil, nil, 202))
}

func TestImportSourceUploadIsNotAcceptanceAndRetriesVerifyBody(t *testing.T) {
	t.Parallel()
	s, err := Open(Config{DBPath: filepath.Join(t.TempDir(), "journal.db"), BootstrapToken: adminToken})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	project, _ := project(t, s)
	_, token := key(t, s, []string{"imports:write", "events:write"}, []string{project})
	data := importTestRow("source-only")
	manifest, block := importTestSource(t, "posthog", "events.jsonl", "events", data)
	job := importTestCreate(t, s, project, token, "source-only", manifest)
	if retry := importTestCreate(t, s, project, token, "source-only", manifest); retry.ID != job.ID {
		t.Fatal("create retry changed job")
	}
	w := importTestPut(t, s, project, job, job.Files[0], token, block, data, 200)
	if strings.Contains(w.Body.String(), "accepted") {
		t.Fatal("source receipt claims event acceptance", w.Body.String())
	}
	importTestPut(t, s, project, job, job.Files[0], token, block, data, 200)
	bad := bytes.Clone(data)
	bad[0] = '!'
	importTestPut(t, s, project, job, job.Files[0], token, block, bad, 400)
	changed := block
	changed.EncodedSHA256 = importTestSHA(bad)
	changed.DecodedSHA256 = changed.EncodedSHA256
	importTestPut(t, s, project, job, job.Files[0], token, changed, bad, 409)
	status := importTestJob(t, importTestRequest(t, s, "GET", importTestBase(project, job.ID), token, nil, nil, 200))
	if status.Source.UploadedBlocks != 1 || !status.Source.Complete || status.Counts.Accepted != 0 || status.Processing.DecodedBytes != 0 {
		t.Fatal("source and acceptance progress conflated", status)
	}
	var queued int
	if err := s.db.QueryRow(`SELECT count(*) FROM events`).Scan(&queued); err != nil || queued != 0 {
		t.Fatal("upload accepted events", queued, err)
	}
	page := importTestRequest(t, s, "GET", importTestBase(project, job.ID)+"/files/"+job.Files[0].ID+"/blocks?after=-1&limit=1", token, nil, nil, 200)
	if !strings.Contains(page.Body.String(), block.EncodedSHA256) {
		t.Fatal("missing registered block", page.Body.String())
	}
}

func TestImportSourceSubmissionRejectsMissingAndCrossProjectBlocks(t *testing.T) {
	t.Parallel()
	s := importTestService(t)
	a, _ := project(t, s)
	b, _ := project(t, s)
	_, token := key(t, s, []string{"imports:write", "events:write"}, []string{a})
	data := importTestRow("scoped")
	manifest, block := importTestSource(t, "posthog", "events.jsonl", "events", data)
	job := importTestCreate(t, s, a, token, "scoped", manifest)
	importTestRequest(t, s, "POST", importTestBase(a, job.ID)+"/submit", token, nil, nil, 409)
	importTestPut(t, s, b, job, job.Files[0], token, block, data, 403)
	importTestRequest(t, s, "GET", importTestBase(b, job.ID), adminToken, nil, nil, 404)
	importTestPut(t, s, a, job, job.Files[0], token, block, data, 200)
	importTestRequest(t, s, "POST", importTestBase(a, job.ID)+"/files/"+job.Files[0].ID+"/complete", token, nil, nil, 404)
}

func TestImportSourceRejectsInvalidGzipAndOversizedBody(t *testing.T) {
	t.Parallel()
	s := importTestService(t)
	project, _ := project(t, s)
	data := importTestRow("gzip")
	var compressed bytes.Buffer
	gz := gzip.NewWriter(&compressed)
	_, _ = gz.Write(data)
	_ = gz.Close()
	encoded := compressed.Bytes()
	block := importer.SourceBlock{Ordinal: 0, Encoding: "gzip", EncodedBytes: int64(len(encoded)), DecodedBytes: int64(len(data)), EncodedSHA256: importTestSHA(encoded), DecodedSHA256: importTestSHA(data)}
	digest, err := importer.SourceBlocksSHA256([]importer.SourceBlock{block})
	if err != nil {
		t.Fatal(err)
	}
	manifest := importer.SourceManifest{FramingVersion: 1, Codec: "gzip-test", Format: "posthog", Files: []importer.SourceFile{{Path: "events.jsonl", Kind: "events", EncodedBytes: block.EncodedBytes, DecodedBytes: block.DecodedBytes, BlockCount: 1, BlocksSHA256: digest}}}
	job := importTestCreate(t, s, project, adminToken, "gzip", manifest)
	corrupt := bytes.Clone(encoded)
	corrupt[len(corrupt)-5] ^= 1
	bad := block
	bad.EncodedSHA256 = importTestSHA(corrupt)
	importTestPut(t, s, project, job, job.Files[0], adminToken, bad, corrupt, 400)
	status := importTestJob(t, importTestRequest(t, s, "GET", importTestBase(project, job.ID), adminToken, nil, nil, 200))
	if status.Source.UploadedBlocks != 0 {
		t.Fatal("invalid gzip was registered")
	}
	importTestPut(t, s, project, job, job.Files[0], adminToken, block, encoded, 200)
	importTestPut(t, s, project, job, job.Files[0], adminToken, block, make([]byte, importer.MaxEncodedBlockBytes+1), 413)
}

func TestImportSourceRequiresSingleHeadersAndNoHTTPEncoding(t *testing.T) {
	t.Parallel()
	s := importTestService(t)
	project, _ := project(t, s)
	data := importTestRow("headers")
	manifest, block := importTestSource(t, "posthog", "events.jsonl", "events", data)
	job := importTestCreate(t, s, project, adminToken, "headers", manifest)
	path := importTestBase(project, job.ID) + "/files/" + job.Files[0].ID + "/blocks/0"
	r := httptest.NewRequest("PUT", path, bytes.NewReader(data))
	r.Header.Set("Authorization", "Bearer "+adminToken)
	r.Header.Set("Content-Type", "application/octet-stream")
	for k, v := range importTestHeaders(block) {
		r.Header.Set(k, v)
	}
	r.Header.Add("X-Import-Encoding", "identity")
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, r)
	if w.Code != 400 {
		t.Fatal(w.Code, w.Body.String())
	}
	headers := importTestHeaders(block)
	headers["Content-Encoding"] = "gzip"
	importTestRequest(t, s, "PUT", path, adminToken, data, headers, 415)
}

func importTestService(t *testing.T) *Service {
	t.Helper()
	s, err := Open(Config{DBPath: filepath.Join(t.TempDir(), "journal.db"), BootstrapToken: adminToken})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	stopImportTestWorker(t, s)
	return s
}

type importLostPutResponseStore struct {
	importsource.Store
	lose atomic.Bool
}

func (s *importLostPutResponseStore) PutImmutable(ctx context.Context, w importsource.Write, r io.Reader) (importsource.Ref, error) {
	ref, err := s.Store.PutImmutable(ctx, w, r)
	if err == nil && s.lose.CompareAndSwap(true, false) {
		return importsource.Ref{}, importsource.ErrStorage
	}
	return ref, err
}
func TestImportSourceLostPutResponseRetainsCleanupOwnership(t *testing.T) {
	t.Parallel()
	s := importTestService(t)
	project, _ := project(t, s)
	store := &importLostPutResponseStore{Store: s.imports.sourceStore}
	store.lose.Store(true)
	s.imports.sourceStore = store
	data := importTestRow("lost-put")
	manifest, block := importTestSource(t, "posthog", "events.jsonl", "events", data)
	job := importTestCreate(t, s, project, adminToken, "lost-put", manifest)
	importTestPut(t, s, project, job, job.Files[0], adminToken, block, data, 503)
	var tracked int
	if err := s.db.QueryRow(`SELECT count(*) FROM import_source_writes WHERE job_id=$1`, job.ID).Scan(&tracked); err != nil || tracked != 1 {
		t.Fatal("lost response discarded durable ownership", tracked, err)
	}
	importTestPut(t, s, project, job, job.Files[0], adminToken, block, data, 200)
	stored, err := s.imports.loadJob(t.Context(), project, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	page, err := store.Inventory(t.Context(), stored.SourceScope, "")
	if err != nil || len(page.Artifacts) != 2 {
		t.Fatal("lost object cannot be inventoried", len(page.Artifacts), err)
	}
	status := importTestJob(t, importTestRequest(t, s, "GET", importTestBase(project, job.ID), adminToken, nil, nil, 200))
	if status.Source.UploadedBlocks != 1 || status.Counts.Accepted != 0 {
		t.Fatal("lost response changed source counters", status)
	}
}

type importDeadlineStore struct {
	importsource.Store
	remaining time.Duration
}

func (s *importDeadlineStore) PutImmutable(ctx context.Context, _ importsource.Write, _ io.Reader) (importsource.Ref, error) {
	deadline, ok := ctx.Deadline()
	if ok {
		s.remaining = time.Until(deadline)
	}
	return importsource.Ref{}, importsource.ErrStorage
}
func TestImportSourceRetryCannotExtendDurableWriteDeadline(t *testing.T) {
	t.Parallel()
	s := importTestService(t)
	project, _ := project(t, s)
	data := importTestRow("retry-deadline")
	manifest, block := importTestSource(t, "posthog", "events.jsonl", "events", data)
	job := importTestCreate(t, s, project, adminToken, "retry-deadline", manifest)
	actor, err := s.authenticate(t.Context(), adminToken)
	if err != nil {
		t.Fatal(err)
	}
	intent, err := s.imports.beginBlockWrite(t.Context(), project, job.ID, job.Files[0].ID, actor, block)
	if err != nil {
		t.Fatal(err)
	}
	// Model a retry near the end of the original persisted write allowance.
	deadline := s.imports.rules.clock().Add(2 * time.Second)
	if _, err := s.db.Exec(`UPDATE import_source_writes SET deadline_ms=$1 WHERE id=$2`, deadline.UnixMilli(), intent.IntentID); err != nil {
		t.Fatal(err)
	}
	store := &importDeadlineStore{Store: s.imports.sourceStore}
	s.imports.sourceStore = store
	importTestPut(t, s, project, job, job.Files[0], adminToken, block, data, 503)
	if store.remaining <= 0 || store.remaining > 2*time.Second {
		t.Fatal("retry extended durable upload deadline", store.remaining)
	}
}

// In-memory test requests contain their entire finite body already. Real TCP
// tests below exercise ResponseController's socket deadline instead.
type importTestResponseWriter struct{ *httptest.ResponseRecorder }

func (importTestResponseWriter) SetReadDeadline(time.Time) error  { return nil }
func (importTestResponseWriter) SetWriteDeadline(time.Time) error { return nil }

func TestImportSourceSlowTCPBodyStopsAtDurableDeadline(t *testing.T) {
	t.Parallel()
	s := importTestService(t)
	project, _ := project(t, s)
	data := importTestRow("slow-body")
	manifest, block := importTestSource(t, "posthog", "events.jsonl", "events", data)
	job := importTestCreate(t, s, project, adminToken, "slow-body", manifest)
	actor, err := s.authenticate(t.Context(), adminToken)
	if err != nil {
		t.Fatal(err)
	}
	intent, err := s.imports.beginBlockWrite(t.Context(), project, job.ID, job.Files[0].ID, actor, block)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec(`UPDATE import_source_writes SET deadline_ms=$1 WHERE id=$2`, s.imports.rules.clock().Add(time.Second).UnixMilli(), intent.IntentID); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(s.Handler())
	defer server.Close()
	conn, err := net.DialTimeout("tcp", server.Listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	path := importTestBase(project, job.ID) + "/files/" + job.Files[0].ID + "/blocks/0"
	var wire strings.Builder
	fmt.Fprintf(&wire, "PUT %s HTTP/1.1\r\nHost: %s\r\nAuthorization: Bearer %s\r\nContent-Type: application/octet-stream\r\nContent-Length: %d\r\n", path, server.Listener.Addr().String(), adminToken, len(data))
	for name, value := range importTestHeaders(block) {
		fmt.Fprintf(&wire, "%s: %s\r\n", name, value)
	}
	wire.WriteString("\r\n")
	wire.WriteByte(data[0])
	if _, err := io.WriteString(conn, wire.String()); err != nil {
		t.Fatal(err)
	}
	response, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal("slow request did not return by persisted deadline", err)
	}
	defer response.Body.Close()
	if response.StatusCode < 400 {
		t.Fatal("truncated slow upload accepted", response.StatusCode)
	}
	var state string
	if err := s.db.QueryRow(`SELECT state FROM import_source_writes WHERE id=$1`, intent.IntentID).Scan(&state); err != nil || state != "retired" {
		t.Fatal("slow upload retained active write", state, err)
	}
	status := importTestJob(t, importTestRequest(t, s, "GET", importTestBase(project, job.ID), adminToken, nil, nil, 200))
	if status.Source.UploadedBlocks != 0 {
		t.Fatal("slow source registered", status)
	}
}

func (s *importLostPutResponseStore) Close() error {
	if closer, ok := s.Store.(io.Closer); ok {
		return closer.Close()
	}
	return nil
}
func (s *importDeadlineStore) Close() error {
	if closer, ok := s.Store.(io.Closer); ok {
		return closer.Close()
	}
	return nil
}
