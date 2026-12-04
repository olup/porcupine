package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/urfave/cli/v3"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func nativeImportLine(id string) string {
	return fmt.Sprintf(`{"type":"track","message_id":%q,"name":"clicked","timestamp":"2020-01-01T23:15:00.123456789-02:00","properties":{"large":9007199254740993}}`+"\n", id)
}
func writeImportTestFile(t *testing.T, filename, data string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(filename), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filename, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
}
func writeImportTestGzip(t *testing.T, filename string, data []byte) {
	t.Helper()
	f, err := os.Create(filename)
	if err != nil {
		t.Fatal(err)
	}
	w := gzip.NewWriter(f)
	if _, err = w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err = w.Close(); err != nil {
		t.Fatal(err)
	}
	if err = f.Close(); err != nil {
		t.Fatal(err)
	}
}
func unhexImport(t *testing.T, text string) []byte {
	t.Helper()
	data, err := hex.DecodeString(text)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestImportSharedProtocolVectors(t *testing.T) {
	t.Parallel()
	raw, err := os.ReadFile("../../../testdata/import-protocol/vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	var vectors struct {
		Codec  string `json:"codec"`
		Blocks []struct {
			Name          string
			DecodedHex    string `json:"decoded_hex"`
			EncodedHex    string `json:"encoded_hex"`
			DescriptorHex string `json:"descriptor_hex"`
			Block         importBlock
			Valid         bool
		}
		Manifests []struct {
			Name         string
			Manifest     importManifest
			CanonicalHex string `json:"canonical_hex"`
			SHA256       string
		}
		Recipes []struct {
			Name         string
			DecodedByte  byte `json:"decoded_byte"`
			DecodedBytes int  `json:"decoded_bytes"`
			Block        importBlock
		}
	}
	if err = json.Unmarshal(raw, &vectors); err != nil {
		t.Fatal(err)
	}
	if vectors.Codec != importCodec {
		t.Fatal("codec changed", vectors.Codec)
	}
	for _, vector := range vectors.Blocks {
		t.Run(vector.Name, func(t *testing.T) {
			t.Parallel()
			var canonical bytes.Buffer
			if err := writeImportBlock(&canonical, vector.Block); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(canonical.Bytes(), unhexImport(t, vector.DescriptorHex)) {
				t.Fatal("canonical block descriptor differs")
			}
			if vector.Valid && vector.Block.Encoding == "gzip" {
				block, encoded, err := encodeImportBlock(vector.Block.Ordinal, unhexImport(t, vector.DecodedHex))
				if err != nil {
					t.Fatal(err)
				}
				if block != vector.Block || !bytes.Equal(encoded, unhexImport(t, vector.EncodedHex)) {
					t.Fatal("pinned gzip framing differs")
				}
			}
		})
	}
	for _, vector := range vectors.Manifests {
		t.Run(vector.Name, func(t *testing.T) {
			t.Parallel()
			var canonical bytes.Buffer
			if err := writeImportManifest(&canonical, vector.Manifest); err != nil {
				t.Fatal(err)
			}
			digest, err := importManifestDigest(vector.Manifest)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(canonical.Bytes(), unhexImport(t, vector.CanonicalHex)) || digest != vector.SHA256 {
				t.Fatal("canonical manifest differs")
			}
		})
	}
	for _, vector := range vectors.Recipes {
		t.Run(vector.Name, func(t *testing.T) {
			t.Parallel()
			block, _, err := encodeImportBlock(vector.Block.Ordinal, bytes.Repeat([]byte{vector.DecodedByte}, vector.DecodedBytes))
			if err != nil || block != vector.Block {
				t.Fatal("boundary fixture differs", block, err)
			}
		})
	}
}

func TestImportPreflightPreservesBytesAndSortsPersons(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	person := "{\"person_id\":\"p\",\"distinct_id\":\"é東京\"}\r\n"
	event := nativeImportLine("one") + "{malformed row without newline"
	writeImportTestFile(t, filepath.Join(root, "persons", "p.jsonl"), person)
	writeImportTestFile(t, filepath.Join(root, "events", "é.jsonl"), event)
	writeImportTestFile(t, filepath.Join(root, "events", "decomposed-é.jsonl"), event)
	writeImportTestFile(t, filepath.Join(root, "empty.ndjson"), "")
	writeImportTestGzip(t, filepath.Join(root, "compressed.jsonl.gz"), []byte(event))
	writeImportTestFile(t, filepath.Join(root, "README.txt"), "ignored")
	before, err := os.ReadDir(root)
	if err != nil {
		t.Fatal(err)
	}
	files, err := prepareImportFiles(t.Context(), root, "posthog", "auto")
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 5 || files[0].Kind != "persons" {
		t.Fatal("persons ordering", files)
	}
	if files[0].blocks[0].DecodedSHA256 != importSHA256([]byte(person)) {
		t.Fatal("CRLF or UTF-8 bytes changed")
	}
	labels := map[string]bool{}
	for _, file := range files {
		labels[file.Path] = true
		if file.Path == "empty.ndjson" && (file.BlockCount != 0 || file.EncodedBytes != 0 || file.DecodedBytes != 0) {
			t.Fatal("empty source has blocks")
		}
		if file.Path == "compressed.jsonl.gz" && (file.blocks[0].DecodedSHA256 != importSHA256([]byte(event)) || file.DecodedBytes != int64(len(event))) {
			t.Fatal("gzip content changed")
		}
	}
	if !labels["events/é.jsonl"] || !labels["events/decomposed-é.jsonl"] {
		t.Fatal("Unicode labels were normalized")
	}
	after, err := os.ReadDir(root)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(before, after) {
		t.Fatal("preflight wrote local source copies or sidecars")
	}
}
func TestImportPreflightBoundariesAndGzipIntegrity(t *testing.T) {
	t.Parallel()
	for _, size := range []int{0, importBlockBytes, importBlockBytes + 1} {
		t.Run(strconv.Itoa(size), func(t *testing.T) {
			t.Parallel()
			filename := filepath.Join(t.TempDir(), "data.jsonl.gz")
			data := bytes.Repeat([]byte{'a'}, size)
			writeImportTestGzip(t, filename, data)
			files, err := prepareImportFiles(t.Context(), filename, "native", "events")
			if err != nil {
				t.Fatal(err)
			}
			if files[0].BlockCount != int64((size+importBlockBytes-1)/importBlockBytes) {
				t.Fatal("wrong block count", files[0].BlockCount)
			}
			var decoded bytes.Buffer
			err = walkImportBlocks(t.Context(), filename, func(block importBlock, encoded []byte) error {
				reader, e := gzip.NewReader(bytes.NewReader(encoded))
				if e != nil {
					return e
				}
				_, e = io.Copy(&decoded, reader)
				return errors.Join(e, reader.Close())
			})
			if err != nil || !bytes.Equal(decoded.Bytes(), data) {
				t.Fatal("reframing changed source", err)
			}
		})
	}
	filename := filepath.Join(t.TempDir(), "broken.gz")
	writeImportTestGzip(t, filename, []byte("abc"))
	raw, err := os.ReadFile(filename)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)-8] ^= 0xff
	if err = os.WriteFile(filename, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err = prepareImportFiles(t.Context(), filename, "native", "auto"); err == nil {
		t.Fatal("bad gzip CRC accepted")
	}
}
func TestImportPreflightRejectsUnsafeOrDuplicateSources(t *testing.T) {
	t.Parallel()
	for _, label := range []string{"../x", "a/../x", "/x", "a\\b", "a//b", ".", "\xff"} {
		if validImportLabel(label) {
			t.Fatal("unsafe label", label)
		}
	}
	root := t.TempDir()
	filename := filepath.Join(root, "x.jsonl")
	writeImportTestFile(t, filename, "{}\n")
	if _, err := prepareImportPaths(t.Context(), []string{filename, filename}, "native", "events"); err == nil {
		t.Fatal("duplicate source accepted")
	}
	if err := os.Symlink(filename, filepath.Join(root, "linked.jsonl")); err != nil {
		t.Fatal(err)
	}
	if _, err := prepareImportFiles(t.Context(), root, "native", "events"); err == nil {
		t.Fatal("symlink accepted")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := prepareImportFiles(ctx, filename, "native", "events"); !errors.Is(err, context.Canceled) {
		t.Fatal("cancelled preflight", err)
	}
}

func TestImportUploadResumesMissingBlocksAndLostResponse(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	filename := filepath.Join(root, "events.jsonl.gz")
	data := append(bytes.Repeat([]byte("{bad}\r\n"), importBlockBytes/7+1), []byte("東京")...)
	writeImportTestGzip(t, filename, data)
	files, err := prepareImportFiles(t.Context(), filename, "native", "events")
	if err != nil {
		t.Fatal(err)
	}
	local := files[0]
	if local.BlockCount != 2 {
		t.Fatal(local.BlockCount)
	}
	var mu sync.Mutex
	uploaded := map[int64][]byte{}
	var dropped bool
	var puts int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.Header.Get("Authorization") != "Bearer test-secret" {
			t.Error("missing credential")
		}
		w.Header().Set("Content-Type", "application/json")
		base := "/api/v1/projects/p/imports/j/files/f/blocks"
		switch {
		case r.Method == "GET" && r.URL.Path == base:
			if r.URL.Query().Get("after") != "-1" {
				t.Error("wrong initial cursor")
			}
			json.NewEncoder(w).Encode(importBlockPage{Blocks: []importBlock{local.blocks[0]}})
		case r.Method == "PUT" && r.URL.Path == base+"/1":
			puts++
			if r.Header.Get("Content-Encoding") != "" || r.Header.Get("Content-Type") != "application/octet-stream" {
				t.Error("transparent HTTP gzip used")
			}
			block := local.blocks[1]
			if r.Header.Get("X-Import-Encoding") != "gzip" || r.Header.Get("X-Import-Decoded-SHA256") != block.DecodedSHA256 || r.Header.Get("X-Import-Encoded-Bytes") != strconv.FormatInt(block.EncodedBytes, 10) {
				t.Error("incorrect descriptor headers")
			}
			raw, _ := io.ReadAll(r.Body)
			if importSHA256(raw) != block.EncodedSHA256 || len(raw) < 2 || raw[0] != 0x1f || raw[1] != 0x8b {
				t.Error("source was not compressed on wire")
			}
			if old, ok := uploaded[1]; ok && !bytes.Equal(old, raw) {
				t.Error("lost response retry changed bytes")
			}
			uploaded[1] = raw
			if !dropped {
				dropped = true
				connection, _, e := w.(http.Hijacker).Hijack()
				if e != nil {
					t.Error(e)
					return
				}
				connection.Close()
				return
			}
			json.NewEncoder(w).Encode(map[string]any{"block": block})
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer server.Close()
	client := importClient{origin: server.URL, apiKey: "test-secret", client: server.Client()}
	var output bytes.Buffer
	if err = client.upload(t.Context(), &output, map[string]string{"id": "p", "import_id": "j"}, local, importFileProgress{importFileSpec: local.importFileSpec, ID: "f"}); err != nil {
		t.Fatal(err)
	}
	if puts != 2 || !dropped {
		t.Fatal("resume/lost response not exercised", puts)
	}
	if strings.Contains(output.String(), "bytes accepted") || strings.Contains(output.String(), "test-secret") {
		t.Fatal("source receipt claimed acceptance or exposed secret")
	}
	entries, err := os.ReadDir(root)
	if err != nil || len(entries) != 1 {
		t.Fatal("source copy or sidecar created", entries, err)
	}
}

func TestImportUploadConflictingDescriptorsAndChangedFiles(t *testing.T) {
	t.Parallel()
	filename := filepath.Join(t.TempDir(), "x.jsonl")
	writeImportTestFile(t, filename, "original")
	files, err := prepareImportFiles(t.Context(), filename, "native", "events")
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"remote-conflict", "local-change", "bad-ack", "server-conflict"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			source := filepath.Join(t.TempDir(), "x.jsonl")
			writeImportTestFile(t, source, "original")
			local := files[0]
			local.filename = source
			if mode == "local-change" {
				writeImportTestFile(t, source, "changed")
			}
			host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.Method == "GET" {
					page := importBlockPage{Blocks: []importBlock{}}
					if mode == "remote-conflict" {
						block := local.blocks[0]
						block.DecodedSHA256 = strings.Repeat("0", 64)
						page.Blocks = append(page.Blocks, block)
					}
					json.NewEncoder(w).Encode(page)
					return
				}
				if mode == "remote-conflict" || mode == "local-change" {
					t.Error("uploaded conflicting source")
				}
				if mode == "server-conflict" {
					w.WriteHeader(409)
					io.WriteString(w, `{"detail":"descriptor conflict"}`)
					return
				}
				block := local.blocks[0]
				block.EncodedBytes++
				json.NewEncoder(w).Encode(map[string]any{"block": block})
			}))
			defer host.Close()
			client := importClient{origin: host.URL, apiKey: "key", client: host.Client()}
			err := client.upload(t.Context(), io.Discard, map[string]string{"id": "p", "import_id": "j"}, local, importFileProgress{ID: "f"})
			expected := map[string]string{"remote-conflict": "conflicts", "local-change": "changed after preflight", "bad-ack": "acknowledgement differs", "server-conflict": "409"}[mode]
			if err == nil || !strings.Contains(err.Error(), expected) {
				t.Fatalf("expected %s conflict, got %v", mode, err)
			}
		})
	}
}

func TestImportWaitStagesTimeoutAndCancellation(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	requests := 0
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		requests++
		if r.Method != "GET" {
			t.Error("wait mutated job")
		}
		json.NewEncoder(w).Encode(importJob{ID: "j", Project: "p", State: "completed", Processing: importProcessingProgress{Complete: true}, Delivery: &importDelivery{Ready: true, Enabled: true}})
	}))
	defer host.Close()
	client := importClient{origin: host.URL, apiKey: "key", client: host.Client()}
	params := map[string]string{"id": "p", "import_id": "j"}
	queued := importJob{ID: "j", Project: "p", State: "queued", Source: importSourceProgress{Complete: true}}
	if err := client.wait(t.Context(), params, &queued, "uploaded", time.Second); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	err := client.wait(t.Context(), params, &queued, "delivered", 20*time.Millisecond)
	if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "not cancelled") || time.Since(start) > time.Second {
		t.Fatal("wait timeout", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err = client.wait(ctx, params, &queued, "delivered", time.Minute); !errors.Is(err, context.Canceled) {
		t.Fatal("context cancellation", err)
	}
	if requests != 0 {
		t.Fatal("short wait made network requests")
	}
	if err = client.wait(t.Context(), params, &queued, "delivered", 2*time.Second); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if requests != 1 {
		t.Fatal("delivery status not refreshed")
	}
}

func TestImportManifestResumeChecksCodecAndContents(t *testing.T) {
	t.Parallel()
	file := filepath.Join(t.TempDir(), "x.jsonl")
	writeImportTestFile(t, file, "{}\n")
	files, err := prepareImportFiles(t.Context(), file, "native", "events")
	if err != nil {
		t.Fatal(err)
	}
	manifest := manifestForImportFiles("native", files)
	digest, _ := importManifestDigest(manifest)
	job := importJob{ID: "j", Project: "p", State: "processing", Manifest: manifest, ManifestSHA256: digest, Files: []importFileProgress{{importFileSpec: files[0].importFileSpec, ID: "f"}}}
	if err = validateImportJob(job, "p", manifest); err != nil {
		t.Fatal(err)
	}
	job.Manifest.Codec = "future-codec"
	if err = validateImportJob(job, "p", manifest); err == nil || !strings.Contains(err.Error(), "matching CLI") {
		t.Fatal("unsupported resume codec", err)
	}
	job.Manifest = manifest
	job.ManifestSHA256 = "invalid"
	if err = validateImportJob(job, "p", manifest); err == nil {
		t.Fatal("changed manifest accepted")
	}
}

func TestImportCommandsExposeNewStagesAndRemoveNoWait(t *testing.T) {
	t.Parallel()
	var output bytes.Buffer
	app := newApp()
	app.Writer = &output
	app.ErrWriter = io.Discard
	if err := app.Run(t.Context(), []string{"porcupine", "import", "--help"}); err != nil {
		t.Fatal(err)
	}
	help := output.String()
	for _, word := range []string{"status", "wait", "cancel", "authorize", "--execution-ttl", "--wait", "delivered"} {
		if !strings.Contains(help, word) {
			t.Fatal("missing import help", word)
		}
	}
	if strings.Contains(help, "--no-wait") {
		t.Fatal("legacy acceptance switch retained")
	}
	app = newApp()
	app.Writer = io.Discard
	app.ErrWriter = io.Discard
	if err := app.Run(t.Context(), []string{"porcupine", "import", "--project", "p", "--format", "native", "--no-wait", "file"}); err == nil {
		t.Fatal("legacy switch accepted")
	}
}

func TestImportControlCommandParsing(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"status", "wait", "cancel", "authorize"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			command := importCommand()
			called := false
			for _, subcommand := range command.Commands {
				if subcommand.Name == name {
					subcommand.Action = func(ctx context.Context, c *cli.Command) error {
						called = true
						if c.String("project") != "p" || c.NArg() != 1 || c.Args().First() != "j" {
							t.Fatal("wrong control arguments")
						}
						if c.Name == "authorize" && c.Duration("execution-ttl") != time.Hour {
							t.Fatal("wrong authority TTL")
						}
						return nil
					}
				}
			}
			app := &cli.Command{Name: "porcupine", Commands: []*cli.Command{command}, Writer: io.Discard, ErrWriter: io.Discard}
			args := []string{"porcupine", "import", name, "j", "--project", "p"}
			if name == "authorize" {
				args = append(args, "--execution-ttl", "1h")
			}
			if err := app.Run(t.Context(), args); err != nil {
				t.Fatal(err)
			}
			if !called {
				t.Fatal("control command was not dispatched")
			}
		})
	}
}

func TestImportCommandProcess(t *testing.T) {
	t.Parallel()
	if os.Getenv("PORCUPINE_IMPORT_TEST_CHILD") != "1" {
		t.Skip("subprocess helper")
	}
	separator := 0
	for n, arg := range os.Args {
		if arg == "--" {
			separator = n + 1
			break
		}
	}
	if separator == 0 {
		t.Fatal("missing child arguments")
	}
	if err := newApp().Run(t.Context(), append([]string{"porcupine"}, os.Args[separator:]...)); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	os.Exit(0)
}
func invokeImportProcess(t *testing.T, origin string, args ...string) (string, string, error) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), os.Args[0], append([]string{"-test.run=^TestImportCommandProcess$", "--"}, args...)...)
	for _, entry := range os.Environ() {
		if !strings.HasPrefix(entry, "PORCUPINE_API_KEY=") && !strings.HasPrefix(entry, "PORCUPINE_URL=") && !strings.HasPrefix(entry, "PORCUPINE_IMPORT_TEST_CHILD=") {
			cmd.Env = append(cmd.Env, entry)
		}
	}
	cmd.Env = append(cmd.Env, "PORCUPINE_IMPORT_TEST_CHILD=1", "PORCUPINE_API_KEY=private-import-key")
	if origin != "" {
		cmd.Env = append(cmd.Env, "PORCUPINE_URL="+origin)
	}
	var output, diagnostics bytes.Buffer
	cmd.Stdout = &output
	cmd.Stderr = &diagnostics
	err := cmd.Run()
	return output.String(), diagnostics.String(), err
}

func TestImportCommandUploadSubmitResumeAndControls(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	filename := filepath.Join(root, "events.jsonl.gz")
	decoded := nativeImportLine("one") + nativeImportLine("two")
	writeImportTestGzip(t, filename, []byte(decoded))
	var mu sync.Mutex
	var job importJob
	var sourceBlock importBlock
	var uploaded bool
	putCount := 0
	createCount := 0
	authorizeCount := 0
	deleteCount := 0
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.Header.Get("Authorization") != "Bearer private-import-key" {
			t.Error("missing credential")
		}
		w.Header().Set("Content-Type", "application/json")
		base := "/api/v1/projects/p/imports"
		switch {
		case r.Method == "POST" && r.URL.Path == base:
			createCount++
			var body struct {
				Manifest importManifest `json:"manifest"`
				Key      string         `json:"idempotency_key"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error(err)
			}
			digest, err := importManifestDigest(body.Manifest)
			if err != nil {
				t.Error(err)
			}
			if body.Key != "cli-v1-"+digest {
				t.Error("unstable idempotency key")
			}
			if job.ID == "" {
				job = importJob{ID: "j", Project: "p", State: "uploading", Manifest: body.Manifest, ManifestSHA256: strings.Repeat("a", 64), Files: []importFileProgress{{importFileSpec: body.Manifest.Files[0], ID: "f"}}, Source: importSourceProgress{TotalEncodedBytes: body.Manifest.Files[0].EncodedBytes}}
			}
			w.WriteHeader(201)
		case r.Method == "GET" && r.URL.Path == base+"/j":
		case r.Method == "GET" && r.URL.Path == base+"/j/files/f/blocks":
			blocks := []importBlock{}
			if uploaded {
				blocks = append(blocks, sourceBlock)
			}
			json.NewEncoder(w).Encode(importBlockPage{Blocks: blocks})
			return
		case r.Method == "PUT" && r.URL.Path == base+"/j/files/f/blocks/0":
			putCount++
			raw, _ := io.ReadAll(r.Body)
			reader, err := gzip.NewReader(bytes.NewReader(raw))
			if err != nil {
				t.Error(err)
				w.WriteHeader(400)
				return
			}
			data, err := io.ReadAll(reader)
			reader.Close()
			if err != nil || string(data) != decoded {
				t.Error("changed event bytes", err)
			}
			sourceBlock = importBlock{Ordinal: 0, Encoding: "gzip", EncodedBytes: int64(len(raw)), DecodedBytes: int64(len(data)), EncodedSHA256: importSHA256(raw), DecodedSHA256: importSHA256(data)}
			uploaded = true
			job.Source.UploadedBlocks = 1
			job.Source.UploadedEncodedBytes = int64(len(raw))
			job.Source.Complete = true
			json.NewEncoder(w).Encode(map[string]any{"block": sourceBlock})
			return
		case r.Method == "POST" && r.URL.Path == base+"/j/submit":
			if !uploaded {
				t.Error("submitted before upload")
			}
			job.State = "queued"
			job.SubmittedAt = time.Now().UTC().Format(time.RFC3339Nano)
			w.WriteHeader(202)
		case r.Method == "POST" && r.URL.Path == base+"/j/authorize":
			authorizeCount++
			var body map[string]int64
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error(err)
			}
			if body["execution_ttl_seconds"] != 3600 {
				t.Error("wrong execution TTL")
			}
		case r.Method == "DELETE" && r.URL.Path == base+"/j":
			deleteCount++
			job.State = "cancelled"
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(404)
			return
		}
		json.NewEncoder(w).Encode(job)
	}))
	defer host.Close()
	args := []string{"import", "--project", "p", "--format", "native", "--wait", "uploaded", filename}
	output, diagnostics, err := invokeImportProcess(t, host.URL, args...)
	if err != nil {
		t.Fatal(err, diagnostics)
	}
	if !strings.Contains(output, `"accepted":0`) || !strings.Contains(diagnostics, "accepted=0; delivered=false") {
		t.Fatal("upload masqueraded as acceptance", output, diagnostics)
	}
	if strings.Contains(output+diagnostics, "private-import-key") || strings.Contains(output+diagnostics, "9007199254740993") {
		t.Fatal("source or credential leaked")
	}
	args = []string{"import", "--project", "p", "--format", "native", "--resume", "j", "--wait", "uploaded", filename}
	if _, diagnostics, err = invokeImportProcess(t, host.URL, args...); err != nil {
		t.Fatal(err, diagnostics)
	}
	for _, args := range [][]string{{"import", "status", "j", "--project", "p"}, {"import", "authorize", "j", "--project", "p", "--execution-ttl", "1h"}} {
		if _, diagnostics, err = invokeImportProcess(t, host.URL, args...); err != nil {
			t.Fatal(err, diagnostics)
		}
	}
	if _, diagnostics, err = invokeImportProcess(t, host.URL, "import", "wait", "j", "--project", "p", "--timeout", "20ms"); err == nil || !strings.Contains(diagnostics, "not cancelled") {
		t.Fatal("wait timeout", err, diagnostics)
	}
	mu.Lock()
	if deleteCount != 0 {
		t.Error("wait cancelled the import")
	}
	job.State = "completed"
	job.Processing = importProcessingProgress{Rows: 2, Complete: true}
	job.Counts = importCounts{Rows: 2, Accepted: 2}
	job.Delivery = &importDelivery{Enabled: true, Ready: true}
	mu.Unlock()
	if _, diagnostics, err = invokeImportProcess(t, host.URL, "import", "wait", "j", "--project", "p"); err != nil || !strings.Contains(diagnostics, "delivered=true") {
		t.Fatal("wait delivery", err, diagnostics)
	}
	if _, diagnostics, err = invokeImportProcess(t, host.URL, "import", "cancel", "j", "--project", "p"); err != nil {
		t.Fatal("explicit cancellation", err, diagnostics)
	}
	mu.Lock()
	defer mu.Unlock()
	if putCount != 1 || createCount != 1 || authorizeCount != 1 || deleteCount != 1 {
		t.Fatal("repeated mutation or resume upload", putCount, createCount, authorizeCount, deleteCount)
	}
}
func TestImportCommandRequiresExplicitURLForAPIKey(t *testing.T) {
	t.Parallel()
	_, diagnostics, err := invokeImportProcess(t, "", "import", "status", "j", "--project", "p")
	if err == nil || !strings.Contains(diagnostics, "pass --url or set PORCUPINE_URL") {
		t.Fatal("API key destination not required", err, diagnostics)
	}
}

func TestImportTruncatedGzipFailsBeforeRegistration(t *testing.T) {
	t.Parallel()
	filename := filepath.Join(t.TempDir(), "truncated.jsonl.gz")
	writeImportTestGzip(t, filename, []byte(nativeImportLine("one")))
	raw, err := os.ReadFile(filename)
	if err != nil {
		t.Fatal(err)
	}
	for _, cut := range []int{1, 4, 8, len(raw) / 2} {
		t.Run(strconv.Itoa(cut), func(t *testing.T) {
			t.Parallel()
			source := filepath.Join(t.TempDir(), "truncated.jsonl.gz")
			if err := os.WriteFile(source, raw[:len(raw)-cut], 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := prepareImportFiles(t.Context(), source, "native", "events"); err == nil {
				t.Fatal("truncated gzip trailer or deflate stream accepted")
			}
		})
	}
}
func TestImportDescriptorPagination(t *testing.T) {
	t.Parallel()
	local := importLocalFile{}
	block, _, err := encodeImportBlock(0, []byte("x"))
	if err != nil {
		t.Fatal(err)
	}
	for n := int64(0); n < 1001; n++ {
		block.Ordinal = n
		local.blocks = append(local.blocks, block)
	}
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" {
			t.Error("descriptor listing mutated job")
		}
		w.Header().Set("Content-Type", "application/json")
		after, err := strconv.ParseInt(r.URL.Query().Get("after"), 10, 64)
		if err != nil {
			t.Error(err)
		}
		switch after {
		case -1:
			next := int64(999)
			json.NewEncoder(w).Encode(importBlockPage{Blocks: local.blocks[:1000], NextAfter: &next})
		case 999:
			json.NewEncoder(w).Encode(importBlockPage{Blocks: local.blocks[1000:]})
		default:
			t.Error("invalid pagination", after)
			w.WriteHeader(400)
		}
	}))
	defer host.Close()
	client := importClient{origin: host.URL, apiKey: "key", client: host.Client()}
	blocks, err := client.uploadedBlocks(t.Context(), map[string]string{"id": "p", "import_id": "j", "file_id": "f"}, local)
	if err != nil || len(blocks) != 1001 {
		t.Fatal("descriptor page lost registered blocks", len(blocks), err)
	}
}

func TestImportWaitTimeoutIncludesInitialStatus(t *testing.T) {
	t.Parallel()
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" {
			t.Error("wait cancelled job")
		}
		<-r.Context().Done()
	}))
	defer host.Close()
	start := time.Now()
	_, diagnostics, err := invokeImportProcess(t, host.URL, "import", "wait", "j", "--project", "p", "--timeout", "20ms")
	if err == nil || !strings.Contains(diagnostics, "not cancelled") || time.Since(start) > time.Second {
		t.Fatal("initial status escaped wait deadline", err, diagnostics)
	}
}

func TestImportReplacementKeySurvivesLostCreateResponse(t *testing.T) {
	t.Parallel()
	filename := filepath.Join(t.TempDir(), "empty.jsonl")
	writeImportTestFile(t, filename, "")
	var mu sync.Mutex
	jobs := map[string]importJob{}
	var dropped bool
	replacementCreates := 0
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		base := "/api/v1/projects/p/imports"
		switch {
		case r.Method == "POST" && r.URL.Path == base:
			var body struct {
				Manifest importManifest `json:"manifest"`
				Key      string         `json:"idempotency_key"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error(err)
			}
			job, ok := jobs[body.Key]
			if !ok {
				job = importJob{ID: "original", Project: "p", State: "cancelled", Manifest: body.Manifest, ManifestSHA256: strings.Repeat("a", 64), Files: []importFileProgress{{importFileSpec: body.Manifest.Files[0], ID: "f"}}, Source: importSourceProgress{Complete: true}}
				if body.Key == "replacement-2026" {
					job.ID = "replacement"
					job.State = "uploading"
				}
				jobs[body.Key] = job
			}
			if body.Key == "replacement-2026" {
				replacementCreates++
				if !dropped {
					dropped = true
					connection, _, err := w.(http.Hijacker).Hijack()
					if err != nil {
						t.Error(err)
						return
					}
					connection.Close()
					return
				}
			}
			w.WriteHeader(201)
			json.NewEncoder(w).Encode(job)
		case r.Method == "GET" && r.URL.Path == base+"/replacement/files/f/blocks":
			json.NewEncoder(w).Encode(importBlockPage{Blocks: []importBlock{}})
		case r.Method == "POST" && r.URL.Path == base+"/replacement/submit":
			job := jobs["replacement-2026"]
			job.State = "queued"
			jobs["replacement-2026"] = job
			w.WriteHeader(202)
			json.NewEncoder(w).Encode(job)
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer host.Close()
	baseArgs := []string{"import", "--project", "p", "--format", "native", "--wait", "uploaded"}
	_, diagnostics, err := invokeImportProcess(t, host.URL, append(append([]string{}, baseArgs...), filename)...)
	if err == nil || !strings.Contains(diagnostics, "different --idempotency-key") {
		t.Fatal("terminal import has no actionable restart", err, diagnostics)
	}
	args := append(append([]string{}, baseArgs...), "--idempotency-key", "replacement-2026", filename)
	for range 2 {
		output, diagnostics, err := invokeImportProcess(t, host.URL, args...)
		if err != nil || !strings.Contains(output, `"id":"replacement"`) {
			t.Fatal("replacement import failed", err, diagnostics, output)
		}
		if strings.Contains(output+diagnostics, "replacement-2026") {
			t.Fatal("idempotency key was logged")
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if len(jobs) != 2 || replacementCreates != 3 || !dropped {
		t.Fatal("replacement retries created extra jobs", len(jobs), replacementCreates, dropped)
	}
}

func TestImportIdempotencyKeyValidation(t *testing.T) {
	t.Parallel()
	for _, key := range []string{"", " ", strings.Repeat("x", 201), strings.Repeat("é", 101)} {
		t.Run(strconv.Itoa(len(key)), func(t *testing.T) {
			t.Parallel()
			_, diagnostics, err := invokeImportProcess(t, "http://127.0.0.1:1", "import", "--project", "p", "--format", "native", "--idempotency-key", key, "nonexistent.jsonl")
			if err == nil || !strings.Contains(diagnostics, "1 to 200 bytes") {
				t.Fatal("invalid idempotency key accepted", err, diagnostics)
			}
			if key != "" && strings.TrimSpace(key) != "" && strings.Contains(diagnostics, key) {
				t.Fatal("invalid key was logged")
			}
		})
	}
	_, diagnostics, err := invokeImportProcess(t, "http://127.0.0.1:1", "import", "--project", "p", "--format", "native", "--resume", "job", "--idempotency-key", "another", "nonexistent.jsonl")
	if err == nil || !strings.Contains(diagnostics, "mutually exclusive") {
		t.Fatal("resume silently ignored custom key", err, diagnostics)
	}
}
