package porcupine

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/importer"
	"github.com/olup/porcupine/internal/importsource"
)

func seedImportPrefetch(t *testing.T) (*importManager, storedImportJob, []importsource.Ref) {
	t.Helper()
	ctx := t.Context()
	m, actor, _ := importMetadataFixture(t, false)
	policy := importer.HostedBatchPolicy()
	m.batchPolicyOverride = &policy
	var blocks []importer.SourceBlock
	var encoded [][]byte
	file := importer.SourceFile{Path: "events.jsonl", Kind: "events"}
	for i := range 4 {
		size := importer.SourceBlockBytes
		if i == 3 {
			size = 13
		}
		raw := bytes.Repeat([]byte{byte('a' + i)}, int(size))
		var zipped bytes.Buffer
		gz, err := gzip.NewWriterLevel(&zipped, gzip.BestSpeed)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := gz.Write(raw); err != nil {
			t.Fatal(err)
		}
		if err := gz.Close(); err != nil {
			t.Fatal(err)
		}
		blocks = append(blocks, importer.SourceBlock{Ordinal: int64(i), Encoding: "gzip", EncodedBytes: int64(zipped.Len()), DecodedBytes: size, EncodedSHA256: importTestSHA(zipped.Bytes()), DecodedSHA256: importTestSHA(raw)})
		encoded = append(encoded, zipped.Bytes())
		file.EncodedBytes += int64(zipped.Len())
		file.DecodedBytes += size
	}
	var err error
	file.BlocksSHA256, err = importer.SourceBlocksSHA256(blocks)
	if err != nil {
		t.Fatal(err)
	}
	file.BlockCount = int64(len(blocks))
	manifest := importer.SourceManifest{FramingVersion: importer.SourceFramingVersion, Codec: importer.SourceCodec, Format: "native", Files: []importer.SourceFile{file}}
	job, err := m.createJob(ctx, "p", actor, importCreateRequest{Manifest: manifest, IdempotencyKey: "prefetch"})
	if err != nil {
		t.Fatal(err)
	}
	var refs []importsource.Ref
	for i, block := range blocks {
		intent, err := m.beginBlockWrite(ctx, "p", job.ID, job.Files[0].ID, actor, block)
		if err != nil {
			t.Fatal(err)
		}
		ref, err := m.sourceStore.PutImmutable(ctx, importsource.Write{Scope: intent.Scope, IntentID: intent.IntentID, FileID: intent.FileID, Ordinal: block.Ordinal, SHA256: block.EncodedSHA256, Bytes: block.EncodedBytes}, bytes.NewReader(encoded[i]))
		if err != nil {
			t.Fatal(err)
		}
		if err := m.registerBlock(ctx, intent, ref, actor); err != nil {
			t.Fatal(err)
		}
		refs = append(refs, ref)
	}
	if err := m.submitJob(ctx, "p", job.ID, actor); err != nil {
		t.Fatal(err)
	}
	stored, err := m.loadJob(ctx, "p", job.ID)
	if err != nil {
		t.Fatal(err)
	}
	stored.Progress.DecodedOffset = importer.SourceBlockBytes - 3
	return m, stored, refs
}

type prefetchTestStore struct {
	importsource.Store
	gates   map[string]chan struct{}
	entered chan string
	active  atomic.Int64
	corrupt string
}

func (s *prefetchTestStore) Open(ctx context.Context, scope importsource.Scope, ref importsource.Ref) (io.ReadCloser, error) {
	s.active.Add(1)
	defer s.active.Add(-1)
	select {
	case s.entered <- ref.Key:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if gate := s.gates[ref.Key]; gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if ref.Key == s.corrupt {
		return io.NopCloser(bytes.NewReader([]byte("invalid gzip content"))), nil
	}
	return s.Store.Open(ctx, scope, ref)
}

func gatePrefetch(t *testing.T, m *importManager, refs []importsource.Ref) *prefetchTestStore {
	t.Helper()
	store := &prefetchTestStore{Store: m.sourceStore, gates: map[string]chan struct{}{}, entered: make(chan string, len(refs))}
	for _, ref := range refs[:importSourcePrefetchBlocks] {
		store.gates[ref.Key] = make(chan struct{})
	}
	m.sourceStore = store
	return store
}

func waitPrefetchPage(ctx context.Context, s *prefetchTestStore, refs []importsource.Ref) error {
	seen := map[string]bool{}
	for range importSourcePrefetchBlocks {
		select {
		case key := <-s.entered:
			seen[key] = true
		case <-ctx.Done():
			return fmt.Errorf("source page was not fetched concurrently: %w", ctx.Err())
		}
	}
	for _, ref := range refs[:importSourcePrefetchBlocks] {
		if !seen[ref.Key] {
			return fmt.Errorf("missing first page object %s", ref.Key)
		}
	}
	return nil
}

func TestImportRangeV2PrefetchInOrderAcrossPages(t *testing.T) {
	t.Parallel()
	m, job, refs := seedImportPrefetch(t)
	s := gatePrefetch(t, m, refs)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	reader, err := m.openImportRange(ctx, job)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	type readResult struct {
		data []byte
		err  error
	}
	done := make(chan readResult, 1)
	go func() {
		got, err := io.ReadAll(reader)
		done <- readResult{got, err}
	}()
	if err := waitPrefetchPage(ctx, s, refs); err != nil {
		cancel()
		<-done
		t.Fatal(err)
	}
	close(s.gates[refs[2].Key])
	close(s.gates[refs[1].Key])
	close(s.gates[refs[0].Key])
	got := <-done
	want := append([]byte("aaa"), bytes.Repeat([]byte{'b'}, int(importer.SourceBlockBytes))...)
	want = append(want, bytes.Repeat([]byte{'c'}, int(importer.SourceBlockBytes))...)
	want = append(want, bytes.Repeat([]byte{'d'}, 13)...)
	if got.err != nil || !bytes.Equal(got.data, want) {
		t.Fatalf("resumed prefetched bytes differ: got %d bytes, err %v", len(got.data), got.err)
	}
	if stored, err := m.loadJob(ctx, job.ProjectID, job.ID); err != nil || stored.Progress.DecodedOffset != 0 {
		t.Fatalf("prefetch changed durable cursor: %d %v", stored.Progress.DecodedOffset, err)
	}
}

func TestImportRangeV2PrefetchCloseDrains(t *testing.T) {
	t.Parallel()
	m, job, refs := seedImportPrefetch(t)
	s := gatePrefetch(t, m, refs)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	reader, err := m.openImportRange(ctx, job)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	done := make(chan error, 1)
	go func() {
		p := make([]byte, 3)
		_, err := io.ReadFull(reader, p)
		done <- err
	}()
	if err := waitPrefetchPage(ctx, s, refs); err != nil {
		cancel()
		<-done
		t.Fatal(err)
	}
	close(s.gates[refs[0].Key])
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if n := s.active.Load(); n != 2 {
		t.Fatalf("expected two blocked prefetched objects; got %d", n)
	}
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	if n := s.active.Load(); n != 0 {
		t.Fatalf("Close left %d pending source reads", n)
	}
	if _, err := reader.Read(make([]byte, 1)); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("closed reader: %v", err)
	}
}

func TestImportRangeV2PrefetchCancellationDrains(t *testing.T) {
	t.Parallel()
	m, job, refs := seedImportPrefetch(t)
	s := gatePrefetch(t, m, refs)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	reader, err := m.openImportRange(ctx, job)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	done := make(chan error, 1)
	go func() {
		_, err := reader.Read(make([]byte, 1))
		done <- err
	}()
	pageErr := waitPrefetchPage(ctx, s, refs)
	cancel()
	readErr := <-done
	if pageErr != nil {
		t.Fatal(pageErr)
	}
	if !errors.Is(readErr, context.Canceled) {
		t.Fatalf("blocked source read did not cancel: %v", readErr)
	}
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	if n := s.active.Load(); n != 0 {
		t.Fatalf("cancellation left %d pending source reads", n)
	}
}

func TestImportRangeV2PrefetchRejectsCorruptBlock(t *testing.T) {
	t.Parallel()
	m, job, refs := seedImportPrefetch(t)
	s := &prefetchTestStore{Store: m.sourceStore, entered: make(chan string, len(refs)), corrupt: refs[1].Key}
	m.sourceStore = s
	reader, err := m.openImportRange(t.Context(), job)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	got, err := io.ReadAll(reader)
	if !errors.Is(err, importer.ErrSourceIntegrity) || string(got) != "aaa" {
		t.Fatalf("corrupt block exposed or error lost: got %d bytes, err %v", len(got), err)
	}
}
