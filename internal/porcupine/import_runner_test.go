package porcupine

import (
	"bytes"
	"context"
	"errors"
	"io"
	"path/filepath"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/importer"
	"github.com/olup/porcupine/internal/importsource"
)

func stopImportTestWorker(t *testing.T, s *Service) {
	t.Helper()
	if s.imports.stop != nil {
		s.imports.stop()
		<-s.imports.done
		s.imports.stop = nil
	}
}
func importTestStored(t *testing.T, s *Service, project string, job ImportJob) storedImportJob {
	t.Helper()
	stored, err := s.imports.loadJob(t.Context(), project, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	return stored
}

func TestDetachedImportResumesSubmittedSourceAfterRestart(t *testing.T) {
	t.Parallel()
	config := Config{DBPath: filepath.Join(t.TempDir(), "journal.db"), BootstrapToken: adminToken}
	s, err := Open(config)
	if err != nil {
		t.Fatal(err)
	}
	stopImportTestWorker(t, s)
	project, _ := project(t, s)
	_, token := key(t, s, []string{"imports:write", "events:write"}, []string{project})
	data := importTestRow("detached-restart")
	manifest, block := importTestSource(t, "posthog", "events.jsonl", "events", data)
	job := importTestCreate(t, s, project, token, "restart", manifest)
	importTestPut(t, s, project, job, job.Files[0], token, block, data, 200)
	job = importTestSubmit(t, s, project, token, job)
	before := importTestStored(t, s, project, job)
	if before.Progress.DecodedOffset != 0 {
		t.Fatal("submission accepted events")
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(config)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	deadline := time.NewTimer(10 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		current := importTestStored(t, reopened, project, job)
		if current.State == "completed" {
			if current.Files[0].Counts.Accepted != 1 || current.Files[0].Progress.DecodedOffset != int64(len(data)) || current.Files[0].Progress.Generation != 1 {
				t.Fatalf("unexpected resumed checkpoint: %+v", current.Files[0])
			}
			if current.Policy != before.Policy {
				t.Fatal("restart changed frozen batching policy")
			}
			return
		}
		select {
		case <-deadline.C:
			t.Fatalf("detached job never completed: %+v", current)
		case <-tick.C:
		}
	}
}

func TestImportQueueFullRollsBackCursorAndRetries(t *testing.T) {
	t.Parallel()
	s := service(t, 1)
	stopImportTestWorker(t, s)
	project, ingest := project(t, s)
	_, token := key(t, s, []string{"imports:write", "events:write"}, []string{project})
	request(t, s, "POST", "/capture/", "", captureBody(ingest, "live-queue-occupant"), 200)
	data := importTestRow("queued-import")
	manifest, block := importTestSource(t, "posthog", "events.jsonl", "events", data)
	job := importTestCreate(t, s, project, token, "queue-full", manifest)
	importTestPut(t, s, project, job, job.Files[0], token, block, data, 200)
	importTestSubmit(t, s, project, token, job)
	if _, err := s.imports.runImportQuantum(t.Context(), project); err == nil {
		t.Fatal("full journal accepted import")
	}
	pending := importTestStored(t, s, project, job)
	if pending.Progress.DecodedOffset != 0 || pending.Files[0].Counts.Rows != 0 {
		t.Fatalf("queue-full advanced checkpoint: %+v", pending)
	}
	if _, err := s.db.Exec(`UPDATE import_uploads SET retry_at_ms=0 WHERE id=$1`, job.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec(`UPDATE events SET delivered=1 WHERE project_id=$1`, project); err != nil {
		t.Fatal(err)
	}
	if _, err := s.imports.runImportQuantum(t.Context(), project); err != nil {
		t.Fatal(err)
	}
	completed := importTestStored(t, s, project, job)
	if completed.State != "completed" || completed.Files[0].Counts.Accepted != 1 {
		t.Fatalf("retry failed: %+v", completed)
	}
}

type interceptImportSource struct {
	importsource.Store
	open func()
}

func (s interceptImportSource) Open(ctx context.Context, scope importsource.Scope, ref importsource.Ref) (io.ReadCloser, error) {
	if s.open != nil {
		s.open()
	}
	return s.Store.Open(ctx, scope, ref)
}

func TestImportAuthorityRecheckedAfterSourceRead(t *testing.T) {
	t.Parallel()
	s := service(t, 10)
	stopImportTestWorker(t, s)
	project, _ := project(t, s)
	keyID, token := key(t, s, []string{"imports:write", "events:write"}, []string{project})
	data := importTestRow("revoked-after-read")
	manifest, block := importTestSource(t, "posthog", "events.jsonl", "events", data)
	job := importTestCreate(t, s, project, token, "revoked", manifest)
	importTestPut(t, s, project, job, job.Files[0], token, block, data, 200)
	importTestSubmit(t, s, project, token, job)
	s.imports.sourceStore = interceptImportSource{Store: s.imports.sourceStore, open: func() {
		if _, err := s.control.Exec(`UPDATE access_keys SET revoked_at=$1 WHERE id=$2`, now(), keyID); err != nil {
			t.Fatal(err)
		}
	}}
	if _, err := s.imports.runImportQuantum(t.Context(), project); err == nil {
		t.Fatal("revoked authority accepted import")
	}
	paused := importTestStored(t, s, project, job)
	if paused.State != "paused" || paused.WaitReason != "authorization" || paused.Progress.DecodedOffset != 0 || paused.Files[0].Counts.Accepted != 0 {
		t.Fatalf("revocation state: %+v", paused)
	}
}

func TestImportCancellationFencesNextBatchAndOtherProjectContinues(t *testing.T) {
	t.Parallel()
	s := service(t, 10)
	stopImportTestWorker(t, s)
	a, _ := project(t, s)
	b, _ := project(t, s)
	_, token := key(t, s, []string{"imports:write", "events:write"}, []string{a, b})
	data := append(importTestRow("first"), importTestRow("second")...)
	create := func(project string) ImportJob {
		manifest, block := importTestSource(t, "posthog", "events.jsonl", "events", data)
		job := importTestCreate(t, s, project, token, "two-projects", manifest)
		importTestPut(t, s, project, job, job.Files[0], token, block, data, 200)
		importTestSubmit(t, s, project, token, job)
		if _, err := s.db.Exec(`UPDATE import_uploads SET policy_json=json_set(policy_json,'$.MaxRows',1) WHERE id=$1`, job.ID); err != nil {
			t.Fatal(err)
		}
		return job
	}
	ja, jb := create(a), create(b)
	if _, err := s.imports.runImportQuantum(t.Context(), a); err != nil {
		t.Fatal(err)
	}
	actor, err := s.authenticate(t.Context(), token)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.imports.cancelJob(t.Context(), a, ja.ID, actor); err != nil {
		t.Fatal(err)
	}
	if more, err := s.imports.runImportQuantum(t.Context(), a); err != nil || more {
		t.Fatal("cancelled job still runnable", more, err)
	}
	for range 2 {
		if _, err = s.imports.runImportQuantum(t.Context(), b); err != nil {
			t.Fatal(err)
		}
	}
	ca, cb := importTestStored(t, s, a, ja), importTestStored(t, s, b, jb)
	if ca.State != "cancelled" || ca.Files[0].Counts.Accepted != 1 || cb.State != "completed" || cb.Files[0].Counts.Accepted != 2 {
		t.Fatalf("project isolation: A=%+v B=%+v", ca, cb)
	}
}

func TestImportRangeResumesInsideVerifiedBlock(t *testing.T) {
	t.Parallel()
	s := service(t, 10)
	project, _ := project(t, s)
	_, token := key(t, s, []string{"imports:write", "events:write"}, []string{project})
	data := bytes.Repeat([]byte("abcd"), int(importer.SourceBlockBytes/4)+16)
	manifest, blocks := importTestManifest(t, "posthog", map[string][]byte{"events.jsonl": data})
	job := importTestCreate(t, s, project, token, "range", manifest)
	for _, block := range blocks["events.jsonl"] {
		start := block.Ordinal * importer.SourceBlockBytes
		importTestPut(t, s, project, job, job.Files[0], token, block, data[start:start+block.EncodedBytes], 200)
	}
	importTestSubmit(t, s, project, token, job)
	stored := importTestStored(t, s, project, job)
	stored.Progress.DecodedOffset = importer.SourceBlockBytes - 3
	reader, err := s.imports.openImportRange(t.Context(), stored)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	got, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data[stored.Progress.DecodedOffset:]) {
		t.Fatalf("resumed range differs: got %d bytes", len(got))
	}
	if after := importTestStored(t, s, project, job); after.Progress.DecodedOffset != 0 {
		t.Fatal("source reads mutated accepted cursor")
	}
}

func TestImportSourceConfigurationCannotAbandonRetainedNamespace(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	config := Config{DBPath: filepath.Join(root, "journal.db"), BootstrapToken: adminToken}
	s, err := Open(config)
	if err != nil {
		t.Fatal(err)
	}
	stopImportTestWorker(t, s)
	project, _ := project(t, s)
	_, token := key(t, s, []string{"imports:write", "events:write"}, []string{project})
	data := importTestRow("retained-source")
	manifest, block := importTestSource(t, "posthog", "events.jsonl", "events", data)
	job := importTestCreate(t, s, project, token, "retained", manifest)
	importTestPut(t, s, project, job, job.Files[0], token, block, data, 200)
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	config.ImportSource = &ImportSourceConfig{Store: "local", Directory: filepath.Join(root, "different-sources")}
	replacement, err := Open(config)
	if replacement != nil {
		replacement.Close()
	}
	if !errors.Is(err, errImportSourceStoreChanged) {
		t.Fatalf("retained sources were silently abandoned: %v", err)
	}
}
