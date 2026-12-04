package porcupine

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	lakeapi "github.com/olup/porcupine/internal/lake"
)

func TestDuckLakeStoppedVolumeRestore(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	live, backup := filepath.Join(root, "live"), filepath.Join(root, "backup")
	config := Config{DBPath: filepath.Join(live, "queue.db"), BootstrapToken: adminToken,
		DuckLake: &lakeapi.DuckLakeConfig{Directory: filepath.Join(live, "lake"), MemoryLimitMB: 128, Threads: 1}}
	s, err := Open(config)
	if err != nil {
		t.Fatal(err)
	}
	// Preserve an accepted, undelivered event in the stopped checkpoint.
	s.deliveryCancel()
	<-s.deliveryDone
	a, ingest := project(t, s)
	b, _ := project(t, s)
	_, reader := key(t, s, []string{"events:read"}, []string{a})
	first := `{"type":"track","message_id":"restored-history","name":"page_viewed","actor_id":"visitor"}`
	second := `{"type":"track","message_id":"restored-queue","name":"signup_completed","actor_id":"visitor"}`
	firstID := receiptFrom(t, nativeRequest(t, s, ingest, first, 200), 0)["event_id"]
	duckLakeJourneyDrain(t, s)
	source, err := s.lake.SourceID(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := s.lake.Maintain(context.Background()); err != nil {
		t.Fatal(err)
	}
	secondID := receiptFrom(t, nativeRequest(t, s, ingest, second, 200), 0)["event_id"]
	data := importTestRow("restored-upload")
	manifest, block := importTestSource(t, "posthog", "events.jsonl", "events", data)
	job := importTestCreate(t, s, a, adminToken, "stopped-source", manifest)
	importTestPut(t, s, a, job, job.Files[0], adminToken, block, data, 200)
	uploaded := importTestJob(t, importTestRequest(t, s, "GET", importTestBase(a, job.ID), adminToken, nil, nil, 200))
	if uploaded.Counts.Accepted != 0 || uploaded.Source.UploadedEncodedBytes != int64(len(data)) {
		t.Fatal("uploaded source was accepted before submission", uploaded)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := copyStoppedVolume(backup, live); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(live); err != nil {
		t.Fatal(err)
	}
	if err := copyStoppedVolume(live, backup); err != nil {
		t.Fatal(err)
	}
	s, err = Open(config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	duckLakeJourneyDrain(t, s)
	restoredSource, err := s.lake.SourceID(context.Background())
	if err != nil || restoredSource != source {
		t.Fatalf("archive identity changed: %v", err)
	}
	rows := duckLakeJourneyQuery(t, s, a, reader, "SELECT id,event FROM events ORDER BY id", nil)
	if len(rows) != 2 {
		t.Fatalf("restored history and queue: %v", rows)
	}
	expected := []struct {
		id    any
		event string
	}{{firstID, "page_viewed"}, {secondID, "signup_completed"}}
	for i, want := range expected {
		got := rows[i].(map[string]any)
		if got["id"] != want.id || got["event"] != want.event {
			t.Fatalf("restored event changed: %v", got)
		}
	}
	for i, payload := range []string{first, second} {
		retry := nativeRequest(t, s, ingest, payload, 200)
		if retry["duplicates"] != float64(1) || receiptFrom(t, retry, 0)["event_id"] != expected[i].id {
			t.Fatal("restored retry changed stable ID")
		}
	}
	request(t, s, "POST", "/api/v1/projects/"+b+"/query", reader, `{"sql":"SELECT count(*) FROM events"}`, 403)
	restored := importTestJob(t, importTestRequest(t, s, "GET", importTestBase(a, job.ID), adminToken, nil, nil, 200))
	if restored.State != uploaded.State || restored.Source.UploadedEncodedBytes != uploaded.Source.UploadedEncodedBytes || restored.Counts.Accepted != 0 {
		t.Fatal("stopped copy changed the unsubmitted source", restored)
	}
	importTestSubmit(t, s, a, adminToken, restored)
	finished := importTestWait(t, s, a, adminToken, restored)
	if finished.Counts.Accepted != 1 || finished.Counts.Invalid != 0 {
		t.Fatal("restored source did not resume", finished.Counts)
	}
	duckLakeJourneyDrain(t, s)
	rows = duckLakeJourneyQuery(t, s, a, reader, "SELECT id FROM events", nil)
	if len(rows) != 3 {
		t.Fatal("restored import did not join the existing project history", rows)
	}
	_, otherReader := key(t, s, []string{"events:read"}, []string{b})
	if rows := duckLakeJourneyQuery(t, s, b, otherReader, "SELECT id FROM events", nil); len(rows) != 0 {
		t.Fatal("restored import touched the other project", rows)
	}
}

func copyStoppedVolume(destination, source string) error {
	if err := os.CopyFS(destination, os.DirFS(source)); err != nil {
		return err
	}
	return filepath.WalkDir(source, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		relative, err := filepath.Rel(source, path)
		if err != nil {
			return err
		}
		return os.Chmod(filepath.Join(destination, relative), info.Mode().Perm())
	})
}
