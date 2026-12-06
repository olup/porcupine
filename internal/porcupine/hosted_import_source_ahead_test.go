package porcupine

import (
	"context"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/importer"
	"github.com/olup/porcupine/internal/importsource"
	lakeapi "github.com/olup/porcupine/internal/lake"
)

type gatedSecondImportRead struct {
	importsource.Store
	reads           atomic.Int64
	entered, resume chan struct{}
}

func (g *gatedSecondImportRead) Open(ctx context.Context, scope importsource.Scope, ref importsource.Ref) (io.ReadCloser, error) {
	if g.reads.Add(1) == 2 {
		close(g.entered)
		select {
		case <-g.resume:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return g.Store.Open(ctx, scope, ref)
}

func TestDuckLakeS3SharedPostgresHostedImportSourceAhead(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	a, b := sharedNativeJourneyPair(t, nativeS3Fixture(t))
	project, _ := sharedJourneyProject(t, a.host.URL, defaultTenantID, "source ahead")
	writer := sourceKey(t, a.service, project, "archive", "imports:write", "events:write", "events:read")
	policy := importer.HostedBatchPolicy()
	policy.MaxRows = 2
	a.service.imports.batchPolicyOverride = &policy
	data := append(importTestRow("first"), []byte("invalid\n")...)
	data = append(data, importTestRow("first")...)
	data = append(data, importTestRow("second")...)
	job := stageHostedImport(t, a.service, project, writer, "posthog", "ahead", map[string][]byte{"events.jsonl": data})
	key := lakeapi.ProjectWriteKey{SourceID: a.service.lake.Config.SharedSourceID, ProjectID: project}
	// A publication failure must not allow a prepared successor to accept.
	if _, err := a.service.control.Exec(`CREATE FUNCTION reject_ahead_import() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'source ahead publication interrupted'; END $$;
CREATE TRIGGER reject_ahead_import BEFORE UPDATE ON import_upload_files FOR EACH ROW EXECUTE FUNCTION reject_ahead_import()`); err != nil {
		t.Fatal(err)
	}
	if err := a.service.hosted.flusher.recoverProject(t.Context(), key); err == nil {
		t.Fatal("expected interrupted predecessor publication")
	}
	if _, err := a.service.control.Exec(`DROP TRIGGER reject_ahead_import ON import_upload_files; DROP FUNCTION reject_ahead_import()`); err != nil {
		t.Fatal(err)
	}
	scope, err := a.service.lake.LookupHostedProjectExisting(t.Context(), key)
	if err != nil {
		t.Fatal(err)
	}
	pending, err := a.service.lake.PendingNativeEffects(t.Context(), scope, 0, 2)
	if err != nil || len(pending.Evidence) != 1 || pending.Evidence[0].Import == nil || pending.Evidence[0].Import.Delta.Rows != 2 {
		t.Fatal("native acceptance extended beyond interrupted predecessor", pending, err)
	}
	stored := importTestStored(t, b.service, project, job)
	if stored.Progress.Generation != 0 || stored.Progress.DecodedOffset != 0 {
		t.Fatal("publication failure advanced source prefix", stored.Progress)
	}
	// Replay exactly the accepted predecessor, then continue from its cursor.
	if err := b.service.hosted.flusher.RecoverProject(t.Context(), key); err != nil {
		t.Fatal(err)
	}
	assertHostedImportCounts(t, importTestWait(t, b.service, project, writer, job), importer.ImportCounts{Rows: 4, Accepted: 2, Duplicates: 1, Invalid: 1})
	// A separate job provides a real overlap witness: its second source read is
	// blocked while the first range commits and publishes normally.
	job = stageHostedImport(t, a.service, project, writer, "posthog", "ahead-overlap", map[string][]byte{"events.jsonl": data})
	gate := &gatedSecondImportRead{Store: a.service.imports.sourceStore, entered: make(chan struct{}), resume: make(chan struct{})}
	a.service.imports.sourceStore = gate
	work, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	done := make(chan struct{})
	var runErr error
	go func() {
		defer close(done)
		runErr = a.service.hosted.flusher.recoverProject(work, key)
	}()
	defer func() { cancel(); <-done; a.service.imports.sourceStore = gate.Store }()
	select {
	case <-gate.entered:
	case <-done:
		t.Fatal("look-ahead did not start", runErr)
	case <-work.Done():
		t.Fatal(work.Err())
	}
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		stored = importTestStored(t, b.service, project, job)
		if stored.Progress.Generation == 1 {
			break
		}
		select {
		case <-work.Done():
			t.Fatal("blocked speculative read prevented predecessor publication")
		case <-done:
			t.Fatal("runner exited without publishing predecessor", runErr)
		case <-ticker.C:
		}
	}
	if stored.Progress.Checkpoint.Counts != (importer.ImportCounts{Rows: 2, Duplicates: 1, Invalid: 1}) {
		t.Fatal("predecessor changed before next read", stored.Progress)
	}
	close(gate.resume)
	<-done
	if runErr != nil {
		t.Fatal(runErr)
	}
	if n := gate.reads.Load(); n != 2 {
		t.Fatalf("speculative source was reread instead of consumed: %d reads", n)
	}
	public := importTestJob(t, importTestRequest(t, b.service, "GET", importTestBase(project, job.ID), writer, nil, nil, 200))
	assertHostedImportCounts(t, public, importer.ImportCounts{Rows: 4, Duplicates: 3, Invalid: 1})
}
