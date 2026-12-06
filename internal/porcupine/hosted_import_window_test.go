package porcupine

import (
	"bytes"
	"context"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/importer"
	"github.com/olup/porcupine/internal/importsource"
	lakeapi "github.com/olup/porcupine/internal/lake"
)

type interruptedImportWindowSource struct {
	importsource.Store
	reads   atomic.Int64
	entered chan struct{}
}

func (g *interruptedImportWindowSource) Open(ctx context.Context, scope importsource.Scope, ref importsource.Ref) (io.ReadCloser, error) {
	if g.reads.Add(1) == 4 {
		close(g.entered)
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return g.Store.Open(ctx, scope, ref)
}

func TestDuckLakeS3SharedPostgresHostedImportWindowRecovery(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	a, b := sharedNativeJourneyPair(t, nativeS3Fixture(t))
	project, _ := sharedJourneyProject(t, a.host.URL, defaultTenantID, "window recovery")
	writer := sourceKey(t, a.service, project, "archive", "imports:write", "events:write", "events:read")
	policy := importer.HostedWindowPolicy(importer.MinWindowRows)
	a.service.imports.batchPolicyOverride = &policy
	b.service.imports.batchPolicyOverride = &policy

	// Cross both parser subrange boundaries and the million-row commit boundary.
	// Invalid rows keep the physical event fixture small without skipping receipts.
	row := func(uuid, month string) []byte {
		return []byte(`{"uuid":"` + uuid + `","event":"historical","distinct_id":"customer","timestamp":"2020-` + month + `-01T00:00:00Z","properties":{}}` + "\n")
	}
	invalid := []byte("invalid source row deliberately spanning many verified blocks\n")
	var data bytes.Buffer
	data.Write(row("cross-window-x", "02"))
	for i := 2; i < importer.MinWindowRows; i++ {
		if i == 100_001 {
			data.Write(row("cross-window-x", "01"))
		} else {
			data.Write(invalid)
		}
	}
	data.Write(row("cross-window-y", "02"))
	data.Write(row("cross-window-x", "03"))
	job := stageHostedImport(t, a.service, project, writer, "posthog", "large-window", map[string][]byte{"events.jsonl": data.Bytes()})
	key := lakeapi.ProjectWriteKey{SourceID: a.service.lake.Config.SharedSourceID, ProjectID: project}
	scope, err := a.service.lake.InitializeHostedProject(t.Context(), key)
	if err != nil {
		t.Fatal(err)
	}

	// The fourth source open is in the second verified-block prefetch page.
	// Interrupt after the first page has been handed off to the parser.
	gate := &interruptedImportWindowSource{Store: a.service.imports.sourceStore, entered: make(chan struct{})}
	a.service.imports.sourceStore = gate
	work, cancelWork := context.WithTimeout(t.Context(), 2*time.Minute)
	done := make(chan struct{})
	var importErr error
	go func() {
		defer close(done)
		_, importErr = a.service.imports.runImportQuantum(work, project)
	}()
	defer func() {
		cancelWork()
		<-done
		a.service.imports.sourceStore = gate.Store
	}()
	select {
	case <-gate.entered:
	case <-done:
		t.Fatal("window never reached the second prefetch page", importErr)
	case <-work.Done():
		t.Fatal(work.Err())
	}
	// A live writer can publish while the large window is being prepared.
	hostedCleanupWrite(t, b.service, project, "live-during-window")
	cancelWork()
	<-done
	a.service.imports.sourceStore = gate.Store
	if importErr == nil {
		t.Fatal("interrupted window did not stop")
	}
	stored := importTestStored(t, b.service, project, job)
	if stored.Progress.Generation != 0 || stored.Progress.DecodedOffset != 0 || stored.Progress.Checkpoint.Counts.Rows != 0 {
		t.Fatal("interrupted window advanced durable progress", stored.Progress)
	}

	sequence, _, err := b.service.hosted.flusher.publisher.checkpoint(t.Context(), scope, defaultTenantID)
	if err != nil {
		t.Fatal(err)
	}
	// Interrupt after native acceptance and before publication of the first
	// window. No smaller accepted source prefix may be exposed.
	if _, err := a.service.control.Exec(`CREATE FUNCTION reject_window_progress() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'interrupted window publication'; END $$;
CREATE TRIGGER reject_window_progress BEFORE UPDATE ON import_upload_files FOR EACH ROW EXECUTE FUNCTION reject_window_progress()`); err != nil {
		t.Fatal(err)
	}
	if _, err := a.service.imports.runImportQuantum(t.Context(), project); err == nil {
		t.Fatal("expected interrupted publication")
	}
	if _, err := a.service.control.Exec(`DROP TRIGGER reject_window_progress ON import_upload_files; DROP FUNCTION reject_window_progress()`); err != nil {
		t.Fatal(err)
	}
	pending, err := b.service.lake.PendingNativeEffects(t.Context(), scope, sequence, 2)
	wantFirst := importer.ImportCounts{Rows: importer.MinWindowRows, Accepted: 2, Duplicates: 1, Invalid: importer.MinWindowRows - 3}
	if err != nil || len(pending.Evidence) != 1 || pending.Evidence[0].Import == nil || pending.Evidence[0].Import.Delta != wantFirst {
		t.Fatal("expected one durable complete window", pending.NativeHighWater, err)
	}
	original := pending.Evidence[0]
	if original.Import.Key.PolicyVersion != 3 || len(original.Import.ReceiptPages) < 2 {
		t.Fatal("expected paged v3 proof", original.Import.Key.PolicyVersion, len(original.Import.ReceiptPages))
	}
	if current := importTestStored(t, b.service, project, job); current.Progress.Generation != 0 {
		t.Fatal("failed publication advanced control progress", current.Progress)
	}
	var firstID int64
	var seen int64
	err = b.service.lake.ReadImportReceiptPages(t.Context(), *original.Import, func(rows []lakeapi.ImportRowOutcome) error {
		for _, outcome := range rows {
			seen++
			switch outcome.Position {
			case 1:
				firstID = outcome.EventID
			case 100_001:
				if outcome.Counts.Duplicates != 1 || outcome.EventID != firstID {
					t.Errorf("cross-month duplicate changed first accepted event: %+v", outcome)
				}
			}
		}
		return nil
	})
	if err != nil || firstID <= 0 || seen != importer.MinWindowRows {
		t.Fatal("read original paged receipt", firstID, seen, err)
	}

	if err := b.service.hosted.flusher.RecoverProject(t.Context(), key); err != nil {
		t.Fatal(err)
	}
	recovered, err := b.service.lake.PendingNativeEffects(t.Context(), scope, sequence, 1)
	if err != nil || len(recovered.Evidence) != 1 || recovered.Evidence[0].ProofFingerprint != original.ProofFingerprint {
		t.Fatal("recovery changed the native proof", err)
	}
	want := wantFirst
	want.Rows++
	want.Duplicates++
	assertHostedImportCounts(t, importTestWait(t, b.service, project, writer, job), want)
	pending, err = b.service.lake.PendingNativeEffects(t.Context(), scope, sequence+1, 1)
	if err != nil || len(pending.Evidence) != 1 || pending.Evidence[0].Import == nil || pending.Evidence[0].Import.Delta != (importer.ImportCounts{Rows: 1, Duplicates: 1}) {
		t.Fatal("missing exact second window proof", err)
	}
	err = b.service.lake.ReadImportReceiptPages(t.Context(), *pending.Evidence[0].Import, func(rows []lakeapi.ImportRowOutcome) error {
		if len(rows) != 1 || rows[0].Position != importer.MinWindowRows+1 || rows[0].EventID != firstID {
			t.Errorf("second window lost first event ID: %+v", rows)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
