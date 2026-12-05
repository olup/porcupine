package porcupine

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/acceptance"
	eventapi "github.com/olup/porcupine/internal/event"
	"github.com/olup/porcupine/internal/importer"
	"github.com/olup/porcupine/internal/importsource"
	ingestfmt "github.com/olup/porcupine/internal/ingest"
	lakeapi "github.com/olup/porcupine/internal/lake"
)

// Hold the real immutable source read open, at the boundary where slow object
// storage or parsing formerly prevented a live writer from taking the project.
// The test does not replace acceptance, source verification or analytical IO.
type gatedHostedImportSource struct {
	importsource.Store
	entered chan struct{}
	resume  chan struct{}
	once    sync.Once
}

func (g *gatedHostedImportSource) Open(ctx context.Context, scope importsource.Scope, ref importsource.Ref) (io.ReadCloser, error) {
	g.once.Do(func() { close(g.entered) })
	select {
	case <-g.resume:
		return g.Store.Open(ctx, scope, ref)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func stageHostedImport(t *testing.T, s *Service, project, token, format, idempotency string, files map[string][]byte) ImportJob {
	t.Helper()
	manifest, blocks := importTestManifest(t, format, files)
	job := importTestCreate(t, s, project, token, idempotency, manifest)
	for _, file := range job.Files {
		for _, block := range blocks[file.Path] {
			offset := block.Ordinal * importer.SourceBlockBytes
			data := files[file.Path][offset : offset+block.EncodedBytes]
			for range 2 {
				importTestPut(t, s, project, job, file, token, block, data, 200)
			}
		}
	}
	return importTestSubmit(t, s, project, token, job)
}

func assertHostedImportCounts(t *testing.T, job ImportJob, want importer.ImportCounts) {
	t.Helper()
	if job.State != "completed" || !job.Processing.Complete || !job.Delivery.Ready || job.Counts != want {
		t.Fatalf("hosted import %s: got counts=%+v state=%s processing=%+v delivery=%+v; want %+v", job.Manifest.Format, job.Counts, job.State, job.Processing, job.Delivery, want)
	}
}

func hostedParityLiveInput(t *testing.T, project, source, message, name, actor, properties string) acceptance.BufferedEvent {
	t.Helper()
	at := time.Now().UTC()
	e := eventapi.Event{ProjectID: project, Event: name, DistinctID: actor, Properties: json.RawMessage(properties), Timestamp: at.Format(time.RFC3339Nano), ReceivedAt: at.Format(time.RFC3339Nano)}
	typ := "track"
	if name == "$identify" {
		typ = "identify"
	} else if name == "$pageview" {
		typ = "pageview"
	}
	if err := prepareIngestionMetadata(&e, &ingestfmt.Metadata{Protocol: "native", MessageID: message, EventType: typ}, source); err != nil {
		t.Fatal(err)
	}
	input, err := acceptance.ValidateInput(e)
	if err != nil {
		t.Fatal(err)
	}
	return acceptance.BufferedEvent{Input: input, AdmittedAt: at}
}

func TestDuckLakeS3SharedPostgresHostedImportFormatParity(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	a, b := sharedNativeJourneyPair(t, nativeS3Fixture(t))
	project, _ := sharedJourneyProject(t, a.host.URL, defaultTenantID, "import parity")
	other, _ := sharedJourneyProject(t, b.host.URL, defaultTenantID, "independent import namespace")
	const source = "checkout"
	writer := sourceKey(t, a.service, project, source, "imports:write", "events:write", "events:read")
	otherWriter := sourceKey(t, b.service, other, source, "imports:write", "events:write", "events:read")
	policy := importer.DefaultBatchPolicy()
	policy.MaxRows = 2
	a.service.imports.batchPolicyOverride = &policy
	b.service.imports.batchPolicyOverride = &policy
	get := func(node *sharedJourneyNode, project, token string, job ImportJob) ImportJob {
		return importTestJob(t, importTestRequest(t, node.service, "GET", importTestBase(project, job.ID), token, nil, nil, 200))
	}
	flush := func(ctx context.Context, node *sharedJourneyNode, project string, inputs ...acceptance.BufferedEvent) error {
		return node.service.hosted.flusher.FlushLive(ctx, acceptance.FlushBatch{ID: eventapi.NewID(), ProjectID: project, Events: inputs})
	}
	liveVisit := hostedParityLiveInput(t, project, source, "visit-001", "$pageview", "browser-7", `{}`)
	liveProfile := hostedParityLiveInput(t, project, source, "live-profile", "$identify", "live-user", `{"$set":{"name":"fresh live"}}`)
	native := stageHostedImport(t, a.service, project, writer, "native", "native", map[string][]byte{"events.jsonl": historicalJourney(t, "native")})
	importTestRequest(t, b.service, "GET", importTestBase(project, native.ID), otherWriter, nil, nil, 403)
	if staged := get(b, project, writer, native); staged.Counts != (importer.ImportCounts{}) || !staged.Source.Complete {
		t.Fatal("staging moved acceptance cursor", staged)
	}

	// The second worker must win a real same-project live commit while the
	// importer is still blocked on the source. The finished import must
	// classify the live message as a duplicate, not replace its row.
	gate := &gatedHostedImportSource{Store: a.service.imports.sourceStore, entered: make(chan struct{}), resume: make(chan struct{})}
	a.service.imports.sourceStore = gate
	work, cancelWork := context.WithCancel(t.Context())
	importDone := make(chan struct{})
	var importErr error
	go func() {
		defer close(importDone)
		_, importErr = a.service.imports.runImportQuantum(work, project)
	}()
	defer func() {
		cancelWork()
		<-importDone
		a.service.imports.sourceStore = gate.Store
	}()
	select {
	case <-gate.entered:
	case <-importDone:
		t.Fatal("import did not reach source read", importErr)
	case <-time.After(15 * time.Second):
		t.Fatal("import did not begin source read")
	}
	liveCtx, liveCancel := context.WithTimeout(t.Context(), 15*time.Second)
	liveErr := flush(liveCtx, b, project, liveVisit, liveProfile)
	liveCancel()
	close(gate.resume)
	<-importDone
	if importErr != nil {
		t.Fatal("import quantum after competing live commit", importErr)
	}
	a.service.imports.sourceStore = gate.Store
	if liveErr != nil {
		t.Fatal("slow import prevented same-project live commit", liveErr)
	}

	// Submit a second archive before the first file has finished. Both jobs
	// contain the same stable messages with different adapters, as well as a
	// new Segment row and a malformed row. Alternate workers on real jobs.
	segmentData := append(historicalJourney(t, "segment"), []byte(`{"type":"track","messageId":"segment-unique","timestamp":"2025-01-01T00:00:00Z","userId":"user-42","event":"segment_unique"}`+"\n"+`{"type":"track","event":"malformed"}`+"\n")...)
	segment := stageHostedImport(t, b.service, project, writer, "segment", "segment", map[string][]byte{"events.jsonl": segmentData})
	native = importTestWait(t, b.service, project, writer, native)
	segment = importTestWait(t, a.service, project, writer, segment)
	// Either job may have won a shared message after the first native quantum;
	// preserve the exact first result, not a particular scheduler order.
	if native.Counts.Rows != 3 || segment.Counts.Rows != 5 || native.Counts.Accepted+segment.Counts.Accepted != 3 || native.Counts.Duplicates+segment.Counts.Duplicates != 4 || native.Counts.Invalid != 0 || segment.Counts.Invalid != 1 || native.Counts.Unresolved+segment.Counts.Unresolved != 0 || native.Counts.Ignored+segment.Counts.Ignored != 0 || !native.Delivery.Ready || !segment.Delivery.Ready {
		t.Fatalf("overlapping native/Segment jobs classified differently: native=%+v segment=%+v", native.Counts, segment.Counts)
	}

	// PostHog person snapshots may hydrate archive-owned traits but not overwrite
	// a live profile. Imported control rows remain excluded from event analytics.
	persons := []byte(`{"person_id":"warehouse-person","distinct_id":"archive-user","person_version":10,"person_distinct_id_version":1,"properties":{"name":"archive"}}` + "\n" + `{"person_id":"old-live-person","distinct_id":"live-user","person_version":99,"person_distinct_id_version":1,"properties":{"name":"stale"}}` + "\n")
	posthogData := append(historicalJourney(t, "posthog"), []byte(`{"uuid":"posthog-unique","timestamp":"2025-01-01T00:00:00.123456Z","distinct_id":"archive-user","event":"posthog_unique","properties":{"n":9007199254740993}}`+"\n"+`{"uuid":"live-person-track","timestamp":"2025-01-01T00:00:00Z","distinct_id":"live-user","event":"live_profile_check","properties":{}}`+"\n")...)
	posthogFiles := map[string][]byte{"persons.jsonl": persons, "events.jsonl": posthogData}
	posthog := stageHostedImport(t, a.service, project, writer, "posthog", "posthog", posthogFiles)
	// Force a real publication rollback after native acceptance. A different
	// worker must replay the same proof before moving the parser cursor.
	key := lakeapi.ProjectWriteKey{SourceID: b.service.lake.Config.SharedSourceID, ProjectID: project}
	scope, err := b.service.lake.LookupHostedProjectExisting(t.Context(), key)
	if err != nil {
		t.Fatal(err)
	}
	sequence, _, err := b.service.hosted.flusher.publisher.checkpoint(t.Context(), scope, defaultTenantID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.service.control.Exec(`CREATE FUNCTION reject_parity_import_usage() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected import publication failure'; END $$; CREATE TRIGGER reject_parity_import_usage BEFORE INSERT OR UPDATE ON usage_rollups FOR EACH ROW EXECUTE FUNCTION reject_parity_import_usage()`); err != nil {
		t.Fatal(err)
	}
	if _, err := a.service.imports.runImportQuantum(t.Context(), project); err == nil {
		t.Fatal("injected usage transaction failure did not reach import publication")
	}
	if _, err := a.service.control.Exec(`DROP TRIGGER reject_parity_import_usage ON usage_rollups; DROP FUNCTION reject_parity_import_usage()`); err != nil {
		t.Fatal(err)
	}
	pending, err := b.service.lake.PendingNativeEffects(t.Context(), scope, sequence, 2)
	if err != nil || len(pending.Evidence) != 1 || pending.Evidence[0].Import == nil || pending.Evidence[0].Import.Key.JobID != posthog.ID || pending.Evidence[0].Import.Delta.Accepted != 1 {
		t.Fatal("native acceptance was not durable while control publication failed", pending, err)
	}
	if current := get(b, project, writer, posthog); current.Counts != (importer.ImportCounts{}) || current.Processing.DecodedBytes != 0 {
		t.Fatal("failed usage transaction advanced import cursor", current)
	}
	if err := b.service.hosted.flusher.RecoverProject(t.Context(), key); err != nil {
		t.Fatal("other worker could not recover original person snapshot proof", err)
	}
	recovered, err := b.service.lake.PendingNativeEffects(t.Context(), scope, sequence, 1)
	if err != nil || len(recovered.Evidence) != 1 || recovered.Evidence[0].ProofFingerprint != pending.Evidence[0].ProofFingerprint {
		t.Fatal("recovery replaced proof or changed allocated IDs", recovered, err)
	}
	posthog = importTestWait(t, b.service, project, writer, posthog)
	assertHostedImportCounts(t, posthog, importer.ImportCounts{Rows: 7, Accepted: 3, Duplicates: 3, Ignored: 1, Unresolved: 2})
	retry := stageHostedImport(t, b.service, project, writer, "posthog", "posthog-retry", posthogFiles)
	assertHostedImportCounts(t, importTestWait(t, a.service, project, writer, retry), importer.ImportCounts{Rows: 7, Duplicates: 6, Ignored: 1, Unresolved: 1})

	// Verify the physical UUID and numeric ID of an archive event remain intact
	// when the live sender retries its producer message with different content.
	orderRetry := hostedParityLiveInput(t, project, source, "order-813-completed", "changed_live_retry", "user-42", `{}`)
	physical := orderRetry.Input.Event.UUID
	before, err := b.service.lake.LoadHostedEvent(t.Context(), scope, physical)
	if err != nil || before.ID <= 0 || !before.Imported || before.Event.Event != "order_completed" || before.Timestamp != "2026-01-10T08:02:00Z" || !strings.Contains(string(before.Properties), "9007199254740993") {
		t.Fatalf("archive head changed meaning: %+v %v", before, err)
	}
	if err := flush(t.Context(), a, project, orderRetry); err != nil {
		t.Fatal("live retry", err)
	}
	after, err := a.service.lake.LoadHostedEvent(t.Context(), scope, physical)
	if err != nil || before.ID != after.ID || before.ReceivedAt != after.ReceivedAt || before.UUID != after.UUID || before.Event.Event != after.Event.Event || !after.Imported {
		t.Fatalf("live retry changed accepted historical head: before=%+v after=%+v %v", before, after, err)
	}

	// The same source/producer identifiers are independent in another project.
	otherJob := stageHostedImport(t, b.service, other, otherWriter, "native", "native", map[string][]byte{"events.jsonl": historicalJourney(t, "native")})
	assertHostedImportCounts(t, importTestWait(t, a.service, other, otherWriter, otherJob), importer.ImportCounts{Rows: 3, Accepted: 3})
	sharedJourneyQuery(t, b.host.URL, other, writer, "SELECT count(*) FROM events", 403)
	otherIDs := sharedJourneyQueryUUIDs(t, a.host.URL, other, otherWriter)
	if len(otherIDs) != 2 {
		t.Fatal("other project did not retain independent events", otherIDs)
	}
	// A remote worker can retain its pre-import catalog until its normal poll.
	waitHostedRemoteQueryUUIDs(t, b.service, func() []string {
		return sharedJourneyQueryUUIDs(t, b.host.URL, other, otherWriter)
	}, otherIDs...)
	rows := sharedJourneyQuery(t, b.host.URL, project, writer, "SELECT message_id,event,person_id,person_properties,is_imported FROM events ORDER BY message_id", 200)["result"].(map[string]any)["data"].([]any)
	if len(rows) != 5 {
		t.Fatal("duplicate/identity control leaked into analytical rows", rows)
	}
	seen := map[string]map[string]any{}
	for _, raw := range rows {
		row := raw.(map[string]any)
		seen[row["message_id"].(string)] = row
	}
	if seen["visit-001"]["person_id"] != "user-42" || seen["visit-001"]["is_imported"] != float64(0) || seen["order-813-completed"]["event"] != "order_completed" || seen["order-813-completed"]["is_imported"] != float64(1) || !strings.Contains(seen["posthog-unique"]["person_properties"].(string), `"name":"archive"`) || !strings.Contains(seen["live-person-track"]["person_properties"].(string), `"name":"fresh live"`) {
		t.Fatal("historical link, marker, or profile ownership changed", rows)
	}
	var imported, live int64
	if err := a.service.control.QueryRow(`SELECT coalesce(sum(import_events),0),coalesce(sum(live_events),0) FROM usage_rollups WHERE project_id=$1`, project).Scan(&imported, &live); err != nil || imported != 6 || live != 2 {
		t.Fatal("overlapping imports or live retry double counted usage", imported, live, err)
	}

	// A live writer that wins *after* expensive analytical preparation must
	// invalidate its pinned snapshot. Reject the stale files without moving
	// any import checkpoint; a fresh attempt classifies the now-known UUID.
	staleData := []byte(`{"type":"track","message_id":"stale-preparation","name":"historical","actor_id":"user-42","timestamp":"2025-01-01T00:00:00Z"}` + "\n")
	staleJob := stageHostedImport(t, a.service, other, otherWriter, "native", "stale-preparation", map[string][]byte{"events.jsonl": staleData})
	stored := importTestStored(t, a.service, other, staleJob)
	otherKey := lakeapi.ProjectWriteKey{SourceID: key.SourceID, ProjectID: other}
	otherScope, err := a.service.lake.LookupHostedProjectExisting(t.Context(), otherKey)
	if err != nil {
		t.Fatal(err)
	}
	batch, err := a.service.imports.buildImportBatch(t.Context(), stored)
	if err != nil {
		t.Fatal(err)
	}
	input, err := a.service.imports.prepareHostedBatch(t.Context(), importProject{scope: otherScope, tenant: defaultTenantID}, stored, batch)
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := a.service.lake.PrepareImportChunk(t.Context(), input)
	if err != nil {
		t.Fatal("real direct import preparation", err)
	}
	defer prepared.Release()
	competing := hostedParityLiveInput(t, other, source, "stale-preparation", "live-winner", "user-42", `{}`)
	if err := flush(t.Context(), b, other, competing); err != nil {
		t.Fatal(err)
	}
	f := a.service.hosted.flusher
	session, err := f.coordinator.Acquire(t.Context(), otherKey)
	if err != nil {
		t.Fatal(err)
	}
	err = f.runActiveHostedProject(t.Context(), session, other, func(ctx context.Context) error {
		fence := session.Fence(otherScope.StreamID)
		if err := f.native.AdvanceRecoveryFence(ctx, fence); err != nil {
			return err
		}
		if err := f.reconcileAndSettle(ctx, session, otherScope, fence, defaultTenantID); err != nil {
			return err
		}
		_, err := f.commitPreparedImportHeld(ctx, session, fence, input, prepared, nil)
		return err
	})
	if releaseErr := session.Release(); releaseErr != nil {
		t.Fatal(releaseErr)
	}
	if !errors.Is(err, lakeapi.ErrImportPreparationStale) {
		t.Fatal("stale prepared snapshot was installed", err)
	}
	if current := get(b, other, otherWriter, staleJob); current.Processing.DecodedBytes != 0 || current.Counts != (importer.ImportCounts{}) {
		t.Fatal("stale preparation advanced import checkpoint", current)
	}
	assertHostedImportCounts(t, importTestWait(t, b.service, other, otherWriter, staleJob), importer.ImportCounts{Rows: 1, Duplicates: 1})
	winner, err := b.service.lake.LoadHostedEvent(t.Context(), otherScope, competing.Input.Event.UUID)
	if err != nil || winner.Imported || winner.Event.Event != "live-winner" {
		t.Fatal("fresh import did not preserve intervening live winner", winner, err)
	}
}

func TestDuckLakeS3SharedPostgresImportPreparationDrainsDeletion(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	a, b := sharedNativeJourneyPair(t, nativeS3Fixture(t))
	selected, _ := sharedJourneyProject(t, a.host.URL, defaultTenantID, "delete during historical preparation")
	neighbor, _ := sharedJourneyProject(t, a.host.URL, defaultTenantID, "keep historical data")
	const source = "archive"
	writer := sourceKey(t, a.service, selected, source, "imports:write", "events:write", "events:read")
	otherWriter := sourceKey(t, b.service, neighbor, source, "imports:write", "events:write", "events:read")
	data := map[string][]byte{"events.jsonl": importTestRow("deletion-cut")}
	job := stageHostedImport(t, a.service, selected, writer, "posthog", "selected", data)
	other := stageHostedImport(t, b.service, neighbor, otherWriter, "posthog", "neighbor", data)
	assertHostedImportCounts(t, importTestWait(t, b.service, neighbor, otherWriter, other), importer.ImportCounts{Rows: 1, Accepted: 1})
	key := lakeapi.ProjectWriteKey{SourceID: a.service.lake.Config.SharedSourceID, ProjectID: selected}
	gate := &gatedHostedImportSource{Store: a.service.imports.sourceStore, entered: make(chan struct{}), resume: make(chan struct{})}
	a.service.imports.sourceStore = gate
	work, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = a.service.imports.runImportQuantum(work, selected)
	}()
	defer func() {
		cancel()
		<-done
		a.service.imports.sourceStore = gate.Store
	}()
	select {
	case <-gate.entered:
	case <-done:
		t.Fatal("import did not enter source preparation")
	case <-work.Done():
		t.Fatal(work.Err())
	}
	if err := b.service.beginControlProjectDeletion(t.Context(), selected); err != nil {
		t.Fatal(err)
	}
	if err := b.service.hosted.flusher.sealDeletedProject(t.Context(), key); !errors.Is(err, errHostedProjectBusy) {
		t.Fatalf("deletion did not wait for the preparation ticket: %v", err)
	}
	close(gate.resume)
	<-done
	if err := b.service.hosted.flusher.sealDeletedProject(t.Context(), key); err != nil {
		t.Fatal("deletion could not seal after preparation returned", err)
	}
	var sequence, accepted int64
	if err := b.service.control.QueryRow(`SELECT final_sequence FROM hosted_project_seals WHERE project_id=$1`, selected).Scan(&sequence); err != nil || sequence != 0 {
		t.Fatal("import committed after deletion fence", sequence, err)
	}
	if err := b.service.control.QueryRow(`SELECT accepted FROM import_upload_files WHERE job_id=$1`, job.ID).Scan(&accepted); err != nil || accepted != 0 {
		t.Fatal("deletion advanced historical acceptance", accepted, err)
	}
	assertHostedImportCounts(t, importTestJob(t, importTestRequest(t, b.service, "GET", importTestBase(neighbor, other.ID), otherWriter, nil, nil, 200)), importer.ImportCounts{Rows: 1, Accepted: 1})
}
