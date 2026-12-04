package lake

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	"github.com/olup/porcupine/internal/event"
)

func TestDuckLakeS3SharedPostgresDirectLiveEquivalence(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	store, readerStore, requests := directLiveTestStores(t)
	// Cleanup uses a near-future PostgreSQL recovery floor. Keep the
	// deduplication index inside its retention window during that cleanup.
	start := time.Now().UTC()
	store.liveClock = func() time.Time { return start }
	readerStore.liveClock = store.liveClock
	ctx := t.Context()
	coordinator := directLiveTestCoordinator(t, store.SharedCatalog)
	run := func(project string, direct bool) HostedProjectScope {
		t.Helper()
		key := ProjectWriteKey{SourceID: store.Config.SharedSourceID, ProjectID: project}
		scope, err := readerStore.InitializeHostedProject(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		var group *ProjectWriteGroup
		var owner *ProjectWriteSession
		if direct {
			group = acquireDirectLiveTestGroup(t, coordinator, key)
			defer releaseDirectLiveTestGroup(t, group)
			owner = group.Session(key)
		} else {
			owner = acquireFenceSession(t, coordinator, key)
			defer owner.Release()
		}
		fence := owner.Fence(scope.StreamID)
		if err := readerStore.AdvanceWriteFence(ctx, fence); err != nil {
			t.Fatal(err)
		}
		first := newLiveInput(t, project, "page", "common-first", "browser", `{"text":"éclair","value":17}`)
		first.Event.Timestamp = "2026-01-31T23:59:59.123456789Z"
		first.Event.ReceivedAt = "2026-02-01T04:30:03.987654321+03:00"
		first.Event.MessageID = "message-first"
		first.Event.SourceID = "source-first"
		first.Event.EventType = "track"
		first.Event.Context = json.RawMessage(`{"library":{"name":"fixture"}}`)
		identify := newLiveInput(t, project, "$identify", "common-identify", "person", `{"$anon_distinct_id":"browser","$set":{"plan":"trial"}}`)
		identify.Event.Timestamp = "2026-01-31T23:59:58Z"
		otherIdentify := newLiveInput(t, project, "$identify", "other-identify", "other-person", `{"$anon_distinct_id":"other-browser","$set":{"plan":"other"}}`)
		otherIdentify.Event.Timestamp = identify.Event.Timestamp
		set := newLiveInput(t, project, "$set", "common-set", "browser", `{"$set":{"plan":"paid"}}`)
		set.Event.Timestamp = "2026-02-01T00:00:00Z"
		second := newLiveInput(t, project, "$exception", "common-second", "browser", `{"code":500}`)
		second.Event.Timestamp = "2026-01-15T20:01:02Z"
		third := newLiveInput(t, project, "page", "common-third", "person", `{"value":42}`)
		third.Event.Timestamp = "2026-02-01T00:00:00.000001Z"
		batches := [][]LiveCommitInput{
			{first, first, identify, otherIdentify},
			{second, set, third, first},
		}
		var checkpoint NativeEffectCheckpoint
		for i, inputs := range batches {
			for j := range inputs {
				inputs[j].AdmittedAt = store.liveCommitTime().Add(-time.Minute)
			}
			batch := LiveCommitBatch{ID: fmt.Sprintf("matched-%d", i), TenantID: "tenant", Scope: scope, Inputs: inputs}
			ids := make([]int64, len(inputs))
			for j := range ids {
				ids[j] = int64(1000*i + 10 + j)
			}
			reservation := EventIDReservation{fence: fence, batchID: batch.ID, ids: ids}
			stager := &liveProofStager{objects: store.Remote, attempt: fence.AcquisitionID}
			var result LiveCommitResult
			if direct {
				result, err = commitDirectLiveTest(ctx, store, group, batch, reservation, stager, checkpoint)
			} else {
				result, err = commitNativeLiveTest(ctx, readerStore, owner, batch, reservation, stager, checkpoint)
			}
			commit, ok := result.(CommittedLiveBatch)
			if err != nil || !ok || !commit.Fresh || commit.Evidence.AcceptedLive != 3 || commit.Evidence.AcceptedExceptions != int64(i) || commit.Evidence.Sequence != int64(i+1) {
				t.Fatalf("%s batch %d result: %#v, %v", project, i, result, err)
			}
			if len(stager.selected) != 1 || len(stager.selected[0]) != i+1 {
				t.Fatalf("%s output eligibility: %#v", project, stager.selected)
			}
			checkpoint = NativeEffectCheckpoint{Sequence: commit.Evidence.Sequence, Fingerprint: commit.Evidence.ProofFingerprint}
			published, err := readerStore.PublishedLiveBatch(ctx, fence, batch, checkpoint)
			if err != nil || !published {
				t.Fatalf("%s published proof unavailable: %v", project, err)
			}
		}
		var pending int
		var weight int64
		err = store.SharedCatalog.QueryRowContext(ctx, `
SELECT pending_files,pending_weight FROM pc_native_compaction WHERE source_id=$1 AND project_id=$2`,
			key.SourceID, key.ProjectID).Scan(&pending, &weight)
		wantWeight := int64(6 * ((hostedCompactionGroupBytes + hostedCompactionEventsRows - 1) / hostedCompactionEventsRows))
		if err != nil || pending != len(batches) || weight != wantWeight {
			t.Fatalf("%s compaction wakeup has %d commits and weight %d: %v", project, pending, weight, err)
		}
		return scope
	}
	native, direct := run("native", false), run("direct", true)
	// Use a freshly attached independent reader, before queries warm its cache.
	directLiveTestCheckPruning(t, readerStore, direct.Key.ProjectID, requests)
	directLiveTestCompareCatalog(t, readerStore, native, direct)
	read := func(project string, query string) []string {
		p, release, err := readerStore.LeaseProject(ctx, project)
		if err != nil {
			t.Fatal(err)
		}
		defer release()
		return directLiveTestRows(t, p.DB, query)
	}
	for _, query := range []string{
		`SELECT to_json(h)::VARCHAR FROM lake.heads h ORDER BY uuid`,
		`SELECT to_json(e)::VARCHAR FROM (SELECT * EXCLUDE (project_id) FROM lake.current_events) e ORDER BY id`,
		`SELECT to_json(l)::VARCHAR FROM lake.identity_links l ORDER BY anonymous_id`,
		`SELECT to_json(p)::VARCHAR FROM lake.identity_profiles p ORDER BY identified_id`,
	} {
		want, got := read(native.Key.ProjectID, query), read(direct.Key.ProjectID, query)
		if len(want) == 0 || !reflect.DeepEqual(got, want) {
			t.Fatalf("native table differs for %s: got %v, want %v", query, got, want)
		}
		t.Logf("matched %d rows for %s", len(got), query)
	}
	for _, probe := range []struct {
		query string
		rows  int
	}{
		{`SELECT row_to_json(h)::text FROM (
SELECT generation,state,next_effect_seq,ack_effect_seq,identity_ready,tenant_id
FROM pc_native_hosted_streams WHERE source_id=$1 AND project_id=$2 AND stream_id=$3) h`, 1},
		{`SELECT row_to_json(p)::text FROM (
SELECT proof_version,effect_seq,operation_id,kind,day,accepted_live,accepted_import,
       evidence_json::jsonb->'AcceptedLive' AS live_delta,
       evidence_json::jsonb->'AcceptedExceptions' AS exception_delta
FROM pc_native_hosted_proofs WHERE source_id=$1 AND project_id=$2 AND stream_id=$3 ORDER BY effect_seq) p`, 2},
	} {
		readBookkeeping := func(scope HostedProjectScope) []string {
			return directLiveTestRows(t, readerStore.SharedCatalog, probe.query, scope.Key.SourceID, scope.Key.ProjectID, scope.StreamID)
		}
		want, got := readBookkeeping(native), readBookkeeping(direct)
		if len(want) != probe.rows || !reflect.DeepEqual(got, want) {
			t.Fatalf("PostgreSQL bookkeeping differs for %s: got %v, want %v", probe.query, got, want)
		}
	}
	reader, err := NewHostedReader(readerStore)
	if err != nil {
		t.Fatal(err)
	}
	const publicSQL = `SELECT * FROM events ORDER BY id`
	readPublic := func(scope HostedProjectScope) AnalyticsResult {
		t.Helper()
		got, err := reader.Query(ctx, scope.Key.ProjectID, publicSQL, nil, DefaultQueryExecutionLimits())
		if err != nil || got.Rows != 3 {
			t.Fatalf("public query for %s: %d rows, %v", scope.Key.ProjectID, got.Rows, err)
		}
		assertSQLContractColumns(t, scope.Key.ProjectID+" public SQL", got.Meta, readLakeSQLContract(t).Tables[0].Columns)
		for _, row := range got.Data {
			if string(row["project_id"]) != strconv.Quote(scope.Key.ProjectID) {
				t.Fatal("public row crossed projects", row["project_id"])
			}
			delete(row, "project_id")
		}
		got.Statistics = AnalyticsStatistics{}
		return got
	}
	want, got := readPublic(native), readPublic(direct)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("public SQL result differs: got %+v, want %+v", got, want)
	}
	p, release, err := readerStore.LeaseProject(ctx, direct.Key.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	oldFiles := directLiveTestRows(t, p.DB, `SELECT data_file FROM ducklake_list_files('lake','current_events') ORDER BY data_file`)
	if len(oldFiles) != 3 {
		t.Fatalf("expected 3 files across 2 partitions before compaction, got %d", len(oldFiles))
	}
	var snapshot int64
	if err := p.DB.QueryRowContext(ctx, `SELECT id FROM ducklake_current_snapshot('lake')`).Scan(&snapshot); err != nil {
		t.Fatal(err)
	}
	owner := acquireFenceSession(t, coordinator, direct.Key)
	stats, err := readerStore.MaintainHostedProject(ctx, owner)
	if releaseErr := owner.Release(); releaseErr != nil {
		t.Fatal(releaseErr)
	}
	if err != nil || !stats.Completed || stats.FilesProcessed < 2 {
		t.Fatalf("native compaction: %+v, %v", stats, err)
	}
	newFiles := directLiveTestRows(t, p.DB, `SELECT data_file FROM ducklake_list_files('lake','current_events') ORDER BY data_file`)
	if len(newFiles) != 2 {
		t.Fatalf("native compaction left %d event files, want 2", len(newFiles))
	}
	if current := readPublic(direct); !reflect.DeepEqual(current, got) {
		t.Fatal("compaction changed public query results")
	}
	var priorRows int
	if err := p.DB.QueryRowContext(ctx, fmt.Sprintf(`SELECT count(*) FROM lake.current_events AT (VERSION=>%d)`, snapshot)).Scan(&priorRows); err != nil || priorRows != 6 {
		t.Fatalf("historical Go snapshot: %d rows, %v", priorRows, err)
	}
	var originalTraits string
	if err := p.DB.QueryRowContext(ctx, fmt.Sprintf(`SELECT traits FROM lake.identity_profiles AT (VERSION=>%d) WHERE identified_id='person'`, snapshot-1)).Scan(&originalTraits); err != nil || originalTraits != `{"plan":"trial"}` {
		t.Fatalf("historical Go profile changed after a positional delete: %q, %v", originalTraits, err)
	}
	var retired []string
	for _, file := range oldFiles {
		if !slices.Contains(newFiles, file) {
			retired = append(retired, file)
		}
	}
	if len(retired) != 2 {
		t.Fatalf("expected two retired Go event files, got %d", len(retired))
	}
	cleanupOwner := acquireFenceSession(t, coordinator, direct.Key)
	prepareDirectLiveTestCleanup(t, readerStore, direct.Key)
	floor := time.Now().Add(time.Hour)
	for range 2 {
		if _, err := readerStore.CleanupHostedProject(ctx, cleanupOwner, floor, floor); err != nil {
			t.Fatal(err)
		}
	}
	if err := cleanupOwner.Release(); err != nil {
		t.Fatal(err)
	}
	for _, file := range retired {
		u, err := url.Parse(file)
		if err != nil || u.Host != store.Remote.Config.Bucket {
			t.Fatal("unexpected retired fixture file")
		}
		_, err = store.Remote.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(u.Host), Key: aws.String(strings.TrimPrefix(u.Path, "/"))})
		var apiErr smithy.APIError
		if !errors.As(err, &apiErr) || (apiErr.ErrorCode() != "NotFound" && apiErr.ErrorCode() != "NoSuchKey") {
			t.Fatalf("retired Go file still exists or cleanup could not be verified: %v", err)
		}
	}
	if current := readPublic(direct); !reflect.DeepEqual(current, got) {
		t.Fatal("history cleanup changed public query results")
	}
	t.Logf("DuckDB merged %d Go event files and reclaimed both after snapshot expiry", len(retired))
	page, err := readerStore.PendingNativeEffects(ctx, direct, 1, 1)
	if err != nil || len(page.Evidence) != 1 || page.Evidence[0].Sequence != 2 {
		t.Fatalf("Go proof became inaccessible after maintenance: %+v, %v", page, err)
	}
	checkpoint := NativeEffectCheckpoint{Sequence: 2, Fingerprint: page.Evidence[0].ProofFingerprint}
	batch := LiveCommitBatch{ID: "after-maintenance", TenantID: "tenant", Scope: direct, Inputs: []LiveCommitInput{
		newLiveInput(t, direct.Key.ProjectID, "page", "common-first", "browser", `{}`),
		newLiveInput(t, direct.Key.ProjectID, "page", "after-maintenance", "browser", `{}`),
	}}
	for i := range batch.Inputs {
		batch.Inputs[i].AdmittedAt = store.liveCommitTime()
	}
	group := acquireDirectLiveTestGroup(t, coordinator, direct.Key)
	owner = group.Session(direct.Key)
	ids, err := owner.ReserveEventIDs(ctx, direct.StreamID, batch.ID, len(batch.Inputs))
	if err != nil {
		t.Fatal(err)
	}
	stager := &liveProofStager{objects: store.Remote, attempt: owner.Fence(direct.StreamID).AcquisitionID}
	result, err := commitDirectLiveTest(ctx, store, group, batch, ids, stager, checkpoint)
	commit, ok := result.(CommittedLiveBatch)
	if err != nil || !ok || !commit.Fresh || commit.Evidence.AcceptedLive != 1 || commit.Evidence.Sequence != 3 {
		t.Fatalf("Go append after DuckDB maintenance: %#v, %v", result, err)
	}
	if len(store.Projects) != 0 {
		t.Fatal("direct writer opened a project DuckDB engine")
	}
}

func TestDuckLakeS3SharedPostgresDirectLiveRecovery(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx, writer, other, config := sharedNativeStores(t)
	coordinator := directLiveTestCoordinator(t, writer.SharedCatalog)
	key := ProjectWriteKey{SourceID: config.SharedSourceID, ProjectID: "recover"}
	scope, err := other.InitializeHostedProject(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	group := acquireDirectLiveTestGroup(t, coordinator, key)
	owner := group.Session(key)
	batch := LiveCommitBatch{ID: "lost-response", TenantID: "tenant", Scope: scope, Inputs: []LiveCommitInput{newLiveInput(t, key.ProjectID, "page", "recover-uuid", "browser", `{"a":1}`)}}
	batch.Inputs[0].AdmittedAt = writer.liveCommitTime()
	reserve := func(owner *ProjectWriteSession, batch LiveCommitBatch) EventIDReservation {
		t.Helper()
		ids, err := owner.ReserveEventIDs(ctx, scope.StreamID, batch.ID, len(batch.Inputs))
		if err != nil {
			t.Fatal(err)
		}
		return ids
	}
	reservation := reserve(owner, batch)
	stager := &liveProofStager{objects: writer.Remote, attempt: owner.Fence(scope.StreamID).AcquisitionID}
	lostResponse := errors.New("fixture dropped successful COMMIT response")
	var committed bool
	group.commit = func(tx *sql.Tx) error {
		if err := tx.Commit(); err != nil {
			return err
		}
		committed = true
		return lostResponse
	}
	result, err := commitDirectLiveTest(ctx, writer, group, batch, reservation, stager, NativeEffectCheckpoint{})
	if !committed || err == nil || result != nil {
		t.Fatalf("lost response fixture did not reach committed state: %#v, %v", result, err)
	}
	page, err := other.PendingNativeEffects(ctx, scope, 0, 10)
	if err != nil || page.NativeHighWater != 1 || len(page.Evidence) != 1 {
		t.Fatalf("DuckDB recovery did not find the Go proof: %+v, %v", page, err)
	}
	original := page.Evidence[0]
	check := NativeEffectCheckpoint{Sequence: original.Sequence, Fingerprint: original.ProofFingerprint}
	releaseDirectLiveTestGroup(t, group)
	nextGroup := acquireDirectLiveTestGroup(t, coordinator, key)
	successor := nextGroup.Session(key)
	replayReservation := reserve(successor, batch)
	if reflect.DeepEqual(replayReservation.ids, reservation.ids) {
		t.Fatal("fixture did not use a fresh reservation on takeover")
	}
	replayStager := &liveProofStager{objects: other.Remote, attempt: successor.Fence(scope.StreamID).AcquisitionID, fail: true}
	wrongCatalog := batch
	wrongCatalog.Scope.CatalogID = SharedNativeCatalogID(scope.Key.SourceID, "different-project")
	if _, err := commitDirectLiveTest(ctx, writer, nextGroup, wrongCatalog, replayReservation, replayStager, check); err == nil {
		t.Fatal("Go accepted a mismatched project catalog")
	}
	wrongProject := batch
	wrongProject.Inputs = []LiveCommitInput{newLiveInput(t, "different-project", "page", "wrong-project-uuid", "browser", `{}`)}
	if _, err := commitDirectLiveTest(ctx, writer, nextGroup, wrongProject, replayReservation, replayStager, check); err == nil {
		t.Fatal("Go accepted a cross-project event projection")
	}
	assertReplay := func(result LiveCommitResult, err error) {
		t.Helper()
		replay, ok := result.(CommittedLiveBatch)
		if err != nil || !ok || replay.Fresh || !reflect.DeepEqual(replay.Evidence, original) || len(replayStager.selected) != 0 {
			t.Fatalf("retry changed committed evidence: %#v, %v", result, err)
		}
	}
	assertReplay(commitDirectLiveTest(ctx, writer, nextGroup, batch, replayReservation, replayStager, check))
	mismatch := batch
	mismatch.Inputs = []LiveCommitInput{newLiveInput(t, key.ProjectID, "other", "recover-uuid", "browser", `{}`)}
	if _, err := commitDirectLiveTest(ctx, writer, nextGroup, mismatch, replayReservation, replayStager, check); err == nil {
		t.Fatal("Go accepted changed input under a committed operation ID")
	}
	releaseDirectLiveTestGroup(t, nextGroup)
	successor = acquireFenceSession(t, coordinator, key)
	if err := other.AdvanceWriteFence(ctx, successor.Fence(scope.StreamID)); err != nil {
		t.Fatal(err)
	}
	assertReplay(commitNativeLiveTest(ctx, other, successor, batch, reserve(successor, batch), replayStager, check))
	nativeBatch := batch
	nativeBatch.ID = "native-after-go"
	nativeInput := newLiveInput(t, key.ProjectID, "page", "native-uuid", "browser", `{}`)
	nativeInput.AdmittedAt = writer.liveCommitTime()
	nativeInput.Event.ReceivedAt = nativeInput.AdmittedAt.Format(time.RFC3339Nano)
	nativeBatch.Inputs = []LiveCommitInput{batch.Inputs[0], nativeInput}
	result, err = commitNativeLiveTest(ctx, other, successor, nativeBatch, reserve(successor, nativeBatch), &liveProofStager{objects: other.Remote, attempt: successor.Fence(scope.StreamID).AcquisitionID}, check)
	native, ok := result.(CommittedLiveBatch)
	if err != nil || !ok || native.Evidence.AcceptedLive != 1 || native.Evidence.Sequence != 2 {
		t.Fatalf("DuckDB did not interoperate with the Go catalog: %#v, %v", result, err)
	}
	check = NativeEffectCheckpoint{Sequence: native.Evidence.Sequence, Fingerprint: native.Evidence.ProofFingerprint}
	p, release, err := other.LeaseProject(ctx, key.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	var id int64
	if err := p.DB.QueryRowContext(ctx, `SELECT id FROM lake.current_events WHERE uuid='recover-uuid'`).Scan(&id); err != nil || id != reservation.ids[0] {
		t.Fatalf("stable retry changed event ID: %d, %v", id, err)
	}
	fence := successor.Fence(scope.StreamID)
	if err := other.AcknowledgeNativeEffects(ctx, fence, scope, check.Sequence); err != nil {
		t.Fatal(err)
	}
	var deleted NativeCommitEvidence
	if err := successor.RunNative(ctx, func(ctx context.Context) error {
		var err error
		deleted, err = other.CommitHostedMutation(ctx, fence, HostedMutationInput{
			Scope: scope, TenantID: batch.TenantID, MutationID: "delete-go-event",
			Deletion: &HostedEventDeletion{Revision: 1, Targets: []HostedEventDeletionTarget{{UUID: "recover-uuid"}}},
		})
		return err
	}); err != nil || deleted.Mutation == nil || deleted.Mutation.MatchedCount == nil || *deleted.Mutation.MatchedCount != 1 {
		t.Fatalf("DuckDB mutation could not delete Go event: %+v, %v", deleted.Mutation, err)
	}
	check = NativeEffectCheckpoint{Sequence: deleted.Sequence, Fingerprint: deleted.ProofFingerprint}
	if err := successor.Release(); err != nil {
		t.Fatal(err)
	}
	nextGroup = acquireDirectLiveTestGroup(t, coordinator, key)
	successor = nextGroup.Session(key)
	fence = successor.Fence(scope.StreamID)
	duplicate := nativeBatch
	duplicate.ID = "direct-after-native"
	result, err = commitDirectLiveTest(ctx, writer, nextGroup, duplicate, reserve(successor, duplicate), replayStager, check)
	if _, ok := result.(DuplicateLiveBatch); !ok || err != nil {
		t.Fatalf("direct writer did not deduplicate native rows and tombstones: %#v, %v", result, err)
	}
	weird := newLiveInput(t, key.ProjectID, "page", "\x00uuid", "browser", `{}`)
	weird.AdmittedAt = writer.liveCommitTime()
	positive := newLiveInput(t, key.ProjectID, "page", "positive-uuid", "browser", `{}`)
	positive.AdmittedAt = writer.liveCommitTime()
	mixed := LiveCommitBatch{ID: "mixed-after-native-delete", TenantID: batch.TenantID, Scope: scope, Inputs: []LiveCommitInput{
		batch.Inputs[0], weird, positive,
	}}
	result, err = commitDirectLiveTest(ctx, writer, nextGroup, mixed, reserve(successor, mixed), &liveProofStager{objects: writer.Remote, attempt: fence.AcquisitionID}, check)
	goCommit, ok := result.(CommittedLiveBatch)
	if err != nil || !ok || goCommit.Evidence.AcceptedLive != 2 {
		t.Fatalf("Go did not preserve the DuckDB tombstone: %#v, %v", result, err)
	}
	check = NativeEffectCheckpoint{Sequence: goCommit.Evidence.Sequence, Fingerprint: goCommit.Evidence.ProofFingerprint}
	duplicate.ID = "zero-byte-uuid-replay"
	duplicate.Inputs = []LiveCommitInput{weird}
	result, err = commitDirectLiveTest(ctx, writer, nextGroup, duplicate, reserve(successor, duplicate), replayStager, check)
	if _, ok := result.(DuplicateLiveBatch); !ok || err != nil {
		t.Fatalf("Go failed exact UUID deduplication for a zero-byte prefix: %#v, %v", result, err)
	}
	t.Log("DuckDB recovered the Go proof, both writers replayed it with a new reservation, and each deduplicated the other's heads")
	t.Log("DuckDB deleted a Go event, Go respected its tombstone and deduplicated a UUID containing a zero byte")
}

func directLiveTestCoordinator(t *testing.T, db *sql.DB) *PostgresProjectCoordinator {
	t.Helper()
	for _, statement := range []string{
		ProjectCoordinatorSchemaV1,
		`CREATE SEQUENCE shared_event_id_sequence AS BIGINT INCREMENT BY 1024 MINVALUE 1 CACHE 1 NO CYCLE`,
	} {
		if _, err := db.ExecContext(t.Context(), statement); err != nil {
			t.Fatal(err)
		}
	}
	coordinator, err := NewPostgresProjectCoordinator(db, DefaultProjectCoordinatorConfig())
	if err != nil {
		t.Fatal(err)
	}
	return coordinator
}

func acquireDirectLiveTestGroup(t *testing.T, coordinator *PostgresProjectCoordinator, keys ...ProjectWriteKey) *ProjectWriteGroup {
	t.Helper()
	group, err := coordinator.TryAcquireGroup(t.Context(), keys)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { releaseDirectLiveTestGroup(t, group) })
	return group
}

func releaseDirectLiveTestGroup(t *testing.T, group *ProjectWriteGroup) {
	t.Helper()
	if err := group.Release(); err != nil {
		t.Error(err)
	}
}

func commitDirectLiveTest(ctx context.Context, store *DuckLakeStore, group *ProjectWriteGroup, batch LiveCommitBatch, ids EventIDReservation, stager LiveEffectStager, checkpoint NativeEffectCheckpoint) (LiveCommitResult, error) {
	outcomes, _ := store.CommitDirectLiveGroup(ctx, group, []DirectLiveMember{{
		Session: group.Session(batch.Scope.Key), Batch: batch, Reservation: ids, Stager: stager, Checkpoint: checkpoint, Authorize: authorizeDirectLiveTest,
	}})
	return outcomes[0].Result, outcomes[0].Err
}

func commitNativeLiveTest(ctx context.Context, store *DuckLakeStore, owner *ProjectWriteSession, batch LiveCommitBatch, ids EventIDReservation, stager LiveEffectStager, checkpoint NativeEffectCheckpoint) (result LiveCommitResult, err error) {
	err = owner.RunNative(ctx, func(ctx context.Context) error {
		result, err = store.CommitLiveFromCheckpoint(ctx, owner.Fence(batch.Scope.StreamID), batch, ids, stager, checkpoint, func(_ context.Context, commit func() error) error { return commit() }, nil)
		return err
	})
	return result, err
}

func directLiveTestRows(t *testing.T, db *sql.DB, query string, args ...any) []string {
	t.Helper()
	rows, err := db.QueryContext(t.Context(), query, args...)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var result []string
	for rows.Next() {
		var value string
		if err := rows.Scan(&value); err != nil {
			t.Fatal(err)
		}
		result = append(result, value)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return result
}

func directLiveTestCompareCatalog(t *testing.T, store *DuckLakeStore, native, direct HostedProjectScope) {
	t.Helper()
	probes := []struct {
		name  string
		query string
	}{
		{"snapshot counters and changes", `SELECT row_to_json(s)::text FROM (
 SELECT s.snapshot_id,s.schema_version,s.next_catalog_id,s.next_file_id,c.changes_made
 FROM meta.ducklake_snapshot s JOIN meta.ducklake_snapshot_changes c USING(snapshot_id)
 ORDER BY s.snapshot_id DESC LIMIT 2) s`},
		{"row ID ranges and partition values", `SELECT row_to_json(f)::text FROM (
 SELECT t.table_name,d.record_count,d.row_id_start,d.partition_id,
 (SELECT string_agg(v.partition_value,',' ORDER BY v.partition_key_index)
  FROM meta.ducklake_file_partition_value v WHERE v.data_file_id=d.data_file_id) AS partitions
 FROM meta.ducklake_data_file d JOIN meta.ducklake_table t USING(table_id)
 WHERE t.end_snapshot IS NULL AND d.begin_snapshot >= (SELECT max(snapshot_id)-1 FROM meta.ducklake_snapshot)
 AND t.table_name IN ('heads','current_events') ORDER BY t.table_name,d.row_id_start) f`},
		{"table counts and row ID high water", `SELECT row_to_json(s)::text FROM (
 SELECT t.table_name,s.record_count,s.next_row_id
 FROM meta.ducklake_table_stats s JOIN meta.ducklake_table t USING(table_id)
 WHERE t.end_snapshot IS NULL AND t.table_name IN ('heads','current_events') ORDER BY t.table_name) s`},
		{"file stats and logical columns", `SELECT row_to_json(s)::text FROM (
 SELECT t.table_name,f.row_id_start,c.column_name,c.column_type,s.value_count,s.null_count,s.min_value,s.max_value
 FROM meta.ducklake_file_column_stats s JOIN meta.ducklake_data_file f USING(data_file_id,table_id)
 JOIN meta.ducklake_table t USING(table_id) JOIN meta.ducklake_column c USING(table_id,column_id)
 WHERE t.end_snapshot IS NULL AND c.end_snapshot IS NULL AND c.column_name IN ('id','uuid')
 AND f.begin_snapshot >= (SELECT max(snapshot_id)-1 FROM meta.ducklake_snapshot)
 AND t.table_name IN ('heads','current_events') ORDER BY t.table_name,f.row_id_start,c.column_name) s`},
		{"table column stats", `SELECT row_to_json(s)::text FROM (
 SELECT t.table_name,c.column_name,s.min_value,s.max_value,s.contains_null
 FROM meta.ducklake_table_column_stats s JOIN meta.ducklake_table t USING(table_id)
 JOIN meta.ducklake_column c USING(table_id,column_id) WHERE t.end_snapshot IS NULL AND c.end_snapshot IS NULL
 AND t.table_name IN ('heads','current_events') AND c.column_name IN ('id','uuid') ORDER BY t.table_name,c.column_name) s`},
	}
	for _, probe := range probes {
		query := func(scope HostedProjectScope) []string {
			t.Helper()
			return directLiveTestRows(t, store.SharedCatalog, strings.ReplaceAll(probe.query, "meta.", SharedNativeSchema(scope.CatalogID)+"."))
		}
		want, got := query(native), query(direct)
		if len(want) == 0 || !reflect.DeepEqual(got, want) {
			t.Errorf("catalog %s differs. Direct=%q native=%q", probe.name, got, want)
		}
	}
	parquetName := regexp.MustCompile(`^ducklake-[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}\.parquet$`)
	parquetSchema := func(scope HostedProjectScope) []string {
		t.Helper()
		p, release, err := store.LeaseProject(t.Context(), scope.Key.ProjectID)
		if err != nil {
			t.Fatal(err)
		}
		defer release()
		files := directLiveTestRows(t, p.DB, `SELECT data_file FROM ducklake_list_files('lake','current_events') ORDER BY data_file`)
		if len(files) != 3 {
			t.Fatalf("fixture found %d current_events Parquet files", len(files))
		}
		prefix := store.Remote.projectPath(scope.Key.ProjectID) + "main/current_events/year=2026/month="
		for i, file := range files {
			month := "1"
			if i == 2 {
				month = "2"
			}
			name, ok := strings.CutPrefix(file, prefix+month+"/")
			if !ok || !parquetName.MatchString(name) {
				t.Fatalf("unexpected partitioned Parquet path %q", file)
			}
		}
		schema := SharedNativeSchema(scope.CatalogID)
		var count int
		if err := store.SharedCatalog.QueryRowContext(t.Context(), `
SELECT count(*) FROM `+schema+`.ducklake_data_file d
JOIN `+schema+`.ducklake_table t USING(table_id)
WHERE t.table_name='current_events' AND t.end_snapshot IS NULL AND d.end_snapshot IS NULL
  AND d.path_is_relative AND d.file_format='parquet' AND d.file_size_bytes>d.footer_size
  AND d.footer_size>0 AND d.row_group_count=1 AND d.mapping_id IS NULL AND d.encryption_key IS NULL`).Scan(&count); err != nil || count != len(files) {
			t.Fatalf("registered file metadata covers %d/%d files: %v", count, len(files), err)
		}
		return directLiveTestRows(t, p.DB, `SELECT to_json(struct_pack(name:=name, field_id:=field_id, physical:=type, decoded:=duckdb_type))::VARCHAR
 FROM parquet_schema(?) WHERE field_id IS NOT NULL AND field_id>=0 ORDER BY field_id`, files[0])
	}
	want, got := parquetSchema(native), parquetSchema(direct)
	if len(want) == 0 || !reflect.DeepEqual(got, want) {
		t.Errorf("Parquet field IDs or logical column types differ. Direct=%q native=%q", got, want)
	}
}

type directLiveTestRequests struct {
	mu      sync.Mutex
	objects map[string]int
}

func directLiveTestStores(t *testing.T) (*DuckLakeStore, *DuckLakeStore, *directLiveTestRequests) {
	t.Helper()
	dsn := sharedPostgresDSN(t)
	fixture := nativeS3Fixture(t)
	upstream, err := url.Parse(fixture.storage.Endpoint)
	if err != nil || upstream.Scheme != "http" {
		t.Fatal("pruning test requires the loopback HTTP S3 fixture")
	}
	requests := &directLiveTestRequests{objects: make(map[string]int)}
	proxy := httputil.NewSingleHostReverseProxy(upstream)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead || r.Method == http.MethodGet {
			requests.mu.Lock()
			requests.objects[strings.TrimPrefix(r.URL.Path, "/")]++
			requests.mu.Unlock()
		}
		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	fixture.storage.Endpoint = server.URL
	config := DuckLakeConfig{PostgresURL: dsn, SharedSourceID: event.NewID(), S3: &fixture.storage, MemoryLimitMB: 128, Threads: 1, MaxOpenProjects: 2, DisableCleanup: true}
	// This test advances cleanup relative to the real catalog timestamps. Keep
	// both writers on the same live clock within the UUID retention window.
	now := time.Now().UTC()
	open := func() *DuckLakeStore {
		t.Helper()
		config.Directory = t.TempDir()
		store, err := NewDuckLake(config)
		if err != nil {
			t.Fatal(err)
		}
		store.liveClock = func() time.Time { return now }
		t.Cleanup(func() {
			if err := store.Close(); err != nil {
				t.Error(err)
			}
		})
		return store
	}
	return open(), open(), requests
}

func directLiveTestCheckPruning(t *testing.T, store *DuckLakeStore, project string, requests *directLiveTestRequests) {
	t.Helper()
	ctx := t.Context()
	p, release, err := store.LeaseProject(ctx, project)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	files := directLiveTestRows(t, p.DB, `SELECT data_file FROM ducklake_list_files('lake','current_events')`)
	if len(files) != 3 {
		t.Fatalf("pruning fixture has %d event files, want 3", len(files))
	}
	requests.mu.Lock()
	clear(requests.objects)
	requests.mu.Unlock()
	var value string
	// Two event files share January 2026. A predicate on id alone cannot prune
	// on partition values. Reading properties defeats metadata-only aggregates.
	if err := p.DB.QueryRowContext(ctx, `SELECT properties FROM lake.current_events WHERE id=10`).Scan(&value); err != nil || !strings.Contains(value, "éclair") {
		t.Fatalf("Go event filter returned %q, %v", value, err)
	}
	requests.mu.Lock()
	defer requests.mu.Unlock()
	read := 0
	for _, file := range files {
		if requests.objects[strings.TrimPrefix(file, "s3://")] > 0 {
			read++
		}
	}
	if read != 1 {
		t.Fatalf("DuckDB accessed %d of %d Go-written event files with id=10", read, len(files))
	}
	t.Logf("DuckDB accessed %d of %d Go-written event files with an id predicate and no partition predicate", read, len(files))
}
