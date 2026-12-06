package porcupine

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/olup/porcupine/internal/acceptance"
	"github.com/olup/porcupine/internal/auth"
	eventapi "github.com/olup/porcupine/internal/event"
	"github.com/olup/porcupine/internal/importer"
	lakeapi "github.com/olup/porcupine/internal/lake"
	"github.com/olup/porcupine/internal/output"
)

func TestDuckLakeS3SharedPostgresHostedMutationRecovery(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	storage := nativeS3Fixture(t)
	a, b := sharedNativeJourneyPair(t, storage)
	for _, n := range []*sharedJourneyNode{a, b} {
		n.service.usage.cancel()
		<-n.service.usage.done
		store := n.service.lake
		coordinator, err := lakeapi.NewPostgresProjectCoordinator(n.service.control, lakeapi.DefaultProjectCoordinatorConfig())
		if err != nil {
			t.Fatal(err)
		}
		f, err := newHostedLiveFlusherFixture(n.service.control, store, coordinator, n.service.usage.store)
		if err != nil {
			t.Fatal(err)
		}
		n.service.hostedMutations = f
	}
	fa, fb := a.service.hostedMutations, b.service.hostedMutations
	project, _ := sharedJourneyProject(t, a.host.URL, defaultTenantID, "mutations A")
	otherTenant := sharedJourneyHTTP(t, b.host.URL, "POST", "/api/v1/tenants", adminToken, []byte(`{"name":"Mutation tenant B"}`), nil, 201)["tenant"].(map[string]any)["id"].(string)
	other, _ := sharedJourneyProject(t, b.host.URL, otherTenant, "mutations B")
	actor, token := sharedJourneyKey(t, a.host.URL, project, []string{"events:read", "events:edit", "events:delete"})
	actorContext := context.WithValue(t.Context(), actorContextKey{}, auth.Principal{ID: actor, Projects: []string{project}, Permissions: []string{"events:read", "events:edit", "events:delete"}})
	ctx := t.Context()
	scope, err := fa.native.InitializeHostedProject(ctx, lakeapi.ProjectWriteKey{SourceID: fa.native.Config.SharedSourceID, ProjectID: project})
	if err != nil {
		t.Fatal(err)
	}
	otherScope, err := fb.native.InitializeHostedProject(ctx, lakeapi.ProjectWriteKey{SourceID: fb.native.Config.SharedSourceID, ProjectID: other})
	if err != nil {
		t.Fatal(err)
	}
	limits := output.PipelineDemand{References: 10, QueuedBytes: 1 << 20, MetadataRows: 100, ArtifactBytes: 1 << 20, ProofSlots: 2}
	if err := fa.publisher.transaction(ctx, func(tx *sql.Tx) error {
		for _, v := range [][2]string{{"tenant", defaultTenantID}, {"tenant", otherTenant}, {"project", project}, {"project", other}} {
			if err := fa.publisher.effects.ConfigureCapacityTx(ctx, tx, v[0], v[1], limits); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	uuid, laterUUID := eventapi.NewID(), eventapi.NewID()
	live := func(project, uuid string) acceptance.FlushBatch {
		e := eventapi.Event{ProjectID: project, UUID: uuid, Event: "original", DistinctID: "browser", Properties: json.RawMessage(`{"private":true}`), Context: json.RawMessage(`{}`), Timestamp: "2026-11-17T01:00:00Z", ReceivedAt: time.Now().UTC().Format(time.RFC3339Nano)}
		return acceptance.FlushBatch{ID: eventapi.NewID(), ProjectID: project, Events: []acceptance.BufferedEvent{{Input: acceptance.Input{Event: e}, AdmittedAt: time.Now().UTC()}}}
	}
	for _, batch := range []acceptance.FlushBatch{live(project, uuid), live(project, laterUUID), live(other, uuid)} {
		if err := fa.FlushLive(ctx, batch); err != nil {
			t.Fatal(err)
		}
	}
	_, err = a.service.editEvent(actorContext, mutationEdit(other, uuid, "forbidden", "0"))
	mutationErrorStatus(t, err, 403)
	edit := mutationEdit(project, uuid, "first", "0")
	// Settle the last live proof before modeling a pre-cutover catalog. The
	// upgrade must preserve its original stream, proofs, and acknowledgment.
	if err := fa.RecoverProject(ctx, scope.Key); err != nil {
		t.Fatal(err)
	}
	prior, err := fa.native.PendingNativeEffects(ctx, scope, 0, 10)
	if err != nil || prior.NativeHighWater != 2 || prior.AcknowledgedThrough != 2 {
		t.Fatal(prior, err)
	}
	seedLegacyHostedMutationCatalog(t, fa.native, scope, prior)
	_, err = a.service.editEvent(actorContext, edit)
	mutationErrorStatus(t, err, 503)
	updatedScope, err := fa.native.InitializeHostedProject(ctx, scope.Key)
	if err != nil || updatedScope != scope {
		t.Fatal(updatedScope, err)
	}
	upgraded, err := fa.native.PendingNativeEffects(ctx, scope, 0, 10)
	if err != nil || !reflect.DeepEqual(upgraded, prior) {
		t.Fatal("catalog upgrade changed existing live proofs", upgraded, prior, err)
	}
	first, err := a.service.editEvent(actorContext, edit)
	if err != nil || first.Body.State != "pending" || first.Body.Revision != "1" {
		t.Fatal(first, err)
	}
	repeat, err := b.service.editEvent(actorContext, edit)
	if err != nil || repeat.Body != first.Body {
		t.Fatal(repeat, err)
	}
	requestBody, err := json.Marshal(edit.Body)
	if err != nil {
		t.Fatal(err)
	}
	httpRetry := sharedJourneyHTTP(t, a.host.URL, "PATCH", "/api/v1/projects/"+project+"/events/"+uuid, token, requestBody, nil, 202)
	if httpRetry["mutation_id"] != first.Body.MutationID || httpRetry["revision"] != "1" || httpRetry["state"] != "pending" {
		t.Fatal(httpRetry)
	}
	sharedJourneyHTTP(t, b.host.URL, "PATCH", "/api/v1/projects/"+other+"/events/"+uuid, token, requestBody, nil, 403)
	changed := mutationEdit(project, uuid, "first", "0")
	changed.Body.Snapshot.Properties["amount"] = 43
	_, err = b.service.editEvent(actorContext, changed)
	mutationErrorStatus(t, err, 409)
	_, err = a.service.editEvent(actorContext, mutationEdit(project, laterUUID, "blocked", "0"))
	mutationErrorStatus(t, err, 409)
	current, err := b.service.getEvent(actorContext, &EventGetInput{ID: project, UUID: uuid})
	if err != nil || !current.Body.Pending || current.Body.Event.Event != "corrected" {
		t.Fatal(current, err)
	}
	before, err := fb.native.LoadHostedEvent(ctx, scope, uuid)
	if err != nil || before.Event.Event != "original" {
		t.Fatal(before, err)
	}
	i, err := hostedMutationBy(ctx, fa.publisher.control, scope, defaultTenantID, "mutation_id", first.Body.MutationID)
	if err != nil {
		t.Fatal(err)
	}
	body, err := fa.publisher.readHostedMutation(ctx, i)
	if err != nil || body.Projection.OriginalSnapshot == "" || body.Projection.ID != before.ID {
		t.Fatal(body, err)
	}
	if _, err := fa.publisher.objects.ReadImmutableEffectObject(ctx, scope, i.body); err == nil {
		t.Fatal("effect storage accepted a mutation object")
	}
	if _, err := fa.publisher.objects.ReadImmutableMutationObject(ctx, otherScope, i.body); err == nil {
		t.Fatal("mutation storage accepted the other project's object")
	}
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := storage.client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(storage.storage.Bucket), Key: aws.String(i.body.Key)}); err != nil {
		t.Fatal(err)
	}
	_, err = b.service.getEvent(actorContext, &EventGetInput{ID: project, UUID: laterUUID})
	mutationErrorStatus(t, err, 503)
	if restored, err := fa.publisher.objects.PutImmutableMutationObject(ctx, scope, i.id, raw); err != nil || restored != i.body {
		t.Fatal("restore immutable staging body", restored, err)
	}
	var rawProof lakeapi.NativeCommitEvidence
	var commitFence lakeapi.ProjectWriteFence
	err = fa.withHostedMutationProject(ctx, project, func(ctx context.Context, session *lakeapi.ProjectWriteSession, scope lakeapi.HostedProjectScope, _ string) error {
		commitFence = session.Fence(scope.StreamID)
		if err := fa.native.AdvanceWriteFence(ctx, commitFence); err != nil {
			return err
		}
		var err error
		rawProof, err = fa.native.CommitHostedMutation(ctx, commitFence, body)
		return err
	})
	if err != nil || rawProof.Sequence != 3 || rawProof.AcceptedLive != 0 || rawProof.Totals[0].Live != 2 {
		t.Fatal(rawProof, err)
	}
	// A cold worker publishes the original after native response loss. Lose the
	// returned PostgreSQL COMMIT response after the receipt and cursor commit.
	var losePublication atomic.Bool
	lostDB, err := installLostHostedCommit(b.controlDSN, fb.publisher, &losePublication, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer lostDB.Close()
	recoveryCoordinator, err := lakeapi.NewPostgresProjectCoordinator(lostDB, lakeapi.DefaultProjectCoordinatorConfig())
	if err != nil {
		t.Fatal(err)
	}
	fb.coordinator = recoveryCoordinator
	losePublication.Store(true)
	if err := fb.recoverProject(ctx, scope.Key); err != nil || losePublication.Load() {
		t.Fatal("mutation publication response was not resolved", err)
	}
	after, err := b.service.getEventMutation(actorContext, &EventMutationInput{ID: project, MutationID: first.Body.MutationID})
	if err != nil || after.Body.State != "applied" {
		t.Fatal(after, err)
	}
	_, err = b.service.getEventMutation(actorContext, &EventMutationInput{ID: other, MutationID: first.Body.MutationID})
	mutationErrorStatus(t, err, 404)
	parser, err := fb.publisher.objects.PutImmutableImportCheckpoint(ctx, scope, "history", "events", []byte(`{"generation":1}`))
	if err != nil {
		t.Fatal(err)
	}
	imported := eventapi.Event{ProjectID: project, UUID: eventapi.NewID(), Event: "imported", DistinctID: "history", SourceID: "archive", Properties: json.RawMessage(`{}`), Context: json.RawMessage(`{}`), Timestamp: "2026-11-17T01:00:00Z"}
	historical, err := fb.CommitImport(ctx, lakeapi.ImportChunkInput{
		Key:      lakeapi.ImportChunkKey{Scope: scope, JobID: "history", FileID: "events", ExpectedEnd: 1, Phase: "bytes"},
		TenantID: defaultTenantID, ManifestSHA256: hash("manifest"), SourceID: "archive", Format: "native", InputSHA256: hash("archive byte"),
		Parser: parser, LineNumber: 1, Parsed: importer.ImportCounts{Rows: 1},
		Candidates: []lakeapi.ImportCandidate{{Position: 1, Row: importer.Row{Kind: "events", Event: imported}}},
	})
	if err != nil || historical.Sequence != 4 || historical.AcceptedImport != 1 {
		t.Fatal(historical, err)
	}
	assertDeleteGate := func(project string, want bool) {
		t.Helper()
		err := fb.withHostedMutationProject(ctx, project, func(ctx context.Context, session *lakeapi.ProjectWriteSession, scope lakeapi.HostedProjectScope, tenant string) error {
			return session.RunControlTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
				blocked, err := hostedReadyDelete(ctx, tx, scope, tenant)
				if err == nil && blocked != want {
					t.Fatalf("sender delete gate for %s = %v, want %v", project, blocked, want)
				}
				return err
			})
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	assertDeleteGate(project, false)
	pendingDelete, err := a.service.deleteEvent(actorContext, &EventDeleteInput{ID: project, UUID: uuid, Body: EventDeleteBody{ExpectedRevision: "1", IdempotencyKey: "delete"}})
	if err != nil || pendingDelete.Body.State != "pending" {
		t.Fatal(pendingDelete, err)
	}
	assertDeleteGate(project, true)
	assertDeleteGate(other, false)
	_, err = b.service.getEvent(actorContext, &EventGetInput{ID: project, UUID: uuid})
	mutationErrorStatus(t, err, 410)
	if err := fb.RecoverProject(ctx, scope.Key); !errors.Is(err, errHostedMutationBusy) {
		t.Fatal("delete bypassed sender cancellation gate", err)
	}
	if err := fb.withHostedMutationCut(ctx, project, func(context.Context, *lakeapi.ProjectWriteSession, lakeapi.HostedProjectScope, string, int64) error {
		t.Fatal("snapshot selection bypassed Ready delete")
		return nil
	}); !errors.Is(err, errHostedMutationBusy) {
		t.Fatal("Ready delete did not block snapshot selection", err)
	}
	otherEvent, err := fb.native.LoadHostedEvent(ctx, otherScope, uuid)
	if err != nil || otherEvent.Event.Event != "original" || otherEvent.Revision != 0 {
		t.Fatal(otherEvent, err)
	}

	// A revoked producer cannot receive a new acceptance, but its Ready delete
	// still drains on the worker after the sender cancellation transaction is wired.
	if _, err := fa.publisher.control.ExecContext(ctx, "UPDATE access_keys SET revoked_at=$1 WHERE id=$2", now(), actor); err != nil {
		t.Fatal(err)
	}
	var deletionParticipantCalled bool
	fb.publisher.cancelMutationWebhook = func(_ context.Context, _ *sql.Tx, got output.PipelineScope, tenant, target string) error {
		if got != pipelineScope(scope) || tenant != defaultTenantID || target != uuid {
			t.Fatal(got, tenant, target)
		}
		deletionParticipantCalled = true
		return nil
	}
	if err := fb.withHostedMutationCut(ctx, project, func(ctx context.Context, _ *lakeapi.ProjectWriteSession, s lakeapi.HostedProjectScope, tenant string, cut int64) error {
		if s != scope || tenant != defaultTenantID || cut != 2 || !deletionParticipantCalled {
			t.Fatal(s, tenant, cut, deletionParticipantCalled)
		}
		visible, err := fb.native.LoadHostedEvent(ctx, scope, uuid)
		if err == nil && !visible.IsDeleted {
			t.Fatal("snapshot cut preceded native delete")
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	assertDeleteGate(project, false)
	tombstone, err := fb.native.LoadHostedEvent(ctx, scope, uuid)
	if err != nil || !tombstone.IsDeleted || tombstone.Revision != 2 || tombstone.ID != before.ID {
		t.Fatal(tombstone, err)
	}
	replay, err := fb.native.CommitHostedMutation(ctx, commitFence, body)
	if err != nil || !reflect.DeepEqual(replay, rawProof) {
		t.Fatal("original edit outcome changed after delete", replay, err)
	}
	body.Projection.DistinctID = "altered"
	if _, err := fb.native.CommitHostedMutation(ctx, commitFence, body); !errors.Is(err, lakeapi.ErrHostedMutationConflict) {
		t.Fatal("changed native input bypassed the original fingerprint", err)
	}
	body.MutationID = eventapi.NewID()
	if _, err := fb.native.CommitHostedMutation(ctx, commitFence, body); !errors.Is(err, lakeapi.ErrProjectWriteFenceStale) {
		t.Fatal("stale fence authorized a new mutation", err)
	}
	if err := fa.FlushLive(ctx, live(project, uuid)); err != nil {
		t.Fatal(err)
	}
	page, err := fb.native.PendingNativeEffects(ctx, scope, 2, 5)
	if err != nil || len(page.Evidence) != 3 || page.NativeHighWater != 5 || page.AcknowledgedThrough != 5 ||
		page.Evidence[0].Kind != lakeapi.NativeCommitMutation || page.Evidence[1].Kind != lakeapi.NativeCommitImport || page.Evidence[2].Kind != lakeapi.NativeCommitMutation ||
		page.Evidence[2].Totals[0].Live != 2 || page.Evidence[2].Totals[0].Import != 1 {
		t.Fatal(page, err)
	}
	revokeActor, _ := sharedJourneyKey(t, a.host.URL, project, []string{"events:edit"})
	revokeContext := context.WithValue(ctx, actorContextKey{}, auth.Principal{ID: revokeActor, Projects: []string{project}, Permissions: []string{"events:edit"}})
	var checks int
	request := mutationEdit(project, laterUUID, "revoked-during-put", "0")
	normalized, err := validateEventSnapshotActor(request.Body.Snapshot, true)
	if err != nil {
		t.Fatal(err)
	}
	keyHash := hash(request.Body.IdempotencyKey)
	_, err = fa.acceptHostedMutation(revokeContext, project, laterUUID, "edit", keyHash, hash("revoked request"), 0, &normalized, func(ctx context.Context, tx *sql.Tx, project, tenant, operation string) error {
		checks++
		if checks == 2 {
			staging, err := hostedMutationBy(ctx, fa.publisher.control, scope, defaultTenantID, "key_hash", keyHash)
			if err != nil || staging.state != "staging" {
				t.Fatal(staging, err)
			}
			if _, err := fa.publisher.readHostedMutation(ctx, staging); err != nil {
				t.Fatal("Ready authorization check preceded immutable PUT", err)
			}
			if _, err := fa.publisher.control.ExecContext(ctx, "UPDATE access_keys SET revoked_at=$1 WHERE id=$2", now(), revokeActor); err != nil {
				t.Fatal(err)
			}
		}
		return a.service.authorizeHostedMutation(ctx, tx, project, tenant, operation)
	})
	mutationErrorStatus(t, err, 403)
	var held, order int
	if err := fa.publisher.control.QueryRowContext(ctx, `SELECT count(*),coalesce(sum(acceptance_order),0)
FROM hosted_mutation_intents WHERE project_id=$1 AND key_hash=$2 AND state='aborted' AND body_bytes>0`, project, keyHash).Scan(&held, &order); err != nil || held != 1 || order != 0 {
		t.Fatal("revoked upload lost ownership or became accepted", held, order, err)
	}

	external := newExternalAuthFixture(t)
	audience := external.s.resources.apiResource
	signed := external.token(t, "hosted-producer", defaultTenantID, "events:edit", audience, project)
	grant, err := external.s.resources.external.Verify(ctx, signed, audience, external.s.clock())
	if err != nil {
		t.Fatal(err)
	}
	outside := context.WithValue(ctx, actorContextKey{}, grant.Principal())
	checks = 0
	keyHash = hash("expired-during-put")
	_, err = fa.acceptHostedMutation(outside, project, laterUUID, "edit", keyHash, hash("external request"), 0, &normalized, func(ctx context.Context, tx *sql.Tx, project, tenant, operation string) error {
		checks++
		if checks == 2 {
			external.now.Store(external.clock.Add(6 * time.Minute).UnixMilli())
		}
		return external.s.authorizeHostedMutation(ctx, tx, project, tenant, operation)
	})
	mutationErrorStatus(t, err, 401)
	if _, err := hostedMutationBy(ctx, fa.publisher.control, scope, defaultTenantID, "key_hash", keyHash); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal("expired external intent became accepted", err)
	}

	_, err = b.service.editEvent(actorContext, edit)
	mutationErrorStatus(t, err, 403)

	priorSeal, err := fb.native.PendingNativeEffects(ctx, scope, 0, 20)
	if err != nil || priorSeal.AcknowledgedThrough != priorSeal.NativeHighWater {
		t.Fatalf("pre-seal history not acknowledged: %+v %v", priorSeal, err)
	}
	readyActor, _ := sharedJourneyKey(t, a.host.URL, project, []string{"events:edit"})
	readyContext := context.WithValue(ctx, actorContextKey{}, auth.Principal{ID: readyActor, Projects: []string{project}, Permissions: []string{"events:edit"}})
	ready, err := a.service.editEvent(readyContext, mutationEdit(project, laterUUID, "ready-at-project-fence", "0"))
	if err != nil || ready.Body.State != "pending" {
		t.Fatal(ready, err)
	}
	for _, node := range []*sharedJourneyNode{a, b} {
		node.service.deletionCancel()
		<-node.service.deletionDone
	}
	if err := a.service.beginControlProjectDeletion(ctx, project); err != nil {
		t.Fatal(err)
	}
	// Background compaction may still own an activity ticket when deletion
	// closes admission. Sealing must wait for that legitimate drain, then
	// settle the accepted mutation; it must not bypass the activity fence.
	sealCtx, cancelSeal := context.WithTimeout(ctx, 15*time.Second)
	defer cancelSeal()
	for {
		err := fb.sealDeletedProject(sealCtx, scope.Key)
		if err == nil {
			break
		}
		if !errors.Is(err, errHostedProjectBusy) {
			t.Fatal("seal did not settle an accepted mutation", err)
		}
		select {
		case <-sealCtx.Done():
			t.Fatal("project activity did not drain before sealing", sealCtx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	settled, err := hostedMutationBy(ctx, a.service.control, scope, defaultTenantID, "mutation_id", ready.Body.MutationID)
	if err != nil || settled.state != "applied" {
		t.Fatal(settled.state, err)
	}
	page, err = fb.native.PendingNativeEffects(ctx, scope, priorSeal.NativeHighWater, 1)
	if err != nil || page.NativeHighWater != priorSeal.NativeHighWater+1 || page.AcknowledgedThrough != page.NativeHighWater || len(page.Evidence) != 1 || page.Evidence[0].OperationID != ready.Body.MutationID {
		t.Fatal(page, err)
	}
	_, err = b.service.editEvent(readyContext, edit)
	mutationErrorStatus(t, err, 503)
}

func seedLegacyHostedMutationCatalog(t *testing.T, native *lakeapi.DuckLakeStore, scope lakeapi.HostedProjectScope, prior lakeapi.NativeEvidencePage) {
	t.Helper()
	ctx := t.Context()
	project, release, err := native.LeaseProject(ctx, scope.Key.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	pg, err := native.SharedCatalog.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer pg.Rollback()
	legacy, err := project.DB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer legacy.Rollback()

	// Restore the guard and original proof rows as a schema-5 writer stored them.
	var epoch, generation int64
	var nonce, tenant string
	if err := pg.QueryRowContext(ctx, `SELECT fence_epoch,fence_nonce,generation,tenant_id
FROM pc_native_hosted_streams WHERE source_id=$1 AND project_id=$2 AND stream_id=$3`,
		scope.Key.SourceID, scope.Key.ProjectID, scope.StreamID).Scan(&epoch, &nonce, &generation, &tenant); err != nil {
		t.Fatal(err)
	}
	if _, err := legacy.ExecContext(ctx, `UPDATE lake.hosted_write_guard SET fence_epoch=?,fence_nonce=?,generation=?,
next_effect_seq=?,ack_effect_seq=?,tenant_id=? WHERE id=1`, epoch, nonce, generation, prior.NativeHighWater, prior.AcknowledgedThrough, tenant); err != nil {
		t.Fatal(err)
	}
	totalsByDay := make(map[string]lakeapi.NativeSourceTotals)
	for _, proof := range prior.Evidence {
		raw, err := json.Marshal(proof)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := legacy.ExecContext(ctx, `INSERT INTO lake.native_commit_proofs
(proof_version,effect_seq,operation_id,input_fingerprint,proof_fingerprint,kind,evidence_json) VALUES(1,?,?,?,?,?,?)`,
			proof.Sequence, proof.OperationID, proof.InputFingerprint, proof.ProofFingerprint, string(proof.Kind), string(raw)); err != nil {
			t.Fatal(err)
		}
		totalsByDay[proof.Totals[0].Day] = proof.Totals[0]
	}
	for _, totals := range totalsByDay {
		if _, err := legacy.ExecContext(ctx, `INSERT INTO lake.native_usage_totals VALUES(?,?,?,?)`, totals.Day, totals.Revision, totals.Live, totals.Import); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := legacy.ExecContext(ctx, `UPDATE lake.schema_version SET version=5`); err != nil {
		t.Fatal(err)
	}
	if err := legacy.Commit(); err != nil {
		t.Fatal(err)
	}
	for _, table := range []string{"pc_native_hosted_proofs", "pc_native_hosted_streams"} {
		if _, err := pg.ExecContext(ctx, `DELETE FROM `+table+` WHERE source_id=$1 AND project_id=$2 AND stream_id=$3`,
			scope.Key.SourceID, scope.Key.ProjectID, scope.StreamID); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := pg.ExecContext(ctx, `DROP TRIGGER pc_native_hosted_commit ON `+lakeapi.SharedNativeSchema(scope.CatalogID)+`.ducklake_snapshot_changes`); err != nil {
		t.Fatal(err)
	}
	if err := pg.Commit(); err != nil {
		t.Fatal(err)
	}
}
