package porcupine

import (
	"context"
	"encoding/json"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/olup/porcupine/internal/auth"
	lakeapi "github.com/olup/porcupine/internal/lake"
)

func TestDuckLakeS3SharedPostgresHostedCorrectionRecovery(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx := t.Context()
	fixture, dsn := nativeS3Fixture(t), sharedPostgresDSN(t)
	writer, writerHTTP, closeWriter := hostedCleanupWorker(t, hostedJourneyConfig(t, dsn, fixture))
	reader, _, closeReader := hostedCleanupWorker(t, hostedJourneyConfig(t, dsn, fixture))
	project, _ := sharedJourneyProject(t, writerHTTP.URL, defaultTenantID, "hosted corrections")
	editOnly, _ := sharedJourneyKey(t, writerHTTP.URL, project, []string{"events:edit"})
	perms := []string{"events:read", "events:edit", "events:delete"}
	actor, _ := sharedJourneyKey(t, writerHTTP.URL, project, perms)
	actorCtx := context.WithValue(ctx, actorContextKey{}, auth.Principal{ID: actor, Projects: []string{project}, Permissions: perms})
	editOnlyCtx := context.WithValue(ctx, actorContextKey{}, auth.Principal{ID: editOnly, Projects: []string{project}, Permissions: []string{"events:edit"}})
	fa, fb := writer.hosted.flusher, reader.hosted.flusher
	uuids := []string{hostedCleanupWrite(t, writer, project, "first"), hostedCleanupWrite(t, writer, project, "second")}
	untouched := hostedCleanupWrite(t, writer, project, "untouched")
	key := lakeapi.ProjectWriteKey{SourceID: fa.native.Config.SharedSourceID, ProjectID: project}
	scope, err := fa.native.LookupHostedProjectExisting(ctx, key)
	if err != nil {
		t.Fatal(err)
	}

	corrected := json.RawMessage(`{"plan":"corrected"}`)
	var targets []eventCorrectionTarget
	for _, uuid := range uuids {
		head, err := fa.native.LoadHostedEvent(ctx, scope, uuid)
		if err != nil {
			t.Fatal(err)
		}
		head.OriginalSnapshot, err = lakeapi.OriginalSnapshot(head.Event)
		if err != nil {
			t.Fatal(err)
		}
		head.Properties = corrected
		targets = append(targets, eventCorrectionTarget{ExpectedRevision: head.Revision, Projection: head})
	}
	var selections atomic.Int32
	selectTargets := func(context.Context) ([]eventCorrectionTarget, error) {
		selections.Add(1)
		return targets, nil
	}
	keyHash, requestHash := hash("correction"), hash("confirmed correction")
	rollbackDigest := hash("rollback")
	_, err = fa.acceptEventCorrectionsHosted(editOnlyCtx, project, keyHash, requestHash, rollbackDigest, selectTargets, writer.authorizeHostedMutation)
	mutationErrorStatus(t, err, 403)

	type acceptance struct {
		response EventCorrectionResponse
		err      error
	}
	begin, responses := make(chan struct{}), make(chan acceptance, 2)
	for _, worker := range []*Service{writer, reader} {
		go func() {
			<-begin
			response, err := worker.hosted.flusher.acceptEventCorrectionsHosted(actorCtx, project, keyHash, requestHash, rollbackDigest, selectTargets, worker.authorizeHostedMutation)
			responses <- acceptance{response, err}
		}()
	}
	close(begin)
	var id string
	for range 2 {
		result := <-responses
		r := result.response
		if result.err != nil || r.ProjectID != project || r.State != "pending" || r.MatchedCount != len(uuids) ||
			r.AppliedCount != 0 || r.FailedCount != 0 || r.MutationID == "" || id != "" && id != r.MutationID {
			t.Fatal("concurrent correction acceptance", r, result.err)
		}
		id = r.MutationID
	}
	if selections.Load() != 1 {
		t.Fatal("concurrent retries selected events more than once", selections.Load())
	}
	_, err = fb.hostedEventDeletionStatus(ctx, project, id)
	mutationErrorStatus(t, err, 404)
	_, err = fb.hostedMutationStatus(ctx, project, id)
	mutationErrorStatus(t, err, 404)
	count := len(targets)
	deletion := &EventsDeleteInput{ID: project, Body: EventsDeleteBody{ExpectedCount: &count}}
	_, err = fb.deleteEventsHosted(actorCtx, deletion, keyHash, requestHash, func(context.Context) ([]eventDeletionTarget, error) {
		t.Fatal("confirmation under a different operation reused the correction key")
		return nil, nil
	}, reader.authorizeHostedMutation)
	mutationErrorStatus(t, err, 409)
	_, err = fb.acceptEventCorrectionsHosted(actorCtx, project, keyHash, hash("different correction"), rollbackDigest, selectTargets, reader.authorizeHostedMutation)
	mutationErrorStatus(t, err, 409)
	_, err = fb.acceptEventCorrectionsHosted(actorCtx, project, keyHash, requestHash, hash("different rollback"), selectTargets, reader.authorizeHostedMutation)
	mutationErrorStatus(t, err, 409)
	pending, err := fb.hostedEventCorrectionStatus(ctx, project, id)
	if err != nil || pending.State != "pending" || len(pending.Changes) != 0 {
		t.Fatal("read pending correction on another worker", pending, err)
	}
	for i, uuid := range uuids {
		visible, pending, err := fb.currentHostedEvent(ctx, project, uuid)
		if err != nil || !pending || visible.Revision != 1 || string(visible.Properties) != string(corrected) {
			t.Fatal("pending event omitted the correction", visible, pending, err)
		}
		var phase string
		var opened bool
		traced := lakeapi.WithHostedQueryTrace(ctx, func(name string, _ uint64) {
			phase = name
			opened = opened || name == "engine_publish"
		})
		native, err := fb.native.LoadHostedEvent(traced, scope, uuid)
		if err != nil {
			t.Fatalf("read native event %s on the second worker before the commit (engine phase %q): %v", uuid, phase, err)
		}
		if i == 0 && !opened {
			t.Fatalf("first native read did not open the second worker's engine (engine phase %q)", phase)
		}
		if native.Revision != 0 || string(native.Properties) != "{}" {
			t.Fatalf("acceptance changed native event %s before the commit: revision=%d properties=%s", uuid, native.Revision, native.Properties)
		}
	}
	other, pendingEvent, err := fb.currentHostedEvent(ctx, project, untouched)
	if err != nil || pendingEvent || other.Revision != 0 {
		t.Fatal("unrelated head marked as pending", other, pendingEvent, err)
	}

	var proof lakeapi.NativeCommitEvidence
	err = fa.withHostedMutationProject(ctx, project, func(ctx context.Context, session *lakeapi.ProjectWriteSession, scope lakeapi.HostedProjectScope, tenant string) error {
		fence := session.Fence(scope.StreamID)
		if err := fa.native.AdvanceWriteFence(ctx, fence); err != nil {
			return err
		}
		i, err := hostedMutationBy(ctx, fa.publisher.control, scope, tenant, "mutation_id", id)
		if err != nil {
			return err
		}
		body, err := fa.publisher.readHostedMutation(ctx, i)
		if err != nil {
			return err
		}
		proof, err = fa.native.CommitHostedMutation(ctx, fence, body)
		return err
	})
	if err != nil || proof.Mutation == nil || proof.Mutation.Deleted || proof.Mutation.ErrorCode != "" ||
		proof.Mutation.MatchedCount == nil || *proof.Mutation.MatchedCount != len(uuids) || proof.AcceptedLive != 0 || proof.AcceptedImport != 0 {
		t.Fatal("native correction proof", proof, err)
	}
	if _, err := fa.publisher.control.ExecContext(ctx, "UPDATE access_keys SET revoked_at=$1 WHERE id=$2", now(), actor); err != nil {
		t.Fatal(err)
	}

	closeWriter()
	closeReader()
	restarted, restartedHTTP, _ := hostedCleanupWorker(t, hostedJourneyConfig(t, dsn, fixture))
	f := restarted.hosted.flusher
	if err := f.withHostedMutationCut(ctx, project, func(_ context.Context, _ *lakeapi.ProjectWriteSession, got lakeapi.HostedProjectScope, _ string, cut int64) error {
		if got != scope || cut != 1 {
			t.Fatalf("snapshot cut missed the accepted correction: scope=%v cut=%d", got, cut)
		}
		return nil
	}); err != nil {
		t.Fatal("recover native correction on a cold worker", err)
	}
	settled, err := f.hostedEventCorrectionStatus(ctx, project, id)
	if err != nil || settled.State != "applied" || settled.MatchedCount != len(uuids) || settled.AppliedCount != len(uuids) ||
		settled.FailedCount != 0 || len(settled.Changes) != len(uuids) || settled.AppliedAt == "" || settled.rollbackDigest != rollbackDigest {
		t.Fatal("recovered correction status", settled, err)
	}
	for _, uuid := range uuids {
		visible, pending, err := f.currentHostedEvent(ctx, project, uuid)
		if err != nil || pending || visible.Revision != 1 || string(visible.Properties) != string(corrected) {
			t.Fatal("applied event lost after restart", visible, pending, err)
		}
		found := false
		for _, change := range settled.Changes {
			found = found || change.UUID == uuid && change.Revision == "1"
		}
		if !found {
			t.Fatal("applied status omitted change", uuid, settled)
		}
	}
	after, err := f.native.PendingNativeEffects(ctx, scope, proof.Sequence-1, 2)
	if err != nil || after.NativeHighWater != proof.Sequence || after.AcknowledgedThrough != proof.Sequence || len(after.Evidence) != 1 ||
		after.Evidence[0].ProofFingerprint != proof.ProofFingerprint {
		t.Fatal("recovery changed the original native outcome", after, err)
	}
	_, err = f.acceptEventCorrectionsHosted(actorCtx, project, keyHash, requestHash, rollbackDigest, selectTargets, restarted.authorizeHostedMutation)
	mutationErrorStatus(t, err, 403)
	if selections.Load() != 1 {
		t.Fatal("unauthorized or conflicting request selected events", selections.Load())
	}
	_, readToken := sharedJourneyKey(t, restartedHTTP.URL, project, []string{"events:read"})
	_, editToken := sharedJourneyKey(t, restartedHTTP.URL, project, []string{"events:read", "events:edit"})
	assertPlanCount := func(plan string) {
		t.Helper()
		result := sharedJourneyQuery(t, restartedHTTP.URL, project, readToken,
			"SELECT count(*) AS total FROM events WHERE json_extract_string(properties, '$.plan') = '"+plan+"'", http.StatusOK)
		if rows := result["result"].(map[string]any)["data"].([]any); len(rows) != 1 || rows[0].(map[string]any)["total"] != "2" {
			t.Fatal("SQL readers could not see the expected plan", plan, result)
		}
	}
	assertPlanCount("corrected")

	path := "/api/v1/projects/" + project + "/event-corrections"
	post := func(path string, body map[string]any, status int) map[string]any {
		t.Helper()
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		return sharedJourneyHTTP(t, restartedHTTP.URL, http.MethodPost, path, editToken, raw, nil, status)
	}
	body := map[string]any{
		"where": "json_extract_string(properties, '$.plan') = $plan", "parameters": map[string]string{"plan": "corrected"},
		"properties_sql": "json_object('plan', 'edited')", "dry_run": true, "include_rollback": true,
	}
	preview := post(path, body, http.StatusOK)
	rollback, ok := preview["rollback"].([]any)
	if preview["state"] != "preview" || preview["matched_count"] != float64(2) || !ok || len(rollback) != len(uuids) {
		t.Fatal("hosted SQL preview", preview)
	}
	delete(body, "dry_run")
	delete(body, "include_rollback")
	body["preview_digest"], body["idempotency_key"] = preview["preview_digest"], "sql-correction"
	settle := func(accepted map[string]any) string {
		t.Helper()
		id, ok := accepted["mutation_id"].(string)
		if !ok || id == "" || accepted["state"] != "pending" || accepted["matched_count"] != float64(2) {
			t.Fatal("hosted SQL acceptance", accepted)
		}
		if err := f.RecoverProject(ctx, key); err != nil {
			t.Fatal("settle SQL correction", err)
		}
		status := sharedJourneyHTTP(t, restartedHTTP.URL, http.MethodGet, path+"/"+id, readToken, nil, nil, http.StatusOK)
		changes, ok := status["changes"].([]any)
		if status["state"] != "applied" || status["applied_count"] != float64(2) || !ok || len(changes) != len(uuids) {
			t.Fatal("hosted SQL correction status", status)
		}
		return id
	}
	sqlCorrection := settle(post(path, body, http.StatusAccepted))
	assertPlanCount("edited")
	settle(post(path+"/"+sqlCorrection+"/undo", map[string]any{"idempotency_key": "sql-undo", "rollback": rollback}, http.StatusAccepted))
	assertPlanCount("corrected")
	if replay := post(path, body, http.StatusAccepted); replay["mutation_id"] != sqlCorrection || replay["state"] != "applied" {
		t.Fatal("hosted confirmation lost its receipt after undo", replay)
	}
}
