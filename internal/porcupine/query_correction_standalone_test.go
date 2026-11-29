package porcupine

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strconv"
	"testing"
)

func TestJournalCorrectionMigrationPreservesDeletions(t *testing.T) {
	t.Parallel()
	db, err := openLocalSQLite(filepath.Join(t.TempDir(), "journal.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := t.Context()
	v12 := journalSchema
	v12.steps = journalSchema.steps[:12]
	if err := migrateSQLite(ctx, db, v12); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `
INSERT INTO tenants(id,name,created_at,hot_query_max_concurrent,hot_query_timeout_ms,hot_query_max_rows,hot_query_max_result_bytes)
VALUES('tenant','Example','then',1,3000,100,1024);
INSERT INTO projects(id,tenant_id,name,created_at) VALUES('project','tenant','Example','then');
INSERT INTO event_deletions(mutation_id,project_id,actor_id,idempotency_key_hash,request_hash,matched_count,created_at)
VALUES('batch','project','actor','key','request',2,'then');
INSERT INTO mutation_audit(mutation_id,project_id,uuid,actor_id,operation,idempotency_key_hash,request_hash,expected_revision,state,created_at,applied_at,deletion_id)
VALUES('member-a','project','a','actor','delete','member-key-a','request',0,'applied','then','first-ack','batch'),
      ('member-b','project','b','actor','delete','member-key-b','request',0,'pending','then','','batch');
INSERT INTO mutation_outbox(seq,project_id,uuid,payload) VALUES(2,'project','b','{}');`); err != nil {
		t.Fatal(err)
	}
	if err := migrateSQLite(ctx, db, journalSchema); err != nil {
		t.Fatal(err)
	}
	if err := migrateSQLite(ctx, db, journalSchema); err != nil {
		t.Fatal(err)
	}
	var invalidFK, pending int
	if err := db.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM pragma_foreign_key_check), (SELECT count(*) FROM mutation_outbox)`).Scan(&invalidFK, &pending); err != nil || invalidFK != 0 || pending != 1 {
		t.Fatalf("migrated journal lost pending work or foreign keys: %d pending, %d invalid, %v", pending, invalidFK, err)
	}
	batch, err := replayJournalMutationBatch(ctx, db, "project", "delete", "key", "request")
	if err != nil || batch.id != "batch" || batch.state != "pending" || batch.matched != 2 || batch.applied != 1 || batch.createdAt != "then" || batch.rollbackDigest != "" {
		t.Fatalf("migrated deletion replay = %+v, %v", batch, err)
	}
	_, err = replayJournalMutationBatch(ctx, db, "project", "edit", "key", "request")
	mutationErrorStatus(t, err, 409)
	_, err = (&Service{db: db}).standaloneEventCorrectionStatus(ctx, "project", "batch")
	mutationErrorStatus(t, err, 404)
	if _, err := db.ExecContext(ctx, `UPDATE mutation_audit SET state='applied',applied_at='second-ack' WHERE mutation_id='member-b'`); err != nil {
		t.Fatal(err)
	}
	status, err := (&Service{db: db}).standaloneEventDeletionStatus(ctx, "project", "batch")
	if err != nil || status.State != "applied" || status.AppliedAt != "second-ack" || status.AppliedCount != 2 {
		t.Fatalf("migrated deletion status = %+v, %v", status, err)
	}
}

func TestStandaloneCorrectionBatchAtomicAdmissionAndRecovery(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	s, config := nativeCoreService(t)
	projectID, ingestKey := project(t, s)
	otherProject, _ := project(t, s)
	actorID, _ := key(t, s, []string{"events:read", "events:edit", "events:delete"}, []string{projectID})
	actor, err := s.loadCredentialActor(t.Context(), actorID)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.WithValue(t.Context(), actorContextKey{}, actor)
	config.Pipelines = testPipelineConfig(s)
	attachTestPipelines(s, config.Pipelines)
	request(t, s, "POST", "/api/v1/projects/"+projectID+"/pipelines", adminToken, `{"name":"Purchase webhook","kind":"webhook","webhook":{"endpoint":"https://hooks.example.test/purchases","include_events":["purchase"]},"credentials":{}}`, 201)
	for _, uuid := range []string{"correct-a", "correct-b"} {
		request(t, s, "POST", "/capture/", "", captureBody(ingestKey, uuid), 200)
	}
	original, err := s.deliveryBatch(ctx)
	if err != nil || len(original) != 2 {
		t.Fatalf("delivery batch contains %d originals: %v", len(original), err)
	}
	duckLakeJourneyDrain(t, s)
	const key = "correct-batch"
	const requestHash = "correction-request"
	const rollbackDigest = "rollback-digest"
	const props = `{"amount":9007199254740993}`
	var selections int
	selectEvents := func(ctx context.Context) ([]eventCorrectionTarget, error) {
		selections++
		replacements := []eventPropertyReplacement{{"correct-a", 0, json.RawMessage(props)}, {"correct-b", 0, json.RawMessage(props)}}
		targets, _, err := s.prepareEventCorrections(ctx, projectID, replacements)
		return targets, err
	}
	if _, err := s.db.ExecContext(ctx, `CREATE TRIGGER fail_correction_append BEFORE INSERT ON mutation_outbox
WHEN (SELECT count(*) FROM mutation_outbox)=1 BEGIN SELECT RAISE(FAIL,'simulated outbox failure'); END`); err != nil {
		t.Fatal(err)
	}
	_, err = s.acceptEventCorrectionsStandalone(ctx, projectID, hash(key), requestHash, rollbackDigest, selectEvents)
	mutationErrorStatus(t, err, 503)
	for _, table := range []string{"event_mutation_batches", "mutation_outbox", "mutation_audit"} {
		if got := mutationCount(t, s, table); got != 0 {
			t.Fatalf("failed correction left %d rows in %s", got, table)
		}
	}
	if _, err := s.db.ExecContext(ctx, `DROP TRIGGER fail_correction_append`); err != nil {
		t.Fatal(err)
	}
	accepted, err := s.acceptEventCorrectionsStandalone(ctx, projectID, hash(key), requestHash, rollbackDigest, selectEvents)
	if err != nil || accepted.MutationID == "" || accepted.State != "pending" || accepted.MatchedCount != 2 || len(accepted.Changes) != 0 {
		t.Fatalf("correction acceptance = %+v, %v", accepted, err)
	}
	id := accepted.MutationID
	if got := mutationCount(t, s, "webhook_members"); got != 2 {
		t.Fatalf("correction changed pending webhook deliveries to %d", got)
	}
	_, err = s.editEvent(ctx, mutationEdit(projectID, "correct-a", key, "0"))
	mutationErrorStatus(t, err, 409)
	_, err = replayJournalMutationBatch(ctx, s.db, projectID, "delete", hash(key), requestHash)
	mutationErrorStatus(t, err, 409)
	_, err = s.standaloneEventDeletionStatus(ctx, projectID, id)
	mutationErrorStatus(t, err, 404)
	_, err = s.standaloneEventCorrectionStatus(ctx, otherProject, id)
	mutationErrorStatus(t, err, 404)
	pending, err := s.standaloneEventCorrectionStatus(ctx, projectID, id)
	if err != nil || pending.State != "pending" || len(pending.Changes) != 0 || pending.AppliedCount != 0 {
		t.Fatalf("pending correction = %+v, %v", pending, err)
	}
	if _, err := s.db.ExecContext(ctx, `CREATE TRIGGER fail_correction_ack BEFORE DELETE ON mutation_outbox BEGIN SELECT RAISE(FAIL,'simulated ack loss'); END`); err != nil {
		t.Fatal(err)
	}
	if delivered, err := s.deliverMutations(ctx); delivered || err == nil {
		t.Fatalf("delivery reported success after failed acknowledgment: %t, %v", delivered, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { reopened.Close() })
	stopCoreDelivery(reopened)
	replay, err := reopened.acceptEventCorrectionsStandalone(ctx, projectID, hash(key), requestHash, rollbackDigest, selectEvents)
	if err != nil || replay.MutationID != id || replay.State != "pending" || selections != 2 {
		t.Fatalf("retry after restart = %+v, %v, %d selections", replay, err, selections)
	}
	if _, err := reopened.db.ExecContext(ctx, `DROP TRIGGER fail_correction_ack`); err != nil {
		t.Fatal(err)
	}
	duckLakeJourneyDrain(t, reopened)
	applied, err := reopened.standaloneEventCorrectionStatus(ctx, projectID, id)
	if err != nil || applied.State != "applied" || applied.AppliedCount != 2 || applied.AppliedAt == "" || len(applied.Changes) != 2 || applied.rollbackDigest != rollbackDigest {
		t.Fatalf("applied correction = %+v, %v", applied, err)
	}
	for i, change := range applied.Changes {
		event, err := reopened.lake.Load(ctx, projectID, change.UUID)
		if err != nil || event.IsDeleted || string(event.Properties) != props || event.Revision == 0 || strconv.FormatUint(event.Revision, 10) != change.Revision || event.OriginalSnapshot == "" {
			t.Fatalf("corrected event = %+v, %v, change %+v", event, err, change)
		}
		if event.UUID != original[i].UUID || event.ID != original[i].ID || event.ReceivedAt != original[i].ReceivedAt || event.Event.Event != original[i].Event || event.DistinctID != original[i].DistinctID {
			t.Fatalf("correction changed immutable event fields: %+v", event)
		}
	}
}
