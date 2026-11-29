package porcupine

import (
	"context"
	"database/sql"
	"errors"
	"strconv"

	"github.com/olup/porcupine/internal/apierr"
	"github.com/olup/porcupine/internal/auth"
	eventapi "github.com/olup/porcupine/internal/event"
)

const journalEventCorrectionSchema = `ALTER TABLE event_deletions RENAME TO event_mutation_batches;
ALTER TABLE event_mutation_batches ADD COLUMN operation TEXT NOT NULL DEFAULT 'delete' CHECK(operation IN ('edit','delete'));
ALTER TABLE event_mutation_batches ADD COLUMN rollback_digest TEXT NOT NULL DEFAULT '';
ALTER TABLE mutation_audit RENAME COLUMN deletion_id TO batch_id;
DROP INDEX mutation_audit_deletion_members;
CREATE INDEX mutation_audit_batch_members ON mutation_audit(batch_id,seq) WHERE batch_id IS NOT NULL;`

func (s *Service) acceptEventCorrectionsStandalone(ctx context.Context, project, keyHash, requestHash, rollbackDigest string, selectEvents func(context.Context) ([]eventCorrectionTarget, error)) (EventCorrectionResponse, error) {
	batch, err := s.acceptJournalMutationBatch(ctx, project, "edit", keyHash, requestHash, rollbackDigest, selectEvents)
	if err != nil {
		return EventCorrectionResponse{}, err
	}
	return batch.correctionResponse(), nil
}

func (s *Service) standaloneEventCorrectionStatus(ctx context.Context, project, id string) (EventCorrectionResponse, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return EventCorrectionResponse{}, apierr.New(503, "mutation storage unavailable")
	}
	defer tx.Rollback()
	batch, err := standaloneEventMutationBatchStatus(ctx, tx, project, id, "edit", "event correction not found")
	if err != nil {
		return EventCorrectionResponse{}, err
	}
	response := batch.correctionResponse()
	response.rollbackDigest = batch.rollbackDigest
	if response.State != "applied" {
		return response, nil
	}
	rows, err := tx.QueryContext(ctx, `SELECT uuid,seq FROM mutation_audit WHERE batch_id=$1 AND project_id=$2 ORDER BY seq`, id, project)
	if err != nil {
		return EventCorrectionResponse{}, apierr.New(503, "mutation storage unavailable")
	}
	defer rows.Close()
	response.Changes = make([]EventCorrectionChange, 0, batch.matched)
	for rows.Next() {
		var change EventCorrectionChange
		var revision int64
		if err := rows.Scan(&change.UUID, &revision); err != nil {
			return EventCorrectionResponse{}, apierr.New(503, "mutation storage unavailable")
		}
		change.Revision = strconv.FormatInt(revision, 10)
		response.Changes = append(response.Changes, change)
	}
	if err := rows.Err(); err != nil {
		return EventCorrectionResponse{}, apierr.New(503, "mutation storage unavailable")
	}
	return response, nil
}

type journalMutationBatch struct {
	id, project, operation, requestHash    string
	state, createdAt, appliedAt, errorCode string
	rollbackDigest                         string
	matched, applied, failed               int
}

func (b journalMutationBatch) correctionResponse() EventCorrectionResponse {
	return EventCorrectionResponse{
		ProjectID: b.project, MutationID: b.id, State: b.state, MatchedCount: b.matched,
		AppliedCount: b.applied, FailedCount: b.failed, CreatedAt: b.createdAt, AppliedAt: b.appliedAt, ErrorCode: b.errorCode,
	}
}

func (s *Service) acceptJournalMutationBatch(ctx context.Context, project, operation, keyHash, requestHash, rollbackDigest string, selectEvents func(context.Context) ([]eventCorrectionTarget, error)) (journalMutationBatch, error) {
	actor := principal(ctx)
	if !auth.Authorize(actor, "events:read", project) || !auth.Authorize(actor, "events:"+operation, project) {
		return journalMutationBatch{}, apierr.New(403, "credential cannot mutate this project")
	}
	if err := s.requireProjectActive(ctx, project); err != nil {
		return journalMutationBatch{}, err
	}
	if prior, err := replayJournalMutationBatch(ctx, s.db, project, operation, keyHash, requestHash); prior.id != "" || err != nil {
		return prior, err
	}
	targets, selectionErr := selectEvents(ctx)
	s.mutationMu.Lock()
	defer s.mutationMu.Unlock()
	if err := s.requireProjectActive(ctx, project); err != nil {
		return journalMutationBatch{}, err
	}
	current, err := s.currentAuthority(ctx, s.control, actor)
	var problem *apierr.Error
	switch {
	case errors.As(err, &problem):
		return journalMutationBatch{}, err
	case errors.Is(err, sql.ErrNoRows), errors.Is(err, errInteractiveGrant):
		return journalMutationBatch{}, apierr.New(403, "credential is no longer authorized")
	case err != nil:
		return journalMutationBatch{}, apierr.New(503, "project authority unavailable")
	}
	if !auth.Authorize(current, "events:read", project) || !auth.Authorize(current, "events:"+operation, project) {
		return journalMutationBatch{}, apierr.New(403, "credential is no longer authorized")
	}
	if prior, err := replayJournalMutationBatch(ctx, s.db, project, operation, keyHash, requestHash); prior.id != "" || err != nil {
		return prior, err
	}
	if selectionErr != nil {
		return journalMutationBatch{}, selectionErr
	}
	if err := s.ensureProjectLocal(ctx, project, actor); err != nil {
		return journalMutationBatch{}, err
	}
	tx, err := s.beginMutationWrite(ctx)
	if err != nil {
		return journalMutationBatch{}, err
	}
	defer tx.Rollback()
	if prior, err := replayJournalMutationBatch(ctx, tx, project, operation, keyHash, requestHash); prior.id != "" || err != nil {
		return prior, err
	}
	var active bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM projects WHERE id=$1 AND NOT EXISTS(SELECT 1 FROM project_deletions WHERE project_id=$1))`, project).Scan(&active); err != nil {
		return journalMutationBatch{}, apierr.New(503, "project metadata unavailable")
	}
	if !active {
		return journalMutationBatch{}, apierr.New(404, "project not found")
	}
	var newest uint64
	for _, target := range targets {
		if target.Projection.ProjectID != project {
			return journalMutationBatch{}, apierr.New(503, "invalid mutation selection")
		}
		if err := checkJournalMutationHead(ctx, tx, project, target.Projection.UUID, target.ExpectedRevision); err != nil {
			return journalMutationBatch{}, err
		}
		newest = max(newest, target.ExpectedRevision)
	}
	var bytes int64
	if len(targets) != 0 {
		bytes, err = s.checkMutationQueue(ctx, tx, len(targets))
		if err != nil {
			return journalMutationBatch{}, err
		}
		if err := advanceMutationSequence(ctx, tx, newest); err != nil {
			return journalMutationBatch{}, err
		}
	}
	batch := journalMutationBatch{id: eventapi.NewID(), project: project, state: "pending", matched: len(targets), createdAt: now()}
	if _, err := tx.ExecContext(ctx, `INSERT INTO event_mutation_batches(mutation_id,project_id,actor_id,idempotency_key_hash,request_hash,matched_count,created_at,operation,rollback_digest)
VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)`, batch.id, project, actor.ID, keyHash, requestHash, batch.matched, batch.createdAt, operation, rollbackDigest); err != nil {
		return journalMutationBatch{}, apierr.New(503, "mutation storage unavailable")
	}
	for _, target := range targets {
		member := eventapi.NewID()
		if _, err := s.appendJournalMutation(ctx, tx, journalMutation{
			projection: target.Projection, id: member, actorID: actor.ID, operation: operation, batchID: &batch.id,
			keyHash: "batch:" + member, requestHash: requestHash, expected: target.ExpectedRevision, createdAt: batch.createdAt,
		}, &bytes); err != nil {
			return journalMutationBatch{}, err
		}
	}
	if err := tx.Commit(); err != nil {
		return journalMutationBatch{}, apierr.New(503, "mutation storage unavailable")
	}
	if len(targets) == 0 {
		batch.state, batch.appliedAt = "applied", batch.createdAt
	} else {
		s.wakeDelivery()
	}
	return batch, nil
}

func replayJournalMutationBatch(ctx context.Context, query oauthQueryer, project, operation, key, requestHash string) (journalMutationBatch, error) {
	previous, err := findJournalMutationBatch(ctx, query, project, "idempotency_key_hash", key)
	if err == nil {
		if previous.requestHash != requestHash || previous.operation != operation {
			return journalMutationBatch{}, apierr.New(409, "idempotency_key was used for a different request")
		}
		return previous, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return journalMutationBatch{}, apierr.New(503, "mutation storage unavailable")
	}
	var used bool
	if err := query.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM mutation_audit WHERE project_id=$1 AND idempotency_key_hash=$2)`, project, key).Scan(&used); err != nil {
		return journalMutationBatch{}, apierr.New(503, "mutation storage unavailable")
	}
	if used {
		return journalMutationBatch{}, apierr.New(409, "idempotency_key was used for a different request")
	}
	return journalMutationBatch{}, nil
}

func standaloneEventMutationBatchStatus(ctx context.Context, query oauthQueryer, project, id, operation, notFoundMessage string) (journalMutationBatch, error) {
	batch, err := findJournalMutationBatch(ctx, query, project, "mutation_id", id)
	if errors.Is(err, sql.ErrNoRows) || err == nil && batch.operation != operation {
		return journalMutationBatch{}, apierr.New(404, notFoundMessage)
	}
	if err != nil {
		return journalMutationBatch{}, apierr.New(503, "mutation storage unavailable")
	}
	return batch, nil
}

func findJournalMutationBatch(ctx context.Context, query oauthQueryer, project, field, value string) (journalMutationBatch, error) {
	var b journalMutationBatch
	var acknowledgedAt string
	// The lookup field is selected by the status and replay callers.
	err := query.QueryRowContext(ctx, `SELECT b.mutation_id,b.project_id,b.operation,b.request_hash,b.matched_count,b.created_at,b.rollback_digest,
(SELECT count(*) FROM mutation_audit m WHERE m.batch_id=b.mutation_id AND m.project_id=b.project_id AND m.state='applied'),
(SELECT count(*) FROM mutation_audit m WHERE m.batch_id=b.mutation_id AND m.project_id=b.project_id AND m.state='failed'),
coalesce((SELECT m.applied_at FROM mutation_audit m WHERE m.batch_id=b.mutation_id AND m.project_id=b.project_id ORDER BY m.seq DESC LIMIT 1),'')
FROM event_mutation_batches b WHERE b.project_id=$1 AND b.`+field+`=$2`, project, value).Scan(
		&b.id, &b.project, &b.operation, &b.requestHash, &b.matched, &b.createdAt, &b.rollbackDigest, &b.applied, &b.failed, &acknowledgedAt)
	if err != nil {
		return journalMutationBatch{}, err
	}
	b.state = "pending"
	switch {
	case b.matched == 0:
		b.state, b.appliedAt = "applied", b.createdAt
	case b.applied == b.matched:
		b.state, b.appliedAt = "applied", acknowledgedAt
	case b.applied+b.failed == b.matched:
		b.state, b.errorCode = "failed", "mutation_failed"
	}
	return b, nil
}
