package porcupine

import (
	"context"

	eventapi "github.com/olup/porcupine/internal/event"
	lakeapi "github.com/olup/porcupine/internal/lake"
)

func (s *Service) deleteEventsStandalone(ctx context.Context, input *EventsDeleteInput, keyHash, requestHash string, selectEvents func(context.Context) ([]eventDeletionTarget, error)) (EventDeletionResponse, error) {
	if input.Body.DryRun {
		selected, err := selectEvents(ctx)
		if err != nil {
			return EventDeletionResponse{}, err
		}
		return checkEventDeletionSelection(input.Body, input.ID, selected)
	}
	batch, err := s.acceptJournalMutationBatch(ctx, input.ID, "delete", keyHash, requestHash, "", func(ctx context.Context) ([]eventCorrectionTarget, error) {
		selected, err := selectEvents(ctx)
		if err != nil {
			return nil, err
		}
		if _, err := checkEventDeletionSelection(input.Body, input.ID, selected); err != nil {
			return nil, err
		}
		targets := make([]eventCorrectionTarget, 0, len(selected))
		for _, target := range selected {
			projection := eventTombstone(lakeapi.EventProjection{Event: eventapi.Event{
				ID: target.ID, ProjectID: input.ID, UUID: target.UUID, ReceivedAt: target.ReceivedAt, Imported: target.Imported,
			}})
			targets = append(targets, eventCorrectionTarget{ExpectedRevision: target.Revision, Projection: projection})
		}
		return targets, nil
	})
	if err != nil {
		return EventDeletionResponse{}, err
	}
	return batch.deletionResponse(), nil
}

func (b journalMutationBatch) deletionResponse() EventDeletionResponse {
	return EventDeletionResponse{
		ProjectID: b.project, MutationID: b.id, State: b.state, MatchedCount: b.matched,
		AppliedCount: b.applied, FailedCount: b.failed, CreatedAt: b.createdAt, AppliedAt: b.appliedAt, ErrorCode: b.errorCode,
	}
}

func (s *Service) standaloneEventDeletionStatus(ctx context.Context, project, id string) (EventDeletionResponse, error) {
	batch, err := standaloneEventMutationBatchStatus(ctx, s.db, project, id, "delete", "event deletion not found")
	if err != nil {
		return EventDeletionResponse{}, err
	}
	return batch.deletionResponse(), nil
}
