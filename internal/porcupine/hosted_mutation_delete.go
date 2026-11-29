package porcupine

import (
	"cmp"
	"context"
	"database/sql"
	"slices"

	"github.com/olup/porcupine/internal/apierr"
	lakeapi "github.com/olup/porcupine/internal/lake"
)

func (f *hostedLiveFlusher) deleteEventsHosted(ctx context.Context, input *EventsDeleteInput, keyHash, requestHash string, selectEvents func(context.Context) ([]eventDeletionTarget, error), authority hostedMutationAuthority) (EventDeletionResponse, error) {
	var response EventDeletionResponse
	if authority == nil {
		return response, apierr.New(503, "hosted mutation authority unavailable")
	}
	project := input.ID
	if input.Body.DryRun {
		if err := f.publisher.transaction(ctx, func(tx *sql.Tx) error {
			tenant, err := lockActiveHostedProject(ctx, tx, project)
			if err != nil {
				return err
			}
			return authority(ctx, tx, project, tenant, "delete-events")
		}); err != nil {
			return response, hostedMutationBatchError(err)
		}
		selected, err := selectEvents(ctx)
		if err != nil {
			return response, err
		}
		return checkEventDeletionSelection(input.Body, project, selected)
	}
	i, err := f.acceptHostedMutationBatch(ctx, project, "delete", keyHash, requestHash, "", func(ctx context.Context) (hostedMutationBatch, error) {
		selected, err := selectEvents(ctx)
		if err != nil {
			return hostedMutationBatch{}, err
		}
		if _, err := checkEventDeletionSelection(input.Body, project, selected); err != nil {
			return hostedMutationBatch{}, err
		}
		targets := make([]lakeapi.HostedEventDeletionTarget, len(selected))
		var expected uint64
		for k, target := range selected {
			targets[k] = lakeapi.HostedEventDeletionTarget{UUID: target.UUID, ExpectedRevision: target.Revision}
			expected = max(expected, target.Revision)
		}
		slices.SortFunc(targets, func(a, b lakeapi.HostedEventDeletionTarget) int { return cmp.Compare(a.UUID, b.UUID) })
		return hostedMutationBatch{expected: expected, count: len(targets), body: func(revision uint64) lakeapi.HostedMutationInput {
			return lakeapi.HostedMutationInput{Deletion: &lakeapi.HostedEventDeletion{Revision: revision, Targets: targets}}
		}}, nil
	}, authority)
	if err != nil {
		return response, err
	}
	return i.eventDeletionResponse(), nil
}

func (f *hostedLiveFlusher) hostedEventDeletionStatus(ctx context.Context, project, id string) (EventDeletionResponse, error) {
	var response EventDeletionResponse
	err := f.withHostedMutationBatchStatus(ctx, project, id, "delete", func(_ context.Context, i hostedMutationIntent) error {
		response = i.eventDeletionResponse()
		return nil
	})
	return response, err
}

func (i hostedMutationIntent) eventDeletionResponse() EventDeletionResponse {
	matched, applied, failed := i.batchCounts()
	return EventDeletionResponse{
		MutationID: i.id, ProjectID: i.scope.Key.ProjectID, State: i.responseState(),
		MatchedCount: matched, AppliedCount: applied, FailedCount: failed,
		CreatedAt: i.createdAt, AppliedAt: i.appliedAt, ErrorCode: i.errorCode,
	}
}
