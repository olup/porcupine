package porcupine

import (
	"cmp"
	"context"
	"slices"
	"strconv"

	"github.com/olup/porcupine/internal/apierr"
	lakeapi "github.com/olup/porcupine/internal/lake"
)

func (f *hostedLiveFlusher) acceptEventCorrectionsHosted(ctx context.Context, project, keyHash, requestHash, rollbackDigest string, selectEvents func(context.Context) ([]eventCorrectionTarget, error), authority hostedMutationAuthority) (EventCorrectionResponse, error) {
	i, err := f.acceptHostedMutationBatch(ctx, project, "edit", keyHash, requestHash, rollbackDigest, func(ctx context.Context) (hostedMutationBatch, error) {
		selected, err := selectEvents(ctx)
		if err != nil {
			return hostedMutationBatch{}, err
		}
		targets := make([]lakeapi.HostedEventCorrectionTarget, len(selected))
		var expected uint64
		for k, target := range selected {
			targets[k] = lakeapi.HostedEventCorrectionTarget{ExpectedRevision: target.ExpectedRevision, Projection: target.Projection}
			expected = max(expected, target.ExpectedRevision)
		}
		slices.SortFunc(targets, func(a, b lakeapi.HostedEventCorrectionTarget) int {
			return cmp.Compare(a.Projection.UUID, b.Projection.UUID)
		})
		return hostedMutationBatch{expected: expected, count: len(targets), body: func(revision uint64) lakeapi.HostedMutationInput {
			for k := range targets {
				targets[k].Projection.Revision = revision
			}
			return lakeapi.HostedMutationInput{Correction: &lakeapi.HostedEventCorrection{Revision: revision, Targets: targets}}
		}}, nil
	}, authority)
	if err != nil {
		return EventCorrectionResponse{}, err
	}
	return i.eventCorrectionResponse(), nil
}

func (f *hostedLiveFlusher) hostedEventCorrectionStatus(ctx context.Context, project, id string) (EventCorrectionResponse, error) {
	var response EventCorrectionResponse
	err := f.withHostedMutationBatchStatus(ctx, project, id, "edit", func(ctx context.Context, i hostedMutationIntent) error {
		result := i.eventCorrectionResponse()
		if result.State == "applied" {
			result.rollbackDigest = i.rollbackDigest
		}
		if result.AppliedCount > 0 {
			input, err := f.publisher.readHostedMutation(ctx, i)
			if err != nil {
				return apierr.New(503, "correction mutation body unavailable")
			}
			revision := strconv.FormatUint(input.Correction.Revision, 10)
			result.Changes = make([]EventCorrectionChange, 0, result.AppliedCount)
			for _, target := range input.Correction.Targets {
				result.Changes = append(result.Changes, EventCorrectionChange{UUID: target.Projection.UUID, Revision: revision})
			}
		}
		response = result
		return nil
	})
	return response, err
}

func (i hostedMutationIntent) eventCorrectionResponse() EventCorrectionResponse {
	matched, applied, failed := i.batchCounts()
	return EventCorrectionResponse{
		MutationID: i.id, ProjectID: i.scope.Key.ProjectID, State: i.responseState(),
		MatchedCount: matched, AppliedCount: applied, FailedCount: failed,
		CreatedAt: i.createdAt, AppliedAt: i.appliedAt, ErrorCode: i.errorCode,
	}
}
