package porcupine

import (
	"context"
	"errors"
	"time"

	"github.com/olup/porcupine/internal/acceptance"
	eventapi "github.com/olup/porcupine/internal/event"
	lakeapi "github.com/olup/porcupine/internal/lake"
	"github.com/olup/porcupine/internal/output"
)

// flushDirectTrain keeps the existing project writer available for members
// that need a catalog bootstrap, UUID catch-up, identity work or output staging.
func (f *hostedLiveFlusher) flushDirectTrain(ctx context.Context, batches []acceptance.FlushBatch, results []error, fallbacks []string) []int {
	started, cpu := time.Now(), hostedDirectCPUTime()
	ctx, cancel := f.incarnation.writeContext(ctx)
	defer cancel()

	counts := make(map[string]int, len(batches))
	for _, batch := range batches {
		counts[batch.ProjectID]++
	}
	inputs := make([]lakeapi.DirectLiveTrainInput, 0, len(batches))
	indices := make([]int, 0, len(batches))
	for i, batch := range batches {
		switch {
		case batch.ID == "" || batch.ProjectID == "" || len(batch.Events) == 0 || counts[batch.ProjectID] != 1:
			results[i] = output.ErrPipelineConflict
		case batch.RecoverBeforeSplit():
			fallbacks[i] = directFallbackSplitRecovery
		default:
			key := lakeapi.ProjectWriteKey{SourceID: f.native.Config.SharedSourceID, ProjectID: batch.ProjectID}
			scope := lakeapi.HostedProjectScope{Key: key, CatalogID: lakeapi.SharedNativeCatalogID(key.SourceID, key.ProjectID)}
			inputs = append(inputs, lakeapi.DirectLiveTrainInput{Batch: hostedLiveCommitBatch(scope, batch, ""), Activity: eventapi.NewID()})
			indices = append(indices, i)
		}
	}
	if len(indices) == 0 {
		return nil
	}
	incarnation, err := f.incarnation.current()
	if err != nil {
		for _, index := range indices {
			results[index] = err
		}
		return nil
	}
	group, reservations, err := f.native.ReserveDirectLiveTrain(ctx, f.coordinator, inputs, incarnation)
	acquired := time.Now()
	if group == nil && err == nil {
		return indices
	}
	f.metrics.observeHostedFlushPhase("coordinator_wait", acquired.Sub(started))
	trace := newHostedLiveTrace(ctx, batches)
	var stats lakeapi.DirectLiveCycleStats
	if trace != nil {
		trace.preflight = acquired.Sub(started)
		defer func() { trace.log(ctx, "direct_train", started, stats, results, fallbacks) }()
	}
	defer func() {
		f.metrics.observeDirectLiveCycle(batches, stats, time.Since(started), hostedDirectCPUTime()-cpu)
	}()
	existing := make([]int, 0)
	defer func() {
		if len(existing) == 0 {
			timeouts := 0
			if errors.Is(err, context.DeadlineExceeded) {
				timeouts = len(indices)
			}
			f.metrics.observeDirectLivePhase("preflight", acquired.Sub(started), timeouts)
		}
	}()
	if err != nil {
		// Reservation precedes every PUT and native publication. A deadline
		// here is temporary resource pressure, not a failed project write.
		// Keep the original sealed batches and admit only within the existing
		// journal and buffer limits while they retry.
		if errors.Is(err, context.DeadlineExceeded) {
			err = errors.Join(acceptance.ErrFlushDeferred, err)
		}
		for _, index := range indices {
			results[index] = err
		}
		// If the reservation response was lost, its tickets may have
		// committed. No PUT can start, and the next cleanup can return them.
		for i, input := range inputs {
			f.returnedActivities.Store(returnedHostedProjectActivity{project: batches[indices[i]].ProjectID, ticket: input.Activity}, struct{}{})
		}
		return nil
	}
	defer func() {
		_ = group.Release()
		f.metrics.observeHostedFlushPhase("coordinator_held", time.Since(acquired))
	}()
	if f.beginLiveFlush != nil {
		end := f.beginLiveFlush()
		defer end()
	}

	members := make([]hostedDirectFlushMember, 0, len(reservations))
	ready := make([]lakeapi.DirectLiveMember, 0, len(reservations))
	publishing := make(map[string]*preparedHostedLiveCommit, len(reservations))
	for i, reservation := range reservations {
		index := indices[i]
		batch := batches[index]
		switch {
		case reservation.LeaseLost:
			results[index] = errHostedIncarnationLost
		case reservation.Fenced:
			results[index] = errHostedProjectFenced
		case reservation.Deferred:
			results[index] = deferDirectLiveProject()
		case reservation.UseExistingPath:
			existing = append(existing, index)
		default:
			session := reservation.Session
			p := &preparedHostedLiveCommit{
				flusher: f, session: session, fence: session.Fence(reservation.Scope.StreamID),
				batch: hostedLiveCommitBatch(reservation.Scope, batch, reservation.Tenant), canSplit: batch.CanSplit(),
				checkpoint: reservation.Checkpoint, reservation: reservation.Reservation, publishWithNative: true,
			}
			direct := p.directMember()
			if trace != nil {
				direct.Timing = &trace.projects[index].DirectLiveMemberTiming
			}
			ready = append(ready, direct)
			members = append(members, hostedDirectFlushMember{index: index, session: session, prepared: p})
			publishing[batch.ProjectID] = p
		}
	}

	var commitErr error
	var outcomes []lakeapi.DirectLiveOutcome
	outcomes, stats = f.native.CommitDirectLiveGroup(ctx, group, ready, lakeapi.DirectLiveGroupHooks{
		TrainPublish: func(evidence lakeapi.NativeCommitEvidence) (lakeapi.DirectLivePublication, error) {
			return f.publisher.directLivePublication(publishing, []lakeapi.NativeCommitEvidence{evidence})
		},
		TrainError: &commitErr,
	})
	stats.AttemptedPGStatements++ // The reservation commits before object writes.
	if commitErr != nil {
		for i, input := range inputs {
			index := indices[i]
			f.returnedActivities.Store(returnedHostedProjectActivity{project: batches[index].ProjectID, ticket: input.Activity}, struct{}{})
			results[index] = errors.Join(results[index], commitErr)
		}
		return nil
	}
	publishStarted := time.Now()
	for i, outcome := range outcomes {
		index := members[i].index
		switch {
		case outcome.FallbackReason != "":
			fallbacks[index] = outcome.FallbackReason
		case errors.Is(outcome.Err, lakeapi.ErrDirectLiveTrainFenced):
			results[index] = errHostedProjectFenced
		case errors.Is(outcome.Err, lakeapi.ErrProjectWriteBusy):
			results[index] = deferDirectLiveProject()
		case errors.Is(outcome.Err, lakeapi.ErrDirectLiveTrainFallback):
			existing = append(existing, index)
		default:
			if code, _ := hostedFlushError(outcome.Err); code != "" {
				// The existing writer persists quarantine while still holding
				// its own advisory session.
				existing = append(existing, index)
				continue
			}
			results[index] = members[i].finish(ctx, outcome)
			if errors.Is(results[index], lakeapi.ErrHostedEngineMemory) {
				results[index] = errors.Join(acceptance.ErrFlushDeferred, results[index])
			}
		}
	}
	if len(outcomes) > 0 && len(existing) == 0 {
		elapsed := time.Since(publishStarted)
		if trace != nil {
			trace.publish = elapsed
		}
		f.metrics.observeDirectLivePhase("publish", elapsed, 0)
	}
	if len(existing) == 0 {
		// Activity settlement is included in the observed commit duration.
		f.metrics.observeDirectLivePhase("cleanup", 0, 0)
	}
	if trace != nil {
		trace.existing = existing
	}
	return existing
}
