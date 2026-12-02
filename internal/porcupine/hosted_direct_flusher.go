package porcupine

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/olup/porcupine/internal/acceptance"
	eventapi "github.com/olup/porcupine/internal/event"
	lakeapi "github.com/olup/porcupine/internal/lake"
	"github.com/olup/porcupine/internal/output"
)

const (
	directFallbackSplitRecovery  = "split_recovery"
	hostedDirectPreflightTimeout = 4 * time.Second
)

func (f *hostedLiveFlusher) FlushLiveGroup(ctx context.Context, batches []acceptance.FlushBatch) []error {
	results := make([]error, len(batches))
	fallbacks := make([]string, len(batches))
	f.flushDirectLive(ctx, batches, results, fallbacks)
	f.flushDirectFallbacks(ctx, batches, results, fallbacks)
	return results
}

// FlushLiveGroupFallback processes batches the grouped scheduler sends straight to DuckDB.
func (f *hostedLiveFlusher) FlushLiveGroupFallback(ctx context.Context, batch acceptance.FlushBatch) error {
	reason := "cycle_bytes"
	if batch.RecoverBeforeSplit() {
		reason = directFallbackSplitRecovery
	}
	return f.flushDirectFallback(ctx, batch, reason)
}

type hostedDirectFlushMember struct {
	index       int
	session     *lakeapi.ProjectWriteSession
	activity    returnedHostedProjectActivity
	quarantined bool
	batch       lakeapi.LiveCommitBatch
	prepared    *preparedHostedLiveCommit
}

func (f *hostedLiveFlusher) flushDirectLive(ctx context.Context, batches []acceptance.FlushBatch, results []error, fallbacks []string) {
	started, cpu := time.Now(), hostedDirectCPUTime()
	var stats lakeapi.DirectLiveCycleStats
	defer func() {
		f.metrics.observeDirectLiveCycle(batches, stats, time.Since(started), hostedDirectCPUTime()-cpu)
	}()
	ctx, cancel := f.incarnation.writeContext(ctx)
	defer cancel()

	indices := make([]int, 0, len(batches))
	counts := make(map[string]int, len(batches))
	for _, batch := range batches {
		counts[batch.ProjectID]++
	}
	for i, batch := range batches {
		switch {
		case batch.ID == "" || batch.ProjectID == "" || len(batch.Events) == 0 || counts[batch.ProjectID] != 1:
			results[i] = output.ErrPipelineConflict
		case batch.RecoverBeforeSplit():
			fallbacks[i] = directFallbackSplitRecovery
		default:
			indices = append(indices, i)
		}
	}
	if len(indices) == 0 {
		return
	}
	slices.SortFunc(indices, func(a, b int) int { return strings.Compare(batches[a].ProjectID, batches[b].ProjectID) })
	keys := make([]lakeapi.ProjectWriteKey, len(indices))
	for i, index := range indices {
		keys[i] = lakeapi.ProjectWriteKey{SourceID: f.native.Config.SharedSourceID, ProjectID: batches[index].ProjectID}
	}
	acquireStarted := time.Now()
	group, err := f.coordinator.TryAcquireGroup(ctx, keys)
	acquired := time.Now()
	f.metrics.observeHostedFlushPhase("coordinator_wait", acquired.Sub(acquireStarted))
	if err != nil {
		for _, index := range indices {
			results[index] = err
		}
		var timeouts int
		if errors.Is(err, context.DeadlineExceeded) {
			timeouts = len(indices)
		}
		f.metrics.observeDirectLivePhase("preflight", time.Since(started), timeouts)
		return
	}
	var cleanupStarted time.Time
	var cleanupTimeouts int
	defer func() {
		_ = group.Release()
		f.metrics.observeHostedFlushPhase("coordinator_held", time.Since(acquired))
		if !cleanupStarted.IsZero() {
			f.metrics.observeDirectLivePhase("cleanup", time.Since(cleanupStarted), cleanupTimeouts)
		}
	}()
	if f.beginLiveFlush != nil {
		endLiveFlush := f.beginLiveFlush()
		defer endLiveFlush()
	}

	members := make([]hostedDirectFlushMember, 0, len(keys))
	for i, key := range keys {
		index := indices[i]
		session := group.Session(key)
		if session == nil {
			results[index] = errors.Join(acceptance.ErrFlushDeferred, lakeapi.ErrProjectWriteBusy)
			continue
		}
		if ctx.Err() != nil {
			results[index] = ctx.Err()
			continue
		}
		members = append(members, hostedDirectFlushMember{index: index, session: session, activity: returnedHostedProjectActivity{project: key.ProjectID, ticket: eventapi.NewID()}})
	}
	// Activity registration and scope discovery use pooled connections. The
	// member views share one connection, so reserve their event IDs in order.
	runHostedDirectWorkers(len(members), func(i int) {
		member := &members[i]
		work, cancel := context.WithTimeout(ctx, hostedDirectPreflightTimeout)
		defer cancel()
		err := f.loadDirectLiveMember(work, member, batches[member.index])
		if err != nil && errors.Is(work.Err(), context.DeadlineExceeded) && !errors.Is(err, context.DeadlineExceeded) {
			err = errors.Join(err, work.Err())
		}
		results[member.index] = err
	})
	ready := make([]lakeapi.DirectLiveMember, 0, len(members))
	readyMembers := make([]int, 0, len(members))
	for i := range members {
		member := &members[i]
		index, err := member.index, results[member.index]
		if err == nil {
			fence := member.session.Fence(member.batch.Scope.StreamID)
			member.prepared, err = f.prepareLiveCommit(ctx, member.session, fence, member.batch, batches[index].CanSplit())
		}
		if reason := directLiveFallbackReason(err); reason != "" {
			fallbacks[index] = reason
			results[index] = nil
		} else {
			results[index] = err
		}
		if member.prepared != nil {
			readyMembers = append(readyMembers, i)
			ready = append(ready, member.prepared.directMember())
		}
	}
	var preflightTimeouts int
	for _, index := range indices {
		if errors.Is(results[index], context.DeadlineExceeded) {
			preflightTimeouts++
		}
	}
	f.metrics.observeDirectLivePhase("preflight", time.Since(started), preflightTimeouts)
	if len(ready) > 0 {
		var outcomes []lakeapi.DirectLiveOutcome
		outcomes, stats = f.native.CommitDirectLiveGroup(ctx, group, ready)
		publishStarted := time.Now()
		var publish bool
		var publishTimeouts int
		for i, memberIndex := range readyMembers {
			member := &members[memberIndex]
			outcome := outcomes[i]
			if reason := directLiveFallbackReason(outcome.Err); reason != "" {
				fallbacks[member.index] = reason
				continue
			}
			err := member.finish(ctx, outcome)
			results[member.index] = err
			if outcome.Err == nil {
				publish = true
				if errors.Is(err, context.DeadlineExceeded) {
					publishTimeouts++
				}
			}
		}
		if publish {
			f.metrics.observeDirectLivePhase("publish", time.Since(publishStarted), publishTimeouts)
		}
	}

	cleanupStarted = time.Now()
	activityErr := f.finishDirectActivities(ctx, members)
	if errors.Is(activityErr, context.DeadlineExceeded) {
		cleanupTimeouts = len(members)
	}
	for _, member := range members {
		index := member.index
		if activityErr != nil {
			results[index] = errors.Join(results[index], activityErr)
			fallbacks[index] = ""
		}
		if fallbacks[index] == "" {
			results[index] = f.finishLiveFlush(ctx, member.session, member.activity.project, member.quarantined, results[index])
		}
	}
}

func (f *hostedLiveFlusher) loadDirectLiveMember(ctx context.Context, member *hostedDirectFlushMember, b acceptance.FlushBatch) error {
	key := lakeapi.ProjectWriteKey{SourceID: f.native.Config.SharedSourceID, ProjectID: b.ProjectID}
	if err := f.incarnation.beginActivity(ctx, f.publisher.control, key.ProjectID, member.activity.ticket); err != nil {
		return err
	}
	scope, err := f.native.LookupDirectHostedProjectExisting(ctx, key)
	if err != nil {
		return err
	}
	batch, quarantined, err := f.loadLiveBatch(ctx, scope, b)
	if err != nil {
		return err
	}
	member.quarantined = quarantined
	recovery, err := f.needsLiveRecovery(ctx, scope, batch.TenantID)
	if err != nil {
		return err
	}
	if recovery {
		return lakeapi.ErrNativeEffectsPending
	}
	member.batch = batch
	return nil
}

func (p *preparedHostedLiveCommit) directMember() lakeapi.DirectLiveMember {
	return lakeapi.DirectLiveMember{
		Session: p.session, Batch: p.batch, Reservation: p.reservation, Stager: p, Checkpoint: p.checkpoint,
		Observe: p.flusher.metrics.observeHostedNativeCommitPhase, DedupWindow: p.flusher.directDedupWindow,
		Authorize: func(ctx context.Context, tx *sql.Tx) error {
			started := time.Now()
			defer func() { p.flusher.metrics.observeHostedFlushPhase("commit_guard", time.Since(started)) }()
			return authorizeHostedLiveCommit(ctx, tx, p.batch.Scope.Key.ProjectID, p.batch.TenantID)
		},
	}
}

func (m hostedDirectFlushMember) finish(ctx context.Context, outcome lakeapi.DirectLiveOutcome) error {
	if outcome.Err != nil {
		// Only a member-specific timeout can trigger recovery before splitting.
		if outcome.MemberTimedOut && m.prepared.canSplit {
			return m.prepared.finish(ctx, nil, outcome.Err)
		}
		return outcome.Err
	}
	// Publication belongs to the same tenure as the native commit. A lost
	// coordinator leaves the proof and reservation for the successor to settle.
	work, cancel := context.WithCancelCause(ctx)
	stop := context.AfterFunc(m.session.Context(), func() { cancel(lakeapi.ErrProjectWriteSessionLost) })
	defer func() { stop(); cancel(nil) }()
	if m.session.Context().Err() != nil {
		cancel(lakeapi.ErrProjectWriteSessionLost)
	}
	return m.prepared.finish(work, outcome.Result, nil)
}

func (f *hostedLiveFlusher) finishDirectActivities(ctx context.Context, members []hostedDirectFlushMember) error {
	if len(members) == 0 {
		return nil
	}
	projects, tickets := make([]string, 0, len(members)), make([]string, 0, len(members))
	for _, member := range members {
		projects = append(projects, member.activity.project)
		tickets = append(tickets, member.activity.ticket)
	}
	bounded, cancel := context.WithTimeout(context.WithoutCancel(ctx), hostedActivityControlTimeout)
	defer cancel()
	_, err := f.publisher.control.ExecContext(bounded, `DELETE FROM hosted_project_activity
USING unnest($1::text[],$2::text[]) AS returned(project_id,activity_id)
WHERE hosted_project_activity.project_id=returned.project_id AND hosted_project_activity.activity_id=returned.activity_id`, projects, tickets)
	if err != nil {
		for _, member := range members {
			f.returnedActivities.Store(member.activity, struct{}{})
		}
	}
	return err
}

func directLiveFallbackReason(err error) string {
	if errors.Is(err, lakeapi.ErrNativeEffectsPending) {
		return "native_catchup"
	}
	return lakeapi.DirectLiveFallbackReason(err)
}

func (f *hostedLiveFlusher) flushDirectFallback(ctx context.Context, batch acceptance.FlushBatch, reason string) error {
	f.metrics.observeDirectLiveFallback(reason)
	slog.WarnContext(ctx, "hosted live batch using DuckDB writer", "project_id", batch.ProjectID, "reason", reason)
	return f.FlushLive(ctx, batch)
}

func (f *hostedLiveFlusher) flushDirectFallbacks(ctx context.Context, batches []acceptance.FlushBatch, results []error, fallbacks []string) {
	indices := make([]int, 0, len(batches))
	for i, reason := range fallbacks {
		if reason != "" {
			indices = append(indices, i)
		}
	}
	// Let unrelated baseline writes run concurrently after the group releases
	// its advisory locks. Keep a single cycle from flooding the coordinator.
	runHostedDirectWorkers(len(indices), func(i int) {
		index := indices[i]
		results[index] = f.flushDirectFallback(ctx, batches[index], fallbacks[index])
	})
}

func runHostedDirectWorkers(count int, work func(int)) {
	workers := min(4, count)
	var done sync.WaitGroup
	for worker := 0; worker < workers; worker++ {
		done.Go(func() {
			for i := worker; i < count; i += workers {
				work(i)
			}
		})
	}
	done.Wait()
}
