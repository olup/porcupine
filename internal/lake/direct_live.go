package lake

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/olup/porcupine/internal/event"
)

const (
	directLiveCycleTimeout  = 25 * time.Second
	directLiveCommitTimeout = 5 * time.Second
	directLivePhaseTimeout  = 4 * time.Second
	directLiveStageWorkers  = 8

	// DirectLivePrepareWorkers bounds parallel catalog reads and Parquet encoding.
	DirectLivePrepareWorkers = 8
)

var errDirectLiveMemberTimeout = fmt.Errorf("direct live member phase: %w", context.DeadlineExceeded)

// ErrDirectLivePublication records a catalog or publication failure before the grouped transaction could commit.
var ErrDirectLivePublication = errors.New("direct live publication failed before commit")

// DirectLiveMember binds one staged batch to a member of its write group.
// Authorize runs inside that member's savepoint when the group has no
// authorization hook. Stager and Observe may run concurrently across members.
type DirectLiveMember struct {
	Session     *ProjectWriteSession
	Batch       LiveCommitBatch
	Reservation EventIDReservation
	Stager      LiveEffectStager
	Checkpoint  NativeEffectCheckpoint
	DedupWindow time.Duration
	Observe     LiveCommitObserver
	Timing      *DirectLiveMemberTiming
	Authorize   func(context.Context, *sql.Tx) error
	Context     context.Context
}

type DirectLiveAuthorization struct {
	Scope    HostedProjectScope
	TenantID string
}

// DirectLiveGroupHooks run on the transaction holding the project locks.
// Authorize returns an error per request and can fail the group separately.
// Publish receives only successful, fresh commits before the transaction commits.
type DirectLiveGroupHooks struct {
	Authorize    func(context.Context, *sql.Tx, []DirectLiveAuthorization) ([]error, error)
	Publish      func(context.Context, *sql.Tx, []NativeCommitEvidence) error
	TrainPublish func(NativeCommitEvidence) (DirectLivePublication, error)
	TrainError   *error
}

type DirectLiveOutcome struct {
	Result         LiveCommitResult
	Err            error
	FallbackReason string // Preparation refused this batch before staging effects or objects.
	MemberTimedOut bool   // A member's own phase deadline expired during precommit work.
}

// DirectLiveMemberTiming records wall times when requested by the caller.
// Commit covers the shared transaction, while Catalog measures this member's write.
type DirectLiveMemberTiming struct {
	Prepare time.Duration `json:"prepare_ns"`
	Encode  time.Duration `json:"encode_ns"`
	Stage   time.Duration `json:"stage_effects_ns"`
	Upload  time.Duration `json:"parquet_put_ns"`
	Catalog time.Duration `json:"catalog_write_ns"`
	Commit  time.Duration `json:"commit_ns"`
}

// DirectLiveCycleStats counts attempted catalog and upload operations, including
// failed members. CompressedBytes is the sum of attempted Parquet PUT sizes.
// Timeouts counts each timed-out member in the phase that failed it.
type DirectLiveCycleStats struct {
	AttemptedPUTs, AttemptedPGStatements, CompressedBytes          int64
	PrepareDuration, StageDuration, UploadDuration, CommitDuration time.Duration
	Timeouts                                                       map[string]int
	timing                                                         *DirectLiveMemberTiming
}

type directPreparedLive struct {
	ctx                  context.Context
	member               DirectLiveMember
	fence                ProjectWriteFence
	prefetch             *directLiveBookkeepingPrefetch
	trainUpload          *directGroupUpload
	catalog              *directCatalog
	stream               hostedStreamState
	bookkeepingChange    string
	evidence             NativeCommitEvidence
	eligible             []event.Event
	effective            []LiveCommitInput
	uuidInsertOnly       bool
	files                []directFile
	deletes              []directDelete
	attemptID            string
	duplicateFingerprint string
	now                  time.Time
	window               time.Duration
	stats                DirectLiveCycleStats
	outcome              DirectLiveOutcome
	queryDelta           hostedQueryDelta
	finishQueryCommit    func(*hostedQueryDelta, bool)
	timeout              string
}

// CommitDirectLiveGroup prepares and uploads immutable objects before writing
// catalog metadata. The transaction runs on the PostgreSQL backend holding all
// member project locks. Individual authorization callbacks use savepoints.
// Group authorization lets the caller retry peers after a pre-COMMIT write
// failure. Only a successful outer commit returns fresh evidence.
func (s *DuckLakeStore) CommitDirectLiveGroup(ctx context.Context, group *ProjectWriteGroup, members []DirectLiveMember,
	hooks ...DirectLiveGroupHooks) ([]DirectLiveOutcome, DirectLiveCycleStats) {
	var groupHooks DirectLiveGroupHooks
	if len(hooks) > 0 {
		groupHooks = hooks[0]
	}
	ctx, cancel := context.WithTimeout(ctx, directLiveCycleTimeout)
	defer cancel()
	deadline, _ := ctx.Deadline()
	// Give the catalog transaction its own time even when staging or uploads
	// exhaust the rest of the cycle. Short caller deadlines share their budget.
	commitReserve := min(directLiveCommitTimeout, max(0, time.Until(deadline))/2)
	workDeadline := deadline.Add(-commitReserve)

	var stats DirectLiveCycleStats
	train := group != nil && group.train != nil
	outcomes := make([]DirectLiveOutcome, len(members))
	prepared := make([]*directPreparedLive, 0, len(members))
	byKey := make(map[ProjectWriteKey]*directPreparedLive, len(members))

	for i, member := range members {
		key := member.Batch.Scope.Key
		if group == nil || member.Session == nil || group.Session(key) != member.Session {
			outcomes[i].Err = ErrProjectWriteFenceStale
			continue
		}
		if previous := byKey[key]; previous != nil {
			outcomes[i].Err = errors.New("direct live group contains a repeated project")
			previous.outcome.Err = outcomes[i].Err
			continue
		}
		memberCtx, cancelMember := context.WithCancelCause(ctx)
		defer cancelMember(context.Canceled)
		if member.Context != nil {
			defer context.AfterFunc(member.Context, func() { cancelMember(context.Cause(member.Context)) })()
			if err := context.Cause(member.Context); err != nil {
				cancelMember(err)
			}
		}
		sessionCtx := member.Session.Context()
		defer context.AfterFunc(sessionCtx, func() { cancelMember(context.Cause(sessionCtx)) })()
		if err := context.Cause(sessionCtx); err != nil {
			cancelMember(err)
		}
		item := &directPreparedLive{ctx: memberCtx, member: member, fence: member.Session.Fence(member.Batch.Scope.StreamID)}
		if train {
			item.prefetch = group.train.members[key].prefetch
		}
		item.stats.timing = member.Timing
		byKey[key] = item
		prepared = append(prepared, item)
	}
	slices.SortFunc(prepared, func(a, b *directPreparedLive) int {
		return compareProjectWriteKeys(a.fence.Key, b.fence.Key)
	})

	var catchupBytes atomic.Int64
	prepareStarted := time.Now()
	if !train {
		s.prefetchDirectLiveBookkeeping(ctx, prepared, workDeadline, groupHooks.Authorize != nil, &stats)
	}
	runDirectLivePhase(prepared, DirectLivePrepareWorkers, workDeadline, "prepare", func(ctx context.Context, p *directPreparedLive) {
		catchup := directLiveCatchupReservation{total: &catchupBytes}
		p.outcome.Result, p.outcome.Err = s.prepareDirectLive(ctx, p, &catchup, groupHooks.Authorize != nil || train)
		if p.outcome.Err != nil {
			p.outcome.FallbackReason = DirectLiveFallbackReason(p.outcome.Err)
			p.effective = nil
			p.catalog.releaseBuffers()
			catchup.release()
		}
	})
	stats.PrepareDuration = time.Since(prepareStarted)
	uploads := slices.DeleteFunc(slices.Clone(prepared), func(p *directPreparedLive) bool {
		return p.outcome.Err != nil || p.outcome.Result != nil || p.duplicateFingerprint != ""
	})
	// A stager can reserve effects on the shared PostgreSQL session. Only that
	// control transaction is serialized, so effect object PUTs can overlap.
	stats.StageDuration = runDirectLivePhase(uploads, directLiveStageWorkers, workDeadline, "stage", func(ctx context.Context, p *directPreparedLive) {
		p.outcome.Err = s.stageDirectLiveProof(ctx, p)
	})
	if !train {
		stats.UploadDuration = s.uploadDirectLiveGroup(ctx, uploads, workDeadline, &stats)
	} else {
		stats.UploadDuration = s.uploadDirectLiveTrain(group, uploads, workDeadline, &stats)
	}
	for _, p := range prepared {
		for i := range p.files {
			p.files[i].data = nil
		}
		for i := range p.deletes {
			p.deletes[i].file.data = nil
		}
		p.catalog.releaseBuffers()
	}

	started := time.Now()
	if !train {
		s.commitPreparedDirectLive(ctx, group, prepared, &stats, groupHooks)
	} else if err := s.commitDirectLiveTrain(ctx, group, prepared, &stats, groupHooks.TrainPublish); err != nil {
		if groupHooks.TrainError != nil {
			*groupHooks.TrainError = err
		}
		for _, p := range prepared {
			p.outcome.Err = errors.Join(p.outcome.Err, err)
			p.outcome.FallbackReason = ""
		}
	}
	stats.CommitDuration = time.Since(started)
	for _, p := range prepared {
		stats.AttemptedPGStatements += p.stats.AttemptedPGStatements
		stats.AttemptedPUTs += p.stats.AttemptedPUTs
		stats.CompressedBytes += p.stats.CompressedBytes
		if p.timeout != "" {
			if stats.Timeouts == nil {
				stats.Timeouts = make(map[string]int)
			}
			stats.Timeouts[p.timeout]++
		}
	}
	for i, member := range members {
		if outcomes[i].Err == nil {
			outcomes[i] = byKey[member.Batch.Scope.Key].outcome
		}
	}
	return outcomes, stats
}

func runDirectLivePhase(prepared []*directPreparedLive, limit int, deadline time.Time, phase string, work func(context.Context, *directPreparedLive)) time.Duration {
	if len(prepared) == 0 {
		return 0
	}
	started := time.Now()
	var workers sync.WaitGroup
	queue := make(chan *directPreparedLive)
	for range min(limit, len(prepared)) {
		workers.Go(func() {
			for p := range queue {
				if p.outcome.Err != nil || p.outcome.Result != nil {
					continue
				}
				ctx, cancel := directLivePhaseContext(p.ctx, deadline)
				if err := context.Cause(ctx); err != nil {
					p.outcome.Err = err
				} else {
					var started time.Time
					if p.member.Timing != nil {
						started = time.Now()
						if phase == "prepare" && p.prefetch != nil {
							started = started.Add(-p.prefetch.duration)
						}
					}
					work(ctx, p)
					if p.member.Timing != nil {
						if phase == "prepare" {
							p.member.Timing.Prepare = time.Since(started)
						} else {
							p.member.Timing.Stage = time.Since(started)
						}
					}
				}
				p.recordPhaseError(ctx, p.outcome.Err, deadline, phase)
				cancel()
			}
		})
	}
	for _, p := range prepared {
		queue <- p
	}
	close(queue)
	workers.Wait()
	return time.Since(started)
}

func directLivePhaseContext(ctx context.Context, deadline time.Time) (context.Context, context.CancelFunc) {
	if memberDeadline := time.Now().Add(directLivePhaseTimeout); memberDeadline.Before(deadline) {
		return context.WithDeadlineCause(ctx, memberDeadline, errDirectLiveMemberTimeout)
	}
	return context.WithDeadline(ctx, deadline)
}

func (p *directPreparedLive) recordPhaseError(ctx context.Context, err error, deadline time.Time, phase string) {
	p.outcome.Err = directLivePhaseError(ctx, err)
	if errors.Is(p.outcome.Err, context.DeadlineExceeded) {
		p.timeout = phase
		p.outcome.MemberTimedOut = context.Cause(ctx) == errDirectLiveMemberTimeout &&
			p.ctx.Err() == nil && p.member.Session.Context().Err() == nil &&
			(p.member.Context == nil || p.member.Context.Err() == nil) && time.Now().Before(deadline)
	}
}

func directLivePhaseError(ctx context.Context, err error) error {
	if cause := context.Cause(ctx); err != nil && errors.Is(cause, context.DeadlineExceeded) && !errors.Is(err, context.DeadlineExceeded) {
		return errors.Join(err, cause)
	}
	return err
}

func (s *DuckLakeStore) prepareDirectLive(ctx context.Context, p *directPreparedLive, catchup *directLiveCatchupReservation, groupAuthorize bool) (LiveCommitResult, error) {
	member, fence := p.member, p.fence
	batch := member.Batch
	if !member.Reservation.matches(fence, batch.ID, len(batch.Inputs)) {
		return nil, errors.New("invalid hosted live event ID reservation")
	}
	fingerprint, err := validateLiveCommitBatch(fence, batch)
	if err != nil {
		return nil, err
	}
	if member.Stager == nil || member.Authorize == nil && !groupAuthorize {
		return nil, errors.New("direct live commit requires effects staging and a control guard")
	}
	if err := s.checkDirectLiveCatalog(batch.Scope.Key); err != nil {
		return nil, err
	}
	if p.prefetch == nil {
		p.now = s.liveCommitTime()
	} else {
		p.now = p.prefetch.at
	}
	bookkeeping, c, result, err := s.readDirectLivePreparation(ctx, p, fingerprint)
	if err != nil || result != nil {
		return result, err
	}
	if c.tx != nil {
		defer c.tx.Rollback()
	}
	p.stream = bookkeeping.stream
	p.window = member.DedupWindow
	if p.window == 0 {
		p.window = defaultDirectLiveDedupWindow
	}
	if p.window < 0 {
		return nil, errors.New("direct live deduplication window must be positive")
	}
	started := time.Now()
	positions, seed, insertOnly, err := c.directLiveSelections(ctx, batch, p.now, p.window, bookkeeping.window, catchup)
	member.Observe.since(LiveCommitHeads, started)
	if err != nil {
		return nil, err
	}
	p.catalog = c
	p.effective = slices.Grow(seed, len(positions))
	p.uuidInsertOnly = insertOnly
	if len(positions) == 0 {
		p.duplicateFingerprint = fingerprint
		return nil, nil
	}
	identities, err := c.loadDirectLiveIdentities(ctx, batch.Inputs, positions)
	if err != nil {
		return nil, err
	}
	selected := make([]PreparedLakeProjection, 0, len(positions))
	eligible := make([]event.Event, 0, len(positions))
	var exceptions int64
	for _, position := range positions {
		input := batch.Inputs[position]
		canonical := input.Event
		canonical.ID = member.Reservation.ids[position]
		if input.Identity != nil {
			canonical.IdentitySnapshot, err = identities.apply(ctx, canonical.ID, *input.Identity)
			if err != nil {
				return nil, err
			}
		}
		prepared, err := PrepareLakeProjection(EventProjection{Event: canonical})
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidLiveProjection, err)
		}
		if input.Identity == nil {
			eligible = append(eligible, prepared.projection.Event)
		}
		if canonical.Event == "$exception" {
			exceptions++
		}
		selected = append(selected, prepared)
		p.effective = append(p.effective, input)
	}

	sequence := member.Checkpoint.Sequence + 1
	accountedAt := p.now
	started = time.Now()
	totals, err := addHostedTotals(bookkeeping.total, int64(len(selected)), 0)
	member.Observe.since(LiveCommitTotals, started)
	if err != nil {
		return nil, err
	}
	started = time.Now()
	files, err := c.stageDirectEvents(ctx, selected)
	member.Observe.since(LiveCommitEventRows, started)
	if err != nil {
		return nil, err
	}
	deletions := make(directDeletions)
	identityFiles, err := identities.stage(ctx, c, deletions)
	if err != nil {
		return nil, err
	}
	files = append(files, identityFiles...)
	deleteFiles, err := deletions.stage(ctx, c)
	if err != nil {
		return nil, err
	}

	p.files = files
	p.deletes = deleteFiles
	p.eligible = eligible
	p.evidence = NativeCommitEvidence{
		Kind: NativeCommitLive, Scope: batch.Scope, TenantID: batch.TenantID,
		Sequence: sequence, OperationID: batch.ID, InputFingerprint: fingerprint,
		FenceEpoch: fence.Epoch, AccountedAt: accountedAt,
		AcceptedLive: int64(len(selected)), AcceptedExceptions: exceptions,
		Totals: totals,
	}
	return nil, nil
}

func (s *DuckLakeStore) readDirectLivePreparation(ctx context.Context, p *directPreparedLive, fingerprint string) (directLiveBookkeeping, *directCatalog, LiveCommitResult, error) {
	batch := p.member.Batch
	if !slices.ContainsFunc(batch.Inputs, func(input LiveCommitInput) bool { return input.Identity != nil }) {
		c, err := newDirectCatalog(s, batch.Scope, &p.stats)
		if err != nil {
			return directLiveBookkeeping{}, nil, nil, err
		}
		prefetched := p.prefetch != nil
		state, result, err := p.readDirectLiveBatch(ctx, s.SharedCatalog, fingerprint, c)
		if !directLiveNeedsSeparateCatalog(err) {
			if err != nil || result != nil {
				return state, nil, result, err
			}
			if err := state.options.validate(c.dataPath); err != nil {
				return state, nil, nil, err
			}
			if err := state.layout.apply(c); err != nil {
				return state, nil, nil, err
			}
			if state.window.snapshot >= c.snapshot.id {
				c.preparedLiveStats = state.stats
				return state, c, nil, nil
			}
			if prefetched && p.member.Session.group.train != nil {
				return state, nil, nil, ErrDirectLiveTrainFallback
			}
		}
	}
	// UUID catch-up and identity file reads must use the same snapshot as
	// the bookkeeping and layout. Start over in a repeatable-read transaction.
	tx, err := s.beginHostedBookkeepingRead(ctx)
	if err != nil {
		return directLiveBookkeeping{}, nil, nil, err
	}
	state, result, err := p.readDirectLiveBatch(ctx, tx, fingerprint, nil)
	if err != nil || result != nil {
		tx.Rollback()
		return state, nil, result, err
	}
	c, err := openDirectCatalog(ctx, s, batch.Scope, tx, &p.stats)
	if err != nil {
		tx.Rollback()
	}
	return state, c, nil, err
}

func (p *directPreparedLive) readDirectLiveBatch(ctx context.Context, db hostedBookkeepingQuery, fingerprint string, catalog *directCatalog) (directLiveBookkeeping, LiveCommitResult, error) {
	member, batch := p.member, p.member.Batch
	var state directLiveBookkeeping
	var err error
	if prefetched := p.prefetch; prefetched != nil && catalog != nil {
		p.prefetch = nil
		state, err = prefetched.row.bookkeeping(batch.Scope, member.Checkpoint, p.now, member.Observe, prefetched.duration)
	} else {
		p.stats.AttemptedPGStatements++
		state, err = readDirectLiveBookkeeping(ctx, db, batch, member.Checkpoint, p.now, member.Observe, catalog)
	}
	if err != nil {
		return state, nil, err
	}
	if prior := state.prior; prior.Sequence > 0 {
		if prior.Kind != NativeCommitLive || prior.InputFingerprint != fingerprint || prior.TenantID != batch.TenantID {
			return state, nil, errLiveBatchIdentityChanged
		}
		if prior.Sequence > state.stream.High {
			return state, nil, ErrNativeEvidenceGap
		}
		return state, CommittedLiveBatch{Evidence: prior}, nil
	}
	if duplicate := state.duplicate; duplicate.Valid {
		if duplicate.String != fingerprint {
			return state, nil, errLiveBatchIdentityChanged
		}
		return state, DuplicateLiveBatch{}, nil
	}
	started := time.Now()
	err = state.stream.authorize(p.fence, batch.TenantID, true)
	member.Observe.since(LiveCommitFence, started)
	return state, nil, err
}

func (s *DuckLakeStore) stageDirectLiveProof(ctx context.Context, p *directPreparedLive) error {
	e := &p.evidence
	effects, err := p.member.Stager.StageLiveEffects(ctx, SelectedLiveEffects{
		Scope: e.Scope, TenantID: e.TenantID, BatchID: e.OperationID, Sequence: e.Sequence, Events: p.eligible,
	})
	if err != nil {
		return err
	}
	if err := s.validateStagedEffects(e.Scope, effects); err != nil {
		return err
	}
	e.Effects = effects
	started := time.Now()
	e.ProofFingerprint, err = nativeEvidenceFingerprint(*e)
	if err == nil {
		p.bookkeepingChange, err = encodeHostedBookkeepingChange(p.fence, p.stream, e, true)
	}
	p.member.Observe.since(LiveCommitProofInsert, started)
	return err
}

func (s *DuckLakeStore) commitPreparedDirectLive(ctx context.Context, group *ProjectWriteGroup, prepared []*directPreparedLive, stats *DirectLiveCycleStats,
	hooks DirectLiveGroupHooks) {
	ready := make([]*directPreparedLive, 0, len(prepared))
	for _, p := range prepared {
		if p.outcome.Err == nil && p.outcome.Result == nil {
			ready = append(ready, p)
		}
	}
	if len(ready) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, directLiveCommitTimeout)
	defer cancel()

	started := time.Now()
	stats.AttemptedPGStatements++
	err := group.runControlTx(ctx, "", func(ctx context.Context, tx *sql.Tx, held map[int64]bool) error {
		if hooks.Authorize != nil {
			members := make([]*directPreparedLive, 0, len(ready))
			requests := make([]DirectLiveAuthorization, 0, len(ready))
			for _, p := range ready {
				if err := context.Cause(p.ctx); err != nil {
					p.outcome.Err = err
					continue
				}
				if !group.ownsFence(p.fence, held) {
					p.outcome.Err = ErrProjectWriteFenceStale
					continue
				}
				members = append(members, p)
				batch := p.member.Batch
				requests = append(requests, DirectLiveAuthorization{Scope: batch.Scope, TenantID: batch.TenantID})
			}
			if len(requests) > 0 {
				errs, err := hooks.Authorize(ctx, tx, requests)
				if err != nil {
					return err
				}
				if len(errs) != len(requests) {
					return errors.New("group live authorization returned a different number of results")
				}
				for i, p := range members {
					p.outcome.Err = errs[i]
				}
			}
		}
		batched, err := s.writeDirectLiveGroupAppends(ctx, tx, ready, hooks.Authorize != nil, stats)
		if err != nil {
			// A definite pre-COMMIT failure can be split by the caller. A
			// failed or unknown COMMIT response never takes this branch.
			return errors.Join(ErrDirectLivePublication, err)
		}
		savepoints := len(ready) > 1 && hooks.Authorize == nil
		exec := func(statement string) error {
			stats.AttemptedPGStatements++
			_, err := tx.ExecContext(ctx, statement)
			return err
		}
		for _, p := range ready {
			if p.outcome.Err != nil || batched[p] {
				continue
			}
			if err := context.Cause(p.ctx); err != nil {
				p.outcome.Err = err
				continue
			}
			if savepoints {
				if err := exec("SAVEPOINT pc_direct_live_member"); err != nil {
					return err
				}
			}
			var started time.Time
			if p.member.Timing != nil {
				started = time.Now()
			}
			p.outcome.Err = directLivePhaseError(ctx, s.writePreparedDirectLive(ctx, group, tx, held, p, hooks.Authorize == nil))
			if p.member.Timing != nil {
				p.member.Timing.Catalog = time.Since(started)
			}
			if !savepoints {
				if p.outcome.Err != nil {
					// The failed member keeps its own error. The caller can
					// retry the peers only after this pre-COMMIT rollback.
					return errors.Join(ErrDirectLivePublication, p.outcome.Err)
				}
				continue
			}
			if p.outcome.Err != nil {
				if err := exec("ROLLBACK TO SAVEPOINT pc_direct_live_member"); err != nil {
					return fmt.Errorf("rollback direct live member: %w", err)
				}
			}
			if err := exec("RELEASE SAVEPOINT pc_direct_live_member"); err != nil {
				return err
			}
		}
		if hooks.Publish != nil {
			evidence := make([]NativeCommitEvidence, 0, len(ready))
			for _, p := range ready {
				if p.outcome.Err == nil && p.duplicateFingerprint == "" {
					evidence = append(evidence, p.evidence)
				}
			}
			if len(evidence) > 0 {
				if err := hooks.Publish(ctx, tx, evidence); err != nil {
					return errors.Join(ErrDirectLivePublication, err)
				}
			}
		}
		if s.queryMirror != nil {
			for _, p := range ready {
				if p.outcome.Err == nil && p.duplicateFingerprint == "" {
					p.finishQueryCommit = s.queryMirror.beginCommit(p.member.Batch.Scope)
				}
			}
		}
		return nil
	})
	elapsed := time.Since(started)
	phaseErr := directLivePhaseError(ctx, err)
	for _, p := range ready {
		if p.finishQueryCommit != nil {
			var delta *hostedQueryDelta
			if err == nil && !p.queryDelta.to.time.IsZero() {
				delta = &p.queryDelta
			}
			p.finishQueryCommit(delta, false)
		}
		if p.member.Timing != nil {
			p.member.Timing.Commit = elapsed
		}
		if p.member.Observe != nil {
			p.member.Observe(LiveCommitTransaction, elapsed)
		}
		if p.outcome.Err == nil {
			p.outcome.Err = phaseErr
		}
		if p.outcome.Err != nil {
			if errors.Is(p.outcome.Err, context.DeadlineExceeded) {
				p.timeout = "commit"
			}
			continue
		}
		if p.duplicateFingerprint != "" {
			p.outcome.Result = DuplicateLiveBatch{}
		} else {
			p.outcome.Result = CommittedLiveBatch{Evidence: p.evidence, Fresh: true}
		}
	}
}

func (s *DuckLakeStore) writePreparedDirectLive(ctx context.Context, group *ProjectWriteGroup, tx *sql.Tx, held map[int64]bool, p *directPreparedLive, authorizeMember bool) error {
	if !group.ownsFence(p.fence, held) {
		return ErrProjectWriteFenceStale
	}
	if authorizeMember {
		if err := p.member.Authorize(ctx, tx); err != nil {
			return err
		}
	}
	if err := context.Cause(p.ctx); err != nil {
		return err
	}
	p.catalog.tx = tx
	if p.duplicateFingerprint != "" {
		latest, err := p.catalog.latest(ctx)
		if err != nil {
			return err
		}
		if pinned := p.catalog.snapshot; latest.id != pinned.id || latest.schemaVersion != pinned.schemaVersion ||
			latest.nextCatalogID != pinned.nextCatalogID || latest.nextFileID != pinned.nextFileID || !latest.time.Equal(pinned.time) {
			return errDirectSnapshotConflict
		}
		p.stats.AttemptedPGStatements++
		if err := lockHostedStreamGeneration(ctx, tx, p.stream); err != nil {
			return err
		}
		_, err = s.writeDirectLiveIndex(ctx, tx, p, p.catalog.snapshot.id, 0)
		return err
	}
	c := p.catalog
	mutation, count, err := prepareDirectLiveFileMutation(p)
	if err != nil {
		return err
	}
	if len(mutation.claimArgs) == 0 {
		_, changes, err := directSnapshotChanges(p.files, p.deletes)
		if err != nil {
			return err
		}
		c.bookkeepingChange = p.bookkeepingChange
		mutation.stats, mutation.committedAt, err = c.claimLiveSnapshot(ctx, count, changes, p.files, p.deletes)
		if err != nil {
			return err
		}
	}
	snapshot := c.snapshot
	if _, err := s.writeDirectLiveMetadata(ctx, tx, p, snapshot.id+1, int(count), &mutation); err != nil {
		return err
	}
	var delta *hostedQueryDelta
	if s.queryMirror != nil {
		p.captureQueryDelta(mutation, count)
		delta = &p.queryDelta
	}
	return c.registerDeletes(ctx, snapshot.id+1, snapshot.nextFileID+int64(len(p.files)), p.deletes, delta)
}

func (p *directPreparedLive) captureQueryDelta(mutation directLiveFileMutation, count int64) {
	snapshot := p.catalog.snapshot
	snapshot.time = snapshot.time.UTC()
	p.queryDelta = hostedQueryDelta{
		scope: p.member.Batch.Scope, from: snapshot, to: snapshot.advance(count, mutation.committedAt),
		files: mutation.files, columnStats: mutation.stats,
	}
}

func prepareDirectLiveFileMutation(p *directPreparedLive) (directLiveFileMutation, int64, error) {
	c := p.catalog
	count, changes, err := directSnapshotChanges(p.files, p.deletes)
	if err != nil {
		return directLiveFileMutation{}, 0, err
	}
	files, retired, err := directFileChanges(c.snapshot.nextFileID, p.files, p.deletes)
	if err != nil {
		return directLiveFileMutation{}, 0, err
	}
	mutation := directLiveFileMutation{files: files, retired: retired}
	if c.preparedLiveStats == nil || len(p.deletes) > 0 {
		return mutation, count, nil
	}
	mutation.stats, err = mergePreparedDirectLiveStats(c.preparedLiveStats, p.files)
	if err != nil {
		return directLiveFileMutation{}, 0, err
	}
	args, err := c.snapshotClaimArgs(count, []any{changes, p.bookkeepingChange})
	if err != nil {
		return directLiveFileMutation{}, 0, err
	}
	// $4 already carries the snapshot to install. The remaining fields
	// compare the pinned head and describe the new snapshot.
	mutation.claimArgs = args[1:]
	return mutation, count, nil
}
