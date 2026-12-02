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
	directLiveUploadWorkers = 8

	// DirectLivePrepareWorkers bounds parallel catalog reads and Parquet encoding.
	DirectLivePrepareWorkers = 8
)

var errDirectLiveMemberTimeout = fmt.Errorf("direct live member phase: %w", context.DeadlineExceeded)

// DirectLiveMember binds one staged batch to a member of its write group.
// Authorize runs inside that member's savepoint. Stager and Observe may run
// concurrently with those of other members.
type DirectLiveMember struct {
	Session     *ProjectWriteSession
	Batch       LiveCommitBatch
	Reservation EventIDReservation
	Stager      LiveEffectStager
	Checkpoint  NativeEffectCheckpoint
	DedupWindow time.Duration
	Observe     LiveCommitObserver
	Authorize   func(context.Context, *sql.Tx) error
	Context     context.Context
}

type DirectLiveOutcome struct {
	Result         LiveCommitResult
	Err            error
	MemberTimedOut bool // A member's own phase deadline expired during precommit work.
}

// DirectLiveCycleStats counts attempted catalog and upload operations, including
// failed members. CompressedBytes is the sum of attempted Parquet PUT sizes.
// Timeouts counts each timed-out member in the phase that failed it.
type DirectLiveCycleStats struct {
	AttemptedPUTs, AttemptedPGStatements, CompressedBytes          int64
	PrepareDuration, StageDuration, UploadDuration, CommitDuration time.Duration
	Timeouts                                                       map[string]int
}

type directPreparedLive struct {
	ctx                  context.Context
	member               DirectLiveMember
	fence                ProjectWriteFence
	catalog              *directCatalog
	evidence             NativeCommitEvidence
	eligible             []event.Event
	effective            []LiveCommitInput
	files                []directFile
	deletes              []directDelete
	attemptID            string
	duplicateFingerprint string
	now                  time.Time
	window               time.Duration
	stats                DirectLiveCycleStats
	outcome              DirectLiveOutcome
	timeout              string
}

// CommitDirectLiveGroup prepares and uploads immutable objects before writing
// catalog metadata. The transaction runs on the PostgreSQL backend holding all
// member project locks. Savepoints isolate member failures. Only a successful
// outer commit returns fresh evidence. Results preserve the input order.
func (s *DuckLakeStore) CommitDirectLiveGroup(ctx context.Context, group *ProjectWriteGroup, members []DirectLiveMember) ([]DirectLiveOutcome, DirectLiveCycleStats) {
	ctx, cancel := context.WithTimeout(ctx, directLiveCycleTimeout)
	defer cancel()
	deadline, _ := ctx.Deadline()
	// Give the catalog transaction its own time even when staging or uploads
	// exhaust the rest of the cycle. Short caller deadlines share their budget.
	commitReserve := min(directLiveCommitTimeout, max(0, time.Until(deadline))/2)
	workDeadline := deadline.Add(-commitReserve)

	var stats DirectLiveCycleStats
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
		byKey[key] = item
		prepared = append(prepared, item)
	}
	slices.SortFunc(prepared, func(a, b *directPreparedLive) int {
		return compareProjectWriteKeys(a.fence.Key, b.fence.Key)
	})

	var catchupBytes atomic.Int64
	stats.PrepareDuration = runDirectLivePhase(prepared, DirectLivePrepareWorkers, workDeadline, "prepare", func(ctx context.Context, p *directPreparedLive) {
		catchup := directLiveCatchupReservation{total: &catchupBytes}
		p.outcome.Result, p.outcome.Err = s.prepareDirectLive(ctx, p, &catchup)
		if p.outcome.Err != nil {
			p.effective = nil
			catchup.release()
		}
	})
	uploads := slices.DeleteFunc(slices.Clone(prepared), func(p *directPreparedLive) bool {
		return p.outcome.Err != nil || p.outcome.Result != nil || p.duplicateFingerprint != ""
	})
	// A stager can reserve effects on the shared PostgreSQL session. Only that
	// control transaction is serialized, so effect object PUTs can overlap.
	stats.StageDuration = runDirectLivePhase(uploads, directLiveStageWorkers, workDeadline, "stage", func(ctx context.Context, p *directPreparedLive) {
		p.outcome.Err = s.stageDirectLiveProof(ctx, p)
	})
	stats.UploadDuration = runDirectLivePhase(uploads, directLiveUploadWorkers, workDeadline, "upload", func(ctx context.Context, p *directPreparedLive) {
		p.outcome.Err = s.uploadDirectLive(ctx, p)
	})

	started := time.Now()
	s.commitPreparedDirectLive(ctx, group, prepared, &stats)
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
				phaseDeadline := deadline
				cause := context.DeadlineExceeded
				if memberDeadline := time.Now().Add(directLivePhaseTimeout); memberDeadline.Before(deadline) {
					phaseDeadline = memberDeadline
					cause = errDirectLiveMemberTimeout
				}
				ctx, cancel := context.WithDeadlineCause(p.ctx, phaseDeadline, cause)
				if err := context.Cause(ctx); err != nil {
					p.outcome.Err = err
				} else {
					work(ctx, p)
				}
				p.outcome.Err = directLivePhaseError(ctx, p.outcome.Err)
				if errors.Is(p.outcome.Err, context.DeadlineExceeded) {
					p.timeout = phase
					p.outcome.MemberTimedOut = context.Cause(ctx) == errDirectLiveMemberTimeout &&
						p.ctx.Err() == nil && p.member.Session.Context().Err() == nil &&
						(p.member.Context == nil || p.member.Context.Err() == nil) && time.Now().Before(deadline)
				}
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

func directLivePhaseError(ctx context.Context, err error) error {
	if cause := context.Cause(ctx); err != nil && errors.Is(cause, context.DeadlineExceeded) && !errors.Is(err, context.DeadlineExceeded) {
		return errors.Join(err, cause)
	}
	return err
}

func (s *DuckLakeStore) prepareDirectLive(ctx context.Context, p *directPreparedLive, catchup *directLiveCatchupReservation) (LiveCommitResult, error) {
	member, fence := p.member, p.fence
	batch := member.Batch
	if !member.Reservation.matches(fence, batch.ID, len(batch.Inputs)) {
		return nil, errors.New("invalid hosted live event ID reservation")
	}
	fingerprint, err := validateLiveCommitBatch(fence, batch)
	if err != nil {
		return nil, err
	}
	if member.Stager == nil || member.Authorize == nil {
		return nil, errors.New("direct live commit requires effects staging and a control guard")
	}
	if err := s.checkDirectLiveCatalog(batch.Scope.Key); err != nil {
		return nil, err
	}
	tx, err := s.SharedCatalog.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if err := checkDirectLiveRegistry(ctx, tx, batch.Scope, &p.stats); err != nil {
		return nil, err
	}

	started := time.Now()
	c, err := openDirectCatalog(ctx, s, batch.Scope, tx, &p.stats)
	if err != nil {
		return nil, err
	}
	if err := c.requireHostedLiveSchema(ctx); err != nil {
		return nil, err
	}
	writeGuard, err := c.readDirectLiveGuard(ctx, batch.Scope, member.Checkpoint)
	member.Observe.since(LiveCommitPredecessor, started)
	if err != nil {
		return nil, err
	}
	started = time.Now()
	prior, found, err := c.readDirectLiveProofs(ctx, batch, member.Checkpoint, fingerprint)
	member.Observe.since(LiveCommitProofLookup, started)
	if err != nil {
		return nil, err
	}
	if found {
		return CommittedLiveBatch{Evidence: prior}, nil
	}
	p.stats.AttemptedPGStatements++
	duplicateFingerprint, found, err := readDirectDuplicateReceipt(ctx, tx, batch.Scope, batch.ID)
	if err != nil {
		return nil, err
	}
	if found {
		if duplicateFingerprint != fingerprint {
			return nil, errors.New("native batch identity was reused with different validated input")
		}
		return DuplicateLiveBatch{}, nil
	}
	started = time.Now()
	err = c.prepareDirectLiveGuard(ctx, &writeGuard, fence, batch.TenantID, member.Checkpoint)
	member.Observe.since(LiveCommitFence, started)
	if err != nil {
		return nil, err
	}

	p.now = s.liveCommitTime()
	p.window = member.DedupWindow
	if p.window == 0 {
		p.window = defaultDirectLiveDedupWindow
	}
	if p.window < 0 {
		return nil, errors.New("direct live deduplication window must be positive")
	}
	started = time.Now()
	positions, seed, err := c.directLiveSelections(ctx, batch, p.now, p.window, catchup)
	member.Observe.since(LiveCommitHeads, started)
	if err != nil {
		return nil, err
	}
	p.catalog = c
	p.effective = slices.Grow(seed, len(positions))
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
	totals, previousTotal, err := c.readDirectLiveTotals(ctx, sequence, accountedAt, int64(len(selected)))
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
	deletions.add(writeGuard)
	if previousTotal != nil {
		deletions.add(*previousTotal)
	}
	for _, change := range []struct {
		table string
		rows  [][]any
	}{
		{"hosted_write_guard", [][]any{writeGuard.Values}},
		{"native_usage_totals", [][]any{{totals.Day, totals.Revision, totals.Live, totals.Import}}},
	} {
		file, err := c.stage(ctx, change.table, change.rows)
		if err != nil {
			return nil, err
		}
		files = append(files, file)
	}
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
		Totals: []NativeSourceTotals{totals},
	}
	return nil, nil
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
	proof, err := stageDirectLiveProof(ctx, p.catalog, e)
	p.member.Observe.since(LiveCommitProofInsert, started)
	if err != nil {
		if errors.Is(err, ErrDirectLiveUnsupported) {
			return fmt.Errorf("direct live proof could not be staged: %v", err)
		}
		return err
	}
	p.files = append(p.files, proof)
	return nil
}

func (s *DuckLakeStore) uploadDirectLive(ctx context.Context, p *directPreparedLive) error {
	scope := p.evidence.Scope
	files := slices.Clone(p.files)
	for _, d := range p.deletes {
		if !d.wholeFile {
			files = append(files, d.file)
		}
	}
	uris := make([]string, len(files))
	for i, file := range files {
		uris[i] = file.uri
	}
	attemptID, err := s.registerDirectUploadIntent(ctx, scope, p.fence, uris, &p.stats)
	if err != nil {
		return err
	}
	p.attemptID = attemptID
	for i, file := range files {
		if err := p.catalog.upload(ctx, file); err != nil {
			return err
		}
		var nextURI string
		if i+1 < len(files) {
			nextURI = files[i+1].uri
		}
		p.stats.AttemptedPGStatements++
		if err := s.completeDirectUpload(ctx, scope, p.fence, attemptID, file.uri, nextURI); err != nil {
			return err
		}
	}
	return nil
}

func (s *DuckLakeStore) commitPreparedDirectLive(ctx context.Context, group *ProjectWriteGroup, prepared []*directPreparedLive, stats *DirectLiveCycleStats) {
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
	err := group.RunControlTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		exec := func(statement string) error {
			stats.AttemptedPGStatements++
			_, err := tx.ExecContext(ctx, statement)
			return err
		}
		if err := exec(`SET LOCAL lock_timeout='250ms'`); err != nil {
			return err
		}
		for _, p := range ready {
			if err := context.Cause(p.ctx); err != nil {
				p.outcome.Err = err
				continue
			}
			if err := exec("SAVEPOINT pc_direct_live_member"); err != nil {
				return err
			}
			p.outcome.Err = directLivePhaseError(ctx, s.writePreparedDirectLive(ctx, group, tx, p))
			if p.outcome.Err != nil {
				if err := exec("ROLLBACK TO SAVEPOINT pc_direct_live_member"); err != nil {
					return fmt.Errorf("rollback direct live member: %w", err)
				}
			}
			if err := exec("RELEASE SAVEPOINT pc_direct_live_member"); err != nil {
				return err
			}
		}
		return nil
	})
	elapsed := time.Since(started)
	err = directLivePhaseError(ctx, err)
	for _, p := range ready {
		if p.member.Observe != nil {
			p.member.Observe(LiveCommitTransaction, elapsed)
		}
		if p.outcome.Err == nil {
			p.outcome.Err = err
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

func (s *DuckLakeStore) writePreparedDirectLive(ctx context.Context, group *ProjectWriteGroup, tx *sql.Tx, p *directPreparedLive) error {
	p.stats.AttemptedPGStatements++
	if err := group.OwnsFence(ctx, tx, p.fence); err != nil {
		return err
	}
	if err := p.member.Authorize(ctx, tx); err != nil {
		return err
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
		scope := p.member.Batch.Scope
		if err := s.writeDirectLiveIndex(ctx, tx, p, p.catalog.snapshot.id); err != nil {
			return err
		}
		p.stats.AttemptedPGStatements++
		return writeDirectDuplicateReceipt(ctx, tx, scope, p.member.Batch.ID, p.duplicateFingerprint)
	}
	if err := p.catalog.commitSnapshot(ctx, p.files, p.deletes); err != nil {
		// Once effects have been staged, a catalog error must be reconciled
		// by replay. A DuckDB fallback is valid only during preparation.
		if errors.Is(err, ErrDirectLiveUnsupported) {
			return fmt.Errorf("direct live metadata could not be committed: %v", err)
		}
		return err
	}
	if err := s.writeDirectLiveIndex(ctx, tx, p, p.catalog.snapshot.id+1); err != nil {
		return err
	}
	count := len(p.files)
	for _, d := range p.deletes {
		if !d.wholeFile {
			count++
		}
	}
	p.stats.AttemptedPGStatements++
	return s.finishDirectUploadIntent(ctx, tx, p.evidence.Scope, p.fence, p.attemptID, count)
}

func (s *DuckLakeStore) writeDirectLiveIndex(ctx context.Context, tx *sql.Tx, p *directPreparedLive, snapshot int64) error {
	scope := p.member.Batch.Scope
	if len(p.effective) > 0 {
		if err := writeDirectLiveUUIDs(ctx, tx, scope, p.effective, p.now, p.window, &p.stats); err != nil {
			return err
		}
	}
	p.stats.AttemptedPGStatements++
	return writeDirectLiveUUIDSnapshot(ctx, tx, scope, snapshot, p.window)
}
