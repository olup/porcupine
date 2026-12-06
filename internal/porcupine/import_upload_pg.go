package porcupine

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/olup/porcupine/internal/apierr"
	"github.com/olup/porcupine/internal/auth"
	eventapi "github.com/olup/porcupine/internal/event"
	"github.com/olup/porcupine/internal/importer"
	lakeapi "github.com/olup/porcupine/internal/lake"
	"github.com/olup/porcupine/internal/observability"
)

type importProject struct {
	scope  lakeapi.HostedProjectScope
	tenant string
}

const hostedImportAdmissionLock int64 = 50938433701251924

func (m *importManager) writeLock(ctx context.Context, tx *sql.Tx) error {
	if m.hosted == nil {
		return importWriteLock(ctx, tx)
	}
	_, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1)`, hostedImportAdmissionLock)
	return err
}
func hostedImportError(err error) error {
	if err == nil {
		return nil
	}
	var httpErr *apierr.Error
	var budget *tenantIngestionError
	switch {
	case errors.As(err, &httpErr):
		return err
	case errors.As(err, &budget):
		return tenantIngestionProblem(err)
	case errors.Is(err, lakeapi.ErrImportChunkConflict):
		return apierr.New(409, "import progress changed")
	default:
		return apierr.New(503, "import storage unavailable")
	}
}

type hostedImportParser struct {
	Version                        int
	Generation, Offset, LineNumber int64
	Tail                           []byte
	HashState                      []byte // Retained for decoding old committed proofs only.
	Discarding                     bool
}

func (m *importManager) openHostedImportParser(ctx context.Context, p importProject, job *storedImportJob) error {
	checkpoint := job.Progress.Checkpoint
	if checkpoint.Generation == 0 {
		return nil
	}
	raw, err := m.hosted.native.Remote.ReadImmutableImportCheckpoint(ctx, p.scope, job.ID, job.Progress.FileID, checkpoint.Parser)
	if err != nil {
		return err
	}
	var parser hostedImportParser
	if err = decodeHostedJSON(raw, &parser); err != nil {
		return err
	}
	if parser.Version != 1 || parser.Generation != checkpoint.Generation || parser.Offset != checkpoint.Offset || parser.LineNumber != checkpoint.LineNumber || len(parser.Tail) > importer.MaxRowBytes || parser.Discarding && len(parser.Tail) != 0 {
		return errors.New("invalid hosted import parser")
	}
	for i := range job.Files {
		if job.Files[i].ID == job.Progress.FileID {
			job.Files[i].ChunkState.Tail = parser.Tail
			job.Files[i].ChunkState.Discarding = parser.Discarding
			return nil
		}
	}
	return errors.New("import parser file missing")
}

const importChunkPreparationTimeout = 2 * time.Minute
const importWindowPreparationTimeout = 20 * time.Minute

var errImportNeedsInitialization = errors.New("import project needs native initialization")

// Existing projects normally take the fence only after preparation. A fresh
// project needs a separate bootstrap cut; a recovery-only call must still
// settle existing proofs even if there is no new source work.
func (m *importManager) runHostedImportQuantum(ctx context.Context, project string) (bool, error) {
	f := m.hosted
	key := lakeapi.ProjectWriteKey{SourceID: f.native.Config.SharedSourceID, ProjectID: project}
	more, err := m.prepareHostedImportQuantum(ctx, key, false)
	if !errors.Is(err, errImportNeedsInitialization) && (more || err != nil) {
		return more, err
	}
	fenceCtx, cancel := context.WithTimeout(ctx, importChunkCommitTimeout)
	defer cancel()
	session, err := f.coordinator.TryAcquire(fenceCtx, key)
	if err != nil {
		return true, err
	}
	err = f.runActiveHostedProject(fenceCtx, session, project, func(ctx context.Context) error {
		var tenant string
		if err := m.db.QueryRowContext(ctx, `SELECT tenant_id FROM projects WHERE id=$1`, project).Scan(&tenant); err != nil {
			return err
		}
		return f.reconcileRecoveryProject(ctx, session, key, tenant)
	})
	if err = errors.Join(err, session.Release()); err != nil {
		return true, err
	}
	cancel()
	return m.prepareHostedImportQuantum(ctx, key, false)
}

// Keep an activity ticket during source reads and analytical preparation so
// deletion drains this attempt, without blocking capture on the write fence.
func (m *importManager) prepareHostedImportQuantum(parent context.Context, key lakeapi.ProjectWriteKey, recovery bool) (bool, error) {
	// Limit a recovery turn to two ranges so other projects still get a sweep.
	// Explicit single-quantum callers retain their original behavior.
	var next *parsedImportRange
	more, err := m.prepareHostedImportRange(parent, key, recovery, nil, &next)
	if !recovery || !more || err != nil || next == nil {
		return more, err
	}
	return m.prepareHostedImportRange(parent, key, recovery, next, nil)
}

func (m *importManager) prepareHostedImportRange(parent context.Context, key lakeapi.ProjectWriteKey, recovery bool, cached *parsedImportRange, next **parsedImportRange) (more bool, err error) {
	f := m.hosted
	activityCtx, cancelActivity := context.WithCancel(parent)
	defer cancelActivity()
	stopActivity := f.incarnation.cancelOnLoss(cancelActivity)
	defer stopActivity()
	ctx, cancel := context.WithTimeout(activityCtx, importChunkPreparationTimeout)
	defer cancel()
	if err := m.quantum.Lock(ctx); err != nil {
		return true, err
	}
	defer m.quantum.Unlock()
	job, found, err := m.nextRunnableJob(ctx, key.ProjectID)
	if err != nil || !found {
		return false, err
	}
	if job.Policy.Version == 3 {
		// The larger window has its own bounded preparation deadline.
		cancel()
		ctx, cancel = context.WithTimeout(activityCtx, importWindowPreparationTimeout)
		defer cancel()
	}
	var cachedBatch importer.Batch
	if cached != nil {
		var ok bool
		cachedBatch, ok = cached.use(job)
		if !ok {
			return true, nil
		}
		if f.metrics != nil {
			f.metrics.Add("porcupine_hosted_import_source_ahead_ranges_total", 1, observability.Label{Name: "result", Value: "reused"})
		}
	}
	var generation int64
	if recovery {
		// A sweep candidate may have been selected before another worker
		// deferred recovery. Respect that backoff before starting source work.
		var deferred bool
		if err := m.db.QueryRowContext(ctx, `SELECT coalesce(r.generation,0),coalesce(r.retry_at>clock_timestamp(),false)
FROM projects p LEFT JOIN hosted_recovery_pending r ON r.project_id=p.id WHERE p.id=$1`, key.ProjectID).Scan(&generation, &deferred); err != nil {
			return false, err
		}
		if deferred {
			return false, nil
		}
	}
	ticket := eventapi.NewID()
	defer func() { err = errors.Join(err, f.finishProjectActivity(activityCtx, key.ProjectID, ticket)) }()
	if err := f.beginNativeActivity(ctx, key, ticket); err != nil {
		return true, err
	}
	scope, err := f.native.LookupHostedProjectExisting(ctx, key)
	if errors.Is(err, sql.ErrNoRows) {
		return true, errImportNeedsInitialization
	}
	if err != nil {
		return true, err
	}
	p := importProject{scope: scope, tenant: job.TenantID}
	var input lakeapi.ImportChunkInput
	var prepared *lakeapi.PreparedImportChunk
	reason := "source"
	var ahead *importSourceAhead
	var proof *lakeapi.ImportChunkOutcome
	defer func() {
		// The fence has been released by now; never wait for source I/O while
		// holding it. The project activity ticket and quantum still cover us.
		if err == nil && next != nil {
			*next = ahead.finish(proof)
		} else {
			ahead.discard()
		}
		if ahead != nil && f.metrics != nil {
			result := "discarded"
			switch {
			case next != nil && *next != nil:
				result = "ready"
			case errors.Is(ahead.err, importer.ErrSourceAheadCapacity):
				result = "capacity"
			case ahead.err != nil && !errors.Is(ahead.err, context.Canceled):
				result = "error"
			}
			f.metrics.Add("porcupine_hosted_import_source_ahead_ranges_total", 1, observability.Label{Name: "result", Value: result})
		}
	}()
	var spool *importWindowSpool
	defer func() {
		if spool != nil {
			err = errors.Join(err, spool.close())
		}
	}()
	var prepErr error
	if cached == nil {
		prepErr = m.openHostedImportParser(ctx, p, &job)
	}
	if prepErr == nil {
		prepare := func(plan storedImportJob, useCached bool) error {
			reason = "source"
			batch := cachedBatch
			var err error
			if useCached {
				// Source read-ahead is not an admission decision. Check fresh
				// execution authority before any new native preparation.
				err = m.checkImportExecution(ctx, plan)
				if err == nil {
					err = prepareImportBatchSource(plan.ProjectID, plan.SourceID, &batch)
				}
				if err == nil {
					err = m.checkImportExecution(ctx, plan)
				}
			} else {
				batch, err = m.buildImportBatch(ctx, plan)
			}
			if err != nil {
				return err
			}
			if recovery && next != nil && plan.Policy == job.Policy {
				deadline, _ := ctx.Deadline()
				ahead = m.startImportSourceAhead(activityCtx, deadline, plan, batch)
			}
			reason = "storage"
			input, err = m.prepareHostedBatch(ctx, p, plan, batch)
			if err != nil {
				return err
			}
			prepared, err = f.native.PrepareImportChunk(ctx, input)
			return err
		}
		if job.Policy.Version == 3 {
			var window lakeapi.ImportWindowInput
			window, spool, prepErr = m.prepareHostedWindow(ctx, p, job)
			if prepErr == nil {
				reason = "storage"
				input = window.Input
				prepared, prepErr = f.native.PrepareImportWindow(ctx, window)
			}
		} else {
			prepErr = prepare(job, cached != nil)
		}
		if importNeedsPrefixFallback(job.Policy.Version, prepErr) {
			// v2 and v3 freeze a bounded v2 prefix fallback when the layout
			// is unsupported or actual native state exceeds capacity. For v3,
			// a source capacity failure also warrants a smaller prefix. Never
			// send a candidate-less v3 aggregate to the SQL fallback.
			if prepared != nil {
				prepared.Release()
				prepared = nil
			}
			if spool != nil {
				if err := spool.close(); err != nil {
					return true, err
				}
				spool = nil
			}
			reduced := job
			reduced.Policy = fallbackImportBatchPolicy(job.Policy)
			// The smaller cut invalidates speculative parser state. A cached
			// range has no opened parser, so reload before rebuilding it.
			ahead.discard()
			ahead = nil
			if cached != nil {
				cachedBatch = importer.Batch{}
				cached.batch = importer.Batch{}
				prepErr = m.openHostedImportParser(ctx, p, &reduced)
			}
			if cached == nil || prepErr == nil {
				prepErr = prepare(reduced, false)
			}
		}
		if prepared != nil {
			defer prepared.Release()
			if f.metrics != nil {
				lookup := "native"
				if prepared.UsesReceiptCache() {
					lookup = "exact_cache"
				}
				f.metrics.Add("porcupine_hosted_import_receipt_cache_chunks_total", 1, observability.Label{Name: "lookup", Value: lookup})
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return true, err
	}
	cancel()
	ctx, cancelFence := context.WithTimeout(activityCtx, importChunkCommitTimeout)
	defer cancelFence()
	// An intervening write may have invalidated preparation before upload.
	// There is nothing to install or publish under the fence in this attempt.
	if errors.Is(prepErr, lakeapi.ErrImportPreparationStale) {
		return true, nil
	}
	// Reconcile again: a different import or live train may have committed
	// during preparation. The source cursor must still be current.
	session, err := f.coordinator.TryAcquire(ctx, key)
	if err != nil {
		return true, err
	}
	lockedAt := time.Now()
	defer func() {
		err = errors.Join(err, session.Release())
		if f.metrics != nil {
			f.metrics.ObserveDuration("porcupine_hosted_import_fence_hold_seconds", time.Since(lockedAt))
		}
	}()
	more = true
	err = session.RunNative(ctx, func(ctx context.Context) error {
		fence := session.Fence(scope.StreamID)
		if err := f.native.AdvanceRecoveryFence(ctx, fence); err != nil {
			return err
		}
		if err := f.reconcileAndSettle(ctx, session, scope, fence, p.tenant); err != nil {
			if recovery && ctx.Err() == nil && session.Context().Err() == nil && !errors.Is(err, lakeapi.ErrProjectWriteFenceStale) && !errors.Is(err, errHostedProjectFenced) {
				return errors.Join(err, deferHostedRecovery(ctx, session, key.ProjectID, generation))
			}
			return err
		}
		current, err := m.loadJob(ctx, job.ProjectID, job.ID)
		if err != nil {
			return err
		}
		if current.Revision != job.Revision || current.State != "queued" && current.State != "processing" {
			return nil
		}
		if prepErr != nil && !errors.Is(prepErr, lakeapi.ErrDirectLiveUnsupported) {
			more, err = m.importQuantumFailure(ctx, job, prepErr, reason)
			return err
		}
		authorize := func(ctx context.Context) error {
			if err := m.checkImportExecution(ctx, current); err != nil {
				return err
			}
			if len(input.Candidates) > 0 || input.Key.PolicyVersion == 3 && input.Parsed.Rows > input.Parsed.Invalid {
				return f.policy.admit(ctx, p.tenant, 0)
			}
			return nil
		}
		var evidence lakeapi.NativeCommitEvidence
		if errors.Is(prepErr, lakeapi.ErrDirectLiveUnsupported) {
			if input.Key.PolicyVersion == 3 {
				return lakeapi.ErrImportChunkConflict
			}
			evidence, err = f.commitImportHeld(ctx, session, fence, input, authorize)
		} else {
			evidence, err = f.commitPreparedImportHeld(ctx, session, fence, input, prepared, authorize)
		}
		if errors.Is(err, lakeapi.ErrImportPreparationStale) {
			return nil
		}
		if err != nil {
			more, err = m.importQuantumFailure(ctx, job, err, "storage")
		} else if evidence.Import != nil && evidence.Import.Key == input.Key && evidence.Import.Next.Parser == input.Parser {
			proof = evidence.Import
		}
		return err
	})
	return more, err
}

func importNeedsPrefixFallback(version int, err error) bool {
	return version >= 2 && (errors.Is(err, lakeapi.ErrDirectLiveUnsupported) ||
		errors.Is(err, lakeapi.ErrImportBatchCapacity) ||
		version == 3 && errors.Is(err, importer.ErrBatchCapacity))
}

// The v3 fallback has the same source-prefix bounds and native policy as
// the existing v2 fallback. The persisted job policy remains unchanged.
func fallbackImportBatchPolicy(policy importer.BatchPolicy) importer.BatchPolicy {
	bound := importer.DefaultBatchPolicy()
	policy.Version = 2
	policy.WindowRows, policy.WindowDecodedBytes, policy.WindowScratchBytes, policy.WindowRanges = 0, 0, 0, 0
	policy.MaxDecodedBytes = min(policy.MaxDecodedBytes, bound.MaxDecodedBytes)
	policy.MaxRows = min(policy.MaxRows, bound.MaxRows)
	policy.MaxIdentityRows = min(policy.MaxIdentityRows, bound.MaxIdentityRows)
	policy.MaxIdentityIDs = min(policy.MaxIdentityIDs, bound.MaxIdentityIDs)
	policy.MaxRetainedBytes = min(policy.MaxRetainedBytes, bound.MaxRetainedBytes)
	return policy
}

func (m *importManager) prepareHostedBatch(ctx context.Context, p importProject, job storedImportJob, batch importer.Batch) (lakeapi.ImportChunkInput, error) {
	phase := "bytes"
	if batch.Final {
		phase = "final-bytes"
		if batch.ConsumedBytes == 0 {
			phase = "finalize"
		}
	}
	key := lakeapi.ImportChunkKey{Scope: p.scope, JobID: job.ID, FileID: job.Progress.FileID, Start: job.Progress.DecodedOffset, ExpectedEnd: job.Progress.DecodedOffset + batch.ConsumedBytes, Phase: phase}
	if job.Policy.Version >= 2 {
		key.PolicyVersion = job.Policy.Version
	}
	parser := hostedImportParser{Version: 1, Generation: job.Progress.Generation + 1, Offset: key.ExpectedEnd, LineNumber: batch.State.LineNumber, Tail: batch.State.Tail, Discarding: batch.State.Discarding}
	if batch.Final {
		parser.Tail = nil
		parser.Discarding = false
	}
	raw, err := json.Marshal(parser)
	if err != nil {
		return lakeapi.ImportChunkInput{}, err
	}
	ref, err := m.hosted.native.Remote.PutImmutableImportCheckpoint(ctx, p.scope, job.ID, key.FileID, raw)
	if err != nil {
		return lakeapi.ImportChunkInput{}, err
	}
	delta := importer.ImportCounts{Rows: batch.State.Counts.Rows - job.Progress.Checkpoint.Counts.Rows, Invalid: batch.State.Counts.Invalid - job.Progress.Checkpoint.Counts.Invalid}
	slices.SortFunc(batch.Failures, func(a, b importer.RowFailure) int { return cmp.Compare(a.Position, b.Position) })
	input := lakeapi.ImportChunkInput{Key: key, TenantID: p.tenant, ManifestSHA256: job.ManifestSHA256, SourceID: job.SourceID, Format: job.Manifest.Format, InputSHA256: batch.InputSHA256, Previous: job.Progress.Checkpoint, Parser: ref, LineNumber: batch.State.LineNumber, Parsed: delta, Samples: batch.Samples, Failures: batch.Failures}
	for i, row := range batch.Rows {
		row.Event.ProjectID = job.ProjectID
		row.Event.SourceID = job.SourceID
		input.Candidates = append(input.Candidates, lakeapi.ImportCandidate{Position: batch.Positions[i], Row: row})
	}
	return input, nil
}

func (m *importManager) markImportWaiting(ctx context.Context, job storedImportJob, reason string) error {
	_, err := m.db.ExecContext(ctx, `UPDATE import_uploads SET state='paused',retry_at_ms=0,wait_reason=$1,revision=revision+1,updated_at=$2 WHERE project_id=$3 AND id=$4 AND revision=$5 AND state IN ('queued','processing')`, reason, m.importTime(), job.ProjectID, job.ID, job.Revision)
	return err
}
func (m *importManager) cancelJob(ctx context.Context, project, job string, actor auth.Principal) error {
	if err := m.checkImportRequestAuthority(ctx, m.control, actor, project); err != nil {
		return err
	}
	current, err := m.loadJob(ctx, project, job)
	if err != nil {
		return err
	}
	if err := m.checkImportJobOwner(ctx, m.control, actor, current.ActorID); err != nil {
		return err
	}
	return m.terminalizeImportJob(ctx, project, job, "cancelled", "")
}

// Cancellation and expiry acquire the same acceptance cut as the worker. A
// successful return excludes later acceptance, including from stale readers.
func (m *importManager) terminalizeImportJob(ctx context.Context, project, job, state, reason string) error {
	finish := func(ctx context.Context) error {
		_, err := m.db.ExecContext(ctx, `UPDATE import_uploads SET state=$1,error=$2,wait_reason='',retry_at_ms=0,completed_at=$3,updated_at=$3,revision=revision+1,cleanup_state='pending' WHERE project_id=$4 AND id=$5 AND state IN ('uploading','queued','processing','paused')`, state, reason, m.importTime(), project, job)
		return err
	}
	if m.hosted == nil {
		if err := m.quantum.Lock(ctx); err != nil {
			return err
		}
		defer m.quantum.Unlock()
		return finish(ctx)
	}
	f := m.hosted
	key := lakeapi.ProjectWriteKey{SourceID: f.native.Config.SharedSourceID, ProjectID: project}
	session, err := f.coordinator.Acquire(ctx, key)
	if err != nil {
		return err
	}
	defer session.Release()
	return f.runActiveHostedProject(ctx, session, project, func(ctx context.Context) error {
		scope, err := f.native.LookupHostedProjectExisting(ctx, key)
		if errors.Is(err, sql.ErrNoRows) {
			return finish(ctx)
		}
		if err != nil {
			return err
		}
		var tenant string
		if err = m.db.QueryRowContext(ctx, `SELECT tenant_id FROM projects WHERE id=$1`, project).Scan(&tenant); err != nil {
			return err
		}
		fence := session.Fence(scope.StreamID)
		if err = f.native.AdvanceRecoveryFence(ctx, fence); err != nil {
			return err
		}
		if err = f.reconcileAndSettle(ctx, session, scope, fence, tenant); err != nil {
			return err
		}
		return finish(ctx)
	})
}

func (m *importManager) markImportRetry(ctx context.Context, job storedImportJob, reason string) error {
	_, err := m.db.ExecContext(ctx, `UPDATE import_uploads SET state='queued',wait_reason=$1,retry_at_ms=$2,revision=revision+1,updated_at=$3 WHERE project_id=$4 AND id=$5 AND revision=$6 AND state IN ('queued','processing')`, reason, m.rules.clock().Add(2*time.Second).UnixMilli(), m.importTime(), job.ProjectID, job.ID, job.Revision)
	return err
}

// Called only by the runner while it owns the same acceptance cut as terminalizeImportJob.
func (m *importManager) markImportTerminal(ctx context.Context, job storedImportJob, state, reason string) error {
	_, err := m.db.ExecContext(ctx, `UPDATE import_uploads SET state=$1,error=$2,wait_reason='',retry_at_ms=0,completed_at=$3,updated_at=$3,revision=revision+1,cleanup_state='pending' WHERE project_id=$4 AND id=$5 AND revision=$6 AND state IN ('queued','processing')`, state, reason, m.importTime(), job.ProjectID, job.ID, job.Revision)
	return err
}
