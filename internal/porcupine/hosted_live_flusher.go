package porcupine

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/olup/porcupine/internal/acceptance"
	lakeapi "github.com/olup/porcupine/internal/lake"
	"github.com/olup/porcupine/internal/observability"
	"github.com/olup/porcupine/internal/output"
	"github.com/olup/porcupine/internal/usage"
)

const hostedPolicyRefreshInterval = 10 * time.Second

type hostedLiveFlusher struct {
	imports            *importManager
	liveDurability     acceptance.Durability
	native             *lakeapi.DuckLakeStore
	coordinator        *lakeapi.PostgresProjectCoordinator
	publisher          *hostedEffectPublisher
	policy             hostedIngestionPolicy
	incarnation        *hostedIncarnation
	metrics            *operationalMetrics
	beginLiveFlush     func() func()
	directDedupWindow  time.Duration
	returnedActivities sync.Map
}

type hostedPublisherHooks struct {
	ensureCapacity        func(context.Context, *sql.Tx, string, string) error
	loadRule              func(context.Context, string, string, output.PipelineTarget) ([]byte, error)
	cancelMutationWebhook func(context.Context, *sql.Tx, output.PipelineScope, string, string) error
	checkpointImport      func(context.Context, *sql.Tx, lakeapi.NativeCommitEvidence) error
	wakeWebhook           func()
}

func newHostedLiveFlusher(control *sql.DB, native *lakeapi.DuckLakeStore, coordinator *lakeapi.PostgresProjectCoordinator, meter *usage.Store, effects *output.PGPipelineEffects, hooks hostedPublisherHooks) (*hostedLiveFlusher, error) {
	if control == nil || native == nil || native.SharedCatalog == nil || native.Remote == nil || coordinator == nil || meter == nil || meter.DB != control || !meter.Postgres {
		return nil, errors.New("hosted flusher requires real shared providers")
	}
	if effects == nil {
		return nil, errors.New("hosted flusher requires pipeline effects")
	}
	return &hostedLiveFlusher{
		native:      native,
		coordinator: coordinator,
		publisher: &hostedEffectPublisher{
			control:                control,
			effects:                effects,
			usage:                  meter,
			objects:                native.Remote,
			ensureCapacity:         hooks.ensureCapacity,
			loadRule:               hooks.loadRule,
			cancelMutationWebhook:  hooks.cancelMutationWebhook,
			cancelMutationWebhooks: effects.CancelHostedWebhookEventsTx,
			checkpointImport:       hooks.checkpointImport,
			wakeWebhook:            hooks.wakeWebhook,
		},
		policy: hostedIngestionPolicy{db: control},
	}, nil
}

// FlushLive processes batches admitted by the buffered ingestion path.
func (f *hostedLiveFlusher) FlushLive(ctx context.Context, b acceptance.FlushBatch) error {
	if b.ID == "" || b.ProjectID == "" || len(b.Events) == 0 {
		return output.ErrPipelineConflict
	}
	ctx, cancel := f.incarnation.writeContext(ctx)
	defer cancel()
	key := lakeapi.ProjectWriteKey{SourceID: f.native.Config.SharedSourceID, ProjectID: b.ProjectID}
	started := time.Now()
	session, err := f.coordinator.Acquire(ctx, key)
	acquired := time.Now()
	f.metrics.observeHostedFlushPhase("coordinator_wait", acquired.Sub(started))
	if err != nil {
		return err
	}
	defer func() {
		_ = session.Release()
		f.metrics.observeHostedFlushPhase("coordinator_held", time.Since(acquired))
	}()
	if f.beginLiveFlush != nil {
		endLiveFlush := f.beginLiveFlush()
		defer endLiveFlush()
	}
	var quarantined bool
	err = f.runActiveHostedProject(ctx, session, key.ProjectID, func(ctx context.Context) error {
		scope, e := f.native.LookupHostedProjectExisting(ctx, key)
		if e != nil {
			return e
		}
		batch, wasQuarantined, e := f.loadLiveBatch(ctx, scope, b)
		if e != nil {
			return e
		}
		quarantined = wasQuarantined
		tenant := batch.TenantID
		fence := session.Fence(scope.StreamID)
		recoverBeforeSplit := b.RecoverBeforeSplit()
		recovery := recoverBeforeSplit
		if !recovery {
			recovery, e = f.needsLiveRecovery(ctx, scope, tenant)
			if e != nil {
				return e
			}
		}
		if !recovery {
			e = f.commitLiveBatch(ctx, session, fence, batch, b.CanSplit())
			if !errors.Is(e, lakeapi.ErrNativeEffectsPending) {
				return e
			}
		}
		// Reservation cleanup and mutation settlement need a committed fence
		// before reading native evidence. Ordinary flushes establish their
		// fence only when the next outcome commits.
		started := time.Now()
		e = f.native.AdvanceRecoveryFence(ctx, fence)
		if e == nil {
			e = f.reconcileHostedWrites(ctx, session, scope, fence, tenant)
		}
		f.metrics.observeHostedFlushPhase("recovery", time.Since(started))
		if e != nil {
			return e
		}
		if recoverBeforeSplit {
			seq, hash, e := f.publisher.checkpoint(ctx, scope, tenant)
			if e != nil {
				return e
			}
			committed, e := f.native.PublishedLiveBatch(ctx, fence, batch, lakeapi.NativeEffectCheckpoint{Sequence: seq, Fingerprint: hash})
			if e != nil {
				return e
			}
			if committed {
				return nil
			}
			return acceptance.ErrSplitLiveBatch
		}
		return f.commitLiveBatch(ctx, session, fence, batch, b.CanSplit())
	})
	return f.finishLiveFlush(ctx, session, b.ProjectID, quarantined, err)
}

func (f *hostedLiveFlusher) loadLiveBatch(ctx context.Context, scope lakeapi.HostedProjectScope, b acceptance.FlushBatch) (lakeapi.LiveCommitBatch, bool, error) {
	var tenant string
	var quarantined bool
	if err := f.publisher.control.QueryRowContext(ctx, `SELECT p.tenant_id,r.quarantine_code IS NOT NULL
FROM projects p LEFT JOIN hosted_recovery_pending r ON r.project_id=p.id WHERE p.id=$1`, b.ProjectID).Scan(&tenant, &quarantined); err != nil {
		return lakeapi.LiveCommitBatch{}, false, err
	}
	return hostedLiveCommitBatch(scope, b, tenant), quarantined, nil
}

func hostedLiveCommitBatch(scope lakeapi.HostedProjectScope, b acceptance.FlushBatch, tenant string) lakeapi.LiveCommitBatch {
	batch := lakeapi.LiveCommitBatch{ID: b.ID, Scope: scope, TenantID: tenant, Inputs: make([]lakeapi.LiveCommitInput, 0, len(b.Events))}
	for _, input := range b.Events {
		batch.Inputs = append(batch.Inputs, lakeapi.LiveCommitInput{Event: input.Input.Event, Identity: input.Input.Identity, AdmittedAt: input.AdmittedAt})
	}
	return batch
}

func (f *hostedLiveFlusher) finishLiveFlush(ctx context.Context, session *lakeapi.ProjectWriteSession, project string, quarantined bool, err error) error {
	if errors.Is(err, lakeapi.ErrHostedEngineMemory) {
		err = errors.Join(acceptance.ErrFlushDeferred, err)
	}
	if code, _ := hostedFlushError(err); code != "" || err == nil && quarantined {
		err = errors.Join(err, session.RunControlTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
			_, e := tx.ExecContext(ctx, `INSERT INTO hosted_recovery_pending(project_id,quarantine_code) VALUES($1,NULLIF($2,''))
ON CONFLICT(project_id) DO UPDATE SET quarantine_code=excluded.quarantine_code,generation=hosted_recovery_pending.generation+1
WHERE hosted_recovery_pending.quarantine_code IS DISTINCT FROM excluded.quarantine_code`, project, code)
			return e
		}))
	}
	if err != nil && session.Context().Err() != nil {
		return errors.Join(err, context.Cause(session.Context()))
	}
	return err
}

func hostedFlushError(err error) (projectCode, requestCode string) {
	switch {
	case errors.Is(err, lakeapi.ErrNativeEvidenceGap):
		return "native_evidence_gap", ""
	case errors.Is(err, errHostedEvidenceBinding):
		return "pipeline_evidence_conflict", ""
	case errors.Is(err, lakeapi.ErrInvalidLiveProjection):
		// This comes before native commit, even if activity settlement also fails.
		return "", "invalid_live_projection"
	}
	return "", ""
}

func (f *hostedLiveFlusher) needsLiveRecovery(ctx context.Context, scope lakeapi.HostedProjectScope, tenant string) (bool, error) {
	if _, err := f.publisher.reservation(ctx, scope); !errors.Is(err, sql.ErrNoRows) {
		return err == nil, err
	}
	_, err := hostedMutationBy(ctx, f.publisher.control, scope, tenant, "state", "ready")
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

type preparedHostedLiveCommit struct {
	flusher           *hostedLiveFlusher
	session           *lakeapi.ProjectWriteSession
	fence             lakeapi.ProjectWriteFence
	batch             lakeapi.LiveCommitBatch
	canSplit          bool
	checkpoint        lakeapi.NativeEffectCheckpoint
	reservation       lakeapi.EventIDReservation
	stager            *reservingHostedStager
	outsideNative     time.Duration
	publishWithNative bool
}

func (f *hostedLiveFlusher) prepareLiveCommit(ctx context.Context, session *lakeapi.ProjectWriteSession, fence lakeapi.ProjectWriteFence, batch lakeapi.LiveCommitBatch, canSplit bool) (*preparedHostedLiveCommit, error) {
	seq, hash, err := f.publisher.checkpoint(ctx, batch.Scope, batch.TenantID)
	if err != nil {
		return nil, err
	}
	ids, err := session.ReserveEventIDs(ctx, batch.Scope.StreamID, batch.ID, len(batch.Inputs))
	if err != nil {
		return nil, err
	}
	return &preparedHostedLiveCommit{
		flusher: f, session: session, fence: fence, batch: batch, canSplit: canSplit,
		checkpoint: lakeapi.NativeEffectCheckpoint{Sequence: seq, Fingerprint: hash}, reservation: ids,
	}, nil
}

func (p *preparedHostedLiveCommit) observeOutsideNative(phase string, elapsed time.Duration) {
	p.outsideNative += elapsed
	p.flusher.metrics.observeHostedFlushPhase(phase, elapsed)
}

func (p *preparedHostedLiveCommit) StageLiveEffects(ctx context.Context, selected lakeapi.SelectedLiveEffects) (lakeapi.StagedLiveEffects, error) {
	started := time.Now()
	defer func() { p.observeOutsideNative("effects_stage", time.Since(started)) }()
	if p.publishWithNative {
		// There are no effect objects to stage. The same PostgreSQL transaction
		// will commit the native proof, advance the checkpoint, and meter usage.
		return lakeapi.StagedLiveEffects{PlanID: output.EmptyLivePlanID(selected.TenantID, pipelineScope(selected.Scope))}, nil
	}
	if p.stager == nil {
		publisher := p.flusher.publisher
		plan, routing, err := publisher.plan(ctx, p.batch.TenantID, p.batch.Scope)
		if err != nil {
			return lakeapi.StagedLiveEffects{}, err
		}
		p.stager = &reservingHostedStager{publisher: publisher, session: p.session, fence: p.fence, plan: plan, routing: routing, canSplit: p.canSplit}
	}
	return p.stager.StageLiveEffects(ctx, selected)
}

func (f *hostedLiveFlusher) commitLiveBatch(ctx context.Context, session *lakeapi.ProjectWriteSession, fence lakeapi.ProjectWriteFence, batch lakeapi.LiveCommitBatch, canSplit bool) error {
	prepared, err := f.prepareLiveCommit(ctx, session, fence, batch, canSplit)
	if err != nil {
		return err
	}
	started := time.Now()
	result, err := f.native.CommitLiveFromCheckpoint(ctx, fence, batch, prepared.reservation, prepared, prepared.checkpoint, func(ctx context.Context, commit func() error) error {
		guardStarted := time.Now()
		var commitElapsed time.Duration
		err := f.commitLiveIfActive(ctx, batch.Scope.Key.ProjectID, batch.TenantID, func() error {
			commitStarted := time.Now()
			err := commit()
			commitElapsed = time.Since(commitStarted)
			return err
		})
		prepared.observeOutsideNative("commit_guard", time.Since(guardStarted)-commitElapsed)
		return err
	}, f.metrics.observeHostedNativeCommitPhase)
	// DuckDB calls the control and output steps synchronously while the
	// transaction is open. Their time is tracked separately.
	f.metrics.observeHostedFlushPhase("native_write", time.Since(started)-prepared.outsideNative)
	return prepared.finish(ctx, result, err)
}

func (p *preparedHostedLiveCommit) finish(ctx context.Context, result lakeapi.LiveCommitResult, err error) error {
	if err != nil {
		if p.canSplit && (errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded)) {
			return errors.Join(acceptance.ErrNativeFlushTimeout, err, ctx.Err())
		}
		return err
	}
	switch v := result.(type) {
	case lakeapi.DuplicateLiveBatch:
		return nil
	case lakeapi.CommittedLiveBatch:
		f, batch, stager := p.flusher, p.batch, p.stager
		if v.Fresh {
			if stager == nil && !p.publishWithNative {
				return output.ErrPipelineConflict
			}
			var refused uint64
			if stager != nil {
				for pipeline, count := range stager.refused {
					slog.WarnContext(ctx, "hosted webhook output refused", "project_id", batch.Scope.Key.ProjectID, "batch_id", batch.ID, "pipeline_id", pipeline, "reason", stager.refusedReason, "references", count)
					refused += count
				}
			}
			if f.metrics != nil {
				durability := f.liveDurability
				if durability == "" {
					durability = acceptance.Buffered
				}
				f.metrics.observeIngestionEvents(durability, "native_committed", uint64(v.Evidence.AcceptedLive))
				if refused > 0 {
					f.metrics.Add("porcupine_webhook_refused_references_total", refused, observability.Label{Name: "reason", Value: stager.refusedReason})
				}
			}
		}
		if v.Evidence.Sequence <= p.checkpoint.Sequence || p.publishWithNative && v.Fresh {
			return nil
		}
		if stager == nil || stager.binding == (output.PipelineBinding{}) {
			return output.ErrPipelineConflict
		}
		started := time.Now()
		err := f.publisher.publishEvidence(ctx, stager.binding, v.Evidence, nil, false, stager.uploadedManifest)
		f.metrics.observeHostedFlushPhase("publish", time.Since(started))
		return err
	default:
		return output.ErrPipelineConflict
	}
}

// The writer's activity ticket and advisory session cover the native commit.
// Deletion may fence further admissions after this check, but sealing must
// drain this ticket and acquire the project session before moving the native fence.
func (f *hostedLiveFlusher) commitLiveIfActive(ctx context.Context, project, tenant string, commit func() error) error {
	if err := f.publisher.transaction(ctx, func(tx *sql.Tx) error {
		return authorizeHostedLiveCommit(ctx, tx, project, tenant)
	}); err != nil {
		return err
	}
	return commit()
}

func authorizeHostedLiveCommit(ctx context.Context, tx *sql.Tx, project, tenant string) error {
	currentTenant, err := lockActiveHostedProject(ctx, tx, project)
	if err != nil {
		return err
	}
	if currentTenant != tenant {
		return errHostedProjectFenced
	}
	return nil
}

func (f *hostedLiveFlusher) commitImportHeld(ctx context.Context, session *lakeapi.ProjectWriteSession, fence lakeapi.ProjectWriteFence, input lakeapi.ImportChunkInput, authorize func(context.Context) error) (lakeapi.NativeCommitEvidence, error) {
	return f.commitImportHeldWith(ctx, fence, input, nil, authorize, func(ctx context.Context) (lakeapi.NativeCommitEvidence, error) {
		var ids lakeapi.EventIDReservation
		var err error
		if len(input.Candidates) > 0 {
			ids, err = session.ReserveEventIDs(ctx, input.Key.Scope.StreamID, input.Key.ID(), len(input.Candidates))
			if err != nil {
				return lakeapi.NativeCommitEvidence{}, err
			}
		}
		return f.native.CommitImportChunk(ctx, fence, input, ids, func(ctx context.Context, exceptions int64) error {
			return f.policy.admit(ctx, input.TenantID, exceptions)
		})
	})
}

func (f *hostedLiveFlusher) commitPreparedImportHeld(ctx context.Context, session *lakeapi.ProjectWriteSession, fence lakeapi.ProjectWriteFence, input lakeapi.ImportChunkInput, prepared *lakeapi.PreparedImportChunk, authorize func(context.Context) error) (lakeapi.NativeCommitEvidence, error) {
	return f.commitImportHeldWith(ctx, fence, input, prepared, authorize, func(ctx context.Context) (lakeapi.NativeCommitEvidence, error) {
		return f.native.CommitPreparedImportChunk(ctx, session, fence, prepared, func(ctx context.Context, exceptions int64) error {
			return f.policy.admit(ctx, input.TenantID, exceptions)
		})
	})
}

func (f *hostedLiveFlusher) commitImportHeldWith(ctx context.Context, fence lakeapi.ProjectWriteFence, input lakeapi.ImportChunkInput, prepared *lakeapi.PreparedImportChunk, authorize func(context.Context) error, commit func(context.Context) (lakeapi.NativeCommitEvidence, error)) (lakeapi.NativeCommitEvidence, error) {
	var prior lakeapi.NativeCommitEvidence
	var found bool
	var err error
	if prepared == nil {
		prior, found, err = f.native.FindImportChunk(ctx, fence, input)
	} else {
		prior, found, err = f.native.FindPreparedImportChunk(ctx, fence, prepared)
	}
	if err != nil {
		return prior, err
	}
	if found {
		if err := f.publisher.publish(ctx, output.PipelineBinding{}, prior); err != nil {
			return lakeapi.NativeCommitEvidence{}, err
		}
		return prior, f.acknowledgeHostedEffects(ctx, fence, input.Key.Scope, prior.Sequence)
	}
	if err = f.publisher.transaction(ctx, func(tx *sql.Tx) error {
		if f.publisher.ensureCapacity != nil {
			if err := f.publisher.ensureCapacity(ctx, tx, input.TenantID, input.Key.Scope.Key.ProjectID); err != nil {
				return err
			}
		}
		if err := f.publisher.effects.PrepareNoOutputStreamTx(ctx, tx, pipelineScope(input.Key.Scope), input.TenantID); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, `INSERT INTO hosted_recovery_pending(project_id) VALUES($1) `+hostedRecoveryConflict, input.Key.Scope.Key.ProjectID)
		return err
	}); err != nil {
		return lakeapi.NativeCommitEvidence{}, err
	}
	if authorize != nil {
		if err := authorize(ctx); err != nil {
			return lakeapi.NativeCommitEvidence{}, err
		}
	}
	result, err := commit(ctx)
	if err != nil {
		return lakeapi.NativeCommitEvidence{}, err
	}
	if err = f.publisher.publish(ctx, output.PipelineBinding{}, result); err != nil {
		return lakeapi.NativeCommitEvidence{}, err
	}
	return result, f.acknowledgeHostedEffects(ctx, fence, input.Key.Scope, result.Sequence)
}

// reconcileHostedWrites runs on an acquired project session after the caller
// advances its native fence. Use it before selecting a snapshot or send cut.
func (f *hostedLiveFlusher) reconcileHostedWrites(ctx context.Context, session *lakeapi.ProjectWriteSession, scope lakeapi.HostedProjectScope, fence lakeapi.ProjectWriteFence, tenant string) error {
	return ignoreHostedACKPending(f.reconcileAndSettle(ctx, session, scope, fence, tenant))
}

func (f *hostedLiveFlusher) reconcile(ctx context.Context, session *lakeapi.ProjectWriteSession, scope lakeapi.HostedProjectScope, fence lakeapi.ProjectWriteFence, tenant string) error {
	return ignoreHostedACKPending(f.reconcileEvidence(ctx, session, scope, fence, tenant, false))
}

func (f *hostedLiveFlusher) reconcileAndSettle(ctx context.Context, session *lakeapi.ProjectWriteSession, scope lakeapi.HostedProjectScope, fence lakeapi.ProjectWriteFence, tenant string) error {
	err := f.reconcileEvidence(ctx, session, scope, fence, tenant, false)
	if ignoreHostedACKPending(err) != nil {
		return err
	}
	if settleErr := f.settleReadyHostedMutation(ctx, session, scope, fence, tenant, false); settleErr != nil {
		return settleErr
	}
	return err
}

func (f *hostedLiveFlusher) reconcileEvidence(ctx context.Context, session *lakeapi.ProjectWriteSession, scope lakeapi.HostedProjectScope, fence lakeapi.ProjectWriteFence, tenant string, deleting bool) error {
	seq, checkpointHash, err := f.publisher.checkpoint(ctx, scope, tenant)
	if err != nil {
		return err
	}
	// Initial one-unpublished-batch discipline makes a single proof sufficient.
	page, err := f.native.PendingNativeEffects(ctx, scope, seq, 2)
	if err != nil {
		return err
	}

	if seq > 0 {
		covered, e := f.native.PendingNativeEffects(ctx, scope, seq-1, 1)
		if e != nil {
			return e
		}
		if covered.NativeHighWater != page.NativeHighWater || len(covered.Evidence) != 1 || covered.Evidence[0].Sequence != seq || covered.Evidence[0].ProofFingerprint != checkpointHash {
			return lakeapi.ErrNativeEvidenceGap
		}
	}
	if len(page.Evidence) > 1 {
		return output.ErrPipelineConflict
	}
	binding, resErr := f.publisher.reservation(ctx, scope)
	if resErr != nil && !errors.Is(resErr, sql.ErrNoRows) {
		return resErr
	}
	if len(page.Evidence) == 1 {
		evidence := page.Evidence[0]
		switch evidence.Kind {
		case lakeapi.NativeCommitLive:
			if resErr != nil {
				return resErr
			}
		case lakeapi.NativeCommitImport, lakeapi.NativeCommitMutation:
			if resErr == nil {
				// The previous writer can commit before the live successor's
				// staged transaction wins the native fence. Its proof then
				// occupies the only unpublished sequence. The separate recovery
				// fence rules out any further outcome from the live reservation.
				if binding.Epoch <= evidence.FenceEpoch {
					return output.ErrPipelineConflict
				}
				if err := f.releaseAbsentLiveReservation(ctx, session, fence, binding); err != nil {
					return err
				}
			}
			binding = output.PipelineBinding{}
		default:
			return output.ErrPipelineConflict
		}
		if deleting || evidence.Kind == lakeapi.NativeCommitMutation {
			err = f.publisher.publishEvidence(ctx, binding, evidence, session, deleting, lakeapi.ImmutableObjectRef{})
		} else {
			err = f.publisher.publish(ctx, binding, evidence)
		}
		if err != nil {
			return err
		}
		seq = page.Evidence[0].Sequence
	} else if resErr == nil {
		if err := f.releaseAbsentLiveReservation(ctx, session, fence, binding); err != nil {
			return err
		}
	}
	if seq > page.AcknowledgedThrough {
		return f.acknowledgeHostedEffects(ctx, fence, scope, seq)
	}
	return nil
}

// Call only after a committed successor fence and a complete proof suffix
// establish absence. Cleanup retains the charge under the original acquisition.
func (f *hostedLiveFlusher) releaseAbsentLiveReservation(ctx context.Context, session *lakeapi.ProjectWriteSession, fence lakeapi.ProjectWriteFence, binding output.PipelineBinding) error {
	if binding.Epoch >= fence.Epoch {
		return output.ErrPipelineConflict
	}
	return session.RunControlTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		return f.publisher.effects.ReleaseAbsentReservationTx(ctx, tx, binding, output.PipelineSettlement{SuccessorEpoch: fence.Epoch, Outcome: output.PipelineReleaseReservation})
	})
}

type hostedPolicySnapshot struct {
	allowed               bool
	limit, exceptionLimit sql.NullInt64
	used, exceptions      int64
}
type hostedIngestionPolicy struct {
	db        *sql.DB
	mu        sync.Mutex
	refreshed time.Time
	month     string
	tenants   map[string]hostedPolicySnapshot
}

func (p *hostedIngestionPolicy) admit(ctx context.Context, tenant string, exceptions int64) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now().UTC()
	start, end := tenantMonth(now)
	month := start.Format(time.RFC3339)
	if p.month != month || time.Since(p.refreshed) >= hostedPolicyRefreshInterval {
		// One grouped shared read, never a per-event control call or escrow.
		rows, err := p.db.QueryContext(ctx, `SELECT t.id,t.ingestion_allowed,t.ingestion_monthly_events,coalesce(u.accepted_events,0),t.ingestion_monthly_exceptions,coalesce(u.accepted_exceptions,0) FROM tenants t LEFT JOIN tenant_usage u ON u.tenant_id=t.id AND u.period_start=$1`, month)
		if err != nil {
			return err
		}
		next := map[string]hostedPolicySnapshot{}
		for rows.Next() {
			var id string
			var v hostedPolicySnapshot
			if err = rows.Scan(&id, &v.allowed, &v.limit, &v.used, &v.exceptionLimit, &v.exceptions); err != nil {
				rows.Close()
				return err
			}
			next[id] = v
		}
		err = errors.Join(rows.Err(), rows.Close())
		if err != nil {
			return err
		}
		p.tenants = next
		p.month = month
		p.refreshed = time.Now()
	}
	v, ok := p.tenants[tenant]
	if !ok {
		return output.ErrPipelineAuthority
	}
	if !v.allowed {
		return &tenantIngestionError{code: "ingestion_suspended", message: "tenant ingestion is suspended"}
	}
	if v.limit.Valid && v.used >= v.limit.Int64 {
		return &tenantIngestionError{code: "ingestion_budget_exceeded", message: "tenant monthly ingestion budget exceeded"}
	}
	return checkExceptionAllowance(v.exceptionLimit, v.exceptions, exceptions, end)
}
