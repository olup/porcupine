package lake

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"sync"
	"time"
)

const (
	directCompactionPrepareWorkers = 4
	directCompactionPrepareBudget  = 10 * time.Second
	directCompactionLockBudget     = 4 * time.Second
	directCompactionCommitReserve  = time.Second
	directClosedPrepareBudget      = 5 * time.Minute
	directClosedUploadBudget       = 90 * time.Second
	directClosedCompactionTimeout  = directClosedPrepareBudget + directClosedUploadBudget + directCompactionLockBudget + 10*time.Second
)

// Each prepare worker can hold remote file data, decoded rows and Arrow
// buffers. Staged output has a separate limit shared with the live writer.
func (s *DuckLakeStore) directCompactionMemory() (workers int, inputBytes int64) {
	if !s.Config.Hosted {
		return directCompactionPrepareWorkers, maxDirectParquetFileBytes
	}
	reservedGo := s.memoryBudget.QueueBytes()
	if s.Config.HostedJobMemoryMB > 0 {
		// A colocated jobs-only process has no live queue. Leave Go
		// headroom for the SQL output stream and control runtime, not for
		// a capture queue which this process never opens.
		reservedGo = s.memoryBudget.GoBytes() / 4
	}
	workspaceBytes := s.memoryBudget.GoBytes() - reservedGo - s.memoryBudget.FlushBytes()
	workers = min(directCompactionPrepareWorkers, max(1, int(workspaceBytes/(3*maxDirectParquetFileBytes))))
	inputBytes = min(maxDirectParquetFileBytes, workspaceBytes/(3*int64(workers)))
	return workers, inputBytes
}

// HostedCompactionActivity keeps project deletion from draining a compaction
// until its reads, upload and catalog transaction have returned.
type HostedCompactionActivity func(context.Context, ProjectWriteKey) (finish func() error, err error)

type hostedCompactionOutcome struct {
	stats DuckLakeMaintenanceStats
	raw   hostedCompactionRawSchedule
	err   error
}

type preparedHostedCompaction struct {
	catalog      *directCatalog
	scope        HostedProjectScope
	replacements []directCompactionReplacement
	session      *ProjectWriteSession
	fence        ProjectWriteFence
	upload       *directGroupUpload
	finish       func() error
	prepareTime  time.Duration
	uploadTime   time.Duration
}

func (u hostedCompactionUnit) isClosedEventCompaction() bool {
	return u.table == "current_events" && u.tier >= 2
}

func (p hostedCompactionPlan) hasClosedEventCompaction() bool {
	return slices.ContainsFunc(p.units, hostedCompactionUnit.isClosedEventCompaction)
}

func (s *DuckLakeStore) compactHostedGroup(ctx context.Context, coordinator *PostgresProjectCoordinator, activity HostedCompactionActivity, plans []hostedCompactionPlan) []hostedCompactionOutcome {
	started := time.Now()
	budget := hostedCompactionTimeout
	if slices.ContainsFunc(plans, hostedCompactionPlan.hasClosedEventCompaction) {
		budget = directClosedCompactionTimeout
	}
	ctx, cancelCycle := context.WithTimeout(ctx, budget)
	defer cancelCycle()
	deadline, _ := ctx.Deadline()
	reserve := min(directCompactionLockBudget, max(0, time.Until(deadline))/2)
	preparing, cancelPrepare := context.WithDeadline(ctx, deadline.Add(-reserve))
	defer cancelPrepare()

	outcomes := make([]hostedCompactionOutcome, len(plans))
	prepared := make([]preparedHostedCompaction, len(plans))
	defer func() {
		for i := range prepared {
			p := &prepared[i]
			for j := range p.replacements {
				for k := range p.replacements[j].outputs {
					p.replacements[j].outputs[k].data = nil
				}
			}
			p.upload = nil
			p.catalog.releaseBuffers()
		}
		for i := range prepared {
			if finish := prepared[i].finish; finish != nil {
				outcomes[i].err = errors.Join(outcomes[i].err, finish())
			}
			outcomes[i].stats.CompactMS = float64(time.Since(started)) / float64(time.Millisecond)
			outcomes[i].stats.PrepareMS = float64(prepared[i].prepareTime) / float64(time.Millisecond)
			outcomes[i].stats.UploadMS = float64(prepared[i].uploadTime) / float64(time.Millisecond)
		}
	}()

	jobs := make(chan int)
	var workers sync.WaitGroup
	prepareWorkers, _ := s.directCompactionMemory()
	if budget == directClosedCompactionTimeout {
		prepareWorkers = 1
	}
	for range min(prepareWorkers, len(plans)) {
		workers.Go(func() {
			for i := range jobs {
				p := &prepared[i]
				memberBudget := directCompactionPrepareBudget
				if plans[i].hasClosedEventCompaction() {
					memberBudget = directClosedPrepareBudget + directClosedUploadBudget
				}
				member, cancel := context.WithTimeout(preparing, memberBudget)
				if activity != nil {
					p.finish, outcomes[i].err = activity(member, plans[i].key)
				}
				if outcomes[i].err == nil {
					outcomes[i].err = s.prepareHostedCompaction(member, plans[i], p)
				}
				cancel()
			}
		})
	}
	for i := range plans {
		jobs <- i
	}
	close(jobs)
	workers.Wait()

	keys := make([]ProjectWriteKey, 0, len(plans))
	for i, plan := range plans {
		if outcomes[i].err == nil {
			keys = append(keys, plan.key)
		}
	}
	if len(keys) == 0 {
		return outcomes
	}

	// Closed event units have already completed their immutable PUTs.
	// Small L0/L1 and heads units retain the short grouped upload path.
	// A busy project is skipped rather than holding up its live writer.
	lockStarted := time.Now()
	locked, cancel := context.WithTimeout(ctx, directCompactionLockBudget)
	defer cancel()
	group, err := coordinator.TryAcquireGroup(locked, keys)
	if err != nil {
		for i := range outcomes {
			if outcomes[i].err == nil {
				outcomes[i].err = err
			}
		}
		return outcomes
	}
	acquired := time.Now()
	defer func() {
		_ = group.Release()
		for i := range prepared {
			if prepared[i].session != nil {
				outcomes[i].stats.LockWaitMS = float64(acquired.Sub(lockStarted)) / float64(time.Millisecond)
				outcomes[i].stats.LockHeldMS = float64(time.Since(acquired)) / float64(time.Millisecond)
			}
		}
	}()
	s.installHostedCompactionGroup(locked, group, prepared, outcomes)
	return outcomes
}

func (s *DuckLakeStore) prepareHostedCompaction(ctx context.Context, plan hostedCompactionPlan, p *preparedHostedCompaction) error {
	started := time.Now()
	defer func() { p.prepareTime = time.Since(started) - p.uploadTime }()
	if err := s.stageHostedCompaction(ctx, plan, p); err != nil {
		return err
	}
	if plan.hasClosedEventCompaction() {
		uploadStarted := time.Now()
		err := s.prepareClosedCompactionUpload(ctx, p)
		p.uploadTime = time.Since(uploadStarted)
		return err
	}
	return nil
}

func (s *DuckLakeStore) stageHostedCompaction(ctx context.Context, plan hostedCompactionPlan, p *preparedHostedCompaction) error {
	if err := s.checkDirectLiveCatalog(plan.key); err != nil {
		return err
	}
	tx, err := s.SharedCatalog.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	stream, err := readHostedStream(ctx, tx, plan.key)
	if err != nil {
		return err
	}
	scope, err := stream.openScope(false)
	if err != nil {
		return err
	}
	catalog, err := openDirectCatalogWithOptions(ctx, s, scope, tx, nil, directCompactionCatalogOptionsSQL)
	if err != nil {
		return err
	}
	p.catalog, p.scope = catalog, scope
	_, catalog.compactionInputBytes = s.directCompactionMemory()
	p.replacements = make([]directCompactionReplacement, len(plan.units))
	for i, unit := range plan.units {
		inputs, err := catalog.loadCompactionInputs(ctx, unit)
		if err != nil {
			return err
		}
		p.replacements[i].tier = unit.tier
		p.replacements[i].inputs = inputs
	}
	if slices.ContainsFunc(plan.units, func(unit hostedCompactionUnit) bool { return unit.table == "current_events" }) {
		catalog.compactionPersons, err = s.loadDirectCompactionPersons(ctx, tx, scope, catalog, plan.hasClosedEventCompaction())
		if err != nil {
			return err
		}
		defer catalog.releaseCompactionPersonMap()
	}
	// Reads are pinned to immutable files. The install transaction rereads
	// the input inventory before publishing the replacement.
	if err := tx.Rollback(); err != nil {
		return err
	}
	stageCtx := ctx
	var releaseWorkspace func()
	if plan.hasClosedEventCompaction() {
		catalog.compactionSortBytes, releaseWorkspace, err = s.reserveClosedCompactionMemory(ctx)
		if err != nil {
			return err
		}
		defer releaseWorkspace()
		catalog.compactionCheckPressure = s.memoryBudget.UnderPressure
		if err := catalog.enableImportScratch(s.Root); err != nil {
			return err
		}
		var cancel context.CancelFunc
		stageCtx, cancel = context.WithTimeout(ctx, directClosedPrepareBudget)
		defer cancel()
	}
	for i, unit := range plan.units {
		replacement := &p.replacements[i]
		for {
			replacement.outputs, err = catalog.stageCompaction(stageCtx, replacement.inputs, unit.tier)
			if err == nil {
				break
			}
			// Compressed catalog sizes cannot predict decoded and Arrow memory
			// exactly. Trim a failed event unit before staging any output, keep
			// the newest pending file, and let the next plan handle the rest.
			if stageCtx.Err() != nil || unit.table != "current_events" || !errors.Is(err, errDirectCompactionInputBudget) || len(unit.fileIDs) <= 1 {
				return err
			}
			if unit.isClosedEventCompaction() {
				if len(plan.units) != 1 {
					return err
				}
				// An interrupted large sort can leave partial scratch runs.
				// No other replacement exists in this isolated unit.
				catalog.releaseBuffers()
				if err := catalog.enableImportScratch(s.Root); err != nil {
					return err
				}
			}
			unit.fileIDs, replacement.inputs = shrinkDirectCompactionInputs(unit.fileIDs, replacement.inputs)
		}
	}
	return nil
}

// Planner order is newest pending first. Catalog inputs remain ordered by
// file ID for the existing revalidation, so filter rather than truncate them.
func shrinkDirectCompactionInputs(ids []int64, inputs []directCompactionInput) ([]int64, []directCompactionInput) {
	ids = ids[:(len(ids)+1)/2]
	selected := make(map[int64]bool, len(ids))
	for _, id := range ids {
		selected[id] = true
	}
	return ids, slices.DeleteFunc(inputs, func(input directCompactionInput) bool {
		return !selected[input.id]
	})
}

func (s *DuckLakeStore) installHostedCompactionGroup(ctx context.Context, group *ProjectWriteGroup, prepared []preparedHostedCompaction, outcomes []hostedCompactionOutcome) {
	var stats DirectLiveCycleStats
	uploads := make([]*directGroupUpload, 0, len(prepared))
	for i := range prepared {
		p := &prepared[i]
		if outcomes[i].err != nil {
			continue
		}
		p.session = group.Session(p.scope.Key)
		if p.session == nil {
			outcomes[i].err = ErrProjectWriteBusy
			continue
		}
		p.fence = p.session.Fence(p.scope.StreamID)
		if p.upload != nil && p.upload.prepared {
			continue // the immutable objects were authorized and uploaded off-fence
		}
		var files []directFile
		for _, replacement := range p.replacements {
			files = append(files, replacement.outputs...)
		}
		p.upload, outcomes[i].err = s.prepareDirectGroupUpload(p.session.Context(), p.catalog, p.scope, p.fence, p.session, files)
		if outcomes[i].err == nil {
			uploads = append(uploads, p.upload)
		}
	}
	deadline, ok := ctx.Deadline()
	if !ok {
		deadline = time.Now().Add(directCompactionLockBudget)
	}
	reserve := min(directCompactionCommitReserve, max(0, time.Until(deadline))/2)
	uploadStarted := time.Now()
	s.uploadDirectGroup(ctx, uploads, deadline.Add(-reserve), &stats)
	uploadDuration := time.Since(uploadStarted)
	for i := range prepared {
		if prepared[i].upload != nil && !prepared[i].upload.prepared {
			prepared[i].uploadTime = uploadDuration
		}
	}
	ready := make([]int, 0, len(prepared))
	for i := range prepared {
		if outcomes[i].err != nil {
			continue
		}
		if err := prepared[i].upload.err; err != nil {
			outcomes[i].err = err
		} else {
			ready = append(ready, i)
		}
	}
	catalogStarted := time.Now()
	defer func() {
		duration := float64(time.Since(catalogStarted)) / float64(time.Millisecond)
		for i := range prepared {
			if prepared[i].session != nil && prepared[i].upload != nil && prepared[i].upload.err == nil {
				outcomes[i].stats.CatalogMS = duration
			}
		}
	}()
	for len(ready) > 0 {
		deltas := make(map[int]queryOwnedDelta, len(ready))
		memberFailed := false
		err := group.runControlTx(ctx, "750ms", func(ctx context.Context, tx *sql.Tx, held map[int64]bool) error {
			for _, i := range ready {
				p := &prepared[i]
				stream, install, err := s.revalidateHostedCompaction(ctx, group, tx, held, p)
				if err != nil && canSkipHostedCompaction(err) {
					outcomes[i].err = err
					continue
				}
				if err == nil {
					deltas[i], err = s.writeDirectCompaction(ctx, install, stream, p.fence, p.upload)
				}
				if err != nil {
					outcomes[i].err = err
					memberFailed = true
					return err
				}
			}
			return nil
		})
		if memberFailed {
			// A member error before COMMIT rolls back the transaction. Retry
			// its peers using the same uploaded objects and held project locks.
			ready = slices.DeleteFunc(ready, func(i int) bool { return outcomes[i].err != nil })
			continue
		}
		for _, i := range ready {
			if outcomes[i].err != nil {
				continue
			}
			outcomes[i].err = err
			if err == nil {
				s.publishQueryOwnedDelta(deltas[i])
				for _, r := range prepared[i].replacements {
					outcomes[i].stats.FilesProcessed += int64(len(r.inputs))
					for _, input := range r.inputs {
						outcomes[i].stats.RowsCompacted += input.rows
					}
					outcomes[i].stats.FilesCreated += int64(len(r.outputs))
				}
				outcomes[i].stats.Completed = true
			}
		}
		return
	}
}

// These validation results leave the transaction usable. All write errors and
// unexpected read errors require rollback before another member can proceed.
func canSkipHostedCompaction(err error) bool {
	return errors.Is(err, errDirectSnapshotConflict) || errors.Is(err, ErrProjectWriteFenceStale) ||
		errors.Is(err, ErrProjectWriteSealed) || errors.Is(err, errSharedNativeDeleted) || errors.Is(err, ErrHostedProjectNotReady) ||
		errors.Is(err, ErrDirectLiveUnsupported) || errors.Is(err, sql.ErrNoRows)
}

func (s *DuckLakeStore) revalidateHostedCompaction(ctx context.Context, group *ProjectWriteGroup, tx *sql.Tx, held map[int64]bool,
	p *preparedHostedCompaction) (hostedStreamState, directCompactionInstall, error) {
	if !group.ownsFence(p.fence, held) {
		return hostedStreamState{}, directCompactionInstall{}, ErrProjectWriteFenceStale
	}
	stream, err := readHostedStream(ctx, tx, p.fence.Key)
	if err != nil {
		return hostedStreamState{}, directCompactionInstall{}, err
	}
	if _, err := stream.openScope(false); err != nil {
		return hostedStreamState{}, directCompactionInstall{}, err
	}
	if stream.Scope != p.scope || p.upload.intent.AttemptID == "" || p.fence.Epoch < stream.Epoch ||
		(p.fence.Epoch == stream.Epoch && p.fence.AcquisitionID != stream.Nonce) {
		return hostedStreamState{}, directCompactionInstall{}, ErrProjectWriteFenceStale
	}
	install, err := s.validateDirectCompactionInstall(ctx, tx, p.catalog, p.scope, p.replacements)
	return stream, install, err
}
