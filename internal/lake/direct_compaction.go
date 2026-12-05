package lake

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	directCompactionPrepareWorkers = 4
	directCompactionPrepareBudget  = 10 * time.Second
	directCompactionLockBudget     = 4 * time.Second
	directCompactionCommitReserve  = time.Second
)

// Each prepare worker can hold remote file data, decoded rows and Arrow
// buffers. Staged output has a separate limit shared with the live writer.
func (s *DuckLakeStore) directCompactionMemory() (workers int, inputBytes int64) {
	if !s.Config.Hosted {
		return directCompactionPrepareWorkers, maxDirectParquetFileBytes
	}
	workspaceBytes := s.memoryBudget.GoBytes() - s.memoryBudget.QueueBytes() - s.memoryBudget.FlushBytes()
	workers = min(directCompactionPrepareWorkers, max(1, int(workspaceBytes/(3*hostedCompactionUnitBytes))))
	inputBytes = min(maxDirectParquetFileBytes, workspaceBytes/(3*int64(workers)))
	return workers, inputBytes
}

// HostedCompactionActivity keeps project deletion from draining a compaction
// until its reads, upload and catalog transaction have returned.
type HostedCompactionActivity func(context.Context, []ProjectWriteKey) (finish func() error, errors []error)

type hostedCompactionOutcome struct {
	stats DuckLakeMaintenanceStats
	raw   hostedCompactionRawSchedule
	err   error
}

type preparedHostedCompaction struct {
	catalog      *directCatalog
	scope        HostedProjectScope
	units        []hostedCompactionUnit
	replacements []directCompactionReplacement
	session      *ProjectWriteSession
	fence        ProjectWriteFence
	upload       *directGroupUpload
}

func (s *DuckLakeStore) compactHostedGroup(ctx context.Context, coordinator *PostgresProjectCoordinator, activity HostedCompactionActivity, plans []hostedCompactionPlan) (outcomes []hostedCompactionOutcome) {
	started := time.Now()
	ctx, cancelCycle := context.WithTimeout(ctx, hostedCompactionTimeout)
	defer cancelCycle()
	deadline, _ := ctx.Deadline()
	reserve := min(directCompactionLockBudget, max(0, time.Until(deadline))/2)
	preparing, cancelPrepare := context.WithDeadline(ctx, deadline.Add(-reserve))
	defer cancelPrepare()

	outcomes = make([]hostedCompactionOutcome, len(plans))
	if len(plans) == 0 {
		return outcomes
	}
	prepared := make([]preparedHostedCompaction, len(plans))
	if activity != nil {
		keys := make([]ProjectWriteKey, len(plans))
		for i, plan := range plans {
			keys[i] = plan.key
		}
		finish, activityErrors := activity(preparing, keys)
		if finish != nil {
			defer func() {
				if err := finish(); err != nil {
					outcomes[0].err = errors.Join(outcomes[0].err, err)
				}
			}()
		}
		for i := range outcomes {
			outcomes[i].err = activityErrors[i]
		}
	}
	defer func() {
		for i := range prepared {
			p := &prepared[i]
			for j := range p.replacements {
				p.replacements[j].output.data = nil
			}
			p.upload = nil
			p.catalog.releaseBuffers()
		}
		for i := range prepared {
			outcomes[i].stats.CompactMS = float64(time.Since(started)) / float64(time.Millisecond)
		}
	}()

	jobs := make(chan int)
	var workers sync.WaitGroup
	prepareWorkers, _ := s.directCompactionMemory()
	for range min(prepareWorkers, len(plans)) {
		workers.Go(func() {
			for i := range jobs {
				if outcomes[i].err != nil {
					continue
				}
				p := &prepared[i]
				member, cancel := context.WithTimeout(preparing, directCompactionPrepareBudget)
				outcomes[i].err = s.prepareHostedCompaction(member, plans[i], p)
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

	// All GETs, decoding and encoding have completed. A busy project is
	// skipped. Only ledger authorization, immutable PUTs and the metadata
	// transaction consume the writer-side lock budget.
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
	defer func() {
		_ = group.Release()
		for i := range prepared {
			if prepared[i].session != nil {
				outcomes[i].stats.LockHeldMS = float64(time.Since(lockStarted)) / float64(time.Millisecond)
			}
		}
	}()
	s.installHostedCompactionGroup(locked, group, prepared, outcomes)
	return outcomes
}

func (s *DuckLakeStore) prepareHostedCompaction(ctx context.Context, plan hostedCompactionPlan, p *preparedHostedCompaction) error {
	if err := s.checkDirectLiveCatalog(plan.key); err != nil {
		return err
	}
	catalog, stream, inputs, err := s.readDirectCompactionCatalog(ctx, s.SharedCatalog, plan.key, plan.units)
	if err != nil {
		return err
	}
	p.catalog, p.scope, p.units = catalog, stream.Scope, plan.units
	_, catalog.compactionInputBytes = s.directCompactionMemory()
	p.replacements = make([]directCompactionReplacement, len(plan.units))
	// Reads are pinned to immutable files. The install transaction rereads
	// the input inventory before publishing the replacement.
	for i, unit := range plan.units {
		replacement := &p.replacements[i]
		replacement.inputs = inputs[i]
		output, err := catalog.stageCompaction(ctx, replacement.inputs)
		if err != nil {
			return err
		}
		output.path = strings.TrimSuffix(output.path, ".parquet") + fmt.Sprintf("-compact-%d.parquet", unit.tier)
		output.uri, err = catalog.objectURI(output.table.path, output.path, true)
		if err != nil {
			return err
		}
		replacement.output = output
	}
	return nil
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
		files := make([]directFile, len(p.replacements))
		for j := range p.replacements {
			files[j] = p.replacements[j].output
		}
		p.upload, outcomes[i].err = s.prepareDirectGroupUpload(p.session.Context(), p.catalog, p.scope, p.fence, p.session, files)
		if outcomes[i].err == nil {
			uploads = append(uploads, p.upload)
		}
	}
	if len(uploads) == 0 {
		return
	}
	deadline, ok := ctx.Deadline()
	if !ok {
		deadline = time.Now().Add(directCompactionLockBudget)
	}
	reserve := min(directCompactionCommitReserve, max(0, time.Until(deadline))/2)
	s.uploadDirectGroup(ctx, uploads, deadline.Add(-reserve), &stats)
	ready := make([]int, 0, len(uploads))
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
	for len(ready) > 0 {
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
					err = s.writeDirectCompaction(ctx, install, stream, p.fence, p.upload.intent.AttemptID)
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
				for _, r := range prepared[i].replacements {
					outcomes[i].stats.FilesProcessed += int64(len(r.inputs))
					outcomes[i].stats.FilesCreated++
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
		errors.Is(err, errSharedNativeDeleted) || errors.Is(err, ErrHostedProjectNotReady) ||
		errors.Is(err, ErrDirectLiveUnsupported) || errors.Is(err, sql.ErrNoRows)
}

func (s *DuckLakeStore) revalidateHostedCompaction(ctx context.Context, group *ProjectWriteGroup, tx *sql.Tx, held map[int64]bool,
	p *preparedHostedCompaction) (hostedStreamState, directCompactionInstall, error) {
	if !group.ownsFence(p.fence, held) {
		return hostedStreamState{}, directCompactionInstall{}, ErrProjectWriteFenceStale
	}
	c, stream, inputs, err := s.readDirectCompactionCatalog(ctx, tx, p.fence.Key, p.units)
	if err != nil {
		return hostedStreamState{}, directCompactionInstall{}, err
	}
	if stream.Scope != p.scope || p.upload.intent.AttemptID == "" {
		return hostedStreamState{}, directCompactionInstall{}, ErrProjectWriteFenceStale
	}
	c.tx = tx
	install, err := s.validateDirectCompactionInstall(c, p.catalog, p.scope, p.replacements, inputs)
	return stream, install, err
}
