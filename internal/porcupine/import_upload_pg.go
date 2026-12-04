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
	"github.com/olup/porcupine/internal/importer"
	lakeapi "github.com/olup/porcupine/internal/lake"
)

type heldImportProject struct {
	session *lakeapi.ProjectWriteSession
	scope   lakeapi.HostedProjectScope
	fence   lakeapi.ProjectWriteFence
	tenant  string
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

func (m *importManager) openHostedImportParser(ctx context.Context, p heldImportProject, job *storedImportJob) error {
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
func (m *importManager) runHostedImportQuantum(ctx context.Context, project string) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, importChunkCommitTimeout)
	defer cancel()
	f := m.hosted
	key := lakeapi.ProjectWriteKey{SourceID: f.native.Config.SharedSourceID, ProjectID: project}
	session, err := f.coordinator.TryAcquire(ctx, key)
	if err != nil {
		return true, err
	}
	defer session.Release()
	more := false
	err = f.runActiveHostedProject(ctx, session, project, func(ctx context.Context) error {
		var p heldImportProject
		p.session = session
		if err := m.db.QueryRowContext(ctx, `SELECT tenant_id FROM projects WHERE id=$1`, project).Scan(&p.tenant); err != nil {
			return err
		}
		// Source submission can be the first write to an untouched project.
		var err error
		p.scope, err = f.importRecoveryScope(ctx, key)
		if err != nil {
			return err
		}
		p.fence = session.Fence(p.scope.StreamID)
		if err = f.native.AdvanceRecoveryFence(ctx, p.fence); err != nil {
			return err
		}
		if err = f.reconcileAndSettle(ctx, session, p.scope, p.fence, p.tenant); err != nil {
			return err
		}
		more, err = m.runHostedImportHeld(ctx, p)
		return err
	})
	return more, err
}

// Caller owns the project coordinator and has already reconciled native proofs.
// This serialization caps analytical import work at one batch per process.
func (m *importManager) runHostedImportHeld(ctx context.Context, p heldImportProject) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, importChunkCommitTimeout)
	defer cancel()
	if err := m.quantum.Lock(ctx); err != nil {
		return true, err
	}
	defer m.quantum.Unlock()
	job, found, err := m.nextRunnableJob(ctx, p.scope.Key.ProjectID)
	if err != nil || !found {
		return false, err
	}
	if err = m.openHostedImportParser(ctx, p, &job); err != nil {
		return true, err
	}
	batch, err := m.buildImportBatch(ctx, job)
	if err != nil {
		return m.importQuantumFailure(ctx, job, err, "source")
	}
	if err = m.commitHostedBatch(ctx, p, job, batch); err != nil {
		return m.importQuantumFailure(ctx, job, err, "storage")
	}
	return true, nil
}
func (m *importManager) commitHostedBatch(ctx context.Context, p heldImportProject, job storedImportJob, batch importer.Batch) error {
	phase := "bytes"
	if batch.Final {
		phase = "final-bytes"
		if batch.ConsumedBytes == 0 {
			phase = "finalize"
		}
	}
	key := lakeapi.ImportChunkKey{Scope: p.scope, JobID: job.ID, FileID: job.Progress.FileID, Start: job.Progress.DecodedOffset, ExpectedEnd: job.Progress.DecodedOffset + batch.ConsumedBytes, Phase: phase}
	parser := hostedImportParser{Version: 1, Generation: job.Progress.Generation + 1, Offset: key.ExpectedEnd, LineNumber: batch.State.LineNumber, Tail: batch.State.Tail, Discarding: batch.State.Discarding}
	if batch.Final {
		parser.Tail = nil
		parser.Discarding = false
	}
	raw, err := json.Marshal(parser)
	if err != nil {
		return err
	}
	ref, err := m.hosted.native.Remote.PutImmutableImportCheckpoint(ctx, p.scope, job.ID, key.FileID, raw)
	if err != nil {
		return err
	}
	delta := importer.ImportCounts{Rows: batch.State.Counts.Rows - job.Progress.Checkpoint.Counts.Rows, Invalid: batch.State.Counts.Invalid - job.Progress.Checkpoint.Counts.Invalid}
	slices.SortFunc(batch.Failures, func(a, b importer.RowFailure) int { return cmp.Compare(a.Position, b.Position) })
	input := lakeapi.ImportChunkInput{Key: key, TenantID: p.tenant, ManifestSHA256: job.ManifestSHA256, SourceID: job.SourceID, Format: job.Manifest.Format, InputSHA256: batch.InputSHA256, Previous: job.Progress.Checkpoint, Parser: ref, LineNumber: batch.State.LineNumber, Parsed: delta, Samples: batch.Samples, Failures: batch.Failures}
	for i, row := range batch.Rows {
		row.Event.ProjectID = job.ProjectID
		row.Event.SourceID = job.SourceID
		input.Candidates = append(input.Candidates, lakeapi.ImportCandidate{Position: batch.Positions[i], Row: row})
	}
	_, err = m.hosted.commitImportHeld(ctx, p.session, p.fence, input, func(ctx context.Context) error {
		current, err := m.loadJob(ctx, job.ProjectID, job.ID)
		if err != nil {
			return err
		}
		if current.Revision != job.Revision || current.State != "queued" && current.State != "processing" {
			return apierr.New(409, "import job changed")
		}
		if err = m.checkImportExecution(ctx, current); err != nil {
			return err
		}
		if len(input.Candidates) > 0 {
			return m.hosted.policy.admit(ctx, p.tenant, 0)
		}
		return nil
	})
	return err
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
