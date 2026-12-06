package porcupine

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"log/slog"
	"time"

	"github.com/olup/porcupine/internal/apierr"
	"github.com/olup/porcupine/internal/importer"
	"github.com/olup/porcupine/internal/importsource"
	lakeapi "github.com/olup/porcupine/internal/lake"
	"github.com/olup/porcupine/internal/syncx"
)

// importManager owns durable source jobs and one bounded processing quantum.
// Upload requests never execute an analytical transaction.
type importManager struct {
	db                  *sql.DB
	control             oauthQueryer
	rules               *eventRules
	service             *Service
	deliveryEnabled     bool
	wakeDelivery        func()
	hosted              *hostedLiveFlusher
	sourceStore         importsource.Store
	sourceLimits        importSourceLimits
	batchPolicyOverride *importer.BatchPolicy
	windowRows          int
	quantum             syncx.ContextMutex
	wakeWork            chan struct{}
	stop                context.CancelFunc
	done                chan struct{}
}

func (m *importManager) authorityQuery(tx *sql.Tx) oauthQueryer {
	if m.hosted == nil && m.control != nil {
		return m.control
	}
	return tx
}
func (m *importManager) projectExists(ctx context.Context, id string) error {
	var exists int
	if err := m.db.QueryRowContext(ctx, `SELECT count(*) FROM projects WHERE id=$1`, id).Scan(&exists); err != nil {
		return apierr.New(503, "project storage unavailable")
	}
	if exists == 0 {
		return apierr.New(404, "project not found")
	}
	return nil
}
func (m *importManager) wake() {
	if m == nil || m.wakeWork == nil {
		return
	}
	select {
	case m.wakeWork <- struct{}{}:
	default:
	}
}
func (m *importManager) importBatchPolicy() importer.BatchPolicy {
	if m.batchPolicyOverride != nil {
		return *m.batchPolicyOverride
	}
	if m.hosted != nil {
		if m.hosted.native != nil && m.hosted.native.Config.Encrypted {
			return importer.HostedBatchPolicy()
		}
		return importer.HostedWindowPolicy(m.windowRows)
	}
	p := importer.DefaultBatchPolicy()
	if m.hosted == nil && m.rules != nil {
		if m.rules.queueMax > 0 {
			p.MaxRows = min(p.MaxRows, m.rules.queueMax)
		}
		if m.rules.queueMaxBytes > 0 {
			p.MaxDecodedBytes = min(p.MaxDecodedBytes, max(1, m.rules.queueMaxBytes/4))
			p.MaxRetainedBytes = min(p.MaxRetainedBytes, max(1, m.rules.queueMaxBytes/2))
		}
	}
	return p
}
func (m *importManager) start() {
	if m.wakeWork == nil {
		m.wakeWork = make(chan struct{}, 1)
	}
	if m.hosted != nil {
		return
	} // Hosted recovery owns the durable queue.
	ctx, stop := context.WithCancel(context.Background())
	m.stop = stop
	m.done = make(chan struct{})
	go func() {
		defer close(m.done)
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		var after string
		for {
			projects, err := m.runnableProjects(ctx, after)
			if err == nil && len(projects) == 0 && after != "" {
				after = ""
				projects, err = m.runnableProjects(ctx, after)
			}
			progressed := false
			if err == nil {
				for _, project := range projects {
					after = project
					more, e := m.runImportQuantum(ctx, project)
					progressed = progressed || more && e == nil
					if e != nil && ctx.Err() == nil {
						slog.Warn("import processing pending", "project_id", project)
					}
				}
			}
			if err := m.cleanupImportSources(ctx); err != nil && ctx.Err() == nil {
				slog.Warn("import source cleanup pending", "store_changed", errors.Is(err, errImportSourceStoreChanged))
			}
			if progressed {
				select {
				case <-ctx.Done():
					return
				default:
					continue
				}
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			case <-m.wakeWork:
			}
		}
	}()
}
func (m *importManager) close() error {
	if m == nil {
		return nil
	}
	if m.stop != nil {
		m.stop()
		<-m.done
		m.stop = nil
	}
	if closer, ok := m.sourceStore.(io.Closer); ok {
		return closer.Close()
	}
	return nil
}

func importJobFile(job storedImportJob) (storedImportSourceFile, error) {
	for _, file := range job.Files {
		if file.ID == job.Progress.FileID {
			return file, nil
		}
	}
	return storedImportSourceFile{}, errors.New("import processing file missing")
}

// The standalone runner joins the same activity fence as deletion, then admits
// the complete batch and cursor in a single bounded SQLite transaction.
func (m *importManager) runImportQuantum(ctx context.Context, project string) (bool, error) {
	if m.hosted != nil {
		return m.runHostedImportQuantum(ctx, project)
	}
	ctx, cancel := context.WithTimeout(ctx, importChunkCommitTimeout)
	defer cancel()
	if err := m.quantum.Lock(ctx); err != nil {
		return true, err
	}
	defer m.quantum.Unlock()
	if m.service != nil {
		work, finish, ok := m.service.activity.begin(ctx, project)
		if !ok {
			return false, nil
		}
		defer finish()
		ctx = work
	}
	job, found, err := m.nextRunnableJob(ctx, project)
	if err != nil || !found {
		return false, err
	}
	batch, err := m.buildImportBatch(ctx, job)
	if err != nil {
		return m.importQuantumFailure(ctx, job, err, "source")
	}
	if err = m.commitJournalBatch(ctx, job, batch); err != nil {
		return m.importQuantumFailure(ctx, job, err, "storage")
	}
	return true, nil
}
func (m *importManager) buildImportBatch(ctx context.Context, job storedImportJob) (importer.Batch, error) {
	return m.buildImportBatchWithAheadLimit(ctx, job, 0)
}

func (m *importManager) buildImportBatchWithAheadLimit(ctx context.Context, job storedImportJob, maxAheadBytes int64) (importer.Batch, error) {
	if err := m.checkImportExecution(ctx, job); err != nil {
		return importer.Batch{}, err
	}
	file, err := importJobFile(job)
	if err != nil {
		return importer.Batch{}, err
	}
	reader, err := m.openImportRange(ctx, job)
	if err != nil {
		return importer.Batch{}, err
	}
	defer reader.Close()
	state := file.ChunkState
	state.FileID = file.ID
	state.Kind = file.Kind
	state.Format = job.Manifest.Format
	state.LineNumber = job.Progress.LineNumber
	state.Counts = job.Progress.Checkpoint.Counts
	remaining := file.DecodedBytes - job.Progress.DecodedOffset
	var batch importer.Batch
	if maxAheadBytes > 0 {
		// The speculative parser retains raw rows only. Source namespacing
		// runs once the predecessor proof and fresh authority are verified.
		batch, err = importer.BuildBatchForSourceAhead(ctx, reader, state, remaining, job.Policy, job.SourceID, maxAheadBytes)
	} else {
		batch, err = importer.BuildBatchForSource(ctx, reader, state, remaining, job.Policy, job.SourceID)
	}
	if err != nil {
		return batch, err
	}
	if maxAheadBytes == 0 {
		err = prepareImportBatchSource(job.ProjectID, job.SourceID, &batch)
	}
	if err != nil {
		return batch, err
	}
	if err = m.checkImportExecution(ctx, job); err != nil {
		return batch, err
	}
	return batch, nil
}
func (m *importManager) importQuantumFailure(ctx context.Context, job storedImportJob, err error, reason string) (bool, error) {
	if ctx.Err() != nil {
		return true, err
	}
	if errors.Is(err, importer.ErrSourceIntegrity) || errors.Is(err, importsource.ErrIntegrity) {
		return false, errors.Join(err, m.markImportTerminal(ctx, job, "failed", "source_integrity"))
	}
	if errors.Is(err, importer.ErrBatchCapacity) {
		return false, errors.Join(err, m.markImportTerminal(ctx, job, "failed", "batch_policy_capacity"))
	}
	if errors.Is(err, lakeapi.ErrImportBatchCapacity) {
		return false, errors.Join(err, m.markImportTerminal(ctx, job, "failed", "native_batch_capacity"))
	}
	var problem *apierr.Error
	if errors.As(err, &problem) && problem.GetStatus() == 410 {
		return false, errors.Join(err, m.markImportTerminal(ctx, job, "expired", "source_expired"))
	}
	if errors.As(err, &problem) && problem.GetStatus() == 403 {
		return false, errors.Join(err, m.markImportWaiting(ctx, job, "authorization"))
	}
	if err.Error() == "import ingestion queue is full" {
		reason = "queue"
	}
	return true, errors.Join(err, m.markImportRetry(ctx, job, reason))
}
