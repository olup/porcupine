package porcupine

import (
	"context"
	"reflect"
	"slices"
	"time"

	"github.com/olup/porcupine/internal/importer"
	lakeapi "github.com/olup/porcupine/internal/lake"
)

// The source-only parser adds at most a 96 MiB retained-output estimate and
// four 8 MiB verified decoded blocks; native preparation remains single-flight.
const importSourceAheadMaxRetainedBytes = 96 << 20

// One speculative parser is allowed per hosted processing turn. It never writes
// a parser object or touches native state; its starting cursor becomes usable
// only when the predecessor's exact proof has been durably published.
type importSourceAhead struct {
	plan   storedImportJob
	cancel context.CancelFunc
	done   chan struct{}
	batch  importer.Batch
	err    error
}

type parsedImportRange struct {
	plan     storedImportJob
	previous lakeapi.ImportFileCheckpoint
	batch    importer.Batch
}

func nextImportSourcePlan(job storedImportJob, batch importer.Batch) (storedImportJob, bool) {
	if job.Policy.Version != 2 || batch.Final || batch.ConsumedBytes <= 0 {
		return storedImportJob{}, false
	}
	job.Files = slices.Clone(job.Files)
	job.Revision++
	job.Progress.Generation++
	job.Progress.DecodedOffset += batch.ConsumedBytes
	job.Progress.LineNumber = batch.State.LineNumber
	job.Progress.Checkpoint = lakeapi.ImportFileCheckpoint{
		Generation: job.Progress.Generation,
		Offset:     job.Progress.DecodedOffset,
		LineNumber: job.Progress.LineNumber,
		Counts:     batch.State.Counts,
	}
	for i := range job.Files {
		if job.Files[i].ID == job.Progress.FileID {
			job.Files[i].ChunkState = batch.State
			return job, true
		}
	}
	return storedImportJob{}, false
}

func (m *importManager) startImportSourceAhead(ctx context.Context, deadline time.Time, job storedImportJob, batch importer.Batch) *importSourceAhead {
	plan, ok := nextImportSourcePlan(job, batch)
	if !ok {
		return nil
	}
	ctx, cancel := context.WithDeadline(ctx, deadline)
	a := &importSourceAhead{plan: plan, cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(a.done)
		a.batch, a.err = m.buildImportBatchWithAheadLimit(ctx, plan, importSourceAheadMaxRetainedBytes)
	}()
	return a
}

func (a *importSourceAhead) discard() {
	if a != nil {
		a.cancel()
		<-a.done
	}
}

// finish runs after releasing the project fence. A failed commit, retry or
// aborted parser can never advance the source prefix, even in memory.
func (a *importSourceAhead) finish(proof *lakeapi.ImportChunkOutcome) *parsedImportRange {
	if a == nil {
		return nil
	}
	defer a.discard()
	if proof == nil || proof.Next.Completed || proof.Key.JobID != a.plan.ID || proof.Key.FileID != a.plan.Progress.FileID ||
		proof.Next.Generation != a.plan.Progress.Generation || proof.Next.Offset != a.plan.Progress.DecodedOffset || proof.Next.LineNumber != a.plan.Progress.LineNumber {
		return nil
	}
	<-a.done
	if a.err != nil {
		return nil
	}
	return &parsedImportRange{plan: a.plan, previous: proof.Next, batch: a.batch}
}

// A subsequent selection may choose a different job, or another runner may
// have advanced/retried/cancelled this job. Bind the parsed data to the exact
// freshly loaded cursor. Only parser-derived row/invalid deltas were knowable
// speculatively; all other outcome counters come from the durable predecessor.
func (r *parsedImportRange) use(job storedImportJob) (importer.Batch, bool) {
	if r == nil || job.State != "queued" && job.State != "processing" || r.plan.ID != job.ID || r.plan.ProjectID != job.ProjectID || r.plan.TenantID != job.TenantID ||
		r.plan.SourceScope != job.SourceScope || r.plan.SourceStoreID != job.SourceStoreID || r.plan.ManifestSHA256 != job.ManifestSHA256 ||
		r.plan.SourceID != job.SourceID || r.plan.Manifest.Format != job.Manifest.Format || r.plan.Policy != job.Policy || r.plan.Revision != job.Revision || r.plan.Progress.FileID != job.Progress.FileID ||
		!reflect.DeepEqual(r.previous, job.Progress.Checkpoint) {
		return importer.Batch{}, false
	}
	old, err := importJobFile(r.plan)
	if err != nil {
		return importer.Batch{}, false
	}
	current, err := importJobFile(job)
	if err != nil || old.SourceFile != current.SourceFile {
		return importer.Batch{}, false
	}
	batch := r.batch
	rows := batch.State.Counts.Rows - r.plan.Progress.Checkpoint.Counts.Rows
	invalid := batch.State.Counts.Invalid - r.plan.Progress.Checkpoint.Counts.Invalid
	batch.State.Counts = job.Progress.Checkpoint.Counts
	batch.State.Counts.Rows += rows
	batch.State.Counts.Invalid += invalid
	return batch, true
}
