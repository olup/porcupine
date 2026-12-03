package lake

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"
)

const directGroupUploadWorkers = 64

type directGroupUpload struct {
	ctx         context.Context
	catalog     *directCatalog
	intent      directUploadIntent
	files       []directFile
	results     []directGroupPUTResult
	putCtx      context.Context
	cancelPUT   context.CancelFunc
	recordError func(context.Context, error, time.Time)
	err         error
}

type directGroupPUTResult struct {
	attempted bool
	err       error
}

func (s *DuckLakeStore) uploadDirectLiveGroup(ctx context.Context, prepared []*directPreparedLive, deadline time.Time, stats *DirectLiveCycleStats) time.Duration {
	if len(prepared) == 0 {
		return 0
	}
	started := time.Now()
	uploads := make([]*directGroupUpload, 0, len(prepared))
	for _, p := range prepared {
		if p.outcome.Err != nil || p.outcome.Result != nil {
			continue
		}
		if err := context.Cause(p.ctx); err != nil {
			p.recordPhaseError(p.ctx, err, deadline, "upload")
			continue
		}
		files := slices.Clone(p.files)
		for _, d := range p.deletes {
			if !d.wholeFile {
				files = append(files, d.file)
			}
		}
		upload, err := s.prepareDirectGroupUpload(p.ctx, p.catalog, p.evidence.Scope, p.fence, p.member.Session, files)
		if err != nil {
			p.outcome.Err = err
			continue
		}
		p.attemptID = upload.intent.AttemptID
		upload.recordError = func(ctx context.Context, err error, deadline time.Time) {
			p.recordPhaseError(ctx, err, deadline, "upload")
		}
		uploads = append(uploads, upload)
	}
	s.uploadDirectGroup(ctx, uploads, deadline, stats)
	return time.Since(started)
}

func (s *DuckLakeStore) prepareDirectGroupUpload(ctx context.Context, catalog *directCatalog, scope HostedProjectScope, fence ProjectWriteFence, session *ProjectWriteSession, files []directFile) (*directGroupUpload, error) {
	if len(files) == 0 {
		return nil, errors.New("direct catalog commit has no objects to upload")
	}
	uris := make([]string, len(files))
	for i, file := range files {
		if len(file.data) == 0 || file.size != int64(len(file.data)) {
			return nil, errors.New("invalid prepared direct writer object")
		}
		uris[i] = file.uri
	}
	intent, err := s.directUploadIntent(scope, fence, session, uris)
	if err != nil {
		return nil, err
	}
	return &directGroupUpload{ctx: ctx, catalog: catalog, intent: intent, files: files}, nil
}

// Share the upload ledger between live writes and compaction. An ambiguous PUT
// stays started until reconciliation witnesses the object.
func (s *DuckLakeStore) uploadDirectGroup(ctx context.Context, uploads []*directGroupUpload, deadline time.Time, stats *DirectLiveCycleStats) {
	if len(uploads) == 0 {
		return
	}
	settleReserve := min(time.Second, max(0, time.Until(deadline))/2)
	putDeadline := deadline.Add(-settleReserve)
	putCtx, cancel := context.WithDeadline(ctx, putDeadline)
	defer cancel()

	intents := make([]directUploadIntent, len(uploads))
	for i, upload := range uploads {
		intents[i] = upload.intent
	}
	registry := s.registry.(*postgresNativeRegistry)
	stats.AttemptedPGStatements++
	registered, err := registry.writeDirectUploadGroup(putCtx, registerDirectUploadGroupSQL, intents)
	authorized := make([]*directGroupUpload, 0, len(uploads))
	for _, upload := range uploads {
		intent := &upload.intent
		count := registered[intent.AttemptID]
		switch {
		case err != nil:
			upload.setError(putCtx, err, deadline)
			// A lost PostgreSQL reply may have left these rows registered.
			intent.Pending = intent.Keys
		case count != len(intent.Keys):
			upload.setError(putCtx, ErrProjectWriteFenceStale, deadline)
			if count > 0 {
				intent.Pending = intent.Keys
			}
		default:
			upload.putCtx, upload.cancelPUT = directLivePhaseContext(upload.ctx, putDeadline)
			upload.results = make([]directGroupPUTResult, len(upload.files))
			authorized = append(authorized, upload)
		}
	}
	runDirectGroupPUTs(authorized)
	for _, upload := range authorized {
		upload.recordPUTs(putDeadline, stats)
		upload.cancelPUT()
	}

	intents = intents[:0]
	for _, upload := range uploads {
		intent := upload.intent
		if len(intent.Uploaded) > 0 || len(intent.Pending) > 0 {
			intent.Keys = nil
			intents = append(intents, intent)
		}
	}
	if len(intents) == 0 {
		return
	}
	settleCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	stats.AttemptedPGStatements++
	settled, err := registry.writeDirectUploadGroup(settleCtx, settleDirectUploadGroupSQL, intents)
	for _, upload := range authorized {
		if upload.err != nil {
			continue
		}
		if err != nil {
			upload.setError(settleCtx, err, deadline)
		} else if settled[upload.intent.AttemptID] != len(upload.files) {
			upload.setError(settleCtx, ErrProjectWriteFenceStale, deadline)
		}
	}
}

func (u *directGroupUpload) setError(ctx context.Context, err error, deadline time.Time) {
	u.err = directLivePhaseError(ctx, err)
	if u.recordError != nil {
		u.recordError(ctx, u.err, deadline)
	}
}

func runDirectGroupPUTs(uploads []*directGroupUpload) {
	type job struct {
		upload *directGroupUpload
		index  int
	}
	var total, maxFiles int
	for _, upload := range uploads {
		total += len(upload.files)
		maxFiles = max(maxFiles, len(upload.files))
	}
	queue := make(chan job)
	var workers sync.WaitGroup
	for range min(directGroupUploadWorkers, total) {
		workers.Go(func() {
			for job := range queue {
				upload, i := job.upload, job.index
				result := &upload.results[i]
				if err := context.Cause(upload.putCtx); err != nil {
					result.err = err
					continue
				}
				result.attempted = true
				result.err = upload.catalog.upload(upload.putCtx, upload.files[i], upload.intent.Keys[i])
				result.err = directLivePhaseError(upload.putCtx, result.err)
			}
		})
	}
	// Dispatch one file per member per pass so a large batch cannot use all
	// workers before smaller neighbors start.
	for i := range maxFiles {
		for _, upload := range uploads {
			if i < len(upload.files) {
				queue <- job{upload: upload, index: i}
			}
		}
	}
	close(queue)
	workers.Wait()
}

func (u *directGroupUpload) recordPUTs(deadline time.Time, stats *DirectLiveCycleStats) {
	var err error
	for i, result := range u.results {
		if result.attempted {
			stats.AttemptedPUTs++
			stats.CompressedBytes += u.files[i].size
		}
		switch {
		case !result.attempted:
			u.intent.Pending = append(u.intent.Pending, u.intent.Keys[i])
		case result.err == nil:
			u.intent.Uploaded = append(u.intent.Uploaded, u.intent.Keys[i])
		}
		if err == nil || errors.Is(result.err, context.DeadlineExceeded) {
			err = result.err
		}
	}
	u.setError(u.putCtx, err, deadline)
}
