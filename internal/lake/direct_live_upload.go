package lake

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"
)

const directLiveUploadWorkers = 64

type directLiveUpload struct {
	prepared *directPreparedLive
	intent   directUploadIntent
	files    []directFile
	results  []directLivePUTResult
	ctx      context.Context
	cancel   context.CancelFunc
}

type directLivePUTResult struct {
	attempted bool
	err       error
}

func (s *DuckLakeStore) uploadDirectLiveGroup(ctx context.Context, prepared []*directPreparedLive, deadline time.Time, stats *DirectLiveCycleStats) time.Duration {
	if len(prepared) == 0 {
		return 0
	}
	started := time.Now()
	// PUTs can end with ambiguous outcomes. Leave time to record the known
	// outcomes and keep unrelated, successful members eligible for commit.
	settleReserve := min(time.Second, max(0, time.Until(deadline))/2)
	putDeadline := deadline.Add(-settleReserve)
	putCtx, cancel := context.WithDeadline(ctx, putDeadline)
	defer cancel()

	uploads := make([]*directLiveUpload, 0, len(prepared))
	intents := make([]directUploadIntent, 0, len(prepared))
	for _, p := range prepared {
		if p.outcome.Err != nil || p.outcome.Result != nil {
			continue
		}
		if err := context.Cause(p.ctx); err != nil {
			p.recordPhaseError(p.ctx, err, deadline, "upload")
			continue
		}
		upload, err := s.prepareDirectLiveUpload(p)
		if err != nil {
			p.outcome.Err = err
			continue
		}
		uploads = append(uploads, upload)
		intents = append(intents, upload.intent)
	}
	if len(uploads) == 0 {
		return time.Since(started)
	}

	registry := s.registry.(*postgresNativeRegistry)
	stats.AttemptedPGStatements++
	registered, err := registry.writeDirectUploadGroup(putCtx, registerDirectUploadGroupSQL, intents)
	authorized := make([]*directLiveUpload, 0, len(uploads))
	for _, upload := range uploads {
		p, intent := upload.prepared, &upload.intent
		count := registered[intent.AttemptID]
		switch {
		case err != nil:
			p.recordPhaseError(putCtx, err, deadline, "upload")
			// A lost PostgreSQL reply may have left these rows registered.
			intent.Pending = intent.Keys
		case count != len(intent.Keys):
			p.outcome.Err = ErrProjectWriteFenceStale
			if count > 0 {
				intent.Pending = intent.Keys
			}
		default:
			p.attemptID = intent.AttemptID
			upload.ctx, upload.cancel = directLivePhaseContext(p.ctx, putDeadline)
			upload.results = make([]directLivePUTResult, len(upload.files))
			authorized = append(authorized, upload)
		}
	}
	runDirectLivePUTs(authorized)
	for _, upload := range authorized {
		upload.recordPUTs(putDeadline)
		upload.cancel()
	}

	intents = intents[:0]
	for _, upload := range uploads {
		intent := upload.intent
		if len(intent.Uploaded) > 0 || len(intent.Pending) > 0 {
			intent.Keys = nil
			intents = append(intents, intent)
		}
	}
	if len(intents) > 0 {
		settleCtx, cancel := context.WithDeadline(ctx, deadline)
		defer cancel()
		stats.AttemptedPGStatements++
		settled, err := registry.writeDirectUploadGroup(settleCtx, settleDirectUploadGroupSQL, intents)
		for _, upload := range authorized {
			p := upload.prepared
			if p.outcome.Err != nil {
				continue
			}
			if err != nil {
				p.recordPhaseError(settleCtx, err, deadline, "upload")
			} else if settled[p.attemptID] != len(upload.files) {
				p.outcome.Err = ErrProjectWriteFenceStale
			}
		}
	}
	return time.Since(started)
}

func (s *DuckLakeStore) prepareDirectLiveUpload(p *directPreparedLive) (*directLiveUpload, error) {
	files := slices.Clone(p.files)
	for _, d := range p.deletes {
		if !d.wholeFile {
			files = append(files, d.file)
		}
	}
	if len(files) == 0 {
		return nil, errors.New("direct live commit has no objects to upload")
	}
	uris := make([]string, len(files))
	for i, file := range files {
		if len(file.data) == 0 || file.size != int64(len(file.data)) {
			return nil, errors.New("invalid prepared direct writer object")
		}
		uris[i] = file.uri
	}
	intent, err := s.directUploadIntent(p.evidence.Scope, p.fence, p.member.Session, uris)
	if err != nil {
		return nil, err
	}
	return &directLiveUpload{prepared: p, intent: intent, files: files}, nil
}

func runDirectLivePUTs(uploads []*directLiveUpload) {
	type job struct {
		upload *directLiveUpload
		index  int
	}
	var total, maxFiles int
	for _, upload := range uploads {
		total += len(upload.files)
		maxFiles = max(maxFiles, len(upload.files))
	}
	queue := make(chan job)
	var workers sync.WaitGroup
	for range min(directLiveUploadWorkers, total) {
		workers.Go(func() {
			for job := range queue {
				upload, i := job.upload, job.index
				result := &upload.results[i]
				if err := context.Cause(upload.ctx); err != nil {
					result.err = err
					continue
				}
				result.attempted = true
				result.err = upload.prepared.catalog.upload(upload.ctx, upload.files[i], upload.intent.Keys[i])
				result.err = directLivePhaseError(upload.ctx, result.err)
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

func (u *directLiveUpload) recordPUTs(deadline time.Time) {
	p := u.prepared
	var err error
	for i, result := range u.results {
		if result.attempted {
			p.stats.AttemptedPUTs++
			p.stats.CompressedBytes += u.files[i].size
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
	p.recordPhaseError(u.ctx, err, deadline, "upload")
}
