package lake

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

const (
	directGroupUploadWorkers = 64
	directTrainUploadWorkers = 96
	directTrainPUTTimeout    = time.Second
)

// ErrDirectUploadDeferred means a project can replay its sealed batch after a
// failed object PUT. The catalog has not started committing that batch.
var ErrDirectUploadDeferred = errors.New("direct object upload deferred")

var directPUTRetry = retry.NewStandard()

type directGroupUpload struct {
	ctx         context.Context
	catalog     *directCatalog
	intent      directUploadIntent
	files       []directFile
	results     []directGroupPUTResult
	putCtx      context.Context
	cancelPUT   context.CancelFunc
	recordError func(error)
	err         error
	timing      *DirectLiveMemberTiming
	putTimings  []directGroupPUTTiming
	train       bool
}

type directGroupPUTResult struct {
	attempts int64
	err      error
}

type directGroupPUTTiming struct{ started, ended time.Time }

func (t *directGroupPUTTiming) include(other directGroupPUTTiming) {
	if !other.started.IsZero() && (t.started.IsZero() || other.started.Before(t.started)) {
		t.started = other.started
	}
	if other.ended.After(t.ended) {
		t.ended = other.ended
	}
}

type directPUTJob struct {
	upload *directGroupUpload
	index  int
}

func (s *DuckLakeStore) prepareAndUploadDirectLiveTrain(group *ProjectWriteGroup, prepared []*directPreparedLive, deadline time.Time,
	stats *DirectLiveCycleStats, prepare func(context.Context, *directPreparedLive), publish func(NativeCommitEvidence) (DirectLivePublication, error)) {
	if len(prepared) == 0 {
		return
	}
	var objects int
	for _, p := range prepared {
		objects += len(group.train.requests[p.fence.Key].Keys)
	}
	workers := min(directTrainUploadWorkers, max(1, objects))
	queue := make(chan directPUTJob, workers)
	wait := s.startDirectPUTWorkers(queue, workers)
	stage := func(ctx context.Context, p *directPreparedLive) {
		p.outcome.Err = s.stageDirectLiveProof(ctx, p)
	}
	timings := make([]struct{ prepare, stage directGroupPUTTiming }, len(prepared))
	runDirectLiveWorkers(len(prepared), DirectLivePrepareWorkers, func(i int) {
		p := prepared[i]
		member := group.train.members[p.fence.Key]
		timing := &timings[i]
		timing.prepare.started = time.Now()
		p.runPhase(deadline, "prepare", prepare)
		timing.prepare.ended = time.Now()
		if p.outcome.Err != nil || p.outcome.Result != nil || p.duplicateFingerprint != "" {
			return
		}
		timing.stage.started = time.Now()
		p.runPhase(deadline, "stage", stage)
		timing.stage.ended = time.Now()
		if p.outcome.Err != nil {
			return
		}

		// Validate the publication and catalog mutation before queueing this
		// member's PUTs. Other members can still be encoding or uploading.
		upload, err := s.prepareDirectLiveTrainUpload(p, member, publish)
		if err != nil {
			p.outcome.Err = err
			return
		}
		p.trainUpload = upload
		upload.train = true
		upload.timing = p.member.Timing
		upload.recordError = p.recordDirectUploadError
		upload.initPUTs(deadline)
		for i := range upload.files {
			queue <- directPUTJob{upload: upload, index: i}
		}
	})
	close(queue)
	wait()

	var prepareTime, stageTime, uploadTime directGroupPUTTiming
	for i, p := range prepared {
		prepareTime.include(timings[i].prepare)
		stageTime.include(timings[i].stage)
		upload := p.trainUpload
		if upload == nil {
			continue
		}
		uploadTime.include(upload.recordPUTs(stats))
		upload.cancelPUT()
		for _, key := range group.train.requests[p.fence.Key].Keys {
			if !slices.Contains(upload.intent.Keys, key) {
				upload.intent.Pending = append(upload.intent.Pending, key)
			}
		}
	}
	stats.PrepareDuration = prepareTime.ended.Sub(prepareTime.started)
	stats.StageDuration = stageTime.ended.Sub(stageTime.started)
	stats.UploadDuration = uploadTime.ended.Sub(uploadTime.started)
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
		upload.timing = p.member.Timing
		upload.recordError = p.recordDirectUploadError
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
			upload.setError(directLivePhaseError(putCtx, err))
			// A lost PostgreSQL reply may have left these rows registered.
			intent.Pending = intent.Keys
		case count != len(intent.Keys):
			upload.setError(ErrProjectWriteFenceStale)
			if count > 0 {
				intent.Pending = intent.Keys
			}
		default:
			upload.initPUTs(putDeadline)
			authorized = append(authorized, upload)
		}
	}
	s.runDirectGroupPUTs(authorized)
	for _, upload := range authorized {
		upload.recordPUTs(stats)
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
			upload.setError(directLivePhaseError(settleCtx, err))
		} else if settled[upload.intent.AttemptID] != len(upload.files) {
			upload.setError(ErrProjectWriteFenceStale)
		}
	}
}

func (u *directGroupUpload) setError(err error) {
	u.err = err
	if u.recordError != nil {
		u.recordError(err)
	}
}

func (p *directPreparedLive) recordDirectUploadError(err error) {
	p.outcome.Err = err
	if errors.Is(err, context.DeadlineExceeded) {
		p.timeout = "upload"
	}
}

func (u *directGroupUpload) initPUTs(deadline time.Time) {
	u.putCtx, u.cancelPUT = context.WithDeadline(u.ctx, deadline)
	u.results = make([]directGroupPUTResult, len(u.files))
	if u.timing != nil || u.train {
		u.putTimings = make([]directGroupPUTTiming, len(u.files))
	}
}

func (s *DuckLakeStore) runDirectGroupPUTs(uploads []*directGroupUpload) {
	var total, maxFiles int
	for _, upload := range uploads {
		total += len(upload.files)
		maxFiles = max(maxFiles, len(upload.files))
	}
	queue := make(chan directPUTJob)
	wait := s.startDirectPUTWorkers(queue, min(directGroupUploadWorkers, total))
	// Dispatch one file per member per pass so a large batch cannot use all
	// workers before smaller neighbors start.
	for i := range maxFiles {
		for _, upload := range uploads {
			if i < len(upload.files) {
				queue <- directPUTJob{upload: upload, index: i}
			}
		}
	}
	close(queue)
	wait()
}

func (s *DuckLakeStore) startDirectPUTWorkers(queue <-chan directPUTJob, count int) func() {
	var workers sync.WaitGroup
	for range count {
		workers.Go(func() {
			for job := range queue {
				upload, i := job.upload, job.index
				select {
				case s.directPUTSlots <- struct{}{}:
				case <-upload.putCtx.Done():
					upload.results[i].err = context.Cause(upload.putCtx)
					continue
				}
				if upload.putTimings != nil {
					upload.putTimings[i].started = time.Now()
				}
				upload.results[i] = upload.put(i)
				if upload.putTimings != nil {
					upload.putTimings[i].ended = time.Now()
				}
				<-s.directPUTSlots
			}
		})
	}
	return workers.Wait
}

func directSingleS3Attempt(options *s3.Options) { options.Retryer = aws.NopRetryer{} }

func (u *directGroupUpload) put(i int) (result directGroupPUTResult) {
	file, key := u.files[i], u.intent.Keys[i]
	timeout := time.Duration(u.catalog.remote.Config.RequestTimeoutSeconds) * time.Second
	attempts := 1
	if u.train {
		// Give larger batches time to send their body within the operator's
		// existing timeout. Keep the tail short for the usual small objects.
		timeout = min(timeout, directTrainPUTTimeout+time.Duration(file.size)*time.Second/(8<<20))
		attempts = 2
	}
	for range attempts {
		if err := context.Cause(u.putCtx); err != nil {
			result.err = err
			return result
		}
		ctx, cancel := context.WithTimeout(u.putCtx, timeout)
		result.attempts++
		err := u.catalog.upload(ctx, file, key)
		var response *smithyhttp.ResponseError
		status := 0
		if errors.As(err, &response) {
			status = response.HTTPStatusCode()
		}
		// A lost response can turn a successful PUT into a conditional
		// rejection on retry. Only the exact bytes can settle that intent.
		if result.attempts > 1 && status == http.StatusPreconditionFailed &&
			u.catalog.remote.matchesDirectUpload(ctx, file, key) {
			err = nil
		}
		if err == nil {
			cancel()
			result.err = nil
			return result
		}
		retryable := errors.Is(ctx.Err(), context.DeadlineExceeded) || status == http.StatusConflict ||
			status == http.StatusTooManyRequests || directPUTRetry.IsErrorRetryable(err)
		result.err = directLivePhaseError(ctx, analyticalS3Error(ctx))
		cancel()
		if !retryable {
			break
		}
	}
	return result
}

func (s *DuckLakeObjectStore) matchesDirectUpload(ctx context.Context, file directFile, key string) bool {
	obj, err := s.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(s.Config.Bucket), Key: aws.String(key),
	}, directSingleS3Attempt)
	if err != nil {
		return false
	}
	defer obj.Body.Close()
	digest := sha256.New()
	n, err := io.Copy(digest, io.LimitReader(obj.Body, file.size+1))
	return err == nil && n == file.size && [sha256.Size]byte(digest.Sum(nil)) == sha256.Sum256(file.data)
}

func (u *directGroupUpload) recordPUTs(stats *DirectLiveCycleStats) directGroupPUTTiming {
	var err error
	var timing directGroupPUTTiming
	for i, result := range u.results {
		if result.attempts > 0 {
			stats.AttemptedPUTs += result.attempts
			stats.CompressedBytes += result.attempts * u.files[i].size
			if u.putTimings != nil {
				timing.include(u.putTimings[i])
			}
		}
		switch {
		case result.attempts == 0:
			u.intent.Pending = append(u.intent.Pending, u.intent.Keys[i])
		case result.err == nil:
			u.intent.Uploaded = append(u.intent.Uploaded, u.intent.Keys[i])
		}
		if err == nil || errors.Is(result.err, context.DeadlineExceeded) {
			err = result.err
		}
	}
	if u.timing != nil {
		u.timing.Upload = timing.ended.Sub(timing.started)
	}
	if err != nil && u.recordError != nil && u.ctx.Err() == nil {
		err = errors.Join(ErrDirectUploadDeferred, err)
	}
	u.setError(err)
	return timing
}
