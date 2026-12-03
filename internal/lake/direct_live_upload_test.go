package lake

import (
	"context"
	"errors"
	"testing"
)

func TestDirectUploadRecordsResultAtPUTCompletion(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancelCause(t.Context())
	cancel(context.DeadlineExceeded)
	upload := directGroupUpload{
		putCtx:  ctx,
		intent:  directUploadIntent{Keys: []string{"uploaded"}},
		files:   []directFile{{size: 3}},
		results: []directGroupPUTResult{{attempted: true}},
	}
	var stats DirectLiveCycleStats
	upload.recordPUTs(&stats)
	if upload.err != nil || len(upload.intent.Uploaded) != 1 || stats.AttemptedPUTs != 1 {
		t.Fatalf("a peer waiting for a later PUT invalidated a successful upload: %v", upload.err)
	}

	upload.results[0] = directGroupPUTResult{err: context.DeadlineExceeded}
	upload.recordPUTs(&stats)
	if !errors.Is(upload.err, context.DeadlineExceeded) || len(upload.intent.Pending) != 1 {
		t.Fatalf("unstarted PUT lost its deadline: %v", upload.err)
	}
}
