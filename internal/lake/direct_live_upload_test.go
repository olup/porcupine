package lake

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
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
	if upload.err != nil || upload.putTimedOut || len(upload.intent.Uploaded) != 1 || stats.AttemptedPUTs != 1 {
		t.Fatalf("a peer waiting for a later PUT invalidated a successful upload: %v", upload.err)
	}

	upload.results[0] = directGroupPUTResult{err: context.DeadlineExceeded}
	upload.recordPUTs(&stats)
	if !errors.Is(upload.err, context.DeadlineExceeded) || upload.putTimedOut || len(upload.intent.Pending) != 1 {
		t.Fatalf("unstarted PUT lost its deadline: %v", upload.err)
	}
}

func TestDirectUploadMixedFailuresKeepOrdinaryRetry(t *testing.T) {
	t.Parallel()
	upload := directGroupUpload{
		intent: directUploadIntent{Keys: []string{"timed-out", "unavailable"}},
		files:  []directFile{{size: 3}, {size: 4}},
		results: []directGroupPUTResult{
			{attempted: true, timedOut: true, err: context.DeadlineExceeded},
			{attempted: true, err: ErrAnalyticalS3Unavailable},
		},
	}
	var stats DirectLiveCycleStats
	upload.recordPUTs(&stats)
	if !errors.Is(upload.err, context.DeadlineExceeded) || upload.putTimedOut {
		t.Fatalf("mixed PUT errors changed failure %v to an immediate retry: %t", upload.err, upload.putTimedOut)
	}
}

func TestDirectUploadRetriesOnlyAnInFlightPUTDeadline(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name          string
		memberTimeout time.Duration
		putTimeout    int
		wantTimeout   bool
	}{
		{"upload deadline", 2 * time.Second, 1, true},
		{"member deadline", time.Second, 2, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), tc.memberTimeout)
				defer cancel()
				client := s3.New(s3.Options{
					Region: "fixture", BaseEndpoint: aws.String("http://fixture.test"), UsePathStyle: true,
					Credentials: aws.AnonymousCredentials{},
					HTTPClient: directPUTTestClient(func(r *http.Request) (*http.Response, error) {
						if r.Method != http.MethodPut || r.URL.Path != "/bucket/batch.parquet" {
							t.Errorf("unexpected upload: %s %s", r.Method, r.URL.Path)
						}
						<-r.Context().Done()
						return nil, r.Context().Err()
					}),
				})
				upload := directGroupUpload{
					ctx: ctx, putCtx: ctx,
					catalog: &directCatalog{remote: &DuckLakeObjectStore{
						Config: DuckLakeS3Config{Bucket: "bucket", RequestTimeoutSeconds: tc.putTimeout}, client: client,
					}},
					intent: directUploadIntent{Keys: []string{"batch.parquet"}},
					files:  []directFile{{size: 3, data: []byte("obj")}}, results: make([]directGroupPUTResult, 1),
				}
				s := &DuckLakeStore{directPUTSlots: make(chan struct{}, 1)}
				s.runDirectGroupPUTs([]*directGroupUpload{&upload})
				var stats DirectLiveCycleStats
				upload.recordPUTs(&stats)
				if !errors.Is(upload.err, context.DeadlineExceeded) || upload.putTimedOut != tc.wantTimeout || stats.AttemptedPUTs != 1 {
					t.Fatalf("PUT reported error %v and timeout=%t across %d attempts", upload.err, upload.putTimedOut, stats.AttemptedPUTs)
				}
				if len(upload.intent.Uploaded) != 0 || len(upload.intent.Pending) != 0 {
					t.Fatalf("in-flight PUT timeout must leave its intent started: %+v", upload.intent)
				}
			})
		})
	}
}

type directPUTTestClient func(*http.Request) (*http.Response, error)

func (c directPUTTestClient) Do(r *http.Request) (*http.Response, error) { return c(r) }
