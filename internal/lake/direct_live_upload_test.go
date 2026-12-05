package lake

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestDirectUploadRecordsResultAtPUTCompletion(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancelCause(t.Context())
	cancel(context.DeadlineExceeded)
	upload := directGroupUpload{
		putCtx:  ctx,
		intent:  directUploadIntent{Keys: []string{"uploaded"}},
		files:   []directFile{{size: 3}},
		results: []directGroupPUTResult{{attempts: 1}},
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

func TestDirectTrainPUTDeferralRequiresLiveScope(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name      string
		train     bool
		cancel    bool
		permanent bool
		deferred  bool
	}{
		{name: "transient", train: true, deferred: true},
		{name: "scope cancelled", train: true, cancel: true},
		{name: "mixed failure", train: true, permanent: true},
		{name: "existing group", train: false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			if tt.cancel {
				cancel(ErrProjectWriteSessionLost)
			}
			unstarted := directGroupPUTResult{err: context.DeadlineExceeded, transient: true}
			if tt.permanent {
				unstarted = directGroupPUTResult{attempts: 1, err: ErrAnalyticalS3Unavailable}
			}
			upload := directGroupUpload{
				ctx: ctx, train: tt.train,
				intent: directUploadIntent{Keys: []string{"uploaded", "uncertain", "unstarted"}},
				files:  []directFile{{size: 3}, {size: 5}, {size: 7}},
				results: []directGroupPUTResult{
					{attempts: 1},
					{attempts: 2, err: context.DeadlineExceeded, transient: true},
					unstarted,
				},
			}
			var stats DirectLiveCycleStats
			upload.recordPUTs(&stats)
			if !errors.Is(upload.err, context.DeadlineExceeded) ||
				errors.Is(upload.err, ErrDirectUploadDeferred) != tt.deferred {
				t.Fatalf("incorrect deferral: %v", upload.err)
			}
			if len(upload.intent.Uploaded) != 1 || upload.intent.Uploaded[0] != "uploaded" {
				t.Fatalf("successful object not settled: %+v", upload.intent)
			}
			if tt.permanent {
				if len(upload.intent.Pending) != 0 {
					t.Fatalf("attempted objects must remain started: %+v", upload.intent)
				}
			} else if len(upload.intent.Pending) != 1 || upload.intent.Pending[0] != "unstarted" {
				t.Fatalf("only unattempted object may be pending: %+v", upload.intent)
			}
		})
	}
}

func TestDirectTrainPUTRetriesConditionalObject(t *testing.T) {
	t.Parallel()
	const key, payload = "reserved.parquet", "parquet bytes"
	for _, tt := range []struct {
		name        string
		stored      string
		retryStatus int
		deferred    bool
		firstStatus int
		loseReply   bool
		success     bool
	}{
		{name: "lost reply with exact bytes", stored: payload, loseReply: true, retryStatus: http.StatusPreconditionFailed, success: true},
		{name: "same size collision", stored: "changed bytes", retryStatus: http.StatusPreconditionFailed},
		{name: "recovered service", retryStatus: http.StatusOK, success: true},
		{name: "unavailable service", retryStatus: http.StatusServiceUnavailable, deferred: true},
		{name: "forbidden", firstStatus: http.StatusForbidden},
		{name: "first attempt collision", firstStatus: http.StatusPreconditionFailed},
		{name: "throttled", firstStatus: http.StatusTooManyRequests, retryStatus: http.StatusOK, success: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var puts, gets atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/bucket/"+key {
					t.Errorf("unexpected object path %q", r.URL.Path)
				}
				switch r.Method {
				case http.MethodPut:
					body, err := io.ReadAll(r.Body)
					if err != nil || string(body) != payload || r.Header.Get("If-None-Match") != "*" {
						t.Errorf("unexpected PUT condition or payload: %q, %v", body, err)
					}
					if puts.Add(1) == 1 {
						if tt.loseReply {
							select {
							case <-r.Context().Done():
							case <-time.After(2 * directTrainPUTTimeout):
							}
							return
						}
						status := tt.firstStatus
						if status == 0 {
							status = http.StatusServiceUnavailable
						}
						w.WriteHeader(status)
						return
					}
					w.WriteHeader(tt.retryStatus)
				case http.MethodGet:
					gets.Add(1)
					_, _ = io.WriteString(w, tt.stored)
				default:
					t.Errorf("unexpected S3 operation %q", r.Method)
				}
			}))
			t.Cleanup(server.Close)
			ctx := t.Context()
			remote, err := newDuckLakeObjectStore(ctx, DuckLakeS3Config{
				Bucket: "bucket", Prefix: "archive", Region: "us-east-1", Endpoint: server.URL, RequestTimeoutSeconds: 5,
				AccessKeyID: "test-id", SecretAccessKey: "test-secret", UsePathStyle: true,
			}, "53618192-534e-44cd-8faf-d47d100b138c")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(remote.transport.CloseIdleConnections)
			upload := directGroupUpload{
				ctx: ctx, catalog: &directCatalog{remote: remote}, train: true,
				intent: directUploadIntent{Keys: []string{key}}, files: []directFile{{size: int64(len(payload)), data: []byte(payload)}},
			}
			upload.putCtx, upload.cancelPUT = context.WithTimeout(ctx, 5*time.Second)
			upload.results = make([]directGroupPUTResult, 1)
			defer upload.cancelPUT()
			upload.results[0] = upload.put(0)
			var stats DirectLiveCycleStats
			upload.recordPUTs(&stats)
			wantAttempts := int64(2)
			if tt.firstStatus == http.StatusForbidden || tt.firstStatus == http.StatusPreconditionFailed {
				wantAttempts = 1
			}
			if int64(puts.Load()) != wantAttempts || stats.AttemptedPUTs != wantAttempts || stats.CompressedBytes != wantAttempts*int64(len(payload)) {
				t.Fatalf("PUT attempts = %d, stats = %+v", puts.Load(), stats)
			}
			if got, want := gets.Load() == 1, tt.retryStatus == http.StatusPreconditionFailed; got != want {
				t.Fatalf("verification GETs = %d", gets.Load())
			}
			if tt.success {
				if upload.err != nil || len(upload.intent.Uploaded) != 1 || upload.intent.Uploaded[0] != key {
					t.Fatalf("successful retry was not settled: %v, %+v", upload.err, upload.intent)
				}
			} else if upload.err == nil || errors.Is(upload.err, ErrDirectUploadDeferred) != tt.deferred || len(upload.intent.Uploaded)+len(upload.intent.Pending) != 0 {
				t.Fatalf("failed PUT must preserve the started intent and classify deferral: %v, %+v", upload.err, upload.intent)
			}
		})
	}
}
