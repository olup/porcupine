package lake

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestDirectTrainUploadsOnlyPreparedMutations(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name        string
		stats       string
		checkpoints int
		wantPUTs    int32
	}{
		{name: "heads and two event months", stats: "[]", checkpoints: 1, wantPUTs: 3},
		{name: "publication requires fallback", stats: "[]"},
		{name: "invalid catalog statistics", stats: "invalid", checkpoints: 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			var puts atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPut || r.Header.Get("If-None-Match") != "*" {
					t.Errorf("unexpected object request %s %s", r.Method, r.URL.Path)
				}
				puts.Add(1)
				w.WriteHeader(http.StatusOK)
			}))
			t.Cleanup(server.Close)
			key := ProjectWriteKey{SourceID: "53618192-534e-44cd-8faf-d47d100b138c", ProjectID: "train-objects"}
			remote, err := newDuckLakeObjectStore(ctx, DuckLakeS3Config{
				Bucket: "bucket", Prefix: "archive", Region: "us-east-1", Endpoint: server.URL, RequestTimeoutSeconds: 5,
				AccessKeyID: "test-id", SecretAccessKey: "test-secret", UsePathStyle: true,
			}, key.SourceID)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(remote.transport.CloseIdleConnections)
			scope := HostedProjectScope{Key: key, CatalogID: SharedNativeCatalogID(key.SourceID, key.ProjectID), StreamID: "stream"}
			store := &DuckLakeStore{
				Remote: remote, registry: &postgresNativeRegistry{source: key.SourceID},
				directPUTSlots: make(chan struct{}, directTrainUploadWorkers),
			}
			session := &ProjectWriteSession{ctx: ctx, key: key, epoch: 1, acquisition: "acquisition"}
			fence := session.Fence(scope.StreamID)
			dataPath := remote.projectPath(key.ProjectID)
			catalog := &directCatalog{remote: remote, dataPath: dataPath, meta: SharedNativeSchema(scope.CatalogID), preparedLiveStats: []byte(tt.stats)}
			heads := &directTable{id: 1, name: "heads", path: dataPath + "main/heads/"}
			events := &directTable{id: 2, name: "current_events", path: dataPath + "main/current_events/", year: directPartition{id: 1, valid: true}}
			file := directFile{rows: 1, size: 1, data: []byte{1}}
			files := []directFile{file, file, file}
			files[0].table = heads
			files[1].table, files[1].partitions = events, []string{"2026", "11"}
			files[2].table, files[2].partitions = events, []string{"2026", "12"}
			keys := map[string]string{
				"main/heads/": "ducklake-01938932-8a4b-7af9-af7c-5f2a74e4b7f1.parquet",
				"main/current_events/year=2026/month=11/": "ducklake-01938932-8a4b-7af9-af7c-5f2a74e4b7f2.parquet",
				"main/current_events/year=2026/month=12/": "ducklake-01938932-8a4b-7af9-af7c-5f2a74e4b7f3.parquet",
			}
			var objectKeys []string
			for dir, name := range keys {
				objectKeys = append(objectKeys, remote.ProjectPrefix(key.ProjectID)+dir+name)
			}
			group := &ProjectWriteGroup{train: &directLiveTrain{
				members:  map[ProjectWriteKey]DirectLiveTrainMember{key: {keys: keys, attempt: "attempt"}},
				requests: map[ProjectWriteKey]directLiveTrainRequest{key: {Keys: objectKeys}},
			}}
			now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
			batch := LiveCommitBatch{ID: "train", Scope: scope, TenantID: "tenant"}
			p := &directPreparedLive{
				ctx: ctx, fence: fence, catalog: catalog, now: now, files: files,
				stream: hostedStreamState{Scope: scope, State: "open", IdentityReady: true},
				member: DirectLiveMember{Session: session, Batch: batch, Stager: directLiveTestStagerFunc(func(context.Context, SelectedLiveEffects) (StagedLiveEffects, error) {
					return StagedLiveEffects{PlanID: "no-outputs"}, nil
				})},
				evidence: NativeCommitEvidence{
					Kind: NativeCommitLive, Scope: scope, TenantID: batch.TenantID, Sequence: 1, OperationID: batch.ID,
					InputFingerprint: strings.Repeat("a", 64), FenceEpoch: fence.Epoch, AccountedAt: now, AcceptedLive: 2,
					Totals: []NativeSourceTotals{{Day: "2026-12-01T00:00:00Z", Revision: 1, Live: 2}},
				},
			}
			var stats DirectLiveCycleStats
			store.prepareAndUploadDirectLiveTrain(group, []*directPreparedLive{p}, time.Now().Add(5*time.Second), &stats,
				func(context.Context, *directPreparedLive) {}, func(NativeCommitEvidence) (DirectLivePublication, error) {
					return DirectLivePublication{CheckpointCount: tt.checkpoints}, nil
				})
			if puts.Load() != tt.wantPUTs || stats.AttemptedPUTs != int64(tt.wantPUTs) {
				t.Fatalf("PUTs = %d, attempts = %d, want %d, member error = %v", puts.Load(), stats.AttemptedPUTs, tt.wantPUTs, p.outcome.Err)
			}
			if tt.wantPUTs > 0 {
				if p.outcome.Err != nil || p.trainUpload == nil || p.trainWrite.ExpectedObjects != int(tt.wantPUTs) {
					t.Fatalf("prepared upload = %v, planned objects = %d", p.outcome.Err, p.trainWrite.ExpectedObjects)
				}
			} else if p.outcome.Err == nil || p.trainUpload != nil {
				t.Fatalf("rejected member was prepared for upload, error = %v", p.outcome.Err)
			}
		})
	}
}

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

func TestDirectTrainPUTRetriesConditionalObject(t *testing.T) {
	t.Parallel()
	const key, payload = "reserved.parquet", "parquet bytes"
	for _, tt := range []struct {
		name        string
		stored      string
		retryStatus int
		loseReply   bool
		success     bool
	}{
		{name: "lost reply with exact bytes", stored: payload, loseReply: true, retryStatus: http.StatusPreconditionFailed, success: true},
		{name: "same size collision", stored: "changed bytes", retryStatus: http.StatusPreconditionFailed},
		{name: "recovered service", retryStatus: http.StatusOK, success: true},
		{name: "unavailable service", retryStatus: http.StatusServiceUnavailable},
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
						w.WriteHeader(http.StatusServiceUnavailable)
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
			member := directPreparedLive{ctx: ctx}
			upload := directGroupUpload{
				ctx: ctx, catalog: &directCatalog{remote: remote}, train: true, recordError: member.recordDirectUploadError,
				intent: directUploadIntent{Keys: []string{key}}, files: []directFile{{size: int64(len(payload)), data: []byte(payload)}},
			}
			upload.initPUTs(time.Now().Add(5 * time.Second))
			defer upload.cancelPUT()
			upload.results[0] = upload.put(0)
			var stats DirectLiveCycleStats
			upload.recordPUTs(&stats)
			if puts.Load() != 2 || stats.AttemptedPUTs != 2 || stats.CompressedBytes != 2*int64(len(payload)) {
				t.Fatalf("PUT attempts = %d, stats = %+v", puts.Load(), stats)
			}
			if got, want := gets.Load() == 1, tt.retryStatus == http.StatusPreconditionFailed; got != want {
				t.Fatalf("verification GETs = %d", gets.Load())
			}
			if tt.success {
				if member.outcome.Err != nil || len(upload.intent.Uploaded) != 1 || upload.intent.Uploaded[0] != key {
					t.Fatalf("successful retry was not settled: %v, %+v", member.outcome.Err, upload.intent)
				}
			} else if !errors.Is(member.outcome.Err, ErrDirectUploadDeferred) || len(upload.intent.Uploaded)+len(upload.intent.Pending) != 0 {
				t.Fatalf("failed retry must defer and leave the ledger intent started: %v, %+v", member.outcome.Err, upload.intent)
			}
		})
	}
}
