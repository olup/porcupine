package lake

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestDuckLakeS3SharedPostgresDirectLiveSlowUpload(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	writer, reader, config := openSharedNativeStores(t, sharedPostgresDSN(t), nativeS3Fixture(t))
	ctx := t.Context()
	coordinator := directLiveTestCoordinator(t, writer.SharedCatalog)
	keys := []ProjectWriteKey{
		{SourceID: config.SharedSourceID, ProjectID: "a-slow"},
		{SourceID: config.SharedSourceID, ProjectID: "b-healthy"},
	}
	scopes := make([]HostedProjectScope, len(keys))
	for i, key := range keys {
		var err error
		scopes[i], err = reader.InitializeHostedProject(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
	}
	group := acquireDirectLiveTestGroup(t, coordinator, keys...)
	members := make([]DirectLiveMember, len(keys))
	healthyStaged := make(chan struct{})
	for i, scope := range scopes {
		input := newLiveInput(t, scope.Key.ProjectID, "page", "shared-uuid", "person", `{}`)
		input.AdmittedAt = writer.liveCommitTime()
		batch := LiveCommitBatch{ID: "batch", TenantID: "tenant", Scope: scope, Inputs: []LiveCommitInput{input}}
		session := group.Session(scope.Key)
		stager := &liveProofStager{objects: writer.Remote, attempt: session.Fence(scope.StreamID).AcquisitionID}
		members[i] = DirectLiveMember{
			Session: session, Batch: batch, Reservation: reserveDirectLiveTestIDs(t, session, batch), Authorize: authorizeDirectLiveTest,
			Stager: directLiveTestStagerFunc(func(ctx context.Context, selected SelectedLiveEffects) (StagedLiveEffects, error) {
				if err := session.RunControlTx(ctx, authorizeDirectLiveTest); err != nil {
					return StagedLiveEffects{}, err
				}
				// The slow project's staging can finish only once its peer has staged.
				if i == 0 {
					select {
					case <-healthyStaged:
					case <-ctx.Done():
						return StagedLiveEffects{}, ctx.Err()
					}
				} else {
					defer close(healthyStaged)
				}
				return stager.StageLiveEffects(ctx, selected)
			}),
		}
	}

	before := directLiveTestParquetKeys(t, writer, keys[0].ProjectID)
	prefix := "/" + writer.Remote.ProjectPrefix(keys[0].ProjectID)
	var slowPUTs atomic.Int32
	overlap := make(chan struct{})
	paused := pauseCheckpointHTTP(writer, func(r *http.Request) bool {
		if r.Method != http.MethodPut || !strings.Contains(r.URL.Path, prefix) || !strings.HasSuffix(r.URL.Path, ".parquet") {
			return false
		}
		switch slowPUTs.Add(1) {
		case 1:
			select {
			case <-overlap:
			case <-r.Context().Done():
			}
			return false
		case 2:
			close(overlap)
		}
		return true
	})
	cycleCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	outcomes, cycle := writer.CommitDirectLiveGroup(cycleCtx, group, members)
	cancel()
	attempted := slowPUTs.Load()
	// The catalog commit never started, so the same batch can retry through
	// the direct writer without a DuckDB recovery pass.
	if outcomes[0].Result != nil || !errors.Is(outcomes[0].Err, context.DeadlineExceeded) ||
		!errors.Is(outcomes[0].Err, ErrDirectLiveUploadTimeout) || outcomes[0].MemberTimedOut || attempted < 2 {
		t.Fatalf("slow member = %+v after %d PUTs", outcomes[0], attempted)
	}
	healthy, ok := outcomes[1].Result.(CommittedLiveBatch)
	if outcomes[1].Err != nil || outcomes[1].MemberTimedOut || !ok || !healthy.Fresh || healthy.Evidence.AcceptedLive != 1 {
		t.Fatalf("healthy member = %+v", outcomes[1])
	}
	if !reflect.DeepEqual(cycle.Timeouts, map[string]int{"upload": 1}) || cycle.StageDuration <= 0 {
		t.Fatalf("cycle stats = %+v", cycle)
	}
	if files := newDirectLiveTestParquetKeys(t, writer, keys[0].ProjectID, before); len(files) != 1 {
		t.Fatalf("abandoned attempt left %d objects, want one", len(files))
	}
	assertLedger := func() {
		t.Helper()
		rows := directLiveTestRows(t, writer.SharedCatalog, `SELECT project_id || ':' || state || ':' || count(*)::text
FROM pc_native_direct_uploads GROUP BY project_id,state ORDER BY project_id,state`)
		want := []string{fmt.Sprintf("a-slow:started:%d", attempted-1), "a-slow:uploaded:1"}
		if !reflect.DeepEqual(rows, want) {
			t.Fatalf("upload ledger = %v, want %v", rows, want)
		}
	}
	assertLedger()
	for i, scope := range scopes {
		page, err := reader.PendingNativeEffects(ctx, scope, 0, 10)
		if err != nil || page.NativeHighWater != int64(i) || len(page.Evidence) != i {
			t.Fatalf("proof history for %s = %+v, %v", scope.Key.ProjectID, page, err)
		}
	}
	releaseDirectLiveTestGroup(t, group)
	close(paused.resume)

	retry := acquireDirectLiveTestGroup(t, coordinator, keys[0])
	session := retry.Session(keys[0])
	batch := members[0].Batch
	stager := &liveProofStager{objects: writer.Remote, attempt: session.Fence(batch.Scope.StreamID).AcquisitionID}
	result, err := commitDirectLiveTest(ctx, writer, retry, batch, reserveDirectLiveTestIDs(t, session, batch), stager, NativeEffectCheckpoint{})
	committed, ok := result.(CommittedLiveBatch)
	if err != nil || !ok || !committed.Fresh || committed.Evidence.Sequence != 1 || committed.Evidence.AcceptedLive != 1 {
		t.Fatalf("slow member retry = %+v, %v", result, err)
	}
	assertLedger()
}
