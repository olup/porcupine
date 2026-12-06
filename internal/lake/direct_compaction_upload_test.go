package lake

import (
	"context"
	"errors"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/olup/porcupine/internal/event"
)

func TestDirectClosedCompactionTransferOptions(t *testing.T) {
	t.Parallel()
	client := &http.Client{Timeout: 5 * time.Second}
	options := s3.Options{HTTPClient: client}
	directCompactionTransferOptions(256 << 20)(&options)
	clone := options.HTTPClient.(*http.Client)
	if clone == client || clone.Timeout != 33*time.Second || client.Timeout != 5*time.Second {
		t.Fatalf("closed compaction changed shared timeout: clone=%v original=%v", clone.Timeout, client.Timeout)
	}
	if got := directCompactionTransferTimeout(time.Second, 1<<30); got != 40*time.Second {
		t.Fatalf("oversized file timeout=%v", got)
	}
}

func TestDuckLakeS3SharedPostgresClosedCompactionUploadsOffFence(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	fixture := nativeS3Fixture(t)
	const project = "closed-upload"
	fixture.storage.RequestTimeoutSeconds = 30
	pause := compactionTestPauseRequest(t, &fixture, project, http.MethodPut)
	writer, reader, config := openSharedNativeStores(t, sharedPostgresDSN(t), fixture)
	coordinator := directLiveTestCoordinator(t, writer.SharedCatalog)
	scope := newCompactionTestProject(t, reader, config.SharedSourceID, project)
	neighbor := newCompactionTestProject(t, reader, config.SharedSourceID, "neighbor")
	var checkpoint NativeEffectCheckpoint
	for i := range 3 {
		checkpoint = appendCompactionTestEvents(t, writer, coordinator, scope, checkpoint, i, 1)
	}
	plan := compactionTestPlan(t, writer, scope, "current_events", "1")
	pause.armed.Store(true)
	result := make(chan hostedCompactionOutcome, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		result <- writer.compactHostedGroup(ctx, coordinator, nil, []hostedCompactionPlan{plan})[0]
	}()
	defer func() { pause.release(); <-done }()
	select {
	case <-pause.entered:
	case got := <-result:
		t.Fatalf("closed compaction did not reach its staged PUT: %+v", got)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	if err := writer.Mu.Lock(ctx); err != nil {
		t.Fatal(err)
	}
	charge := writer.privateCompactionBytes
	writer.Mu.Unlock()
	if charge != 0 {
		t.Fatalf("native compaction memory remained reserved during off-fence upload: %d", charge)
	}

	// The durable inventory is registered before the first byte is uploaded,
	// without a writer epoch. A same-project live train can still commit.
	var prepared int
	if err := writer.SharedCatalog.QueryRowContext(ctx, `SELECT count(*) FROM pc_native_direct_uploads
WHERE source_id=$1 AND project_id=$2 AND stream_id=$3 AND prepared_until>clock_timestamp()
AND fence_epoch IS NULL AND state='started' AND NOT retired`,
		scope.Key.SourceID, scope.Key.ProjectID, scope.StreamID).Scan(&prepared); err != nil || prepared != 1 {
		t.Fatalf("prepared upload intent count=%d: %v", prepared, err)
	}
	appendCompactionTestEvents(t, writer, coordinator, scope, checkpoint, 3, 1)
	appendCompactionTestEvents(t, writer, coordinator, neighbor, NativeEffectCheckpoint{}, 0, 1)
	snapshot := compactionTestSnapshot(t, writer, scope)
	pause.release()
	select {
	case got := <-result:
		assertCompactionTestSuccess(t, got, 3)
		if got.stats.UploadMS <= 0 || got.stats.PrepareMS <= 0 || got.stats.LockHeldMS <= 0 || got.stats.CatalogMS <= 0 {
			t.Fatalf("missing closed compaction phase timings: %+v", got.stats)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if got := compactionTestSnapshot(t, writer, scope); got != snapshot+1 {
		t.Fatalf("closed compaction did not rebase over intervening append: %d, want %d", got, snapshot+1)
	}
	if got := compactionTestQuery(t, reader, scope, "SELECT count(*)::VARCHAR FROM lake.current_events"); len(got) != 1 || got[0] != "8" {
		t.Fatalf("compaction lost intervening append: %v", got)
	}
	if got := compactionTestQuery(t, reader, neighbor, "SELECT count(*)::VARCHAR FROM lake.current_events"); len(got) != 1 || got[0] != "2" {
		t.Fatalf("compaction crossed project boundary: %v", got)
	}
	if entries, err := os.ReadDir(importScratchRoot(writer.Root)); err != nil || len(entries) != 0 {
		t.Fatalf("closed preparation leaked scratch directories: %v, %v", entries, err)
	}
	if err := writer.SharedCatalog.QueryRowContext(ctx, `SELECT count(*) FROM pc_native_direct_uploads
WHERE source_id=$1 AND project_id=$2 AND stream_id=$3 AND prepared_until IS NOT NULL`,
		scope.Key.SourceID, scope.Key.ProjectID, scope.StreamID).Scan(&prepared); err != nil || prepared != 0 {
		t.Fatalf("installed upload intent count=%d: %v", prepared, err)
	}
}

func TestSharedPostgresClosedCompactionClaimExtension(t *testing.T) {
	t.Parallel()
	db, _ := registryTestDB(t)
	ctx := t.Context()
	if err := migrateNativeRegistry(ctx, db); err != nil {
		t.Fatal(err)
	}
	r := &postgresNativeRegistry{db: db, source: event.NewID(), fingerprint: "fixture"}
	if _, err := db.ExecContext(ctx, `INSERT INTO pc_native_sources(source_id,fingerprint) VALUES($1,$2)`, r.source, r.fingerprint); err != nil {
		t.Fatal(err)
	}
	for _, project := range []string{"closed", "peer"} {
		if _, err := r.ensure(ctx, project); err != nil {
			t.Fatal(err)
		}
		if err := r.markReady(ctx, project); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Now()
	_, claims, err := r.claimHostedCompactionGroup(ctx, now)
	if err != nil || len(claims) != 2 || claims[0].ProjectID != "closed" {
		t.Fatalf("initial claims=%v: %v", claims, err)
	}
	if err := r.extendClosedCompactionClaim(ctx, claims[0]); err != nil {
		t.Fatal(err)
	}
	_, next, err := r.claimHostedCompactionGroup(ctx, now.Add(hostedCompactionClaimTTL+time.Second))
	if err != nil || len(next) != 1 || next[0].ProjectID != "peer" || next[0].ID == claims[1].ID {
		t.Fatalf("extended closed claim changed peer lease: %v, %v", next, err)
	}
	if err := r.extendClosedCompactionClaim(ctx, claims[1]); !errors.Is(err, ErrProjectWriteFenceStale) {
		t.Fatalf("stale attempt renewed a successor claim: %v", err)
	}
}

func TestClosedCompactionRetryFromCompletion(t *testing.T) {
	t.Parallel()
	dispatched := time.Date(2025, 1, 1, 12, 0, 0, 0, time.UTC)
	elapsed := 5 * time.Minute
	claim := hostedGroupedCompactionClaim{nativeCleanupAttempt: nativeCleanupAttempt{ProjectID: "closed"}}
	for _, tc := range []struct {
		err   error
		state string
	}{
		{context.DeadlineExceeded, "failed"},
		{ErrProjectWriteBusy, "waiting"},
	} {
		_, record, finished := scheduleClosedCompactionResult(t.Context(), dispatched, elapsed, claim, hostedCompactionOutcome{err: tc.err}, false)
		wantFinished := dispatched.Add(elapsed)
		wantRetry := wantFinished.Add(hostedCompactionRetry)
		if !finished.Equal(wantFinished) || record.State != tc.state || record.Next != wantRetry.UnixMilli() {
			t.Fatalf("closed result=%+v, completion=%v; want %s, retry %v, completion %v", record, finished, tc.state, wantRetry, wantFinished)
		}
	}
}
