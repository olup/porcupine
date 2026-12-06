package lake

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestDuckLakeS3SharedPostgresHostedCompactionJob(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	for _, mode := range []string{"append", "retire", "finish-fault", "stolen-lease"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			fixture := nativeS3Fixture(t)
			pause := pauseCompactionJobPUT(t, &fixture)
			writer, reader, config := openSharedNativeStores(t, sharedPostgresDSN(t), fixture)
			coordinator := directLiveTestCoordinator(t, writer.SharedCatalog)
			scope := newCompactionTestProject(t, reader, config.SharedSourceID, "job")
			var checkpoint NativeEffectCheckpoint
			for i := range 3 {
				checkpoint = appendCompactionTestEvents(t, writer, coordinator, scope, checkpoint, i, 1)
			}
			db := writer.SharedCatalog
			// Age the files so the existing bounded planner selects them.
			if _, err := db.ExecContext(ctx, compactionTestSQL(scope, `UPDATE meta.ducklake_snapshot
SET snapshot_time=clock_timestamp()-interval '20 minutes'`)); err != nil {
				t.Fatal(err)
			}
			if _, err := db.ExecContext(ctx, `UPDATE pc_native_compaction SET sweep_after=$3
WHERE source_id=$1 AND project_id=$2`, scope.Key.SourceID, scope.Key.ProjectID, time.Now().Add(time.Hour).UnixMilli()); err != nil {
				t.Fatal(err)
			}

			// The real queue implementation owns its lease row in the hosted
			// control schema. Exercise the same transactional callback boundary
			// here against PostgreSQL, without opening the full control service.
			if _, err := db.ExecContext(ctx, `CREATE TABLE job_compaction_test(
id text PRIMARY KEY,attempt bigint NOT NULL,state text NOT NULL,input_ref text,manifest text);
INSERT INTO job_compaction_test VALUES('job',1,'running',NULL,NULL)`); err != nil {
				t.Fatal(err)
			}
			job := HostedCompactionJob{ID: "job", ProjectID: scope.Key.ProjectID, LeaseOwner: "owner", Attempt: 1}
			assert := func(ctx context.Context, tx *sql.Tx) error {
				var one int
				return tx.QueryRowContext(ctx, `SELECT 1 FROM job_compaction_test WHERE id=$1 AND attempt=$2
AND state='running' FOR UPDATE`, job.ID, job.Attempt).Scan(&one)
			}
			record := func(ctx context.Context, tx *sql.Tx, input string) error {
				_, err := tx.ExecContext(ctx, `UPDATE job_compaction_test SET input_ref=$1 WHERE id=$2`, input, job.ID)
				return err
			}
			fault := errors.New("job finish fault")
			finish := func(ctx context.Context, tx *sql.Tx, manifest string, more bool) error {
				if !more {
					return errors.New("committed compaction did not request a continuation")
				}
				_, err := tx.ExecContext(ctx, `UPDATE job_compaction_test SET state='done',manifest=$1 WHERE id=$2`, manifest, job.ID)
				if err == nil && mode == "finish-fault" {
					return fault
				}
				return err
			}
			pause.armed.Store(true)
			result := make(chan hostedCompactionOutcome, 1)
			done := make(chan struct{})
			go func() {
				defer close(done)
				stats, err := writer.CompactHostedJob(ctx, coordinator, job, assert, record, finish)
				result <- hostedCompactionOutcome{stats: stats, err: err}
			}()
			defer func() { pause.release(); <-done }()
			select {
			case <-pause.entered:
			case outcome := <-result:
				t.Fatalf("compaction returned before PUT: %+v", outcome)
			case <-time.After(20 * time.Second):
				t.Fatal("compaction did not reach PUT")
			}

			var input string
			var registered int
			if err := db.QueryRowContext(ctx, `SELECT input_ref,(SELECT count(*) FROM pc_native_direct_uploads
WHERE job_id=$1 AND job_attempt=$2 AND state='started' AND NOT retired)
FROM job_compaction_test WHERE id=$1`, job.ID, job.Attempt).Scan(&input, &registered); err != nil || registered != 1 {
				t.Fatalf("job input/ledger not durable before PUT: %s, %d, %v", input, registered, err)
			}
			var ref struct {
				Snapshot int64   `json:"snapshot"`
				FileIDs  []int64 `json:"file_ids"`
			}
			if err := json.Unmarshal([]byte(input), &ref); err != nil || ref.Snapshot <= 0 || len(ref.FileIDs) != 3 {
				t.Fatalf("job did not record exact selected files: %s, %v", input, err)
			}
			// The same project's fence must still be acquirable. A new
			// file does not invalidate the prepared inputs; a retirement does.
			switch mode {
			case "append":
				appendCompactionTestEvents(t, reader, coordinator, scope, checkpoint, 3, 1)
			case "retire":
				owner := acquireFenceSession(t, coordinator, scope.Key)
				if err := reader.AdvanceWriteFence(ctx, owner.Fence(scope.StreamID)); err != nil {
					t.Fatal(err)
				}
				deleteCompactionTestEvent(t, reader, owner, scope, "batch-0-first")
				if err := owner.Release(); err != nil {
					t.Fatal(err)
				}
			case "stolen-lease":
				if _, err := db.ExecContext(ctx, `UPDATE job_compaction_test SET attempt=2 WHERE id=$1`, job.ID); err != nil {
					t.Fatal(err)
				}
			case "finish-fault":
				owner := acquireFenceSession(t, coordinator, scope.Key)
				if err := owner.Release(); err != nil {
					t.Fatal(err)
				}
			}

			var retired bool
			owner := acquireFenceSession(t, coordinator, scope.Key)
			// A successor can clean up abandoned live uploads, but not
			// this active job's ledger, even while its PUT is paused.
			registry := writer.registry.(*postgresNativeRegistry)
			if _, err := registry.retireDirectUploads(ctx, scope, owner.Fence(scope.StreamID), time.Now(), time.Now()); err != nil {
				t.Fatal(err)
			}
			if err := owner.Release(); err != nil {
				t.Fatal(err)
			}
			if err := db.QueryRowContext(ctx, `SELECT retired FROM pc_native_direct_uploads WHERE job_id=$1`, job.ID).Scan(&retired); err != nil || retired {
				t.Fatalf("active job upload was retired: %v, %v", retired, err)
			}

			snapshot := compactionTestSnapshot(t, reader, scope)
			pause.release()
			outcome := <-result
			var state string
			var manifest sql.NullString
			if err := db.QueryRowContext(ctx, `SELECT state,manifest FROM job_compaction_test WHERE id=$1`, job.ID).Scan(&state, &manifest); err != nil {
				t.Fatal(err)
			}
			if err := db.QueryRowContext(ctx, `SELECT count(*) FROM pc_native_direct_uploads WHERE job_id=$1`, job.ID).Scan(&registered); err != nil {
				t.Fatal(err)
			}
			switch mode {
			case "append":
				assertCompactionTestSuccess(t, outcome, 3)
				if state != "done" || !manifest.Valid || manifest.String == "" || registered != 0 || compactionTestSnapshot(t, reader, scope) != snapshot+1 {
					t.Fatalf("catalog, ledger and queue disagreed after commit: %s, %d", state, registered)
				}
			default:
				want := ErrHostedCompactionConflict
				switch mode {
				case "finish-fault":
					want = fault
				case "stolen-lease":
					want = sql.ErrNoRows
				}
				if !errors.Is(outcome.err, want) || outcome.stats.Completed || state != "running" || manifest.Valid || registered != 1 ||
					compactionTestSnapshot(t, reader, scope) != snapshot {
					t.Fatalf("failed commit changed native state or queue: %+v %s %d", outcome, state, registered)
				}
			}
		})
	}
}

func pauseCompactionJobPUT(t *testing.T, fixture *duckLakeS3Fixture) *maintenanceS3Pause {
	t.Helper()
	target, err := url.Parse(fixture.storage.Endpoint)
	if err != nil {
		t.Fatal(err)
	}
	if target.Scheme != "http" {
		t.Skip("paused compaction requires the isolated HTTP S3 fixture")
	}
	proxy := httputil.NewSingleHostReverseProxy(target)
	pause := &maintenanceS3Pause{entered: make(chan struct{}), resume: make(chan struct{})}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut && strings.Contains(r.URL.Path, "-period-") && strings.HasSuffix(r.URL.Path, ".parquet") && pause.armed.CompareAndSwap(true, false) {
			close(pause.entered)
			select {
			case <-pause.resume:
			case <-r.Context().Done():
				return
			}
		}
		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	t.Cleanup(pause.release)
	fixture.storage.Endpoint = server.URL
	return pause
}

func TestHostedCompactionJobFallbackLabels(t *testing.T) {
	t.Parallel()
	var store DuckLakeStore
	for _, tc := range []struct {
		reason, want string
	}{
		{"native_inventory", "native_inventory"},
		{"runner_budget", "runner_budget"},
		{"claim_scope", "claim_scope"},
		{directFallbackParquet, directFallbackParquet},
		{"unexpected-sensitive-value", "native_requested"},
		{"", "native_requested"},
	} {
		job := HostedCompactionJob{reservation: &hostedCompactionClaimReply{Status: "native", NativeReason: tc.reason}}
		// An unavailable runtime still reports the selected route on retry.
		stats, err := store.CompactClaimedHostedJob(t.Context(), nil, job, nil, nil, nil)
		if !errors.Is(err, ErrHostedProjectNotReady) || stats.JobRoute != "native" || stats.JobFallbackStage != "claim" || stats.JobFallbackReason != tc.want {
			t.Fatalf("native claim labels: %+v %v, want %q", stats, err, tc.want)
		}
	}
	job := HostedCompactionJob{reservation: &hostedCompactionClaimReply{Status: "stale", NativeReason: "native_inventory"}}
	stats, err := store.CompactClaimedHostedJob(t.Context(), nil, job, nil, nil, nil)
	if err != nil || stats.JobRoute != "stale" || stats.JobFallbackReason != "" || stats.JobFallbackStage != "" {
		t.Fatalf("stale claim labels: %+v %v", stats, err)
	}
}
