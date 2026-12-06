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

	"github.com/google/uuid"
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
				if outcome.stats.RowsCompacted != 6 {
					t.Fatalf("successful callback counted %d compacted rows", outcome.stats.RowsCompacted)
				}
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
				if !errors.Is(outcome.err, want) || outcome.stats.Completed || outcome.stats.RowsCompacted != 0 || state != "running" || manifest.Valid || registered != 1 ||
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
		job := HostedCompactionJob{reservation: &hostedCompactionClaimReply{Status: "native", NativeReason: tc.reason}, InputRef: `{"table":"heads","tier":1}`}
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

func TestHostedClosedCompactionJobDeadline(t *testing.T) {
	t.Parallel()
	for _, ref := range []hostedCompactionInputRef{{Table: "current_events", Tier: 2}, {Table: "current_events", Tier: 3}, {Table: "current_events", Tier: 4}} {
		if got := hostedCompactionJobBudget(ref); got != directClosedCompactionTimeout || got <= directClosedPrepareBudget+directClosedUploadBudget {
			t.Fatalf("closed attempt budget=%s", got)
		}
	}
	for _, ref := range []hostedCompactionInputRef{{Table: "current_events", Tier: 1}, {Table: "heads", Tier: 2}} {
		if got := hostedCompactionJobBudget(ref); got != hostedCompactionJobTimeout {
			t.Fatalf("small attempt budget=%s", got)
		}
	}
}

func TestSharedPostgresClosedJobUploadReservation(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store, registry := directUploadTestStore(t)
	scope, _ := directUploadTestProject(t, store, registry, "closed-job")
	db := registry.db
	store.SharedCatalog, store.Config.SharedSourceID = db, registry.source
	attempt := uuid.Must(uuid.NewV7()).String()
	prefix := store.Remote.ProjectPrefix(scope.Key.ProjectID) + "main/current_events/year=2026/month=1/ducklake-" + attempt + "-"
	job := HostedCompactionJob{ID: "closed", ProjectID: scope.Key.ProjectID, Attempt: 1, UploadAttempt: attempt,
		reservation: &hostedCompactionClaimReply{ObjectPrefix: prefix, Catalog: scope.CatalogID, Stream: scope.StreamID}}
	if _, err := db.ExecContext(ctx, `INSERT INTO pc_native_direct_uploads
(source_id,project_id,catalog_id,stream_id,fence_epoch,fence_nonce,attempt_id,object_key,state,retired,job_id,job_attempt,object_prefix,next_check_at)
VALUES($1,$2,$3,$4,1,$5,$6,$7,'started',false,$5,1,true,clock_timestamp()+interval '3 minutes')`,
		scope.Key.SourceID, scope.Key.ProjectID, scope.CatalogID, scope.StreamID, job.ID, attempt, prefix); err != nil {
		t.Fatal(err)
	}
	var current bool = true
	assert := func(ctx context.Context, tx *sql.Tx) error {
		if !current {
			return ErrHostedCompactionLeaseLost
		}
		return nil
	}
	read := func() time.Time {
		t.Helper()
		var next time.Time
		if err := db.QueryRowContext(ctx, `SELECT next_check_at FROM pc_native_direct_uploads WHERE attempt_id=$1`, attempt).Scan(&next); err != nil {
			t.Fatal(err)
		}
		return next
	}
	initial := read()
	if err := store.extendClosedJobUploadReservation(ctx, job, assert); err != nil {
		t.Fatal(err)
	}
	extended := read()
	if !extended.After(initial) || time.Until(extended) < directClosedCompactionTimeout {
		t.Fatalf("prefix expired before job deadline: %v (initial %v)", extended, initial)
	}
	current = false
	if err := store.extendClosedJobUploadReservation(ctx, job, assert); !errors.Is(err, ErrHostedCompactionLeaseLost) || !read().Equal(extended) {
		t.Fatalf("lost lease extended reservation: %v", err)
	}
	current = true
	if _, err := db.ExecContext(ctx, `UPDATE pc_native_direct_uploads SET retired=true WHERE attempt_id=$1`, attempt); err != nil {
		t.Fatal(err)
	}
	if err := store.extendClosedJobUploadReservation(ctx, job, assert); !errors.Is(err, ErrProjectWriteFenceStale) || !read().Equal(extended) {
		t.Fatalf("retired reservation revived: %v", err)
	}
}

func TestDuckLakeS3SharedPostgresCompactionJobDefersSingleton(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx, writer, reader, config := sharedNativeStores(t)
	db := writer.SharedCatalog
	coordinator := directLiveTestCoordinator(t, db)
	scope := newCompactionTestProject(t, reader, config.SharedSourceID, "deferred-job")
	appendCompactionTestEvents(t, writer, coordinator, scope, NativeEffectCheckpoint{}, 0, 1)

	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	sweep := time.Now().Add(2 * time.Hour).Truncate(time.Millisecond)
	exec(`UPDATE pc_native_compaction SET sweep_after=$1,native_pending=false WHERE source_id=$2 AND project_id=$3`,
		sweep.UnixMilli(), scope.Key.SourceID, scope.Key.ProjectID)
	exec(`CREATE TABLE job_defer_test(id text PRIMARY KEY,attempt bigint NOT NULL, state text NOT NULL,
	   expires_at timestamptz NOT NULL, manifest text);
	   INSERT INTO job_defer_test VALUES ('defer',1,'running',clock_timestamp()+interval '5 minutes',NULL)`)
	job := HostedCompactionJob{ID: "defer", ProjectID: scope.Key.ProjectID, Attempt: 1, LeaseOwner: "owner",
		ActivityID: "activity", UploadAttempt: uuid.Must(uuid.NewV7()).String()}
	assert := func(ctx context.Context, tx *sql.Tx) error {
		var one int
		return tx.QueryRowContext(ctx, `SELECT 1 FROM job_defer_test WHERE id=$1 AND attempt=$2 AND state='running'
 AND expires_at>clock_timestamp() FOR UPDATE`, job.ID, job.Attempt).Scan(&one)
	}
	finish := func(ctx context.Context, tx *sql.Tx, manifest string, more bool) error {
		if more {
			return errors.New("deferred singleton requested immediate continuation")
		}
		if err := assert(ctx, tx); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, `UPDATE job_defer_test SET state='done',manifest=$2 WHERE id=$1`, job.ID, manifest)
		return err
	}
	claim, err := writer.claimHostedCompactionJob(ctx, config.SharedSourceID, job, assert)
	if err != nil {
		t.Fatal(err)
	}
	// Recreate the exact single-claim projections. Inject a deterministic
	// staging budget error in the returned record count, without constructing
	// a multi-million-row object on the shared fixture.
	query := func(q string, dest any, args ...any) {
		t.Helper()
		var raw []byte
		if err := db.QueryRowContext(ctx, compactionTestSQL(scope, q), args...).Scan(&raw); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(raw, dest); err != nil {
			t.Fatal(err)
		}
	}
	var tableID, fileID, size int64
	err = db.QueryRowContext(ctx, compactionTestSQL(scope, `
SELECT d.table_id,d.data_file_id,d.file_size_bytes FROM meta.ducklake_data_file d
JOIN meta.ducklake_table t USING(table_id) WHERE t.table_name='current_events' AND d.end_snapshot IS NULL`)).Scan(&tableID, &fileID, &size)
	if err != nil {
		t.Fatal(err)
	}
	snapshot := compactionTestSnapshot(t, reader, scope)
	prefix := writer.Remote.ProjectPrefix(scope.Key.ProjectID) + "main/current_events/year=2026/month=1/ducklake-" + job.UploadAttempt + "-"
	reply := &hostedCompactionClaimReply{Catalog: scope.CatalogID, Stream: scope.StreamID, Sweep: sweep.UnixMilli(),
		Status: "direct", ObjectPrefix: prefix}
	query(hostedCompactionProjection(directCompactionCatalogOptionsSQL, 5, false), &reply.Options)
	query(hostedCompactionProjection(directCatalogLayoutSQL("$1", ""), 8, false), &reply.Layout, SharedNativeSchema(scope.CatalogID))
	query(hostedCompactionProjection(directCompactionInputsSQL, 18, true), &reply.Inputs, snapshot, tableID, []int64{fileID})
	if len(reply.Inputs) != 1 {
		t.Fatalf("fixture claim has %d inputs", len(reply.Inputs))
	}
	reply.Inputs[0][3], _ = json.Marshal(directClosedCompactionMaxRows + 1)
	ref := hostedCompactionInputRef{Table: "current_events", Tier: 4, FileIDs: []int64{fileID}, Bytes: size}
	encoded, err := json.Marshal(ref)
	if err != nil {
		t.Fatal(err)
	}
	job.InputRef, job.reservation = string(encoded), reply
	exec(`INSERT INTO pc_native_direct_uploads
(source_id,project_id,catalog_id,stream_id,fence_epoch,fence_nonce,attempt_id,object_key,state,job_id,job_attempt,object_prefix,next_check_at)
VALUES($1,$2,$3,$4,1,$5,$6,$7,'started',$5,1,true,clock_timestamp()+interval '3 minutes')`,
		scope.Key.SourceID, scope.Key.ProjectID, scope.CatalogID, scope.StreamID, job.ID, job.UploadAttempt, prefix)

	// The old lease must not settle an exact singleton. It leaves the
	// schedule claim running and the catalog head unchanged.
	exec("UPDATE job_defer_test SET attempt=2 WHERE id=$1", job.ID)
	unit := hostedCompactionUnit{table: ref.Table, tier: ref.Tier, fileIDs: ref.FileIDs}
	if stats, err := writer.deferClosedCompactionJob(ctx, job, claim, unit, "input_budget", assert, finish); !errors.Is(err, sql.ErrNoRows) || stats.Completed {
		t.Fatalf("stolen lease completed a deferral: %+v %v", stats, err)
	}
	var state string
	if err := db.QueryRowContext(ctx, "SELECT state FROM pc_native_compaction WHERE project_id=$1", job.ProjectID).Scan(&state); err != nil || state != "running" {
		t.Fatalf("stolen lease changed schedule state to %s: %v", state, err)
	}
	exec("UPDATE job_defer_test SET attempt=1 WHERE id=$1", job.ID)

	// Exercise the actual claimed-job prepare/terminal path, not just the
	// completion helper. There is no PUT, native fallback or catalog commit.
	stats, err := writer.CompactClaimedHostedJob(ctx, coordinator, job, assert, nil, finish)
	if err != nil || !stats.Completed || stats.CompletedByJobCommit || stats.More || stats.RowsCompacted != 0 ||
		stats.FilesProcessed != 0 || stats.FilesCreated != 0 || stats.JobRoute != "deferred" ||
		stats.JobTiming.Upload != 0 || stats.JobTiming.Native != 0 || !job.NeedsActivityAcknowledgement(stats) {
		t.Fatalf("singleton deferral failed: %+v %v", stats, err)
	}
	var manifest string
	if err := db.QueryRowContext(ctx, "SELECT state,manifest FROM job_defer_test WHERE id=$1", job.ID).Scan(&state, &manifest); err != nil || state != "done" {
		t.Fatalf("deferred queue state=%s, manifest=%s: %v", state, manifest, err)
	}
	var result struct {
		Deferred bool    `json:"deferred"`
		Reason   string  `json:"reason"`
		Files    []int64 `json:"input_file_ids"`
	}
	if err := json.Unmarshal([]byte(manifest), &result); err != nil || !result.Deferred || result.Reason != "input_budget" ||
		len(result.Files) != 1 || result.Files[0] != fileID {
		t.Fatalf("wrong exact deferred input: %q %v", manifest, err)
	}
	var next int64
	var native bool
	if err := db.QueryRowContext(ctx, `SELECT state,next_attempt,native_pending FROM pc_native_compaction WHERE project_id=$1`, job.ProjectID).Scan(&state, &next, &native); err != nil ||
		state != "ok" || next != sweep.UnixMilli() || native {
		t.Fatalf("deferred unit queued immediate retry or fallback: state=%s next=%d native=%v err=%v", state, next, native, err)
	}
	var ledger int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM pc_native_direct_uploads WHERE job_id=$1 AND object_prefix AND NOT retired`, job.ID).Scan(&ledger); err != nil || ledger != 1 {
		t.Fatalf("deferred prefix removed prematurely: %d %v", ledger, err)
	}
	if after := compactionTestSnapshot(t, reader, scope); after != snapshot {
		t.Fatalf("deferred singleton changed catalog head: %d != %d", after, snapshot)
	}
	if rows := compactionTestQuery(t, reader, scope, "SELECT count(*)::VARCHAR FROM lake.current_events"); len(rows) != 1 || rows[0] != "2" {
		t.Fatalf("deferred singleton changed visible rows: %v", rows)
	}

	// Simulate a low-memory claim without a fitting closed prefix. The
	// claim did not register a new prefix or perform object I/O. Treat its
	// runner-budget result as a deferred unit, not a native conversion.
	job.Attempt = 2
	exec("UPDATE job_defer_test SET attempt=2,state='running',manifest=NULL WHERE id=$1", job.ID)
	if _, err := writer.claimHostedCompactionJob(ctx, config.SharedSourceID, job, assert); err != nil {
		t.Fatal(err)
	}
	reply.Status, reply.NativeReason, reply.ObjectPrefix = "native", "runner_budget", ""
	stats, err = writer.CompactClaimedHostedJob(ctx, coordinator, job, assert, nil, finish)
	if err != nil || !stats.Completed || stats.RowsCompacted != 0 || stats.JobRoute != "deferred" || stats.JobTiming.Native != 0 || !job.NeedsActivityAcknowledgement(stats) {
		t.Fatalf("low-memory claim attempted native fallback: %+v %v", stats, err)
	}
	if err := db.QueryRowContext(ctx, "SELECT state,manifest FROM job_defer_test WHERE id=$1", job.ID).Scan(&state, &manifest); err != nil ||
		state != "done" || !strings.Contains(manifest, `"reason":"runner_budget"`) {
		t.Fatalf("low-memory claim did not complete with explicit deferral: %s %s %v", state, manifest, err)
	}
	if err := db.QueryRowContext(ctx, "SELECT next_attempt FROM pc_native_compaction WHERE project_id=$1", job.ProjectID).Scan(&next); err != nil || next != sweep.UnixMilli() {
		t.Fatalf("low-memory claim requeued immediately: %d %v", next, err)
	}
	if after := compactionTestSnapshot(t, reader, scope); after != snapshot {
		t.Fatalf("low-memory claim changed catalog head: %d != %d", after, snapshot)
	}
}
