package lake

import (
	"bytes"
	"context"
	"encoding/xml"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestHostedCleanupHorizonGuard(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC)
	policy := DuckLakeConfig{SnapshotRetention: 7 * 24 * time.Hour, CleanupGrace: 240 * time.Hour,
		RestoreWindow: 168 * time.Hour, RestoreMaxReaderTime: time.Hour, RestoreSafetyMargin: 24 * time.Hour}
	recent, old := now.Add(-time.Hour), now.Add(-30*24*time.Hour)
	for _, test := range []struct {
		name   string
		change func(*DuckLakeConfig)
		floor  time.Time
		file   time.Time
	}{
		{name: "grace limits deletion", floor: recent, file: now.Add(-240 * time.Hour)},
		{name: "older floor limits deletion", floor: old, file: old},
		{name: "grace below window, readers and margin", change: func(c *DuckLakeConfig) { c.CleanupGrace = 192 * time.Hour }, floor: recent},
		{name: "missing restore window", change: func(c *DuckLakeConfig) { c.RestoreWindow = 0 }, floor: recent},
		{name: "missing reader time", change: func(c *DuckLakeConfig) { c.RestoreMaxReaderTime = 0 }, floor: recent},
		{name: "missing safety margin", change: func(c *DuckLakeConfig) { c.RestoreSafetyMargin = 0 }, floor: recent},
		{name: "cleanup disabled", change: func(c *DuckLakeConfig) { c.DisableCleanup = true }, floor: recent},
		{name: "unverified floor"},
		{name: "future floor", floor: now.Add(time.Second)},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			config := policy
			if test.change != nil {
				test.change(&config)
			}
			snapshots, files, err := HostedCleanupHorizon(config, now, test.floor)
			if test.file.IsZero() {
				if !errors.Is(err, ErrHostedCleanupGuard) || !snapshots.IsZero() || !files.IsZero() {
					t.Fatalf("guard permitted cleanup: %v %v %v", snapshots, files, err)
				}
				return
			}
			if err != nil || !files.Equal(test.file) || !snapshots.Equal(now.Add(-config.SnapshotRetention)) {
				t.Fatalf("horizon snapshots=%v files=%v err=%v, want files %v", snapshots, files, err, test.file)
			}
		})
	}
}

func TestDuckLakeS3SharedPostgresHostedCleanupIdleAndRestart(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	fixture := nativeS3Fixture(t)
	writer, worker, config := openSharedNativeStores(t, sharedPostgresDSN(t), fixture)
	ctx := t.Context()
	check := func(action string, err error) {
		t.Helper()
		s3FixtureError(t, fixture, action, err)
	}
	coordinator := directLiveTestCoordinator(t, writer.SharedCatalog)
	active, err := writer.InitializeHostedProject(ctx, ProjectWriteKey{SourceID: config.SharedSourceID, ProjectID: "active"})
	check("initialize active catalog", err)
	idle, err := writer.InitializeHostedProject(ctx, ProjectWriteKey{SourceID: config.SharedSourceID, ProjectID: "idle"})
	check("initialize idle catalog", err)
	config.Hosted, config.DisableCleanup = true, false
	config.CleanupInterval, config.SnapshotRetention, config.CleanupGrace = time.Minute, time.Hour, 3*time.Second
	config.RestoreWindow, config.RestoreMaxReaderTime, config.RestoreSafetyMargin = time.Second, time.Second, time.Second
	worker.Config = config

	runBoth := func(at, floor time.Time) {
		t.Helper()
		seen := make(map[ProjectWriteKey]bool)
		run := func(ctx context.Context, session *ProjectWriteSession, now time.Time) (HostedCleanupStats, error) {
			seen[session.key] = true
			return worker.CleanupHostedProject(ctx, session, now, floor)
		}
		for range 2 {
			check("run scheduled history cleanup", worker.CleanupHostedDue(ctx, at, coordinator, run))
		}
		if !seen[active.Key] || !seen[idle.Key] {
			t.Fatalf("cleanup did not attempt both projects: %v", seen)
		}
	}
	checkSchedule := func(scope HostedProjectScope, at time.Time, expired, removed int64) {
		t.Helper()
		var state string
		var success, next, snapshots, files int64
		check("read history cleanup schedule", worker.SharedCatalog.QueryRowContext(ctx, `SELECT state,last_success,next_attempt,snapshots_expired,files_deleted
FROM pc_native_cleanup WHERE source_id=$1 AND project_id=$2`, scope.Key.SourceID, scope.Key.ProjectID).Scan(&state, &success, &next, &snapshots, &files))
		if state != "ok" || success != at.UnixMilli() || next != at.Add(config.CleanupInterval).UnixMilli() || snapshots != expired || files != removed {
			t.Fatalf("%s cleanup: state=%s success=%d next=%d expired=%d removed=%d", scope.Key.ProjectID, state, success, next, snapshots, files)
		}
	}
	at := time.Now().Add(time.Minute)
	blockHostedCleanupEngine(t, worker)
	runBoth(at, at)
	checkSchedule(active, at, 0, 0)
	checkSchedule(idle, at, 0, 0)
	for _, scope := range []HostedProjectScope{active, idle} {
		owner := acquireFenceSession(t, coordinator, scope.Key)
		stats, err := worker.MaintainHostedProject(ctx, owner)
		check("release idle compaction owner", owner.Release())
		check("check idle project for compaction", err)
		if !stats.Completed || stats.FilesProcessed != 0 || stats.More {
			t.Fatalf("%s idle compaction: %+v", scope.Key.ProjectID, stats)
		}
	}
	if len(worker.Projects) != 0 {
		t.Fatal("idle maintenance warmed a project engine")
	}

	owner := acquireFenceSession(t, coordinator, active.Key)
	check("advance upload fence", writer.AdvanceWriteFence(ctx, owner.Fence(active.StreamID)))
	base := writer.Remote.projectPath(active.Key.ProjectID) + "main/heads/ducklake-0195e082-c000-7000-8000-00000000000"
	intent := directUploadTestIntent(t, writer, active, owner, base+"1.parquet", base+"2.parquet")
	registry := writer.registry.(*postgresNativeRegistry)
	if counts := writeDirectUploadTestGroup(t, registry, registerDirectUploadGroupSQL, intent); counts[intent.AttemptID] != 2 {
		t.Fatalf("register fixture uploads: %v", counts)
	}
	fixture.put(t, intent.Keys[1], "orphaned PUT")
	intent.Pending, intent.Uploaded = intent.Keys[:1], intent.Keys[1:]
	if counts := writeDirectUploadTestGroup(t, registry, settleDirectUploadGroupSQL, intent); counts[intent.AttemptID] != 1 {
		t.Fatalf("settle fixture uploads: %v", counts)
	}
	check("release upload owner", owner.Release())
	_, err = writer.SharedCatalog.ExecContext(ctx, `WITH scope AS (
 INSERT INTO pc_native_direct_live_positions(source_id,project_id,stream_id,snapshot_id,retention_ns)
 VALUES($1,$2,$3,0,$4) RETURNING scope_id
)
INSERT INTO pc_native_direct_live_uuids(scope_id,uuid,admitted_at)
SELECT scope_id,uuid,admitted_at FROM scope, (VALUES ($5::bytea,$6::timestamptz),($7::bytea,$8::timestamptz)) AS arrivals(uuid,admitted_at)`,
		active.Key.SourceID, active.Key.ProjectID, active.StreamID, int64(30*time.Minute), []byte("expired"), at.Add(-time.Hour), []byte("kept"), at)
	check("seed expired and live UUIDs", err)

	at = at.Add(config.CleanupInterval)
	claim, err := worker.registry.(*postgresNativeRegistry).claimDue(ctx, hostedCleanupSchedule, at, at.Add(hostedCleanupClaimTTL))
	check("claim the active project before restart", err)
	if claim.ProjectID != active.Key.ProjectID {
		t.Fatalf("expected the abandoned claim for %s, got %s", active.Key.ProjectID, claim.ProjectID)
	}
	check("stop history worker", worker.Close())
	config.Directory = t.TempDir()
	worker, err = NewDuckLake(config)
	check("restart history worker", err)
	t.Cleanup(func() { check("close restarted history worker", worker.Close()) })
	coordinator, err = NewPostgresProjectCoordinator(worker.SharedCatalog, DefaultProjectCoordinatorConfig())
	check("restart history coordinator", err)
	restoreEngine := blockHostedCleanupEngine(t, worker)
	at = at.Add(hostedCleanupClaimTTL)
	runBoth(at, at)
	var intents, witnessed int
	var witness time.Time
	check("read reconciled upload intents", worker.SharedCatalog.QueryRowContext(ctx, `SELECT count(*),count(witnessed_at),min(witnessed_at)
FROM pc_native_direct_uploads WHERE attempt_id=$1 AND retired`, intent.AttemptID).Scan(&intents, &witnessed, &witness))
	if intents != 2 || witnessed != 2 {
		t.Fatalf("restarted worker did not witness both abandoned uploads: %d intents, %d witnessed", intents, witnessed)
	}
	var kept []byte
	check("read remaining UUID", worker.SharedCatalog.QueryRowContext(ctx, `SELECT string_agg(u.uuid,''::bytea ORDER BY u.uuid)
FROM pc_native_direct_live_uuids u JOIN pc_native_direct_live_positions p USING(scope_id)
WHERE p.source_id=$1 AND p.project_id=$2`, active.Key.SourceID, active.Key.ProjectID).Scan(&kept))
	if string(kept) != "kept" {
		t.Fatalf("UUID grace left %q, want only the live UUID", kept)
	}
	at = at.Add(config.CleanupInterval)
	runBoth(at, witness)
	checkSchedule(active, at, 0, 0)
	if objects := fixture.keys(t, intent.Keys[1]); !slices.Equal(objects, intent.Uploaded) {
		t.Fatalf("recovery floor lost the orphaned object: %v", objects)
	}
	at = at.Add(config.CleanupInterval)
	runBoth(at, at)
	checkSchedule(active, at, 0, 1)
	checkSchedule(idle, at, 0, 0)
	check("count remaining upload intents", worker.SharedCatalog.QueryRowContext(ctx, `SELECT count(*) FROM pc_native_direct_uploads WHERE attempt_id=$1`, intent.AttemptID).Scan(&intents))
	if objects := fixture.keys(t, intent.Keys[1]); intents != 0 || len(objects) != 0 {
		t.Fatalf("cleanup left %d intents and orphan objects %v", intents, objects)
	}
	if len(worker.Projects) != 0 {
		t.Fatal("upload and UUID cleanup warmed a project engine")
	}

	restoreEngine()
	current := make(map[string]int64)
	for _, scope := range []HostedProjectScope{active, idle} {
		var latest int64
		check("read current snapshot before aging", worker.SharedCatalog.QueryRowContext(ctx, `SELECT max(snapshot_id) FROM `+SharedNativeSchema(scope.CatalogID)+`.ducklake_snapshot`).Scan(&latest))
		current[scope.CatalogID] = latest
	}
	at = at.Add(2 * config.SnapshotRetention)
	runBoth(at, at)
	for _, scope := range []HostedProjectScope{active, idle} {
		var expired int64
		check("read expired snapshot count", worker.SharedCatalog.QueryRowContext(ctx, `SELECT snapshots_expired FROM pc_native_cleanup WHERE source_id=$1 AND project_id=$2`, scope.Key.SourceID, scope.Key.ProjectID).Scan(&expired))
		if expired == 0 {
			t.Fatalf("%s skipped snapshots that aged after idle cleanup", scope.Key.ProjectID)
		}
		var kept bool
		check("read retained current snapshot", worker.SharedCatalog.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM `+SharedNativeSchema(scope.CatalogID)+`.ducklake_snapshot WHERE snapshot_id=$1)`, current[scope.CatalogID]).Scan(&kept))
		if !kept {
			t.Fatalf("%s expired the snapshot current at the start of the pass", scope.Key.ProjectID)
		}
	}
}

func blockHostedCleanupEngine(t *testing.T, store *DuckLakeStore) func() {
	t.Helper()
	// An engine open must create its scratch directory. A regular file where
	// the worker expects its directory makes accidental opens observable.
	root, blocked := store.Root, filepath.Join(t.TempDir(), "not-a-directory")
	if err := os.WriteFile(blocked, nil, 0600); err != nil {
		t.Fatal(err)
	}
	store.Root = blocked
	return func() { store.Root = root }
}

func TestDuckLakeS3SharedPostgresHostedCleanupRewritesLiveDeletes(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	ctx, writer, worker, config := sharedNativeStores(t)
	key := ProjectWriteKey{SourceID: config.SharedSourceID, ProjectID: "delete-rewrite"}
	scope, err := writer.InitializeHostedProject(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	_, coordinator := nativeFenceControl(t)
	owner := acquireFenceSession(t, coordinator, key)
	fence := owner.Fence(scope.StreamID)
	if err := writer.AdvanceWriteFence(ctx, fence); err != nil {
		t.Fatal(err)
	}
	p, release, err := writer.leaseHostedProjectExisting(ctx, key.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	write := func(statement string) {
		t.Helper()
		tx, err := p.DB.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if err := stageFenceWitness(ctx, tx, p, fence); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.ExecContext(ctx, statement); err != nil {
			t.Fatal(err)
		}
		if err := commitHostedDuckDB(tx); err != nil {
			t.Fatal(err)
		}
	}
	write(`INSERT INTO lake.heads VALUES ('deleted',1,0,true,'2026-11-17T00:00:00Z'),('kept',2,0,true,'2026-11-17T00:00:00Z')`)
	write(`DELETE FROM lake.heads WHERE uuid='deleted'`)
	if err := owner.Release(); err != nil {
		t.Fatal(err)
	}
	activeDeletes := func() (n int) {
		t.Helper()
		if err := worker.SharedCatalog.QueryRowContext(ctx, `SELECT count(*) FROM `+SharedNativeSchema(scope.CatalogID)+`.ducklake_delete_file WHERE end_snapshot IS NULL`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if n := activeDeletes(); n != 1 {
		t.Fatalf("expected a delete file before the pass, found %d", n)
	}
	worker.Config.Hosted, worker.Config.DisableCleanup = true, false
	worker.Config.CleanupInterval, worker.Config.SnapshotRetention, worker.Config.CleanupGrace = time.Minute, time.Hour, 3*time.Second
	worker.Config.RestoreWindow, worker.Config.RestoreMaxReaderTime, worker.Config.RestoreSafetyMargin = time.Second, time.Second, time.Second
	at := time.Now()
	run := func(ctx context.Context, session *ProjectWriteSession, now time.Time) (HostedCleanupStats, error) {
		stats, err := worker.CleanupHostedProject(ctx, session, now, at)
		if stats.SnapshotsExpired != 0 || stats.FilesDeleted != 0 {
			t.Fatalf("expected only a current file rewrite, got %+v", stats)
		}
		return stats, err
	}
	if err := worker.CleanupHostedDue(ctx, at, coordinator, run); err != nil {
		t.Fatal(err)
	}
	if n := activeDeletes(); n != 0 {
		t.Fatalf("history cleanup left %d active delete files", n)
	}
	if kept, deleted := fenceWitnessCount(t, p, "kept"), fenceWitnessCount(t, p, "deleted"); kept != 1 || deleted != 0 {
		t.Fatalf("rewrite changed the current logical rows: kept=%d deleted=%d", kept, deleted)
	}
}

func TestDuckLakeS3SharedPostgresHostedCleanupBatches(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	dsn, fixture := sharedPostgresDSN(t), nativeS3Fixture(t)
	upstream, err := url.Parse(fixture.storage.Endpoint)
	if err != nil {
		t.Fatal(err)
	}
	forward := httputil.NewSingleHostReverseProxy(upstream)
	forward.Transport = fixture.client.Options().HTTPClient.(*http.Client).Transport
	var observe atomic.Bool
	var failLast atomic.Bool
	var singleDeletes atomic.Int64
	batches := make(chan []string, 8)
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !observe.Load() {
			forward.ServeHTTP(w, r)
			return
		}
		if r.Method == http.MethodDelete && strings.HasSuffix(r.URL.Path, ".parquet") && !r.URL.Query().Has("uploadId") {
			singleDeletes.Add(1)
		}
		if r.Method == http.MethodPost && r.URL.Query().Has("delete") {
			body, err := io.ReadAll(r.Body)
			var request struct {
				Keys []string `xml:"Object>Key"`
			}
			if err != nil || xml.Unmarshal(body, &request) != nil {
				http.Error(w, "invalid DeleteObjects request", http.StatusBadRequest)
				return
			}
			select {
			case batches <- request.Keys:
			default:
				http.Error(w, "unexpected DeleteObjects requests", http.StatusBadRequest)
				return
			}
			if len(request.Keys) == 1 && failLast.CompareAndSwap(true, false) {
				w.Header().Set("Content-Type", "application/xml")
				io.WriteString(w, `<DeleteResult><Error><Key>`)
				xml.EscapeText(w, []byte(request.Keys[0]))
				io.WriteString(w, `</Key><Code>AccessDenied</Code></Error></DeleteResult>`)
				return
			}
			r.Body = io.NopCloser(bytes.NewReader(body))
		}
		forward.ServeHTTP(w, r)
	}))
	t.Cleanup(proxy.Close)
	proxied := fixture
	proxied.storage.Endpoint, proxied.storage.CACertFile = proxy.URL, ""
	store, _, config := openSharedNativeStores(t, dsn, proxied)
	ctx := t.Context()
	key := ProjectWriteKey{SourceID: config.SharedSourceID, ProjectID: "cleanup-batches"}
	scope, err := store.InitializeHostedProject(ctx, key)
	s3FixtureError(t, fixture, "initialize hosted project", err)
	coordinator := directLiveTestCoordinator(t, store.SharedCatalog)
	session := acquireFenceSession(t, coordinator, key)
	defer session.Release()
	fence := session.Fence(scope.StreamID)
	s3FixtureError(t, fixture, "advance cleanup fixture fence", store.AdvanceWriteFence(ctx, fence))
	for _, marker := range []string{"one", "two", "three"} {
		s3FixtureError(t, fixture, "write compactable file", fenceWitnessTx(ctx, store.Projects[key.ProjectID], fence, marker, nil, nil, nil))
	}
	prefix := store.Remote.ProjectPrefix(key.ProjectID)
	headsPrefix := prefix + "main/heads/"
	inputs := fixture.keys(t, headsPrefix)
	neighbor := store.Remote.ProjectPrefix("neighbor") + "kept.parquet"
	fixture.put(t, neighbor, "neighbor")
	started := time.Now()
	now := started.Add(time.Hour)
	prepareDirectLiveTestCleanup(t, store, key)
	store.Config.SnapshotRetention = 2 * time.Hour
	err = store.runHostedMaintenance(ctx, session, func(ctx context.Context, fence ProjectWriteFence, _ HostedProjectScope, open func() (*ProjectLake, error)) error {
		p, err := open()
		if err != nil {
			return err
		}
		var stats DuckLakeMaintenanceStats
		if err := p.hostedMaintenanceStatement(ctx, session, fence, "CALL ducklake_merge_adjacent_files('lake',max_compacted_files=>1)", false, &stats); err != nil {
			return err
		}
		return p.hostedMaintenanceStatement(ctx, session, fence, "CALL ducklake_expire_snapshots('lake',older_than=>TIMESTAMPTZ "+LakeLiteral(now.UTC().Format(time.RFC3339Nano))+")", true, &stats)
	})
	s3FixtureError(t, fixture, "compact files and expire old snapshots", err)
	schedule := SharedNativeSchema(scope.CatalogID) + ".ducklake_files_scheduled_for_deletion"
	countScheduled := func() (count int) {
		t.Helper()
		s3FixtureError(t, fixture, "count scheduled files", store.SharedCatalog.QueryRowContext(ctx, `SELECT count(*) FROM `+schedule).Scan(&count))
		return count
	}
	old := countScheduled()
	if len(inputs) < 2 || old < len(inputs) {
		t.Fatalf("expected compaction inputs on the deletion schedule, got %d from %v", old, inputs)
	}
	// Merge and expiry can schedule files in separate transactions. Put them
	// in one group, then add absent keys to exercise the S3 request limit.
	_, err = store.SharedCatalog.ExecContext(ctx, `UPDATE `+schedule+` SET schedule_start=(SELECT max(schedule_start) FROM `+schedule+`)`)
	s3FixtureError(t, fixture, "combine fixture schedule groups", err)
	const total = 1001
	_, err = store.SharedCatalog.ExecContext(ctx, `WITH batch AS (SELECT max(data_file_id) AS last_id, min(schedule_start) AS started FROM `+schedule+`)
INSERT INTO `+schedule+` (data_file_id,path,path_is_relative,schedule_start)
SELECT last_id+i, 'absent-' || i || '.parquet', true, started FROM batch, generate_series(1,$1::bigint) i`, total-old)
	s3FixtureError(t, fixture, "seed oversized schedule group", err)
	observe.Store(true)
	restoreEngine := blockHostedCleanupEngine(t, store)
	stats, err := store.CleanupHostedProject(ctx, session, now, now)
	if err != nil || stats.FilesDeleted != 0 {
		t.Fatalf("witness pass deleted files: %+v, %v", stats, err)
	}
	stats, err = store.CleanupHostedProject(ctx, session, now, started)
	if !errors.Is(err, ErrHostedCleanupGuard) || stats.FilesDeleted != 0 || len(batches) != 0 || singleDeletes.Load() != 0 {
		t.Fatalf("restore guard: got %d bulk and %d single deletes, stats %+v, error %v", len(batches), singleDeletes.Load(), stats, err)
	}
	restoreEngine()
	checkRequests := func() {
		t.Helper()
		if len(batches) != 2 || singleDeletes.Load() != 0 {
			t.Fatalf("got %d bulk and %d single deletes, want two bulk deletes", len(batches), singleDeletes.Load())
		}
		first, second := <-batches, <-batches
		if len(first) != 1000 || len(second) != 1 {
			t.Fatalf("DeleteObjects batch sizes = %d, %d", len(first), len(second))
		}
		keys := append(first, second...)
		for _, key := range keys {
			if !strings.HasPrefix(key, prefix) {
				t.Fatalf("DeleteObjects escaped the compacted project's prefix: %q", key)
			}
		}
		for _, input := range inputs {
			if !slices.Contains(keys, input) {
				t.Fatalf("DeleteObjects omitted compaction input %q", input)
			}
		}
	}
	failLast.Store(true)
	stats, err = store.CleanupHostedProject(ctx, session, now, now)
	if scheduled := countScheduled(); err == nil || !strings.Contains(err.Error(), "AccessDenied") || stats.FilesDeleted != 0 || scheduled != total {
		t.Fatalf("after per-object failure, got %d scheduled files, stats %+v, error %v", scheduled, stats, err)
	}
	checkRequests()
	stats, err = store.CleanupHostedProject(ctx, session, now, now)
	if err != nil || stats.FilesDeleted != total || countScheduled() != 0 {
		t.Fatalf("cleanup retry did not drain the schedule: %+v, %v", stats, err)
	}
	checkRequests()
	if remaining := fixture.keys(t, headsPrefix); len(remaining) != 1 || slices.Contains(inputs, remaining[0]) {
		t.Fatalf("expected only the compacted output, got %v", remaining)
	}
	if keys := fixture.keys(t, neighbor); !slices.Equal(keys, []string{neighbor}) {
		t.Fatalf("cleanup removed a neighboring object: %v", keys)
	}
}
