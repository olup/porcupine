package lake

import (
	"context"
	"database/sql"
	"errors"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/olup/porcupine/internal/event"
)

func directUploadTestStore(t *testing.T) (*DuckLakeStore, *postgresNativeRegistry) {
	t.Helper()
	ctx := t.Context()
	db, _ := registryTestDB(t)
	if err := migrateNativeRegistry(ctx, db); err != nil {
		t.Fatal(err)
	}
	source := event.NewID()
	if _, err := db.ExecContext(ctx, `INSERT INTO pc_native_sources(source_id,fingerprint) VALUES($1,'binding')`, source); err != nil {
		t.Fatal(err)
	}
	registry := &postgresNativeRegistry{db: db, source: source}
	store := &DuckLakeStore{registry: registry, Remote: &DuckLakeObjectStore{
		sourceID: source, Namespace: "test/" + source + "/", Config: DuckLakeS3Config{Bucket: "fixture"},
	}}
	return store, registry
}

func directUploadTestProject(t *testing.T, store *DuckLakeStore, registry *postgresNativeRegistry, project string) (HostedProjectScope, string) {
	t.Helper()
	ctx := t.Context()
	p, err := registry.ensure(ctx, project)
	if err != nil {
		t.Fatal(err)
	}
	if err := registry.markReady(ctx, project); err != nil {
		t.Fatal(err)
	}
	key := ProjectWriteKey{SourceID: registry.source, ProjectID: project}
	scope := HostedProjectScope{Key: key, CatalogID: p.CatalogID, StreamID: event.NewID()}
	return scope, store.Remote.projectPath(project) + "main/heads/ducklake-0195e082-c000-7000-8000-000000000001.parquet"
}

func directUploadTestIntent(t *testing.T, store *DuckLakeStore, scope HostedProjectScope, session *ProjectWriteSession, uris ...string) directUploadIntent {
	t.Helper()
	intent, err := store.directUploadIntent(scope, session.Fence(scope.StreamID), session, uris)
	if err != nil {
		t.Fatal(err)
	}
	return intent
}

func writeDirectUploadTestGroup(t *testing.T, registry *postgresNativeRegistry, query string, intents ...directUploadIntent) map[string]int {
	t.Helper()
	counts, err := registry.writeDirectUploadGroup(t.Context(), query, intents)
	if err != nil {
		t.Fatal(err)
	}
	return counts
}

func TestSharedNativeDirectUploadIntents(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store, registry := directUploadTestStore(t)
	db := registry.db
	a, aURI := directUploadTestProject(t, store, registry, "a")
	b, bURI := directUploadTestProject(t, store, registry, "neighbor")
	group := acquireDirectLiveTestGroup(t, directLiveTestCoordinator(t, db), a.Key, b.Key)
	first, second := group.Session(a.Key), group.Session(b.Key)
	fence := first.Fence(a.StreamID)
	if _, err := store.directUploadIntent(a, fence, first, []string{bURI}); err == nil {
		t.Fatal("neighbor key could be registered")
	}
	aAttempt := directUploadTestIntent(t, store, a, first, aURI)
	bAttempt := directUploadTestIntent(t, store, b, second, bURI)
	if counts := writeDirectUploadTestGroup(t, registry, registerDirectUploadGroupSQL, bAttempt, aAttempt); counts[aAttempt.AttemptID] != 1 || counts[bAttempt.AttemptID] != 1 {
		t.Fatalf("group registration = %v", counts)
	}
	aAttempt.Uploaded = aAttempt.Keys
	if counts := writeDirectUploadTestGroup(t, registry, settleDirectUploadGroupSQL, aAttempt); counts[aAttempt.AttemptID] != 1 {
		t.Fatalf("group settlement = %v", counts)
	}
	finish := func(commit bool) {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		prepared := directPreparedLive{
			member: DirectLiveMember{Batch: LiveCommitBatch{Scope: a}}, fence: fence, attemptID: aAttempt.AttemptID,
			window: defaultDirectLiveDedupWindow, now: time.Now(),
		}
		if _, err := store.writeDirectLiveIndex(ctx, tx, &prepared, 1, 1); err != nil {
			t.Fatal("persisted upload no longer available to final transaction", err)
		}
		if commit {
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
		}
	}
	finish(false)
	finish(true)
	// A retained reference takes precedence over an intent, even for an ended
	// data file, positional delete, or file already queued for native cleanup.
	schema := SharedNativeSchema(a.CatalogID)
	ddl := strings.ReplaceAll(`CREATE SCHEMA meta;
CREATE TABLE meta.ducklake_data_file(path text,end_snapshot bigint);
CREATE TABLE meta.ducklake_delete_file(path text);
CREATE TABLE meta.ducklake_files_scheduled_for_deletion(path text);
INSERT INTO meta.ducklake_data_file VALUES('year=2026/month=9/ducklake-0195e082-c000-7000-8000-000000000001.parquet',17);
INSERT INTO meta.ducklake_delete_file VALUES('ducklake-0195e082-c000-7000-8000-000000000002-delete.parquet');
INSERT INTO meta.ducklake_files_scheduled_for_deletion VALUES('s3://bucket/project/ducklake-0195e082-c000-7000-8000-000000000003.parquet');`, "meta", schema)
	if _, err := db.ExecContext(ctx, ddl); err != nil {
		t.Fatal(err)
	}
	names := []string{path.Base(aURI), "ducklake-0195e082-c000-7000-8000-000000000002-delete.parquet", "ducklake-0195e082-c000-7000-8000-000000000003.parquet"}
	if refs, err := registry.directUploadReferences(ctx, a, names); err != nil || len(refs) != 3 {
		t.Fatal("reference check missed catalog file", refs, err)
	}
	aAttempt = directUploadTestIntent(t, store, a, first, aURI)
	if counts := writeDirectUploadTestGroup(t, registry, registerDirectUploadGroupSQL, aAttempt); counts[aAttempt.AttemptID] != 1 {
		t.Fatalf("register orphan = %v", counts)
	}
	successor := fence
	successor.Epoch++
	successor.AcquisitionID = event.NewID()
	now := time.Now().UTC().Add(time.Hour)
	if removed, more, err := store.reconcileDirectUploads(ctx, a, successor, now, now); err != nil || more || removed != 0 {
		t.Fatal("cleanup failed its retained-reference check", removed, more, err)
	}
	var witness sql.NullTime
	if err := db.QueryRowContext(ctx, `SELECT witnessed_at FROM pc_native_direct_uploads WHERE attempt_id=$1`, aAttempt.AttemptID).Scan(&witness); err != nil || witness.Valid {
		t.Fatal("cleanup witnessed a referenced key as eligible for deletion", witness, err)
	}
	if _, err := store.directUploadIntent(b, fence, first, []string{bURI}); !errors.Is(err, ErrProjectWriteFenceStale) {
		t.Fatal("cross-project fence did not refuse", err)
	}
	wrong := bAttempt
	wrong.AttemptID = aAttempt.AttemptID
	wrong.Uploaded = bAttempt.Keys
	if counts := writeDirectUploadTestGroup(t, registry, settleDirectUploadGroupSQL, wrong); len(counts) != 0 {
		t.Fatalf("cross-project settlement = %v", counts)
	}
	fenceB := second.Fence(b.StreamID)
	if _, err := db.ExecContext(ctx, `INSERT INTO pc_native_hosted_streams
(source_id,project_id,catalog_id,stream_id,fence_epoch,fence_nonce,generation,state,next_effect_seq,ack_effect_seq,sealed_effect_seq,identity_ready)
VALUES($1,$2,$3,$4,$5,$6,0,'sealed',0,0,0,true)`, b.Key.SourceID, b.Key.ProjectID, b.CatalogID, b.StreamID, fenceB.Epoch, fenceB.AcquisitionID); err != nil {
		t.Fatal(err)
	}
	seal := HostedProjectSeal{Scope: b}
	sealed := directUploadTestIntent(t, store, b, second, strings.Replace(bURI, "001.parquet", "002.parquet", 1))
	// Pause registration after taking its statement snapshot and before it
	// locks the project row. The seal must also exclude this older snapshot.
	blocker, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer blocker.Rollback()
	var pid int
	if err := blocker.QueryRowContext(ctx, `SELECT pg_backend_pid() FROM pg_advisory_xact_lock(17,17)`).Scan(&pid); err != nil {
		t.Fatal(err)
	}
	paused := strings.Replace(registerDirectUploadGroupSQL,
		"FROM pc_native_projects p JOIN members m USING(project_id)",
		"FROM pc_native_projects p JOIN members m USING(project_id) CROSS JOIN (SELECT pg_advisory_xact_lock(17,17)) gate", 1)
	var raced map[string]int
	done := make(chan error, 1)
	go func() {
		var err error
		raced, err = registry.writeDirectUploadGroup(ctx, paused, []directUploadIntent{sealed})
		done <- err
	}()
	bounded, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	waitForRegistryLock(t, bounded, db, pid, done)
	if err := registry.authorizeHostedDeletion(ctx, seal); err != nil {
		t.Fatal(err)
	}
	if err := blocker.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil || len(raced) != 0 {
		t.Fatalf("registration using pre-seal snapshot = %v, %v", raced, err)
	}
	if counts := writeDirectUploadTestGroup(t, registry, registerDirectUploadGroupSQL, sealed); len(counts) != 0 {
		t.Fatalf("sealed project registered an upload = %v", counts)
	}
	if _, err := db.ExecContext(ctx, `UPDATE pc_native_projects SET deleted=1 WHERE source_id=$1 AND project_id=$2`, registry.source, b.Key.ProjectID); err != nil {
		t.Fatal(err)
	}
	now = time.Now().UTC()
	retired, err := registry.claimRetiredDirectUploads(ctx, now, now)
	if err != nil || len(retired) != 1 || retired[0].scope != b || retired[0].state != "started" || retired[0].witness.Valid {
		t.Fatal("tombstone did not retain exact unresolved upload", retired, err)
	}
}

func TestSharedNativeDirectUploadGroupIsolation(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store, registry := directUploadTestStore(t)
	scope, second := directUploadTestProject(t, store, registry, "interrupted")
	neighbor, other := directUploadTestProject(t, store, registry, "neighbor")
	group := acquireDirectLiveTestGroup(t, directLiveTestCoordinator(t, registry.db), scope.Key, neighbor.Key)
	session := group.Session(scope.Key)
	first := strings.Replace(second, "000000000001.parquet", "000000000003.parquet", 1)
	third := strings.Replace(second, "000000000001.parquet", "000000000002.parquet", 1)
	fourth := strings.Replace(second, "000000000001.parquet", "000000000005.parquet", 1)
	attempt := directUploadTestIntent(t, store, scope, session, first, second, third, fourth)
	healthy := directUploadTestIntent(t, store, neighbor, group.Session(neighbor.Key), other)
	// A lock on a project row must exclude only that project's inventory.
	tx, err := registry.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if err := lockDirectUploadProject(ctx, tx, scope); err != nil {
		t.Fatal(err)
	}
	if counts := writeDirectUploadTestGroup(t, registry, registerDirectUploadGroupSQL, attempt, healthy); len(counts) != 1 || counts[healthy.AttemptID] != 1 {
		t.Fatalf("registration with one locked project = %v", counts)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if counts := writeDirectUploadTestGroup(t, registry, registerDirectUploadGroupSQL, attempt); counts[attempt.AttemptID] != len(attempt.Keys) {
		t.Fatalf("registration for previously locked project = %v", counts)
	}
	assertState := func(i int, want string) {
		t.Helper()
		var got string
		key := attempt.Keys[i]
		err := registry.db.QueryRowContext(ctx, `SELECT state FROM pc_native_direct_uploads WHERE attempt_id=$1 AND object_key=$2`, attempt.AttemptID, key).Scan(&got)
		if err != nil || got != want {
			t.Fatalf("%s state = %q, want %q (error %v)", path.Base(key), got, want, err)
		}
	}
	for i := range attempt.Keys {
		assertState(i, "started")
	}

	stale := attempt
	stale.Nonce = event.NewID()
	stale.Uploaded = attempt.Keys
	if counts := writeDirectUploadTestGroup(t, registry, settleDirectUploadGroupSQL, stale); len(counts) != 0 {
		t.Fatalf("mismatched fence settled uploads = %v", counts)
	}
	if _, err := registry.db.ExecContext(ctx, `UPDATE pc_native_direct_uploads SET retired=true WHERE attempt_id=$1 AND object_key=ANY($2)`, attempt.AttemptID, attempt.Keys[2:]); err != nil {
		t.Fatal(err)
	}
	attempt.Uploaded = []string{attempt.Keys[0], attempt.Keys[2]}
	attempt.Pending = []string{attempt.Keys[1], attempt.Keys[3]}
	healthy.Uploaded = healthy.Keys
	if counts := writeDirectUploadTestGroup(t, registry, settleDirectUploadGroupSQL, attempt, healthy); counts[attempt.AttemptID] != 1 || counts[healthy.AttemptID] != 1 {
		t.Fatalf("partially retired attempt blocked neighbor = %v", counts)
	}
	assertState(0, "uploaded")
	assertState(1, "pending")
	assertState(2, "started")
	assertState(3, "pending")
	var retired bool
	if err := registry.db.QueryRowContext(ctx, `SELECT retired FROM pc_native_direct_uploads WHERE attempt_id=$1 AND object_key=$2`, attempt.AttemptID, attempt.Keys[3]).Scan(&retired); err != nil || !retired {
		t.Fatal("settlement reopened a retired key", err)
	}

	lost := directUploadTestIntent(t, store, scope, session, strings.Replace(first, "003.parquet", "004.parquet", 1))
	releaseDirectLiveTestGroup(t, group)
	if counts := writeDirectUploadTestGroup(t, registry, registerDirectUploadGroupSQL, lost); len(counts) != 0 {
		t.Fatalf("released session authorized uploads = %v", counts)
	}
}

func TestDirectUploadPeriodSuffix(t *testing.T) {
	t.Parallel()
	base := "main/current_events/year=2026/month=12/ducklake-0195e082-c000-7000-8000-000000000001"
	for _, suffix := range []string{
		"-period-1.parquet",
		"-props-v1-cGxhbg.YS5i-period-4.parquet",
		"-compact-2.parquet",
	} {
		if !validDirectUploadSuffix(base + suffix) {
			t.Errorf("rejected compact file %q", suffix)
		}
	}
	for _, suffix := range []string{
		"-period-0.parquet",
		"-period-5.parquet",
		"-props-v2-cGxhbg-period-4.parquet",
		"-props-v1-cGxhbg.cGxhbg-period-4.parquet",
		"-props-v1-a/b-period-4.parquet",
		"-props-v1-cGxhbg-period-4.parquet?x",
	} {
		if validDirectUploadSuffix(base + suffix) {
			t.Errorf("accepted invalid compact file %q", suffix)
		}
	}
}

func TestDirectUploadPrefixBounds(t *testing.T) {
	t.Parallel()
	const attempt = "0195e082-c000-7000-8000-000000000001"
	const prefix = "test/project/main/current_events/year=2026/month=1/ducklake-" + attempt + "-"
	const child = "0195e082-c000-7000-8000-000000000002"
	store := &DuckLakeStore{Remote: &DuckLakeObjectStore{Namespace: "test/"}}
	scope := HostedProjectScope{Key: ProjectWriteKey{ProjectID: "project"}}
	reserved := store.Remote.ProjectPrefix(scope.Key.ProjectID) + strings.TrimPrefix(prefix, "test/project/")
	if err := store.validateDirectUploadCleanupPrefix(scope, reserved, attempt); err != nil {
		t.Fatal(err)
	}
	if err := store.validateDirectUploadCleanupPrefix(scope, reserved, child); err == nil {
		t.Fatal("another attempt could own the reservation")
	}
	for _, suffix := range []string{child + "-period-1.parquet", child + "-props-v1-cGxhbg-period-3.parquet", child + "-compact-1.parquet"} {
		key := reserved + suffix
		if !directUploadPrefixOwns(reserved, key) || store.validateDirectUploadCleanupKey(scope, key) != nil {
			t.Fatalf("reserved compaction output rejected: %q", key)
		}
	}
	for _, key := range []string{reserved, reserved + "period-1.parquet", reserved + child + ".parquet", reserved + child + "-delete.parquet",
		reserved + "folder/" + child + "-period-1.parquet", strings.Replace(reserved, "month=1", "month=2", 1) + child + "-period-1.parquet"} {
		if directUploadPrefixOwns(reserved, key) {
			t.Fatalf("non-member accepted: %q", key)
		}
	}
}

func TestSharedNativeDirectUploadPrefixDiscovery(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store, registry := directUploadTestStore(t)
	scope, _ := directUploadTestProject(t, store, registry, "prefix")
	attempt := uuid.Must(uuid.NewV7()).String()
	prefix := store.Remote.ProjectPrefix(scope.Key.ProjectID) + "main/current_events/year=2026/month=1/ducklake-" + attempt + "-"
	first := prefix + uuid.Must(uuid.NewV7()).String() + "-period-1.parquet"
	late := prefix + uuid.Must(uuid.NewV7()).String() + "-period-1.parquet"
	db := registry.db
	if _, err := db.ExecContext(ctx, `INSERT INTO pc_native_direct_uploads
(source_id,project_id,catalog_id,stream_id,fence_epoch,fence_nonce,attempt_id,object_key,state,retired,job_id,job_attempt,object_prefix)
VALUES($1,$2,$3,$4,1,'job',$5,$6,'started',true,'job',1,true)`,
		scope.Key.SourceID, scope.Key.ProjectID, scope.CatalogID, scope.StreamID, attempt, prefix); err != nil {
		t.Fatal(err)
	}
	discover := func(keys ...string) {
		t.Helper()
		if err := registry.discoverDirectUploadKeys(ctx, scope, prefix, keys, time.Now().Add(time.Minute)); err != nil {
			t.Fatal(err)
		}
	}
	discover(first)
	var initial sql.NullTime
	if err := db.QueryRowContext(ctx, `SELECT witnessed_at FROM pc_native_direct_uploads WHERE object_key=$1`, first).Scan(&initial); err != nil || !initial.Valid {
		t.Fatalf("discovered object lacks restore witness: %v %v", initial, err)
	}
	discover(first, late)
	var unchanged, second sql.NullTime
	if err := db.QueryRowContext(ctx, `SELECT witnessed_at,(SELECT witnessed_at FROM pc_native_direct_uploads WHERE object_key=$2)
FROM pc_native_direct_uploads WHERE object_key=$1`, first, late).Scan(&unchanged, &second); err != nil || unchanged != initial || !second.Valid {
		t.Fatalf("late discovery changed prior witness or did not discover late child: %v %v %v", unchanged, second, err)
	}
	var count int
	// A prefix itself is never settled by one observed object or by an empty listing.
	discover()
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM pc_native_direct_uploads WHERE attempt_id=$1 AND object_prefix AND state='started' AND witnessed_at IS NULL`, attempt).Scan(&count); err != nil || count != 1 {
		t.Fatalf("late PUT reservation lost: %d %v", count, err)
	}
	if err := registry.discoverDirectUploadKeys(ctx, scope, prefix, []string{strings.Replace(late, "month=1", "month=2", 1)}, time.Now()); !errors.Is(err, ErrProjectWriteFenceStale) {
		t.Fatalf("neighbor key accepted: %v", err)
	}
}
