package lake

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"
	"time"
)

func nativeFenceControl(t *testing.T) (*sql.DB, *PostgresProjectCoordinator) {
	t.Helper()
	db, err := sql.Open("pgx", sharedPostgresDSN(t))
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(8)
	t.Cleanup(func() { _ = db.Close() })
	if _, err := db.ExecContext(t.Context(), ProjectCoordinatorSchemaV1); err != nil {
		t.Fatal(err)
	}
	c := DefaultProjectCoordinatorConfig()
	c.MaxConcurrent = 2
	c.ProbeInterval = 10 * time.Millisecond
	c.ProbeTimeout = time.Second
	coordinator, err := NewPostgresProjectCoordinator(db, c)
	if err != nil {
		t.Fatal(err)
	}
	return db, coordinator
}
func acquireFenceSession(t *testing.T, c *PostgresProjectCoordinator, key ProjectWriteKey) *ProjectWriteSession {
	t.Helper()
	s, err := c.Acquire(t.Context(), key)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Release() })
	return s
}
func terminateFenceSession(t *testing.T, control *sql.DB, s *ProjectWriteSession) {
	t.Helper()
	var stopped bool
	if err := control.QueryRowContext(t.Context(), "SELECT pg_terminate_backend($1)", s.pid).Scan(&stopped); err != nil || !stopped {
		t.Fatal("could not terminate actual owner backend", stopped, err)
	}
	select {
	case <-s.Context().Done():
		if !errors.Is(context.Cause(s.Context()), ErrProjectWriteSessionLost) {
			t.Fatal(context.Cause(s.Context()))
		}
	case <-time.After(3 * time.Second):
		t.Fatal("owner did not observe loss of its physical control backend")
	}
}
func fenceWitnessTx(ctx context.Context, p *ProjectLake, fence ProjectWriteFence, marker string, beforeBegin, afterGuard <-chan struct{}, entered chan<- struct{}) error {
	if beforeBegin != nil {
		entered <- struct{}{}
		<-beforeBegin
	}
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := stageFenceWitness(ctx, tx, p, fence); err != nil {
		return err
	}
	// A tombstone is a real durable native row and needs no event payload. It is
	// committed in the SAME transaction as the fence's generation change.
	if _, err := tx.ExecContext(ctx, `INSERT INTO lake.heads VALUES(?,1,0,true,'2026-11-17T00:00:00Z')`, marker); err != nil {
		return err
	}
	if afterGuard != nil {
		entered <- struct{}{}
		<-afterGuard
	}
	return commitHostedDuckDB(tx)
}

func stageFenceWitness(ctx context.Context, tx *sql.Tx, p *ProjectLake, fence ProjectWriteFence) error {
	var snapshot int64
	if err := tx.QueryRowContext(ctx, `SELECT id FROM ducklake_current_snapshot('lake')`).Scan(&snapshot); err != nil {
		return err
	}
	state, err := readHostedStream(ctx, p.sharedStore.SharedCatalog, fence.Key)
	if err != nil {
		return err
	}
	return stageHostedDuckDBFence(ctx, tx, fence, state)
}

func fenceWitnessCount(t *testing.T, p *ProjectLake, marker string) int {
	t.Helper()
	var count int
	if err := p.DB.QueryRowContext(t.Context(), "SELECT count(*) FROM lake.heads WHERE uuid=?", marker).Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}
func TestDuckLakeS3SharedPostgresEpochFence(t *testing.T) {
	t.Parallel()
	ctx, a, b, config := sharedNativeStores(t)
	control, coordinator := nativeFenceControl(t)
	for _, point := range []string{"before advance", "before begin", "after guard", "after guard and seal"} {
		t.Run(point, func(t *testing.T) {
			key := ProjectWriteKey{SourceID: config.SharedSourceID, ProjectID: "fence-" + point}
			scope, err := a.InitializeHostedProject(ctx, key)
			if err != nil {
				t.Fatal(err)
			}
			pa, releaseA, err := a.LeaseProject(ctx, key.ProjectID)
			if err != nil {
				t.Fatal(err)
			}
			defer releaseA()
			pb, releaseB, err := b.LeaseProject(ctx, key.ProjectID)
			if err != nil {
				t.Fatal(err)
			}
			defer releaseB()
			owner := acquireFenceSession(t, coordinator, key)
			oldFence := owner.Fence(scope.StreamID)
			if point != "before advance" {
				if err := a.AdvanceWriteFence(ctx, oldFence); err != nil {
					t.Fatal(err)
				}
			}
			enter, release, finished := make(chan struct{}, 1), make(chan struct{}), make(chan error, 1)
			defer close(release)
			// This actual native writer deliberately ignores owner.Context cancellation.
			// The harness still joins it rather than treating lease loss as completion.
			nativeCtx, cancel := context.WithTimeout(context.WithoutCancel(owner.Context()), 30*time.Second)
			defer cancel()
			go func() {
				switch point {
				case "before advance":
					enter <- struct{}{}
					<-release
					finished <- a.AdvanceWriteFence(nativeCtx, oldFence)
				case "before begin":
					finished <- fenceWitnessTx(nativeCtx, pa, oldFence, "old", release, nil, enter)
				case "after guard", "after guard and seal":
					finished <- fenceWitnessTx(nativeCtx, pa, oldFence, "old", nil, release, enter)
				}
			}()
			select {
			case <-enter:
			case <-time.After(3 * time.Second):
				t.Fatal("old writer did not reach pause point")
			}
			terminateFenceSession(t, control, owner)
			successor := acquireFenceSession(t, coordinator, key)
			newFence := successor.Fence(scope.StreamID)
			if newFence.Epoch <= oldFence.Epoch {
				t.Fatal("successor epoch did not increase", oldFence.Epoch, newFence.Epoch)
			}
			var before, after int64
			snapshotQuery := `SELECT max(snapshot_id) FROM ` + SharedNativeSchema(scope.CatalogID) + `.ducklake_snapshot`
			if err := b.SharedCatalog.QueryRowContext(ctx, snapshotQuery).Scan(&before); err != nil {
				t.Fatal(err)
			}
			if err := b.AdvanceWriteFence(ctx, newFence); err != nil {
				t.Fatal("successor did not fence old writer", err)
			}
			var seal HostedProjectSeal
			if point == "after guard and seal" {
				seal, err = b.SealHostedProject(ctx, newFence)
				if err != nil || seal.Scope != scope {
					t.Fatalf("successor could not seal with a native transaction stalled: %+v, %v", seal, err)
				}
			}
			if err := b.SharedCatalog.QueryRowContext(ctx, snapshotQuery).Scan(&after); err != nil || after != before {
				t.Fatal("fence or seal wrote a DuckLake snapshot", before, after, err)
			}
			if fenceWitnessCount(t, pb, "old") != 0 {
				t.Fatal("uncommitted stale witness became visible")
			}
			select {
			case err := <-finished:
				t.Fatal("lease loss falsely completed blocked native writer", err)
			default:
			}
			release <- struct{}{}
			select {
			case err := <-finished:
				if point == "after guard" || point == "after guard and seal" {
					if !isNativeTransactionConflict(err) {
						t.Fatal("stale native commit was not a typed conflict", err)
					}
				} else if !errors.Is(err, ErrProjectWriteFenceStale) {
					t.Fatal("stale epoch was refreshed or accepted", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("actual old native return was not observed")
			}
			if fenceWitnessCount(t, pb, "old") != 0 {
				t.Fatal("stale native writer committed after successor fence")
			}
			if point == "after guard and seal" {
				recorded, err := b.SealHostedProject(ctx, newFence)
				if err != nil || recorded != seal {
					t.Fatalf("late writer changed the completed seal: %+v, %v", recorded, err)
				}
				if err := fenceWitnessTx(ctx, pb, newFence, "after-seal", nil, nil, nil); !errors.Is(err, ErrProjectWriteFenceStale) {
					t.Fatalf("sealed project accepted a write: %v", err)
				}
				return
			}
			if err := fenceWitnessTx(ctx, pb, newFence, "new", nil, nil, nil); err != nil {
				t.Fatal("new owner could not commit witness", err)
			}
			if fenceWitnessCount(t, pa, "new") != 1 {
				t.Fatal("new owner witness was not durable across engines")
			}
			if err := a.AdvanceWriteFence(ctx, oldFence); !errors.Is(err, ErrProjectWriteFenceStale) {
				t.Fatal("delayed advance lowered current epoch", err)
			}
			if err := owner.Release(); !errors.Is(err, ErrProjectWriteSessionLost) {
				t.Fatal("terminated session release claimed healthy ownership", err)
			}
			if err := successor.Release(); err != nil {
				t.Fatal(err)
			}
		})
	}
}
func TestDuckLakeS3SharedPostgresEpochFenceEarlierCommitAndScope(t *testing.T) {
	t.Parallel()
	ctx, a, b, config := sharedNativeStores(t)
	control, coordinator := nativeFenceControl(t)
	key := ProjectWriteKey{SourceID: config.SharedSourceID, ProjectID: "earlier"}
	scope, err := a.InitializeHostedProject(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	owner := acquireFenceSession(t, coordinator, key)
	fence := owner.Fence(scope.StreamID)
	if err := a.AdvanceWriteFence(ctx, fence); err != nil {
		t.Fatal(err)
	}
	pa, doneA, err := a.LeaseProject(ctx, key.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	defer doneA()
	if err := fenceWitnessTx(ctx, pa, fence, "earlier", nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	terminateFenceSession(t, control, owner)
	successor := acquireFenceSession(t, coordinator, key)
	next := successor.Fence(scope.StreamID)
	if err := b.AdvanceWriteFence(ctx, next); err != nil {
		t.Fatal(err)
	}
	pb, doneB, err := b.LeaseProject(ctx, key.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	defer doneB()
	if fenceWitnessCount(t, pb, "earlier") != 1 {
		t.Fatal("valid earlier commit was lost during takeover")
	}
	if err := b.AdvanceWriteFence(ctx, next); err != nil {
		t.Fatal("same acquisition could not verify ambiguous fence response", err)
	}
	wrongNonce := next
	wrongNonce.AcquisitionID = "another-acquisition"
	wrongStream := next
	wrongStream.StreamID = "another-stream"
	for _, wrong := range []ProjectWriteFence{wrongNonce, wrongStream, fence} {
		if err := b.AdvanceWriteFence(ctx, wrong); !errors.Is(err, ErrProjectWriteFenceStale) {
			t.Fatal("foreign nonce/stream or old epoch accepted", wrong, err)
		}
	}
	if err := successor.Release(); err != nil {
		t.Fatal(err)
	}
}
func TestDuckLakeS3SharedPostgresHostedCutoverRefusesLegacyIdentity(t *testing.T) {
	t.Parallel()
	ctx, a, _, config := sharedNativeStores(t)
	if err := a.Apply(ctx, []EventProjection{lakeStorageProjection(t, "legacy", "existing", 1)}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.InitializeHostedProject(ctx, ProjectWriteKey{SourceID: config.SharedSourceID, ProjectID: "legacy"}); err == nil {
		t.Fatal("populated legacy authority was silently inferred")
	}
	p, release, err := a.LeaseProject(ctx, "legacy")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	var version int
	if err := p.DB.QueryRowContext(ctx, "SELECT max(version) FROM lake.schema_version").Scan(&version); err != nil || version != lakeSchemaVersion {
		t.Fatal("refused cutover changed schema", version, err)
	}
	if fenceWitnessCount(t, p, "existing") != 1 {
		t.Fatal("refused cutover lost existing state")
	}
}
func TestProjectCoordinatorBounds(t *testing.T) {
	t.Parallel()
	if _, err := NewPostgresProjectCoordinator(nil, DefaultProjectCoordinatorConfig()); err == nil {
		t.Fatal("nil control accepted")
	}
}

func TestDuckLakeS3SharedPostgresHostedCutoverState(t *testing.T) {
	t.Parallel()
	ctx, a, _, config := sharedNativeStores(t)
	_, coordinator := nativeFenceControl(t)
	key := ProjectWriteKey{SourceID: config.SharedSourceID, ProjectID: "cutover-state"}
	scope, err := a.InitializeHostedProject(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	session := acquireFenceSession(t, coordinator, key)
	fence := session.Fence(scope.StreamID)
	p, release, err := a.LeaseProject(ctx, key.ProjectID)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if _, err := a.SharedCatalog.ExecContext(ctx, `UPDATE pc_native_hosted_streams SET identity_ready=false WHERE source_id=$1 AND project_id=$2`, key.SourceID, key.ProjectID); err != nil {
		t.Fatal(err)
	}
	if err := a.AdvanceWriteFence(ctx, fence); !errors.Is(err, ErrProjectWriteFenceStale) {
		t.Fatal("unverified identity authority accepted fence", err)
	}
	if _, err := a.InitializeHostedProject(ctx, key); err == nil {
		t.Fatal("bootstrap accepted missing identity authority")
	}
	if _, err := a.SharedCatalog.ExecContext(ctx, `UPDATE pc_native_hosted_streams SET identity_ready=true WHERE source_id=$1 AND project_id=$2`, key.SourceID, key.ProjectID); err != nil {
		t.Fatal(err)
	}
	if err := a.AdvanceWriteFence(ctx, fence); err != nil {
		t.Fatal(err)
	}
	if _, err := a.SealHostedProject(ctx, fence); err != nil {
		t.Fatal(err)
	}
	if _, err := a.InitializeHostedProject(ctx, key); !errors.Is(err, ErrProjectWriteSealed) {
		t.Fatal("writable bootstrap accepted sealed stream", err)
	}
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if err := stageFenceWitness(ctx, tx, p, fence); !errors.Is(err, ErrProjectWriteFenceStale) {
		t.Fatal("sealed stream accepted writer", err)
	}
}

func TestSharedPostgresCoordinatorReleaseJoinsPhysicalProbe(t *testing.T) {
	t.Parallel()
	for _, reservation := range []bool{false, true} {
		name := "probe"
		if reservation {
			name = "reservation"
		}
		t.Run(name, func(t *testing.T) { t.Parallel(); testCoordinatorReleaseJoinsOperation(t, reservation) })
	}
}
func testCoordinatorReleaseJoinsOperation(t *testing.T, reservation bool) {
	t.Helper()
	control, coordinator := nativeFenceControl(t)
	coordinator.config.ProbeTimeout = 3 * time.Second
	if reservation {
		coordinator.config.ProbeInterval = time.Hour
	}
	key := ProjectWriteKey{SourceID: "release-source", ProjectID: "release-project"}
	session := acquireFenceSession(t, coordinator, key)
	barrier := projectAdvisoryKey(ProjectWriteKey{SourceID: "probe-barrier", ProjectID: "release-project"})
	// Shadow this builtin only on the held test session. Its query remains a real
	// PostgreSQL query, blocked on a test-owned advisory key rather than a global
	// catalog lock that could interfere with unrelated native engines.
	if _, err := control.ExecContext(t.Context(), fmt.Sprintf(`CREATE FUNCTION public.pg_backend_pid() RETURNS integer LANGUAGE plpgsql AS $body$ BEGIN PERFORM pg_catalog.pg_advisory_xact_lock(%d::bigint); RETURN pg_catalog.pg_backend_pid(); END $body$`, barrier)); err != nil {
		t.Fatal(err)
	}
	blocker, err := control.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	var reserved chan error

	defer blocker.Close()
	var ignored any
	if err := blocker.QueryRowContext(t.Context(), `SELECT pg_advisory_lock($1)`, barrier).Scan(&ignored); err != nil {
		t.Fatal(err)
	}
	blocked := true
	defer func() {
		if blocked {
			_, _ = blocker.ExecContext(context.Background(), `SELECT pg_advisory_unlock($1)`, barrier)
		}
	}()
	session.operations.Lock()
	_, err = session.conn.ExecContext(t.Context(), `SET search_path TO public,pg_catalog`)
	session.operations.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if reservation {
		if _, err := control.ExecContext(t.Context(), `CREATE SEQUENCE shared_event_id_sequence AS BIGINT INCREMENT BY 1024 MINVALUE 1 CACHE 1 NO CYCLE`); err != nil {
			t.Fatal(err)
		}
		reserved = make(chan error, 1)
		go func() { _, err := session.ReserveEventIDs(t.Context(), "stream", "batch", 1); reserved <- err }()
	}
	deadline := time.NewTimer(2 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		var waiting bool
		if err := control.QueryRowContext(t.Context(), `SELECT EXISTS(SELECT 1 FROM pg_locks WHERE pid=$1 AND NOT granted AND locktype='advisory')`, session.pid).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting {
			break
		}
		select {
		case <-deadline.C:
			t.Fatal("physical session probe did not reach the PostgreSQL barrier")
		case <-tick.C:
		}
	}
	released := make(chan error, 1)
	go func() { released <- session.Release() }()
	select {
	case <-session.stopProbe:
	case <-time.After(time.Second):
		t.Fatal("release did not stop probe scheduling")
	}
	if session.Context().Err() != nil {
		t.Fatal("normal release cancelled the in-flight physical probe")
	}
	if _, err := session.ReserveEventIDs(t.Context(), "stream", "too-late", 1); !errors.Is(err, ErrProjectWriteSessionLost) {
		t.Fatal("new operation entered releasing session", err)
	}
	var unlocked bool
	if err := blocker.QueryRowContext(t.Context(), `SELECT pg_advisory_unlock($1)`, barrier).Scan(&unlocked); err != nil || !unlocked {
		t.Fatal(unlocked, err)
	}
	blocked = false
	if reserved != nil {
		select {
		case err := <-reserved:
			if err != nil {
				t.Fatal("release cancelled active reservation", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("active reservation did not return")
		}
	}
	select {
	case err := <-released:
		if err != nil {
			t.Fatal("healthy connection was lost during release", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("release did not join and unlock actual backend")
	}
	var held bool
	high, low := int64(uint64(session.lock)>>32), int64(uint64(session.lock)&0xffffffff)
	if err := control.QueryRowContext(t.Context(), `SELECT EXISTS(SELECT 1 FROM pg_locks WHERE locktype='advisory' AND pid=$1 AND classid::bigint=$2 AND objid::bigint=$3 AND objsubid=1 AND granted)`, session.pid, high, low).Scan(&held); err != nil || held {
		t.Fatal("released project lock remained held", held, err)
	}
}

func TestSharedPostgresCoordinatorAcquireTimeoutAndCancellation(t *testing.T) {
	t.Parallel()
	db, coordinator := nativeFenceControl(t)
	key := ProjectWriteKey{SourceID: "source", ProjectID: "busy"}
	owner := acquireFenceSession(t, coordinator, key)
	config := DefaultProjectCoordinatorConfig()
	config.MaxConcurrent = 1
	config.AcquireTimeout = 150 * time.Millisecond
	waiter, err := NewPostgresProjectCoordinator(db, config)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	// The fixture owns a distinct database. Checking its waiter list also
	// confirms that canceled requests leave the server before the owner unlocks.
	waitForQueued := func(want bool) int {
		t.Helper()
		for {
			var pid int
			err := db.QueryRowContext(ctx, `SELECT COALESCE((SELECT pid FROM pg_locks
WHERE locktype='advisory' AND database=(SELECT oid FROM pg_database WHERE datname=current_database()) AND NOT granted LIMIT 1),0)`).Scan(&pid)
			if err != nil {
				t.Fatalf("waiting for advisory queue state %v: %v", want, err)
			}
			if (pid != 0) == want {
				return pid
			}
			time.Sleep(10 * time.Millisecond)
		}
	}

	start := time.Now()
	if s, err := waiter.Acquire(ctx, key); !errors.Is(err, ErrProjectWriteBusy) {
		if s != nil {
			_ = s.Release()
		}
		t.Fatalf("blocked acquisition did not hit coordinator timeout: %v", err)
	}
	t.Logf("blocked acquisition returned after %s", time.Since(start))
	waitForQueued(false)

	// A fresh coordinator waits with a longer deadline so cancellation can
	// be triggered after PostgreSQL has queued its advisory lock request.
	config.AcquireTimeout = 10 * time.Second
	cancelWaiter, err := NewPostgresProjectCoordinator(db, config)
	if err != nil {
		t.Fatal(err)
	}
	waitCtx, stop := context.WithCancel(ctx)
	defer stop()
	result := make(chan error, 1)
	go func() {
		s, err := cancelWaiter.Acquire(waitCtx, key)
		if s != nil {
			_ = s.Release()
		}
		result <- err
	}()
	canceledPID := waitForQueued(true)
	stop()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("blocked acquisition lost caller cancellation: %v", err)
	}
	waitForQueued(false)
	waitForProjectBackendExit(t, ctx, db, canceledPID)
	if err := owner.Release(); err != nil {
		t.Fatal(err)
	}
	for _, c := range []*PostgresProjectCoordinator{waiter, cancelWaiter} {
		s := acquireFenceSession(t, c, key)
		if err := s.Release(); err != nil {
			t.Fatal(err)
		}
	}
}
