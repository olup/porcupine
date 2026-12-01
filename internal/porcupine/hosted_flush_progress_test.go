package porcupine

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/olup/porcupine/internal/acceptance"
	eventapi "github.com/olup/porcupine/internal/event"
	lakeapi "github.com/olup/porcupine/internal/lake"
	"github.com/olup/porcupine/internal/syncx"
)

func TestHostedJournalSealsOnlyDispatchedPrefix(t *testing.T) {
	t.Parallel()
	if !syncx.FileLockSupported() {
		t.Skip("worker journal requires flock")
	}
	path := filepath.Join(t.TempDir(), "worker.sqlite")
	config := acceptance.DefaultBufferConfig()
	config.FlushInterval = time.Hour
	config.FlushEvents = 4
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	db, unlock, err := openHostedJournal(ctx, path, "source")
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan acceptance.FlushBatch, 1)
	first, err := acceptance.NewJournalBuffer(ctx, ctx, config, func(ctx context.Context, batch acceptance.FlushBatch) error {
		started <- batch
		<-ctx.Done()
		return ctx.Err()
	}, nil, nil, db, unlock)
	if err != nil {
		_ = db.Close()
		unlock()
		t.Fatal(err)
	}
	next := 0
	for _, size := range []int{3, 2, 2} {
		request := acceptance.Batch{ProjectID: "p", Events: make([]acceptance.Input, size)}
		for i := range request.Events {
			request.Events[i].Event = eventapi.Event{ProjectID: "p", UUID: strconv.Itoa(next), Event: "view", Properties: []byte(`{"a":1}`)}
			next++
		}
		result, err := first.Accept(ctx, request, acceptance.Peer{}, true)
		if err != nil || !result.(acceptance.BufferedResult).Journaled {
			t.Fatal("request was not durably accepted", err)
		}
	}
	deadline, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var initial acceptance.FlushBatch
	select {
	case initial = <-started:
	case <-deadline.Done():
		t.Fatal("bounded prefix did not trigger a write")
	}
	if len(initial.Events) != 3 {
		t.Fatalf("first flush contains %d rows, want 3", len(initial.Events))
	}
	var sealed, pending int
	err = db.QueryRowContext(ctx, `SELECT count(*) FILTER(WHERE batch_id=?),count(*) FILTER(WHERE batch_id IS NULL) FROM requests`, initial.ID).Scan(&sealed, &pending)
	if err != nil || sealed != 1 || pending != 2 {
		t.Fatalf("journal has %d sealed and %d pending requests: %v", sealed, pending, err)
	}
	stop()
	if err := first.Drain(deadline); err == nil || deadline.Err() != nil {
		t.Fatalf("expected a stopped worker with pending batches: %v", err)
	}

	db, unlock, err = openHostedJournal(deadline, path, "source")
	if err != nil {
		t.Fatal(err)
	}
	var restored []acceptance.FlushBatch
	second, err := acceptance.NewJournalBuffer(deadline, deadline, config, func(_ context.Context, batch acceptance.FlushBatch) error {
		restored = append(restored, batch)
		return nil
	}, nil, nil, db, unlock)
	if err != nil {
		_ = db.Close()
		unlock()
		t.Fatal(err)
	}
	if err := second.Drain(deadline); err != nil {
		t.Fatal(err)
	}
	if len(restored) != 2 || restored[0].ID != initial.ID || restored[1].ID == initial.ID || len(restored[0].Events) != 3 || len(restored[1].Events) != 4 {
		t.Fatalf("journal did not restore the sealed prefix and unsealed tail: %+v", restored)
	}
	next = 0
	for _, batch := range restored {
		for _, e := range batch.Events {
			if e.Input.Event.UUID != strconv.Itoa(next) {
				t.Fatalf("event %d was restored as %q", next, e.Input.Event.UUID)
			}
			next++
		}
	}
}

func TestDuckLakeS3SharedPostgresHostedTimeoutRecovery(t *testing.T) {
	t.Parallel()
	skipInShort(t)
	config := hostedJourneyConfig(t, sharedPostgresDSN(t), nativeS3Fixture(t))
	s, host, _ := hostedCleanupWorker(t, config)
	for _, committed := range []bool{false, true} {
		project, _ := sharedJourneyProject(t, host.URL, defaultTenantID, "timeout committed "+strconv.FormatBool(committed))
		checkHostedTimeoutRecovery(t, s, project, committed)
	}
}

func checkHostedTimeoutRecovery(t *testing.T, s *Service, project string, committed bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	key := lakeapi.ProjectWriteKey{SourceID: s.lake.Config.SharedSourceID, ProjectID: project}
	scope, err := s.lake.InitializeHostedProject(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	native, release, err := s.lake.LeaseProject(ctx, project)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	realDB := native.DB
	var abort, lose, failACK atomic.Bool
	abort.Store(!committed)
	lose.Store(committed)
	bridge, err := installHostedNativeBoundary(realDB, &lose, &failACK, func() error {
		if abort.CompareAndSwap(true, false) {
			return context.DeadlineExceeded
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	native.DB = bridge
	defer func() {
		native.DB = realDB
		_ = bridge.Close()
	}()

	if !syncx.FileLockSupported() {
		t.Skip("worker journal requires flock")
	}
	journalPath := filepath.Join(t.TempDir(), "worker.sqlite")
	db, unlock, err := openHostedJournal(ctx, journalPath, key.SourceID)
	if err != nil {
		t.Fatal(err)
	}
	var attempts []string
	var results []error
	cfg := acceptance.DefaultBufferConfig()
	cfg.FlushInterval = time.Hour
	cfg.RetryMin = time.Millisecond
	buffer, err := acceptance.NewJournalBuffer(ctx, ctx, cfg, func(ctx context.Context, b acceptance.FlushBatch) error {
		attempts = append(attempts, b.ID)
		err := s.hosted.flusher.FlushLive(ctx, b)
		results = append(results, err)
		return err
	}, nil, nil, db, unlock)
	if err != nil {
		_ = db.Close()
		unlock()
		t.Fatal(err)
	}
	defer func() {
		cancel()
		stopCtx, stop := context.WithTimeout(t.Context(), 5*time.Second)
		defer stop()
		_ = buffer.Drain(stopCtx)
	}()
	stamp := time.Now().UTC().Format(time.RFC3339Nano)
	firstID, secondID := eventapi.NewID(), eventapi.NewID()
	var expected []string
	for i, uuid := range []string{firstID, eventapi.NewID(), firstID, secondID} {
		e := eventapi.Event{ProjectID: project, UUID: uuid, Event: "view", DistinctID: "person", Timestamp: stamp, ReceivedAt: stamp, Properties: []byte(`{"a":1}`), Context: []byte(`{}`)}
		if i == 1 {
			e.Event, e.Properties = "$set", []byte(`{"$set":{"plan":"paid"}}`)
		}
		if i != 2 {
			expected = append(expected, uuid)
		}
		input, err := acceptance.ValidateInput(e)
		if err != nil {
			t.Fatal(err)
		}
		result, err := buffer.Accept(ctx, acceptance.Batch{ProjectID: project, Events: []acceptance.Input{input}}, acceptance.Peer{}, true)
		if err != nil || !result.(acceptance.BufferedResult).Journaled {
			t.Fatal("request was not durably accepted", err)
		}
	}
	if err := buffer.Drain(ctx); err != nil {
		t.Fatal(err)
	}
	if len(attempts) < 2 || attempts[0] != attempts[1] || !errors.Is(results[0], acceptance.ErrNativeFlushTimeout) {
		t.Fatalf("expected native timeout and resolution under the original ID, got %v, %v", attempts, results)
	}
	proofs, err := s.lake.PendingNativeEffects(ctx, scope, 0, 3)
	if err != nil {
		t.Fatal(err)
	}
	if committed {
		if len(attempts) != 2 || results[1] != nil || len(proofs.Evidence) != 1 || proofs.Evidence[0].OperationID != attempts[0] {
			t.Fatalf("ambiguous commit was not published once under the original ID: %v, %v, %v", attempts, results, proofs)
		}
	} else if len(attempts) != 4 || !errors.Is(results[1], acceptance.ErrSplitLiveBatch) ||
		len(proofs.Evidence) != 2 || proofs.Evidence[0].OperationID != attempts[2] || proofs.Evidence[1].OperationID != attempts[3] {
		t.Fatalf("absent commit was not issued in two ordered children: %v, %v, %v", attempts, results, proofs)
	}
	var accepted, reservations int
	err = s.control.QueryRowContext(ctx, `SELECT
		(SELECT coalesce(sum(live_events),0) FROM usage_rollups WHERE project_id=$1),
		(SELECT count(*) FROM pipeline_effect_reservations WHERE project_id=$1)`, project).Scan(&accepted, &reservations)
	if err != nil || accepted != len(expected) || reservations != 0 {
		t.Fatalf("published accepted usage=%d reservations=%d: %v", accepted, reservations, err)
	}
	rows, err := native.DB.QueryContext(ctx, `SELECT uuid FROM lake.current_events ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var actual []string
	for rows.Next() {
		var uuid string
		if err := rows.Scan(&uuid); err != nil {
			t.Fatal(err)
		}
		actual = append(actual, uuid)
	}
	if err := rows.Err(); err != nil || !reflect.DeepEqual(actual, expected) {
		t.Fatalf("committed UUID order %v, want %v: %v", actual, expected, err)
	}
	db, err = openLocalSQLite(journalPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var outstanding int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM requests`).Scan(&outstanding); err != nil || outstanding != 0 {
		t.Fatalf("journal has %d outstanding requests: %v", outstanding, err)
	}
}
