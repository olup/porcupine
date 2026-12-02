package lake

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestSharedGroupedEventIDReservation(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, coordinator := nativeFenceControl(t)
	if _, err := db.ExecContext(ctx, `CREATE SEQUENCE shared_event_id_sequence AS BIGINT INCREMENT BY 1024 MINVALUE 1 CACHE 1 NO CYCLE`); err != nil {
		t.Fatal(err)
	}
	first := ProjectWriteKey{SourceID: "source", ProjectID: "first"}
	second := ProjectWriteKey{SourceID: "source", ProjectID: "second"}
	group := acquireDirectLiveTestGroup(t, coordinator, first, second)
	reserve := func(session *ProjectWriteSession, count int, start int64) {
		t.Helper()
		reservation, err := session.ReserveEventIDs(ctx, "stream", "batch", count)
		if err != nil {
			t.Fatal(err)
		}
		if reservation.fence != session.Fence("stream") || reservation.batchID != "batch" || len(reservation.ids) != count {
			t.Fatalf("reservation has fence %v, batch %q and %d IDs", reservation.fence, reservation.batchID, len(reservation.ids))
		}
		for i, id := range reservation.ids {
			if id != start+int64(i) {
				t.Fatalf("event ID at index %d = %d, want %d", i, id, start+int64(i))
			}
		}
	}
	reserve(group.Session(first), 1025, 1)
	reserve(group.Session(second), 1, 2049)
	releaseDirectLiveTestGroup(t, group)
	successor := acquireDirectLiveTestGroup(t, coordinator, first)
	session := successor.Session(first)
	reserve(session, 1, 3073)

	if _, err := db.ExecContext(ctx, `ALTER SEQUENCE shared_event_id_sequence MAXVALUE 4097`); err != nil {
		t.Fatal(err)
	}
	_, err := session.ReserveEventIDs(ctx, "stream", "exhausted", 1025)
	var sequenceErr *pgconn.PgError
	if !errors.As(err, &sequenceErr) || sequenceErr.Code != "2200H" || session.Context().Err() != nil {
		t.Fatalf("sequence exhaustion returned %v with session cause %v", err, context.Cause(session.Context()))
	}
}

func TestSharedGroupedEventIDReservationRejectsInvalidSequence(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, coordinator := nativeFenceControl(t)
	key := ProjectWriteKey{SourceID: "source", ProjectID: "invalid-sequence"}
	session := acquireDirectLiveTestGroup(t, coordinator, key).Session(key)
	check := func() {
		t.Helper()
		_, err := session.ReserveEventIDs(ctx, "stream", "batch", 1025)
		if !errors.Is(err, errNativeEventIDSequenceSettings) || session.Context().Err() != nil {
			t.Fatalf("invalid sequence returned %v with session cause %v", err, context.Cause(session.Context()))
		}
	}
	check()
	if _, err := db.ExecContext(ctx, `CREATE SEQUENCE shared_event_id_sequence AS BIGINT INCREMENT BY 1 MINVALUE 1 CACHE 1 NO CYCLE`); err != nil {
		t.Fatal(err)
	}
	check()
	for _, statement := range []string{
		`ALTER SEQUENCE shared_event_id_sequence INCREMENT BY 1024 CACHE 2`,
		`ALTER SEQUENCE shared_event_id_sequence CACHE 1 CYCLE`,
	} {
		if _, err := db.ExecContext(ctx, statement); err != nil {
			t.Fatal(err)
		}
		check()
	}
	var called bool
	if err := db.QueryRowContext(ctx, `SELECT is_called FROM shared_event_id_sequence`).Scan(&called); err != nil || called {
		t.Fatalf("rejected reservation consumed a block, is_called = %v, error %v", called, err)
	}
}

func TestSharedGroupedEventIDReservationRejectsLostOwnership(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db, coordinator := nativeFenceControl(t)
	if _, err := db.ExecContext(ctx, `CREATE SEQUENCE shared_event_id_sequence AS BIGINT INCREMENT BY 1024 MINVALUE 1 CACHE 1 NO CYCLE`); err != nil {
		t.Fatal(err)
	}
	first := ProjectWriteKey{SourceID: "source", ProjectID: "wrong-backend"}
	second := ProjectWriteKey{SourceID: "source", ProjectID: "missing-lock"}
	group, err := coordinator.TryAcquireGroup(ctx, []ProjectWriteKey{first, second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = group.Release() })
	check := func(session *ProjectWriteSession) {
		t.Helper()
		_, err := session.ReserveEventIDs(ctx, "stream", "batch", 1025)
		if !errors.Is(err, ErrProjectWriteSessionLost) || !errors.Is(context.Cause(session.Context()), ErrProjectWriteSessionLost) {
			t.Fatalf("lost ownership returned %v with session cause %v", err, context.Cause(session.Context()))
		}
	}
	session := group.Session(first)
	session.pid = -1
	check(session)
	session = group.Session(second)
	var unlocked bool
	if err := group.conn.QueryRowContext(ctx, `SELECT pg_advisory_unlock($1)`, session.lock).Scan(&unlocked); err != nil || !unlocked {
		t.Fatalf("drop ownership for test, unlocked = %v, error %v", unlocked, err)
	}
	check(session)
	var called bool
	if err := db.QueryRowContext(ctx, `SELECT is_called FROM shared_event_id_sequence`).Scan(&called); err != nil || called {
		t.Fatalf("lost session consumed a block, is_called = %v, error %v", called, err)
	}
}
