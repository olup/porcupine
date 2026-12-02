package lake

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"sort"

	"github.com/jackc/pgx/v5/pgtype"
)

const SharedEventIDBlockSize int64 = 1024

var errNativeEventIDSequenceSettings = errors.New("native event ID sequence has unsupported allocation settings")
var errNativeEventIDRange = errors.New("native event ID range unavailable or exhausted")

const reserveGroupedEventIDBlocksSQL = `
WITH checked AS MATERIALIZED (
 SELECT ` + projectWriteOwnsLockSQL + ` AS owned, (
  SELECT to_regclass(format('%I.%I', schemaname, sequencename))
  FROM pg_catalog.pg_sequences
  WHERE schemaname=current_schema() AND sequencename='shared_event_id_sequence'
  AND increment_by=$4 AND cache_size=1 AND NOT cycle
 ) AS sequence
)
SELECT owned, sequence IS NOT NULL,
 CASE WHEN owned AND sequence IS NOT NULL THEN
  ARRAY(SELECT nextval(sequence) FROM generate_series(1::bigint,$5))
 END
FROM checked`

// ReserveEventIDs reads whole sequence blocks on the held control session. The
// resulting candidates belong to this acquisition only; a new tenure reserves
// new candidates. Committed heads/proof, never this reservation, own stable IDs.
func (s *ProjectWriteSession) ReserveEventIDs(ctx context.Context, streamID, batchID string, count int) (EventIDReservation, error) {
	if streamID == "" || batchID == "" || len(batchID) > 200 || count <= 0 || count > 100000 {
		return EventIDReservation{}, errors.New("invalid native event ID reservation size or stream")
	}
	select {
	case <-s.stopProbe:
		return EventIDReservation{}, ErrProjectWriteSessionLost
	default:
	}
	s.operations.Lock()
	defer s.operations.Unlock()
	select {
	case <-s.stopProbe:
		return EventIDReservation{}, ErrProjectWriteSessionLost
	default:
	}
	if s.ctx.Err() != nil {
		return EventIDReservation{}, ErrProjectWriteSessionLost
	}
	bounded, cancel := context.WithTimeout(ctx, s.owner.config.ProbeTimeout)
	defer cancel()
	stop := context.AfterFunc(s.ctx, cancel)
	defer stop()

	blocks := (int64(count) + SharedEventIDBlockSize - 1) / SharedEventIDBlockSize
	if s.group != nil {
		starts, err := s.reserveGroupedEventIDBlocks(bounded, blocks)
		if err != nil {
			return EventIDReservation{}, err
		}
		return s.eventIDReservation(streamID, batchID, count, blocks, starts)
	}

	if err := s.checkPhysicalSession(bounded); err != nil {
		s.cancel(err)
		return EventIDReservation{}, err
	}
	var increment, cache int64
	var cycle bool
	if err := s.conn.QueryRowContext(bounded, `SELECT increment_by,cache_size,cycle FROM pg_sequences WHERE schemaname=current_schema() AND sequencename='shared_event_id_sequence'`).Scan(&increment, &cache, &cycle); err != nil || increment != SharedEventIDBlockSize || cache != 1 || cycle {
		return EventIDReservation{}, errNativeEventIDSequenceSettings
	}
	rows, err := s.conn.QueryContext(bounded, `SELECT CASE WHEN pg_backend_pid()=$1 THEN nextval('shared_event_id_sequence') END FROM generate_series(1,$2)`, s.pid, blocks)
	if err != nil {
		return EventIDReservation{}, err
	}
	starts := make([]int64, 0, blocks)
	for rows.Next() {
		var start sql.NullInt64
		if err := rows.Scan(&start); err != nil {
			rows.Close()
			return EventIDReservation{}, err
		}
		if !start.Valid || !validEventIDBlock(start.Int64) {
			rows.Close()
			return EventIDReservation{}, errNativeEventIDRange
		}
		starts = append(starts, start.Int64)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return EventIDReservation{}, err
	}
	return s.eventIDReservation(streamID, batchID, count, blocks, starts)
}

func (s *ProjectWriteSession) eventIDReservation(streamID, batchID string, count int, blocks int64, starts []int64) (EventIDReservation, error) {
	if int64(len(starts)) != blocks {
		return EventIDReservation{}, errors.New("native event ID reservation is incomplete")
	}
	sort.Slice(starts, func(i, j int) bool { return starts[i] < starts[j] })
	reservation := EventIDReservation{fence: s.Fence(streamID), batchID: batchID, ids: make([]int64, 0, count)}
	for _, start := range starts {
		for offset := int64(0); offset < SharedEventIDBlockSize && len(reservation.ids) < count; offset++ {
			reservation.ids = append(reservation.ids, start+offset)
		}
	}
	return reservation, nil
}

func (s *ProjectWriteSession) reserveGroupedEventIDBlocks(ctx context.Context, blocks int64) ([]int64, error) {
	high, low := s.lockParts()
	var owned, valid bool
	var starts []int64
	err := s.conn.QueryRowContext(ctx, reserveGroupedEventIDBlocksSQL, s.pid, high, low, SharedEventIDBlockSize, blocks).
		Scan(&owned, &valid, pgtype.NewMap().SQLScanner(&starts))
	if err != nil {
		// Sequence errors can leave the physical session healthy and still holding the lock.
		if err := s.checkPhysicalSession(ctx); err != nil {
			s.cancel(err)
			return nil, err
		}
		return nil, err
	}
	if !owned {
		s.cancel(ErrProjectWriteSessionLost)
		return nil, ErrProjectWriteSessionLost
	}
	if !valid {
		return nil, errNativeEventIDSequenceSettings
	}
	for _, start := range starts {
		if !validEventIDBlock(start) {
			return nil, errNativeEventIDRange
		}
	}
	return starts, nil
}

func validEventIDBlock(start int64) bool {
	return start > 0 && start <= math.MaxInt64-SharedEventIDBlockSize+1
}
