package lake

import (
	"context"
	"database/sql"
	"strings"
	"sync/atomic"
	"time"

	"github.com/olup/porcupine/internal/event"
)

const (
	defaultDirectLiveDedupWindow = 48 * time.Hour
	directFallbackNativeHistory  = "native_history"
)

const (
	mixedHeadCatchupLimit      = 200000
	mixedHeadCatchupGroupBytes = 64 << 20
	// Charge map storage and the staged input slice, including slice growth.
	mixedHeadCatchupEntryBytes = 768
)

type directLiveCatchupReservation struct {
	total *atomic.Int64
	bytes int64
}

func (r *directLiveCatchupReservation) reserve(uuid string) bool {
	bytes := mixedHeadCatchupEntryBytes + 2*int64(len(uuid))
	for used := r.total.Load(); bytes <= mixedHeadCatchupGroupBytes-used; used = r.total.Load() {
		if r.total.CompareAndSwap(used, used+bytes) {
			r.bytes += bytes
			return true
		}
	}
	return false
}

func (r *directLiveCatchupReservation) release() {
	if r.bytes > 0 {
		r.total.Add(-r.bytes)
		r.bytes = 0
	}
}

func (c *directCatalog) directLiveSelections(ctx context.Context, batch LiveCommitBatch, now time.Time, window time.Duration, catchup *directLiveCatchupReservation) ([]int, []LiveCommitInput, bool, error) {
	earliest := now
	for _, input := range batch.Inputs {
		if !input.AdmittedAt.IsZero() && input.AdmittedAt.Before(earliest) {
			earliest = input.AdmittedAt
		}
	}
	c.stats.AttemptedPGStatements++
	watermark, known, err := loadDirectLiveUUIDs(ctx, c.tx, batch.Scope, batch.Inputs)
	if err != nil {
		return nil, nil, false, err
	}
	if watermark > c.snapshot.id {
		return nil, nil, false, ErrNativeEvidenceGap
	}
	var recent map[string]time.Time
	if watermark < c.snapshot.id {
		recent, err = c.recentNativeHeads(ctx, watermark, earliest.Add(-window), catchup)
		if err != nil {
			return nil, nil, false, err
		}
	}
	positions := make([]int, 0, len(batch.Inputs))
	seen := make(map[string]bool, len(batch.Inputs))
	for i, input := range batch.Inputs {
		uuid := input.Event.UUID
		arrival := input.AdmittedAt
		if arrival.IsZero() {
			arrival = now
		}
		admitted, indexed := known[uuid]
		if at, found := recent[uuid]; found && (!indexed || at.After(admitted)) {
			admitted, indexed = at, true
		}
		if seen[uuid] || indexed && !admitted.Before(arrival.Add(-window)) {
			continue
		}
		seen[uuid] = true
		positions = append(positions, i)
	}
	seed := make([]LiveCommitInput, 0, len(recent))
	for uuid, admitted := range recent {
		seed = append(seed, LiveCommitInput{
			Event: event.Event{UUID: uuid}, AdmittedAt: admitted,
		})
	}
	// The project write fence and pinned catalog snapshot protect this absence
	// through commit. Selected inputs also contain each UUID at most once.
	return positions, seed, len(known) == 0 && len(seed) == 0, nil
}

func (c *directCatalog) recentNativeHeads(ctx context.Context, after int64, cutoff time.Time, catchup *directLiveCatchupReservation) (map[string]time.Time, error) {
	var firstRecent sql.NullInt64
	if err := c.queryRow(ctx, c.sql(`
SELECT min(snapshot_id) FROM meta.ducklake_snapshot WHERE snapshot_time >= $1`), cutoff).Scan(&firstRecent); err != nil {
		return nil, err
	}
	if !firstRecent.Valid {
		return nil, nil
	}
	after = max(after, firstRecent.Int64-1)
	if after >= c.snapshot.id {
		return nil, nil
	}

	var rows int
	recent := map[string]time.Time{}
	err := c.readRowsSince(ctx, "heads", []string{"uuid", "received_at"}, nil, after, func(row directReadRow) error {
		rows++
		if rows > mixedHeadCatchupLimit {
			return directUnsupported(directFallbackNativeHistory, "recent native head history exceeds the catch-up limit")
		}
		uuid, uuidOK := row.Values[0].(string)
		received, receivedOK := row.Values[1].(string)
		if !uuidOK || !receivedOK {
			return directUnsupported(directFallbackLayout, "recent native head has no UUID or arrival timestamp")
		}
		at, err := time.Parse(time.RFC3339Nano, received)
		if err != nil {
			return directUnsupported(directFallbackLayout, "recent native head has an invalid arrival timestamp")
		}
		previous, found := recent[uuid]
		if at.Before(cutoff) || !at.After(previous) {
			return nil
		}
		if !found && !catchup.reserve(uuid) {
			return directUnsupported(directFallbackNativeHistory, "recent native head history exceeds the group catch-up memory budget")
		}
		// Copy the key out of the Arrow column buffer.
		recent[strings.Clone(uuid)] = at
		return nil
	})
	if err != nil {
		return nil, err
	}
	return recent, nil
}
