package lake

import (
	"context"
	"database/sql"
	"time"

	"github.com/olup/porcupine/internal/event"
)

const (
	defaultDirectLiveDedupWindow = 48 * time.Hour
	directFallbackNativeHistory  = "native_history"
)

// mixedHeadCatchupLimit bounds the transition from native writes. If a
// project's recent native history exceeds the limit, use its native writer.
const mixedHeadCatchupLimit = 200000

func (c *directCatalog) directLiveSelections(ctx context.Context, batch LiveCommitBatch, now time.Time, window time.Duration) ([]int, []LiveCommitInput, error) {
	earliest := now
	for _, input := range batch.Inputs {
		if !input.AdmittedAt.IsZero() && input.AdmittedAt.Before(earliest) {
			earliest = input.AdmittedAt
		}
	}
	c.stats.AttemptedPGStatements++
	known, err := loadDirectLiveUUIDs(ctx, c.tx, batch.Scope, batch.Inputs, earliest, window)
	if err != nil {
		return nil, nil, err
	}
	c.stats.AttemptedPGStatements++
	watermark, err := loadDirectLiveUUIDSnapshot(ctx, c.tx, batch.Scope)
	if err != nil {
		return nil, nil, err
	}
	if watermark > c.snapshot.id {
		return nil, nil, ErrNativeEvidenceGap
	}
	if known == nil {
		known = make(map[string]time.Time)
	}
	var seed []LiveCommitInput
	if watermark < c.snapshot.id {
		seed, err = c.recentNativeHeads(ctx, watermark, earliest.Add(-window))
		if err != nil {
			return nil, nil, err
		}
		for _, input := range seed {
			if indexed := known[input.Event.UUID]; input.AdmittedAt.After(indexed) {
				known[input.Event.UUID] = input.AdmittedAt
			}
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
		if seen[uuid] || indexed && !admitted.Before(arrival.Add(-window)) {
			continue
		}
		seen[uuid] = true
		positions = append(positions, i)
	}
	return positions, seed, nil
}

func (c *directCatalog) recentNativeHeads(ctx context.Context, after int64, cutoff time.Time) ([]LiveCommitInput, error) {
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
		if !at.Before(cutoff) && at.After(recent[uuid]) {
			recent[uuid] = at
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	inputs := make([]LiveCommitInput, 0, len(recent))
	for uuid, admitted := range recent {
		inputs = append(inputs, LiveCommitInput{
			Event: event.Event{UUID: uuid}, AdmittedAt: admitted,
		})
	}
	return inputs, nil
}
