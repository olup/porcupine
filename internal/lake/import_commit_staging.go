package lake

import (
	"context"
	"database/sql"
	"time"
)

// Import staging uses typed columns so a large event array is not expanded into
// a JSON document and repeatedly parsed for every column. Both destination
// tables still receive one bulk insert inside the original import transaction.
func insertImportCanonicalEvents(ctx context.Context, tx *sql.Tx, events []PreparedLakeProjection) error {
	if len(events) == 0 {
		return nil
	}
	n := len(events)
	uuids, projects, names := make([]string, n), make([]string, n), make([]string, n)
	distinct, properties, timestamps := make([]string, n), make([]string, n), make([]string, n)
	eventTimes, received, sources := make([]string, n), make([]string, n), make([]string, n)
	messages, types, contexts := make([]string, n), make([]string, n), make([]string, n)
	snapshots := make([]string, n)
	ids, timestampMS, receivedMS := make([]int64, n), make([]int64, n), make([]int64, n)
	imported := make([]int32, n)
	for i, p := range events {
		e := p.projection.Event
		uuids[i], ids[i], projects[i] = e.UUID, e.ID, e.ProjectID
		names[i], distinct[i], properties[i] = e.Event, e.DistinctID, string(e.Properties)
		timestamps[i], timestampMS[i], eventTimes[i] = e.Timestamp, p.timestamp.UnixMilli(), p.timestamp.Format(time.RFC3339Nano)
		received[i], receivedMS[i], sources[i] = e.ReceivedAt, p.received.UnixMilli(), e.SourceID
		messages[i], types[i], contexts[i] = e.MessageID, e.EventType, string(e.Context)
		snapshots[i] = e.IdentitySnapshot
		if e.Imported {
			imported[i] = 1
		}
	}
	if _, err := tx.ExecContext(ctx, `CREATE OR REPLACE TEMP TABLE _pc_incoming AS SELECT
 unnest(CAST(? AS VARCHAR[])) AS uuid,
 unnest(CAST(? AS BIGINT[])) AS id,
 unnest(CAST(? AS VARCHAR[])) AS project_id,
 unnest(CAST(? AS VARCHAR[])) AS event,
 unnest(CAST(? AS VARCHAR[])) AS distinct_id,
 unnest(CAST(? AS VARCHAR[])) AS properties,
 unnest(CAST(? AS VARCHAR[])) AS timestamp,
 unnest(CAST(? AS BIGINT[])) AS timestamp_ms,
 CAST(unnest(CAST(? AS VARCHAR[])) AS TIMESTAMPTZ) AS event_time,
 unnest(CAST(? AS VARCHAR[])) AS received_at,
 unnest(CAST(? AS BIGINT[])) AS received_at_ms,
 unnest(CAST(? AS VARCHAR[])) AS source_id,
 unnest(CAST(? AS VARCHAR[])) AS message_id,
 unnest(CAST(? AS VARCHAR[])) AS event_type,
 unnest(CAST(? AS VARCHAR[])) AS context,
 CAST(unnest(CAST(? AS INTEGER[])) AS UTINYINT) AS is_imported,
 unnest(CAST(? AS VARCHAR[])) AS identity_snapshot`,
		uuids, ids, projects, names, distinct, properties, timestamps, timestampMS, eventTimes, received, receivedMS, sources, messages, types, contexts, imported, snapshots); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, insertCanonicalEventRows)
	return err
}
