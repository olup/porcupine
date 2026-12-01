package lake

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"unicode/utf8"

	duckdb "github.com/duckdb/duckdb-go/v2"
)

const stageLiveEventRows = `CREATE TEMP TABLE _pc_incoming (
 id BIGINT, project_id VARCHAR, uuid VARCHAR, event VARCHAR, distinct_id VARCHAR,
 properties VARCHAR, timestamp VARCHAR, timestamp_ms BIGINT, event_time TIMESTAMPTZ,
 received_at VARCHAR, received_at_ms BIGINT, source_id VARCHAR, message_id VARCHAR,
 event_type VARCHAR, context VARCHAR, is_imported UTINYINT, identity_snapshot VARCHAR
)`

func insertLiveEventRows(ctx context.Context, conn *sql.Conn, tx *sql.Tx, events []PreparedLakeProjection) error {
	if len(events) == 0 {
		return nil
	}
	// Raw shares the transaction's physical connection. The appender can only
	// write to this temp table, which disappears on rollback.
	if _, err := tx.ExecContext(ctx, stageLiveEventRows); err != nil {
		return err
	}
	appendRows := func(raw any) (result error) {
		if err := ctx.Err(); err != nil {
			return err
		}
		native, ok := raw.(*duckdb.Conn)
		if !ok {
			return errors.New("native event append requires a DuckDB connection")
		}
		appender, err := duckdb.NewAppender(native, "temp", "main", "_pc_incoming")
		if err != nil {
			return err
		}
		defer func() {
			if result != nil {
				result = errors.Join(result, appender.Clear())
			}
			result = errors.Join(result, appender.CloseWithCancel(ctx))
		}()
		for _, prepared := range events {
			if err := ctx.Err(); err != nil {
				return err
			}
			e := prepared.projection.Event
			if err := appender.AppendRow(e.ID, liveEventText(e.ProjectID), liveEventText(e.UUID),
				liveEventText(e.Event), liveEventText(e.DistinctID), liveEventText(string(e.Properties)),
				e.Timestamp, prepared.timestamp.UnixMilli(), prepared.timestamp,
				e.ReceivedAt, prepared.received.UnixMilli(), liveEventText(e.SourceID),
				liveEventText(e.MessageID), liveEventText(e.EventType), liveEventText(string(e.Context)),
				boolToUint8(e.Imported), liveEventText(e.IdentitySnapshot)); err != nil {
				return err
			}
		}
		return nil
	}
	if err := conn.Raw(func(raw any) error {
		// A connection wrapper can delegate Raw to the same pinned driver
		// connection that opened the transaction.
		if wrapped, ok := raw.(interface{ Raw(func(any) error) error }); ok {
			return wrapped.Raw(appendRows)
		}
		return appendRows(raw)
	}); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, insertCanonicalEventRows)
	return err
}

func liveEventText(value string) string {
	if utf8.ValidString(value) {
		return value
	}
	// Match encoding/json's replacement of each invalid UTF-8 byte.
	return strings.Map(func(r rune) rune { return r }, value)
}
