package acceptance

import (
	"context"
	"database/sql"
	"fmt"

	eventapi "github.com/olup/porcupine/internal/event"
)

const queueEventOverheadBytes int64 = 64

// SQLiteQueueEventBytes charges stored UTF-8 payload bytes plus a fixed row allowance.
// SQLite page/index overhead, WAL, receipts, and mutation snapshots are separate.
func SQLiteQueueEventBytes(event eventapi.Event, ingestionMetadata string) int64 {
	return queueEventOverheadBytes + int64(len(event.ProjectID)) + int64(len(event.UUID)) +
		int64(len(event.Event)) + int64(len(event.DistinctID)) + int64(len(event.Properties)) +
		int64(len(event.Timestamp)) + int64(len(event.ReceivedAt)) + int64(len(event.IdentitySnapshot)) + int64(len(ingestionMetadata))
}

// SQLiteQueueByteExpression is the charge calculated from a stored event row.
func SQLiteQueueByteExpression() string {
	expression := fmt.Sprint(queueEventOverheadBytes)
	for _, column := range []string{"project_id", "uuid", "event", "distinct_id", "properties", "timestamp", "received_at", "identity_snapshot", "ingestion_metadata"} {
		expression += "+length(CAST(" + column + " AS BLOB))"
	}
	return "(" + expression + ")"
}

// InitializeSQLiteQueueUsage seeds the accounting row; schema triggers maintain it.
func InitializeSQLiteQueueUsage(ctx context.Context, db *sql.DB) error {
	_, err := db.ExecContext(ctx, `INSERT OR IGNORE INTO queue_usage(id,pending_count,pending_bytes)
SELECT 1,count(*),COALESCE(sum(`+SQLiteQueueByteExpression()+`),0) FROM events WHERE delivered=0`)
	return err
}

// SQLiteQueueUsage reads capacity in the caller's journal transaction.
func SQLiteQueueUsage(ctx context.Context, tx *sql.Tx) (pending, pendingBytes int64, err error) {
	err = tx.QueryRowContext(ctx, `SELECT pending_count,pending_bytes FROM queue_usage WHERE id=1`).Scan(&pending, &pendingBytes)
	return
}

// SQLiteQueueUsageForProject reads instance and project capacity together.
// A project without an accounting row has no pending events.
func SQLiteQueueUsageForProject(ctx context.Context, tx *sql.Tx, project string) (pending, pendingBytes, projectPending, projectPendingBytes int64, err error) {
	err = tx.QueryRowContext(ctx, `SELECT q.pending_count,q.pending_bytes,
COALESCE(p.pending_count,0),COALESCE(p.pending_bytes,0)
FROM queue_usage q LEFT JOIN project_queue_usage p ON p.project_id=? WHERE q.id=1`, project).
		Scan(&pending, &pendingBytes, &projectPending, &projectPendingBytes)
	return
}
