package lake

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

// HostedMaintenanceDeadlines reads both durable schedules without opening a
// project catalog. A zero deadline means the schedule has no ready projects.
func (s *DuckLakeStore) HostedMaintenanceDeadlines(ctx context.Context) (compaction, cleanup time.Time, err error) {
	registry, ok := s.registry.(*postgresNativeRegistry)
	if !ok {
		return compaction, cleanup, ErrHostedProjectNotReady
	}
	ctx, cancel := registry.metadataContext(ctx)
	defer cancel()
	var fingerprint string
	var compactAt, cleanupAt sql.NullInt64
	err = registry.db.QueryRowContext(ctx, `
SELECT fingerprint,
 (SELECT p.next_attempt FROM pc_native_compaction p
  JOIN pc_native_projects c USING(source_id,project_id)
  WHERE p.source_id=$1 AND c.ready=1 AND c.deleted=0 ORDER BY p.next_attempt LIMIT 1),
 CASE WHEN $2 THEN
  (SELECT min(coalesce(p.next_attempt,0)) FROM pc_native_projects c
   LEFT JOIN pc_native_cleanup p USING(source_id,project_id)
   WHERE c.source_id=$1 AND c.ready=1 AND c.deleted=0)
 END
FROM pc_native_sources WHERE source_id=$1`, pgx.QueryExecModeExec, registry.source, !s.Config.DisableCleanup).
		Scan(&fingerprint, &compactAt, &cleanupAt)
	if errors.Is(err, sql.ErrNoRows) || err == nil && fingerprint != registry.fingerprint {
		return compaction, cleanup, errors.New("DuckLake source unavailable")
	}
	if err != nil {
		return compaction, cleanup, err
	}
	if compactAt.Valid {
		compaction = time.UnixMilli(compactAt.Int64)
	}
	if cleanupAt.Valid {
		cleanup = time.UnixMilli(cleanupAt.Int64)
	}
	return compaction, cleanup, nil
}

// WatchHostedMaintenance wakes its caller after an earlier deadline commits and
// after (re)subscribing. PostgreSQL discards notifications while disconnected.
func (s *DuckLakeStore) WatchHostedMaintenance(ctx context.Context, wake chan<- struct{}) {
	registry, ok := s.registry.(*postgresNativeRegistry)
	if !ok {
		return
	}
	for ctx.Err() == nil {
		registry.watchMaintenance(ctx, s.Config.PostgresURL, wake)
		timer := time.NewTimer(5 * time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (r *postgresNativeRegistry) watchMaintenance(ctx context.Context, dsn string, wake chan<- struct{}) {
	// LISTEN belongs to a physical session. Use a dedicated connection so the
	// subscription cannot leak to unrelated users of the shared pool.
	connect, cancel := r.metadataContext(ctx)
	conn, err := pgx.Connect(connect, dsn)
	if err == nil {
		_, err = conn.Exec(connect, "LISTEN pc_native_maintenance")
	}
	cancel()
	if conn != nil {
		defer func() {
			closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
			defer cancel()
			_ = conn.Close(closeCtx)
		}()
	}
	if err != nil {
		return
	}
	signal := func() {
		select {
		case wake <- struct{}{}:
		default:
		}
	}
	// Read the durable schedules after LISTEN commits to cover changes that
	// happened before PostgreSQL registered this session.
	signal()
	for {
		notification, err := conn.WaitForNotification(ctx)
		if err != nil {
			return
		}
		if notification.Payload == r.source {
			signal()
		}
	}
}
