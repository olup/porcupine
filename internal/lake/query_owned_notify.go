package lake

import (
	"context"
	"encoding/json"
	"time"

	"github.com/jackc/pgx/v5"
)

// LISTEN uses a dedicated session. The periodic tracked-head check still
// enforces the original freshness bound even if this connection misses a
// notification, including when the remote worker's connection dies.
func (s *DuckLakeStore) watchQueryOwnedHeads(ctx context.Context, wake chan<- struct{}) {
	registry := s.registry.(*postgresNativeRegistry)
	for ctx.Err() == nil {
		s.listenQueryOwnedHeads(ctx, registry, wake)
		timer := time.NewTimer(5 * time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (s *DuckLakeStore) listenQueryOwnedHeads(ctx context.Context, registry *postgresNativeRegistry, wake chan<- struct{}) {
	connect, cancel := registry.metadataContext(ctx)
	conn, err := pgx.Connect(connect, s.Config.PostgresURL)
	if err == nil {
		_, err = conn.Exec(connect, "LISTEN pc_native_query_head")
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
	// Reconcile after LISTEN commits, covering the disconnected interval.
	select {
	case wake <- struct{}{}:
	default:
	}
	for {
		notification, err := conn.WaitForNotification(ctx)
		if err != nil {
			return
		}
		if notice, ok := parseQueryOwnedCompactionNotice(notification.Payload); ok {
			if p := s.queryOwned.filePrefetch.Load(); p != nil && notice.scope.Key.SourceID == registry.source {
				p.offer(notice)
			}
			continue
		}
		scope, snapshot, ok := parseQueryOwnedNotice(notification.Payload)
		if ok && scope.Key.SourceID == registry.source {
			s.noticeQueryOwnedHead(scope, snapshot)
		}
	}
}

func parseQueryOwnedCompactionNotice(payload string) (queryOwnedCompactionNotice, bool) {
	var values []json.RawMessage
	if json.Unmarshal([]byte(payload), &values) != nil || len(values) != 6 || string(values[5]) != `"compaction"` {
		return queryOwnedCompactionNotice{}, false
	}
	raw, err := json.Marshal(values[:5])
	if err != nil {
		return queryOwnedCompactionNotice{}, false
	}
	scope, snapshot, ok := parseQueryOwnedNotice(string(raw))
	return queryOwnedCompactionNotice{scope: scope, snapshot: snapshot}, ok && snapshot >= 0
}

func parseQueryOwnedNotice(payload string) (scope HostedProjectScope, snapshot int64, ok bool) {
	var values []json.RawMessage
	if json.Unmarshal([]byte(payload), &values) != nil || len(values) != 5 {
		return
	}
	for i, value := range []any{&scope.Key.SourceID, &scope.Key.ProjectID, &scope.CatalogID, &scope.StreamID, &snapshot} {
		if json.Unmarshal(values[i], value) != nil {
			return
		}
	}
	if scope.Key.SourceID == "" || scope.Key.ProjectID == "" || snapshot < -2 {
		return
	}
	if snapshot >= 0 || scope.CatalogID != "" || scope.StreamID != "" {
		if scope.CatalogID != SharedNativeCatalogID(scope.Key.SourceID, scope.Key.ProjectID) || scope.StreamID == "" {
			return
		}
	}
	return scope, snapshot, true
}

// A snapshot notice sets the minimum publishable head without discarding the
// predecessor: an exact local delta can still update it before hydration.
func (s *DuckLakeStore) noticeQueryOwnedHead(scope HostedProjectScope, snapshot int64) {
	cache := s.queryOwned
	project := scope.Key.ProjectID
	cache.mu.Lock()
	defer cache.mu.Unlock()
	entry, job := cache.projects[project], cache.pending[project]
	if entry == nil && job == nil {
		return
	}
	if snapshot < 0 || entry != nil && entry.head.scope != scope {
		cache.invalidateLocked(project)
		if snapshot != -2 {
			_, _ = s.queueQueryOwnedHydrationLocked(project, hostedQueryHead{}, entry, time.Time{})
		}
		return
	}
	if entry != nil && entry.head.snapshot >= snapshot {
		return
	}
	if entry != nil && entry.requiredSnapshot < snapshot {
		next := *entry
		next.requiredSnapshot = snapshot
		cache.projects[project] = &next
	}
	job, err := s.queueQueryOwnedHydrationLocked(project, hostedQueryHead{}, entry, time.Time{})
	if err == nil && (job.scope != scope || job.snapshot < snapshot) {
		job.scope, job.snapshot = scope, snapshot
	}
}
