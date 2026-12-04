package lake

import (
	"context"
	"database/sql"
)

// InteractiveSnapshot identifies the current hosted stream and its exact DuckLake version.
type InteractiveSnapshot struct {
	catalog, stream string
	version         int64
}

func (s InteractiveSnapshot) Valid() bool { return s.catalog != "" && s.stream != "" && s.version >= 0 }

// CurrentInteractiveSnapshot observes the committed catalog version without
// leasing a project engine. It makes no claim about another connection's pin.
func (r *HostedReader) CurrentInteractiveSnapshot(ctx context.Context, project string) (InteractiveSnapshot, error) {
	source := r.store.Config.SharedSourceID
	catalog := SharedNativeCatalogID(source, project)
	var snapshot InteractiveSnapshot
	err := r.store.SharedCatalog.QueryRowContext(ctx, `SELECT p.catalog_id, s.stream_id,
 (SELECT snapshot_id FROM "`+SharedNativeSchema(catalog)+`".ducklake_snapshot ORDER BY snapshot_id DESC LIMIT 1)
FROM pc_native_projects p JOIN pc_native_hosted_streams s USING(source_id,project_id)
WHERE p.source_id=$1 AND p.project_id=$2 AND p.catalog_id=$3 AND s.catalog_id=p.catalog_id
  AND p.ready<>0 AND p.deleted=0 AND s.state='open' AND s.identity_ready`, source, project, catalog).
		Scan(&snapshot.catalog, &snapshot.stream, &snapshot.version)
	return snapshot, err
}

type interactiveSnapshotProbe struct {
	scope   HostedProjectScope
	publish func(InteractiveSnapshot)
}

// QueryWithInteractiveSnapshot returns the version pinned by the successful
// native attempt, including any full-memory retry. A zero value means the
// result has no snapshot proof suitable for sharing.
func (r *HostedReader) QueryWithInteractiveSnapshot(ctx context.Context, project, rawSQL string, parameters map[string]string, limits QueryExecutionLimits) (AnalyticsResult, InteractiveSnapshot, error) {
	ctx, cancel := context.WithTimeout(ctx, limits.Timeout)
	defer cancel()
	type readResult struct {
		result   AnalyticsResult
		snapshot InteractiveSnapshot
	}
	read, err := hostedRead(ctx, r, func(demand hostedEngineDemand) (readResult, error) {
		var snapshot InteractiveSnapshot
		probe := interactiveSnapshotProbe{publish: func(pinned InteractiveSnapshot) { snapshot = pinned }}
		lease := func(ctx context.Context, project string) (*ProjectLake, func(), error) {
			p, release, scope, err := r.leaseWithScope(ctx, project, demand)
			probe.scope = scope
			return p, release, err
		}
		result, err := queryProjectWithSnapshot(ctx, lease, project, rawSQL, parameters, limits, &probe)
		if err != nil {
			return readResult{}, err
		}
		return readResult{result: result, snapshot: snapshot}, nil
	})
	return read.result, read.snapshot, err
}

func pinInteractiveSnapshot(ctx context.Context, conn *sql.Conn, scope HostedProjectScope) (*sql.Tx, InteractiveSnapshot) {
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return nil, InteractiveSnapshot{}
	}
	snapshot := InteractiveSnapshot{catalog: scope.CatalogID, stream: scope.StreamID}
	// DuckLake acquires the transaction's analytical snapshot on first use.
	if err := tx.QueryRowContext(ctx, `SELECT id FROM ducklake_current_snapshot('lake')`).Scan(&snapshot.version); err != nil || !snapshot.Valid() {
		_ = tx.Rollback()
		return nil, InteractiveSnapshot{}
	}
	return tx, snapshot
}
