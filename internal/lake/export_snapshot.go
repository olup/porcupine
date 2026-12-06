package lake

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// ExportSnapshot identifies a catalog incarnation and a committed DuckLake
// version. Both are persisted on admission and reused across attempts.
type ExportSnapshot struct {
	CatalogID string
	Version   int64
}

var ErrExportSnapshotUnavailable = errors.New("export analytical snapshot unavailable")

func (s *DuckLakeStore) CaptureExportSnapshot(ctx context.Context, project string) (ExportSnapshot, error) {
	var snapshot ExportSnapshot
	lease := s.LeaseProject
	if s.SharedCatalog != nil {
		lease = s.leaseHostedProjectExisting
	}
	p, release, err := lease(ctx, project)
	if err != nil {
		return snapshot, err
	}
	defer release()
	err = p.DB.QueryRowContext(ctx, `SELECT (SELECT id FROM lake.catalog_identity), id FROM ducklake_current_snapshot('lake')`).Scan(&snapshot.CatalogID, &snapshot.Version)
	return snapshot, err
}

func (s *DuckLakeStore) ExportAtSnapshot(ctx context.Context, project, raw string, parameters map[string]string, snapshot ExportSnapshot, maxRowBytes int64, callbacks ExportStreamCallbacks) (ExportStreamResult, error) {
	return s.export(ctx, project, raw, parameters, nil, &snapshot, maxRowBytes, callbacks)
}

func (s *DuckLakeStore) ExportWindowAtSnapshot(ctx context.Context, project, raw string, parameters map[string]string, window AnalyticalWindow, snapshot ExportSnapshot, maxRowBytes int64, callbacks ExportStreamCallbacks) (ExportStreamResult, error) {
	return s.export(ctx, project, raw, parameters, &window, &snapshot, maxRowBytes, callbacks)
}

// Exports can reuse the worker-owned reader only for the exact admitted
// snapshot. The cache holds heads, not a history of export versions. Never
// resolve a retry to a newer manifest, or obtain a new export snapshot here.
func (s *DuckLakeStore) leaseRetainedExport(ctx context.Context, project string, snapshot ExportSnapshot) (analyticalProject, func(), error) {
	if manifest := s.retainedExportManifest(ctx, project, snapshot); manifest != nil {
		p, release, err := (&HostedReader{store: s}).leaseQueryOwnedManifest(ctx, manifest)
		if err == nil {
			if s.queryOwned.get(project) == manifest {
				HostedQueryPhase(ctx, "export_query_owned_snapshot", p.engineID)
				return p, release, nil
			}
			release()
		}
	}
	HostedQueryPhase(ctx, "export_ducklake_snapshot", 0)
	return attachedProjectLease(s.leaseHostedProjectExisting)(ctx, project)
}

func (s *DuckLakeStore) retainedExportManifest(ctx context.Context, project string, snapshot ExportSnapshot) *queryOwnedManifest {
	if s.queryOwned == nil || snapshot.Version < 0 || snapshot.CatalogID != SharedNativeCatalogID(s.Config.SharedSourceID, project) {
		return nil
	}
	registry, ok := s.registry.(*postgresNativeRegistry)
	if !ok {
		return nil
	}
	ctx, cancel := registry.metadataContext(ctx)
	defer cancel()
	// Verify the active registry binding and head before waiting for a
	// manifest. Historical exports should not queue hydration of a newer head.
	head, err := s.lookupHostedQueryHead(ctx, project)
	if err != nil || head.snapshot != snapshot.Version || head.scope.CatalogID != snapshot.CatalogID {
		return nil
	}
	manifest, err := s.awaitQueryOwnedManifest(ctx, project)
	if err != nil || manifest == nil || manifest.head.snapshot != snapshot.Version || !sameQueryOwnedHead(manifest.head, head) {
		return nil
	}
	return manifest
}

func createExportSnapshotView(ctx context.Context, conn *sql.Conn, snapshot ExportSnapshot, window *AnalyticalWindow, needsPerson bool) error {
	var identity string
	if snapshot.CatalogID == "" || snapshot.Version < 0 {
		return ErrExportSnapshotUnavailable
	}
	if err := conn.QueryRowContext(ctx, `SELECT id FROM lake.catalog_identity`).Scan(&identity); err != nil {
		return err
	}
	if identity != snapshot.CatalogID {
		return ErrExportSnapshotUnavailable
	}
	// Version every base table, including the person projection, so a later
	// identity mutation cannot change an otherwise historical export.
	version := " AT (VERSION => " + strconv.FormatInt(snapshot.Version, 10) + ")"
	view := duckLakeCoreEventsSelect
	tables := []string{"lake.current_events"}
	if needsPerson {
		view = duckLakeEventsSelect
		tables = append(tables, "lake.identity_links", "lake.identity_profiles")
	}
	for _, table := range tables {
		view = strings.Replace(view, table+" ", "(SELECT * FROM "+table+version+") ", 1)
	}
	return createExportEventsView(ctx, conn, view, window)
}

func createExportEventsView(ctx context.Context, conn *sql.Conn, view string, window *AnalyticalWindow) error {
	if window != nil {
		view = fmt.Sprintf("SELECT * FROM (%s) WHERE received_at_ms >= %d AND received_at_ms < %d AND is_imported=0", view, window.StartMS, window.EndMS)
	}
	_, err := conn.ExecContext(ctx, "CREATE TEMP VIEW events AS "+view)
	return err
}
