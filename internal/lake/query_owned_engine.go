package lake

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

func (r *HostedReader) leaseInteractive(ctx context.Context, project string) (analyticalProject, func(), error) {
	if r.store.queryOwned == nil {
		return attachedProjectLease(r.leaseDuckLakeQuery)(ctx, project)
	}
	manifest, err := r.store.awaitQueryOwnedManifest(ctx, project)
	if err != nil {
		HostedQueryPhase(ctx, "query_owned_metadata_unavailable", 0)
		if ctx.Err() != nil {
			return analyticalProject{}, nil, ctx.Err()
		}
		switch {
		case errors.Is(err, errQueryOwnedUnsupported):
			return r.leaseQueryOwnedFallback(ctx, project, queryOwnedFallbackUnsupported)
		case errors.Is(err, errQueryOwnedCapacity):
			return r.leaseQueryOwnedFallback(ctx, project, queryOwnedFallbackCapacity)
		case errors.Is(err, ErrHostedProjectNotReady):
			return r.leaseQueryOwnedFallback(ctx, project, queryOwnedFallbackNotReady)
		default:
			return analyticalProject{}, nil, err
		}
	}
	// DuckDB's local views pin all their files together. Keep the streamable
	// DuckLake path available for projects that cannot fit on this worker.
	if !manifest.fitsParquetCache(r.store.queryParquet.maxBytes) {
		return r.leaseQueryOwnedFallback(ctx, project, queryOwnedFallbackParquetCapacity)
	}
	HostedQueryPhase(ctx, "query_owned_metadata_hit", 0)
	HostedQueryPhase(ctx, "engine_lease", 0)
	// The engine holds no catalog state. A query binds its own immutable
	// manifest on the leased connection, and warm engines span commits.
	p, release, err := r.store.leaseHostedQueryEngine(ctx, hostedQueryHead{scope: manifest.head.scope}, true)
	if err != nil {
		return analyticalProject{}, nil, err
	}
	return analyticalProject{ProjectLake: p, manifest: manifest}, func() {
		HostedQueryPhase(ctx, "engine_release", p.engineID)
		release()
	}, nil
}

func (r *HostedReader) leaseQueryOwnedFallback(ctx context.Context, project string, reason queryOwnedFallbackReason) (analyticalProject, func(), error) {
	r.store.observeQueryOwnedFallback(reason)
	HostedQueryPhase(ctx, "query_owned_metadata_fallback", 0)
	return attachedProjectLease(r.leaseDuckLakeQuery)(ctx, project)
}

func (m *queryOwnedManifest) fitsParquetCache(remaining int64) bool {
	for _, file := range m.files {
		if file.size > remaining {
			return false
		}
		remaining -= file.size
		for _, ref := range file.deletes {
			if ref.size > remaining {
				return false
			}
			remaining -= ref.size
		}
	}
	return true
}

func (s *DuckLakeStore) prepareQueryOwnedEngine(ctx context.Context, p *ProjectLake) (*ProjectLake, error) {
	p.query.owned = true
	if err := os.MkdirAll(p.directory, 0700); err != nil {
		return nil, err
	}
	catalogID := SharedNativeCatalogID(s.Config.SharedSourceID, p.projectID)
	localDir := s.queryParquet.projectDir(catalogID)
	if err := os.MkdirAll(localDir, 0700); err != nil {
		return nil, err
	}
	dsn := fmt.Sprintf("?async_threads=0&threads=%d&memory_limit=%dMiB&"+noExtensionAutoload, s.Config.Threads, s.Config.MemoryLimitMB)
	db, err := openDuckDB(ctx, dsn)
	if err != nil {
		return nil, err
	}
	p.DB = db
	db.SetMaxOpenConns(4)
	for _, statement := range []string{
		"LOAD parquet",
		"SET allow_persistent_secrets=false",
		"SET TimeZone='UTC'",
		"SET temp_directory=" + LakeLiteral(filepath.Join(p.directory, "temp")),
		"SET max_temp_directory_size='256MiB'",
		"SET allowed_directories=[" + LakeLiteral(localDir+string(os.PathSeparator)) + "," + LakeLiteral(p.directory+string(os.PathSeparator)) + "]",
		"SET enable_external_access=false",
		"SET lock_configuration=true",
	} {
		if _, err := db.ExecContext(ctx, statement); err != nil {
			_ = p.close()
			return nil, err
		}
	}
	return p, nil
}
