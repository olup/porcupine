package lake

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// Owned range requests are tied to their query lease. Allow the loopback
// response to wait for an upstream cache fill; the Go client guards S3
// progress and the lease enforces the SQL deadline. Keep a finite native
// guard just beyond the maximum supported interactive execution time (60s).
const queryOwnedLoopbackTimeoutSeconds = 61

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
	return r.leaseQueryOwnedManifest(ctx, manifest)
}

func (r *HostedReader) leaseQueryOwnedManifest(ctx context.Context, manifest *queryOwnedManifest) (analyticalProject, func(), error) {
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

func (s *DuckLakeStore) prepareQueryOwnedEngine(ctx context.Context, p *ProjectLake) (*ProjectLake, error) {
	p.query.owned = true
	if err := os.MkdirAll(p.directory, 0700); err != nil {
		return nil, err
	}
	dsn := fmt.Sprintf("?async_threads=1&threads=%d&memory_limit=%dMiB&"+noExtensionAutoload, s.Config.Threads, s.Config.MemoryLimitMB)
	db, err := openDuckDB(ctx, dsn, "httpfs")
	if err != nil {
		return nil, err
	}
	p.DB = db
	db.SetMaxOpenConns(4)
	for _, statement := range []string{
		"LOAD parquet",
		"LOAD httpfs",
		"SET allow_persistent_secrets=false",
		"SET TimeZone='UTC'",
		"SET temp_directory=" + LakeLiteral(filepath.Join(p.directory, "temp")),
		"SET max_temp_directory_size='256MiB'",
	} {
		if _, err := db.ExecContext(ctx, statement); err != nil {
			_ = p.close()
			return nil, err
		}
	}
	if err := registerPersonFunnel(ctx, db); err != nil {
		_ = p.close()
		return nil, err
	}
	p.query.personLookup, err = registerPersonRegistryLookup(ctx, db)
	if err != nil {
		_ = p.close()
		return nil, err
	}
	return p, nil
}

// The speculative engine has no routes or project credentials. Attach and
// seal it only when the foreground query has acquired project activity.
func (s *DuckLakeStore) attachQueryOwnedEngine(ctx context.Context, p *ProjectLake, scope HostedProjectScope) error {
	localDir := s.queryParquet.projectDir(scope.CatalogID)
	if err := os.MkdirAll(localDir, 0700); err != nil {
		return err
	}
	dataPath, bearer, revoke, err := s.queryParquet.registerOwned(scope)
	if err != nil {
		return err
	}
	p.query.revoke, p.query.ownedDataPath = revoke, dataPath
	for _, statement := range []string{
		"SET GLOBAL http_proxy=''",
		"SET GLOBAL http_retries=0",
		fmt.Sprintf("SET GLOBAL http_timeout=%d", queryOwnedLoopbackTimeoutSeconds),
		"CREATE SECRET pc_query_parquet (TYPE http, SCOPE " + LakeLiteral(dataPath) + ", BEARER_TOKEN " + LakeLiteral(bearer) + ")",
		"SET allowed_directories=[" + LakeLiteral(localDir+string(os.PathSeparator)) + "," + LakeLiteral(p.directory+string(os.PathSeparator)) + "," + LakeLiteral(dataPath) + "]",
		"SET enable_external_access=false",
		"SET lock_configuration=true",
	} {
		if _, err := p.DB.ExecContext(ctx, statement); err != nil {
			// The credential used to configure the HTTP route is not diagnostic data.
			return errQueryOwnedMetadata
		}
	}
	return nil
}
