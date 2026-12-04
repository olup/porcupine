package lake

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
)

func (r *HostedReader) leaseQueryOwned(ctx context.Context, project string) (*ProjectLake, func(), error) {
	manifest := r.store.queryOwned.get(project)
	if manifest == nil {
		HostedQueryPhase(ctx, "query_owned_metadata_unavailable", 0)
		return nil, nil, errQueryOwnedMetadata
	}
	HostedQueryPhase(ctx, "query_owned_metadata_hit", 0)
	HostedQueryPhase(ctx, "engine_lease", 0)
	// The engine holds no catalog state. A query binds its own immutable
	// manifest on the leased connection, and warm engines span commits.
	p, release, err := r.store.leaseHostedQueryEngine(ctx, hostedQueryHead{scope: manifest.head.scope})
	if err != nil {
		return nil, nil, err
	}
	return p, func() {
		HostedQueryPhase(ctx, "engine_release", p.engineID)
		release()
	}, nil
}

func (s *DuckLakeStore) prepareQueryOwnedEngine(ctx context.Context, p *ProjectLake) (*ProjectLake, error) {
	p.query.owned = true
	if err := os.MkdirAll(p.directory, 0700); err != nil {
		return nil, err
	}
	catalogID := SharedNativeCatalogID(s.Config.SharedSourceID, p.projectID)
	localDir := s.queryParquet.queryOwnedProjectDir(catalogID)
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
