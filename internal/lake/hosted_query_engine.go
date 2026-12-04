package lake

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

type hostedQueryHead struct {
	scope    HostedProjectScope
	snapshot int64
	witness  directSnapshot
	settings string
}

type hostedQueryEngine struct {
	metadata     *hostedQueryMetadata
	unpin        func()
	idle         chan struct{}
	revoke       func()
	publishSizes func(map[string]int64)
	invalidated  bool
}

// PostgreSQL project IDs cannot contain NUL. Keep interactive engines and
// writer engines in the same resident budget without sharing attachments.
func hostedQueryEngineKey(project string) string { return "\x00query:" + project }

func (p *ProjectLake) engineKey() string {
	if p.query != nil {
		return hostedQueryEngineKey(p.projectID)
	}
	return p.projectID
}

func (p *ProjectLake) close() error {
	if p.query == nil {
		return p.DB.Close()
	}
	metadata := p.query.metadata
	if metadata != nil {
		metadata.access.Lock()
		defer metadata.access.Unlock()
		if metadata.db == p.DB {
			metadata.db = nil
			p.sharedStore.queryMirror.mu.Lock()
			metadata.publishSizes = nil
			p.sharedStore.queryMirror.mu.Unlock()
		}
	}
	if p.query.revoke != nil {
		p.query.revoke()
	}
	err := p.DB.Close()
	if p.query.unpin != nil {
		p.query.unpin()
	}
	return err
}

func (p *ProjectLake) notifyIdle() {
	if p.query != nil && p.query.idle != nil && len(p.leases) == 0 {
		close(p.query.idle)
		p.query.idle = nil
	}
}

// hostedQuerySettingsSQL is evaluated against the same PostgreSQL read
// snapshot as the catalog head. DuckLake can change options without a commit.
func hostedQuerySettingsSQL(schema string) string {
	return `(SELECT coalesce(md5(string_agg(row_to_json(m)::text, ',' ORDER BY key, scope, scope_id, value)), '')
FROM ` + schema + `.ducklake_metadata m)`
}

var (
	errHostedQueryCacheUnavailable  = errors.New("hosted query catalog unavailable")
	errHostedQueryGenerationChanged = errors.New("hosted query catalog generation changed")
)

func (r *HostedReader) leaseInteractive(ctx context.Context, project string) (*ProjectLake, func(), error) {
	s := r.store
	force := forceHostedQueryHead(ctx)
	for {
		HostedQueryPhase(ctx, "project_scope_lookup", 0)
		metadata, unpin, err := s.queryMirror.get(ctx, project, force)
		if err != nil {
			pressure := errors.Is(err, errHostedQueryMirrorCapacity)
			if s.reclaimIdleHostedQueryEngine(ctx, project, pressure) && pressure {
				continue
			}
			return nil, nil, err
		}
		force = false
		HostedQueryPhase(ctx, "engine_lease", 0)
		p, release, err := s.leaseHostedQueryEngine(ctx, metadata, unpin)
		if errors.Is(err, errHostedQueryGenerationChanged) {
			continue
		}
		if err != nil {
			return nil, nil, err
		}
		return p, func() {
			HostedQueryPhase(ctx, "engine_release", p.engineID)
			release()
		}, nil
	}
}

// Idle engines pin their catalog files. Reclaim a pin when the mirror reaches
// its limit so a catalog load can make progress even without an engine open.
func (s *DuckLakeStore) reclaimIdleHostedQueryEngine(ctx context.Context, project string, pressure bool) bool {
	if s.queryMirror == nil || s.Mu.Lock(ctx) != nil {
		return false
	}
	defer s.Mu.Unlock()
	key := hostedQueryEngineKey(project)
	if p := s.Projects[key]; p != nil && p.query.metadata != nil &&
		!s.queryMirror.isResident(project, p.query.metadata) {
		p.query.invalidated = true
		if len(p.leases) == 0 {
			_ = s.closeIdleProjectLocked(key)
			return true
		}
	}
	if !pressure {
		return false
	}
	var oldest *ProjectLake
	for _, p := range s.Projects {
		if p.query != nil && p.query.metadata != nil && len(p.leases) == 0 &&
			(oldest == nil || p.lastUsed.Before(oldest.lastUsed)) {
			oldest = p
		}
	}
	if oldest == nil {
		return false
	}
	_ = s.closeIdleProjectLocked(oldest.engineKey())
	return true
}

func (s *DuckLakeStore) invalidateHostedQuery(ctx context.Context, project string) {
	if s.Mu.Lock(ctx) != nil {
		return
	}
	defer s.Mu.Unlock()
	if s.queryMirror != nil {
		s.queryMirror.invalidate(project)
	}
	key := hostedQueryEngineKey(project)
	if p := s.Projects[key]; p != nil {
		p.query.invalidated = true
		if len(p.leases) == 0 {
			_ = s.closeIdleProjectLocked(key)
		}
	}
	if pending := s.opening[key]; pending != nil {
		pending.queryInvalidated = true
	}
}

// The caller passes ownership of the generation pin. A newly attached engine
// holds that pin until its DuckDB connections have closed.
func (s *DuckLakeStore) leaseHostedQueryEngine(ctx context.Context, metadata *hostedQueryMetadata, unpin func()) (*ProjectLake, func(), error) {
	defer func() {
		if unpin != nil {
			unpin()
		}
	}()
	project := metadata.head.scope.Key.ProjectID
	key := hostedQueryEngineKey(project)
	for {
		HostedQueryPhase(ctx, "engine_registry_lookup", 0)
		if err := s.Mu.Lock(ctx); err != nil {
			return nil, nil, err
		}
		if s.closed {
			s.Mu.Unlock()
			return nil, nil, errors.New("DuckLake is closed")
		}
		if !s.queryMirror.isCurrent(project, metadata) {
			s.Mu.Unlock()
			return nil, nil, errHostedQueryGenerationChanged
		}
		if pending := s.opening[key]; pending != nil {
			s.Mu.Unlock()
			HostedQueryPhase(ctx, "engine_open_wait", 0)
			if err := waitHostedQueryEngine(ctx, pending.done); err != nil {
				return nil, nil, err
			}
			if pending.err != nil && !pending.warming &&
				!errors.Is(pending.err, errHostedQueryGenerationChanged) &&
				!errors.Is(pending.err, context.Canceled) && !errors.Is(pending.err, context.DeadlineExceeded) {
				return nil, nil, pending.err
			}
			continue
		}

		p := s.Projects[key]
		if p != nil && !p.query.invalidated && p.query.metadata == metadata {
			if len(p.leases) == 0 {
				if err := s.reserveHostedEngineLocked(p, true); err != nil {
					s.Mu.Unlock()
					return nil, nil, err
				}
			}
			endRead, ok := s.queryMirror.beginRead(project, metadata)
			if !ok {
				s.Mu.Unlock()
				return nil, nil, errHostedQueryGenerationChanged
			}
			release := s.addProjectLease(p)
			s.Mu.Unlock()
			HostedQueryPhase(ctx, "catalog_cache_hit", p.engineID)
			s.observeHostedEngine(hostedEngineWarm)
			return p, func() {
				endRead()
				release()
			}, nil
		}
		if p != nil && len(p.leases) != 0 {
			if p.query.idle == nil {
				p.query.idle = make(chan struct{})
			}
			idle := p.query.idle
			s.Mu.Unlock()
			HostedQueryPhase(ctx, "catalog_cache_wait", p.engineID)
			if err := waitHostedQueryEngine(ctx, idle); err != nil {
				return nil, nil, err
			}
			continue
		}
		if err := s.reserveHostedEngineLocked(p, true); err != nil {
			s.Mu.Unlock()
			return nil, nil, err
		}
		if p == nil && len(s.Projects)+len(s.opening) >= s.Config.MaxOpenProjects {
			oldest := s.oldestIdleProjectLocked(nil, true)
			if oldest == "" {
				s.Mu.Unlock()
				return nil, nil, ErrHostedEngineMemory
			}
			if err := s.closeIdleProjectLocked(oldest); err != nil {
				s.Mu.Unlock()
				return nil, nil, err
			}
		}
		pending := &projectOpening{done: make(chan struct{})}
		s.opening[key] = pending
		delete(s.Projects, key)
		s.Mu.Unlock()

		previous := p
		p, err := s.openHostedQueryEngine(ctx, p, metadata, unpin)
		unpin = nil
		_ = s.Mu.Lock(context.Background())
		if err == nil && !s.queryMirror.isResident(project, metadata) {
			err = errHostedQueryGenerationChanged
		}
		err = s.completeHostedQueryOpenLocked(key, pending, p, err)
		if err != nil {
			s.Mu.Unlock()
			return nil, nil, err
		}
		endRead, ok := s.queryMirror.beginRead(project, metadata)
		if !ok {
			s.Mu.Unlock()
			return nil, nil, errHostedQueryGenerationChanged
		}
		release := s.addProjectLease(p)
		s.Mu.Unlock()
		HostedQueryPhase(ctx, "engine_publish", p.engineID)
		if p == previous {
			s.observeHostedEngine(hostedEngineWarm)
		} else {
			s.observeHostedEngine(hostedEngineCold)
		}
		return p, func() {
			endRead()
			release()
		}, nil
	}
}

// The store lock is held on entry and return. Keep the reservation until a
// concurrent invalidation has finished closing the discarded engine.
func (s *DuckLakeStore) completeHostedQueryOpenLocked(key string, pending *projectOpening, p *ProjectLake, err error) error {
	if pending.queryInvalidated {
		err = errHostedQueryGenerationChanged
	}
	if p != nil && err != nil {
		s.Mu.Unlock()
		_ = p.close()
		_ = s.Mu.Lock(context.Background())
	}
	delete(s.opening, key)
	pending.err = err
	if err == nil {
		s.Projects[key] = p
	}
	close(pending.done)
	return err
}

func waitHostedQueryEngine(ctx context.Context, done <-chan struct{}) error {
	select {
	case <-ctx.Done():
	case <-done:
	}
	return ctx.Err()
}

func (s *DuckLakeStore) openHostedQueryEngine(ctx context.Context, p *ProjectLake, metadata *hostedQueryMetadata, unpin func()) (*ProjectLake, error) {
	if p != nil && (p.query.metadata != nil || p.query.invalidated) {
		_ = p.close()
		p = nil
	}
	if p == nil {
		var err error
		p, err = s.prepareHostedQueryEngine(ctx, metadata.head.scope.Key.ProjectID)
		if err != nil {
			unpin()
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, errHostedQueryCacheUnavailable
		}
	}
	p.query.metadata, p.query.unpin = metadata, unpin
	metadata.access.Lock()
	err := s.attachHostedQueryEngine(ctx, p)
	if err == nil {
		metadata.db = p.DB
		s.queryMirror.mu.Lock()
		metadata.publishSizes = p.query.publishSizes
		if metadata.publishSizes != nil {
			metadata.publishSizes(metadata.sizes)
		}
		s.queryMirror.mu.Unlock()
	}
	metadata.access.Unlock()
	if err != nil {
		_ = p.close()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errHostedQueryCacheUnavailable
	}
	return p, nil
}

func (s *DuckLakeStore) prepareHostedQueryEngine(ctx context.Context, project string) (*ProjectLake, error) {
	p := &ProjectLake{
		directory: filepath.Join(s.ProjectDirectory(project), "query"), projectID: project,
		shared: true, sharedStore: s, engineID: hostedQueryEngineIDs.Add(1),
		leases: make(map[*projectLease]struct{}), lastUsed: time.Now(), query: &hostedQueryEngine{},
	}
	HostedQueryPhase(ctx, "engine_open", p.engineID)
	extensions := []string{"ducklake", "httpfs"}
	// Give cache-backed reads one I/O thread for Parquet read-ahead.
	asyncThreads := 1
	if s.queryParquet == nil {
		extensions = append([]string{"ducklake"}, s.Remote.Config.duckDBExtensions()...)
		asyncThreads = 0
	}
	dsn := fmt.Sprintf("?async_threads=%d&threads=%d&memory_limit=%dMiB", asyncThreads, s.Config.Threads, s.Config.MemoryLimitMB)
	db, err := openDuckDB(ctx, dsn, extensions...)
	if err != nil {
		return nil, err
	}
	p.DB = db
	db.SetMaxOpenConns(4)
	for _, statement := range []string{
		"LOAD ducklake",
		"SET allow_persistent_secrets=false",
		"SET TimeZone='UTC'",
	} {
		if _, err := db.ExecContext(ctx, statement); err != nil {
			_ = p.close()
			return nil, err
		}
	}
	var extension string
	if err := db.QueryRowContext(ctx, `SELECT extension_version FROM duckdb_extensions() WHERE extension_name='ducklake' AND loaded`).Scan(&extension); err != nil ||
		extension != hostedQueryDuckLakeExtension {
		_ = p.close()
		return nil, errHostedQueryCacheUnavailable
	}
	if s.queryParquet != nil {
		if _, err := db.ExecContext(ctx, "LOAD httpfs"); err != nil {
			_ = p.close()
			return nil, err
		}
	}
	return p, nil
}

func (s *DuckLakeStore) attachHostedQueryEngine(ctx context.Context, p *ProjectLake) error {
	project, db, metadata := p.projectID, p.DB, p.query.metadata
	scope := metadata.head.scope
	dataPath := s.Remote.projectPath(project)
	if metadata.path == "" || metadata.basePath != dataPath || scope.Key.ProjectID != project ||
		scope.Key.SourceID != s.Config.SharedSourceID || scope.StreamID == "" ||
		scope.CatalogID != SharedNativeCatalogID(scope.Key.SourceID, project) {
		return errHostedQueryCacheUnavailable
	}
	HostedQueryPhase(ctx, "engine_attach", p.engineID)
	if err := os.MkdirAll(p.directory, 0700); err != nil {
		return err
	}
	allowedPaths := make([]string, 0, 4)
	for _, path := range metadata.files() {
		allowedPaths = append(allowedPaths, LakeLiteral(path))
	}
	if s.queryParquet == nil || !metadata.relativePaths {
		caFile, err := s.Remote.Configure(ctx, db, project)
		if err != nil {
			return err
		}
		if caFile != "" {
			allowedPaths = append(allowedPaths, LakeLiteral(caFile))
		}
	} else {
		route, bearer, revoke, publishSizes, err := s.queryParquet.register(scope)
		if err != nil {
			return err
		}
		dataPath, p.query.revoke = route, revoke
		p.query.publishSizes = publishSizes
		s.queryMirror.mu.Lock()
		publishSizes(metadata.sizes)
		s.queryMirror.mu.Unlock()
		for _, sql := range []string{
			"SET GLOBAL http_proxy=''",
			"SET GLOBAL http_retries=0",
			fmt.Sprintf("SET GLOBAL http_timeout=%d", s.Remote.Config.RequestTimeoutSeconds),
			"CREATE SECRET pc_query_parquet (TYPE http, SCOPE " + LakeLiteral(dataPath) + ", BEARER_TOKEN " + LakeLiteral(bearer) + ")",
		} {
			if _, err := db.ExecContext(ctx, sql); err != nil {
				return err
			}
		}
	}
	for _, sql := range []string{
		"SET temp_directory=" + LakeLiteral(filepath.Join(p.directory, "temp")),
		"SET max_temp_directory_size='256MiB'",
	} {
		if _, err := db.ExecContext(ctx, sql); err != nil {
			return err
		}
	}
	metadataOptions := ""
	if metadata.key != "" {
		metadataOptions = ", META_ENCRYPTION_KEY " + LakeLiteral(metadata.key)
	}
	if err := attachHostedQueryMetadata(ctx, db, metadata, false); err != nil {
		return err
	}
	// DuckLake passes its access mode to query_metadata. The public SQL
	// policy enforces read-only queries before they reach this engine.
	attach := fmt.Sprintf(`ATTACH %s AS lake (METADATA_CATALOG '%s', METADATA_SCHEMA 'main',
 DATA_PATH %s, OVERRIDE_DATA_PATH %t, CREATE_IF_NOT_EXISTS false, AUTOMATIC_MIGRATION false,
 DUCKLAKE_VERSION '1.1', DATA_INLINING_ROW_LIMIT 0, ENCRYPTED %t%s)`,
		LakeLiteral("ducklake:"+metadata.path), hostedQueryMetadataCatalog, LakeLiteral(dataPath), dataPath != metadata.basePath,
		s.Config.Encrypted, metadataOptions)
	if _, err := db.ExecContext(ctx, attach); err != nil {
		return errHostedQueryCacheUnavailable
	}
	if !metadata.engineValidated.Load() {
		if _, err := lakeCatalogVersion(ctx, db, false); err != nil {
			return err
		}
		var identity string
		if err := db.QueryRowContext(ctx, "SELECT id FROM lake.catalog_identity").Scan(&identity); err != nil || identity != scope.CatalogID {
			return errors.New("DuckLake project catalog identity changed")
		}
		metadata.engineValidated.Store(true)
	}
	for _, sql := range []string{
		duckLakeEventsView,
		"SET allowed_directories=[" + LakeLiteral(p.directory+string(os.PathSeparator)) + "," + LakeLiteral(dataPath) + "]",
		"SET allowed_paths=[" + strings.Join(allowedPaths, ",") + "]",
		"SET enable_external_access=false",
		"SET GLOBAL allow_unsigned_extensions=false",
		"SET autoinstall_known_extensions=false",
		"SET autoload_known_extensions=false",
		"SET lock_configuration=true",
	} {
		if _, err := db.ExecContext(ctx, sql); err != nil {
			return err
		}
	}
	return nil
}
