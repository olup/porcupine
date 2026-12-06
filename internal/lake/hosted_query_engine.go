package lake

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/olup/porcupine/internal/buildinfo"
)

type hostedQueryHead struct {
	scope    HostedProjectScope
	snapshot int64
	witness  directSnapshot
	settings string
}

type hostedQueryEngine struct {
	owned         bool
	ownedDataPath string
	personLookup  *personRegistryLookup
	head          hostedQueryHead
	catalog       *hostedQueryCatalog
	image         *hostedQueryImage
	idle          chan struct{}
	revoke        func()
	invalidated   bool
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
	if p.query.revoke != nil {
		p.query.revoke()
	}
	err := p.DB.Close()
	p.query.image.remove()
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

func (s *DuckLakeStore) lookupHostedQueryHead(ctx context.Context, project string) (hostedQueryHead, error) {
	registry, ok := s.registry.(*postgresNativeRegistry)
	if !ok || project == "" || len(project) > 1000 {
		return hostedQueryHead{}, ErrHostedProjectNotReady
	}
	ctx, cancel := registry.metadataContext(ctx)
	defer cancel()
	key := ProjectWriteKey{SourceID: registry.source, ProjectID: project}
	catalogID := SharedNativeCatalogID(key.SourceID, key.ProjectID)
	schema := SharedNativeSchema(catalogID)
	head := hostedQueryHead{scope: HostedProjectScope{Key: key, CatalogID: catalogID}}
	var stream sql.NullString
	var ready, deleted, identityReady, open bool
	var snapshot sql.NullInt64
	var snapshotTime sql.NullTime
	var schemaVersion, nextCatalogID, nextFileID sql.NullInt64
	err := registry.db.QueryRowContext(ctx, `
SELECT p.ready<>0,p.deleted<>0,h.stream_id,h.state IS NOT DISTINCT FROM 'open',
       coalesce(h.identity_ready,false),latest.snapshot_id,latest.snapshot_time,
       latest.schema_version,latest.next_catalog_id,latest.next_file_id,`+hostedQuerySettingsSQL(schema)+`
FROM pc_native_projects p
JOIN pc_native_sources n USING(source_id)
LEFT JOIN pc_native_hosted_streams h USING(source_id,project_id,catalog_id)
LEFT JOIN LATERAL (
 SELECT snapshot_id,snapshot_time,schema_version,next_catalog_id,next_file_id
 FROM `+schema+`.ducklake_snapshot ORDER BY snapshot_id DESC LIMIT 1
) latest ON true
WHERE p.source_id=$1 AND p.project_id=$2 AND p.catalog_id=$3 AND n.fingerprint=$4 AND n.encrypted=$5`,
		pgx.QueryExecModeExec, key.SourceID, project, catalogID, registry.fingerprint, s.Config.Encrypted).Scan(
		&ready, &deleted, &stream, &open, &identityReady, &snapshot, &snapshotTime,
		&schemaVersion, &nextCatalogID, &nextFileID, &head.settings)
	if err != nil {
		var pg *pgconn.PgError
		if errors.Is(err, sql.ErrNoRows) || errors.As(err, &pg) && pg.Code == "42P01" {
			return hostedQueryHead{}, ErrHostedProjectNotReady
		}
		return hostedQueryHead{}, err
	}
	if deleted {
		return hostedQueryHead{}, errSharedNativeDeleted
	}
	if !ready || !identityReady || !stream.Valid || stream.String == "" ||
		!snapshot.Valid || !snapshotTime.Valid || !schemaVersion.Valid || !nextCatalogID.Valid || !nextFileID.Valid ||
		snapshot.Int64 < 0 || head.settings == "" {
		return hostedQueryHead{}, ErrHostedProjectNotReady
	}
	if !open {
		return hostedQueryHead{}, ErrProjectWriteSealed
	}
	head.scope.StreamID = stream.String
	head.snapshot = snapshot.Int64
	head.witness = directSnapshot{id: snapshot.Int64, time: snapshotTime.Time.UTC(), schemaVersion: schemaVersion.Int64,
		nextCatalogID: nextCatalogID.Int64, nextFileID: nextFileID.Int64}
	return head, nil
}

func (r *HostedReader) leaseDuckLakeQuery(ctx context.Context, project string) (*ProjectLake, func(), error) {
	HostedQueryPhase(ctx, "project_scope_lookup", 0)
	head, err := r.store.lookupHostedQueryHead(ctx, project)
	if err != nil {
		if errors.Is(err, ErrHostedProjectNotReady) || errors.Is(err, ErrProjectWriteSealed) || errors.Is(err, errSharedNativeDeleted) {
			r.store.invalidateHostedQuery(ctx, project)
		}
		if errors.Is(err, ErrHostedProjectNotReady) {
			// Restored catalogs predating the registry stream still use its
			// existing discovery and migration path.
			return r.lease(ctx, project)
		}
		return nil, nil, err
	}
	HostedQueryPhase(ctx, "engine_lease", 0)
	p, release, err := r.store.leaseHostedQueryEngine(ctx, head, false)
	if err != nil {
		if errors.Is(err, errHostedQueryCacheUnavailable) && ctx.Err() == nil {
			HostedQueryPhase(ctx, "catalog_cache_fallback", 0)
			return r.lease(ctx, project)
		}
		return nil, nil, err
	}
	return p, func() {
		HostedQueryPhase(ctx, "engine_release", p.engineID)
		release()
	}, nil
}

var errHostedQueryCacheUnavailable = errors.New("hosted query cache unavailable")

func (s *DuckLakeStore) invalidateHostedQuery(ctx context.Context, project string) {
	s.queryOwned.invalidate(project)
	if s.Mu.Lock(ctx) != nil {
		return
	}
	defer s.Mu.Unlock()
	key := hostedQueryEngineKey(project)
	if p := s.Projects[key]; p != nil {
		p.query.invalidated = true
		if len(p.leases) == 0 {
			_ = s.closeIdleProjectLocked(key, false)
		}
	}
	if pending := s.opening[key]; pending != nil {
		pending.queryInvalidated = true
	}
	s.queryImages.take(project).remove()
}

func (s *DuckLakeStore) leaseHostedQueryEngine(ctx context.Context, head hostedQueryHead, owned bool) (*ProjectLake, func(), error) {
	key := hostedQueryEngineKey(head.scope.Key.ProjectID)
	var recheckedAgainst hostedQueryHead
	for {
		HostedQueryPhase(ctx, "engine_registry_lookup", 0)
		if err := s.Mu.Lock(ctx); err != nil {
			return nil, nil, err
		}
		if s.closed {
			s.Mu.Unlock()
			return nil, nil, errors.New("DuckLake is closed")
		}
		if pending := s.opening[key]; pending != nil {
			s.Mu.Unlock()
			HostedQueryPhase(ctx, "engine_open_wait", 0)
			if err := waitHostedQueryEngine(ctx, pending.done); err != nil {
				return nil, nil, err
			}
			if pending.queryInvalidated {
				return nil, nil, errHostedQueryCacheUnavailable
			}
			if pending.err != nil && !pending.warming && !errors.Is(pending.err, context.Canceled) && !errors.Is(pending.err, context.DeadlineExceeded) {
				return nil, nil, pending.err
			}
			continue
		}

		p := s.Projects[key]
		if p != nil && p.query.invalidated {
			s.Mu.Unlock()
			return nil, nil, errHostedQueryCacheUnavailable
		}
		if p != nil && p.query.owned == owned && p.query.head == head {
			HostedQueryPhase(ctx, "catalog_cache_hit", p.engineID)
			release, err := s.leaseResidentProjectLocked(p)
			s.Mu.Unlock()
			if err != nil {
				return nil, nil, err
			}
			s.observeHostedEngine(hostedEngineWarm)
			return p, release, nil
		}
		if !owned && p != nil && !p.query.owned && p.query.head.scope == head.scope &&
			p.query.head.snapshot > head.snapshot && p.query.head != recheckedAgainst {
			// Another reader may have published a newer head while we waited.
			// Recheck before closing its engine or accepting a restored head.
			recheckedAgainst = p.query.head
			s.Mu.Unlock()
			HostedQueryPhase(ctx, "project_scope_lookup", 0)
			current, err := s.lookupHostedQueryHead(ctx, head.scope.Key.ProjectID)
			if err != nil {
				return nil, nil, err
			}
			head = current
			continue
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
			if err := s.closeIdleProjectLocked(oldest, true); err != nil {
				s.Mu.Unlock()
				return nil, nil, err
			}
		}
		pending := &projectOpening{done: make(chan struct{})}
		s.opening[key] = pending
		var image *hostedQueryImage
		if !owned && (p == nil || p.query.catalog == nil) {
			image = s.queryImages.take(head.scope.Key.ProjectID)
		}
		delete(s.Projects, key)
		s.Mu.Unlock()

		previous := p
		p, err := s.refreshHostedQueryEngine(ctx, p, head, image, owned)
		_ = s.Mu.Lock(context.Background())
		err = s.completeHostedQueryOpenLocked(key, pending, p, err)
		if err != nil {
			s.Mu.Unlock()
			return nil, nil, err
		}
		release := s.addProjectLease(p)
		s.Mu.Unlock()
		HostedQueryPhase(ctx, "engine_publish", p.engineID)
		if p == previous {
			s.observeHostedEngine(hostedEngineWarm)
		} else {
			s.observeHostedEngine(hostedEngineCold)
		}
		return p, release, nil
	}
}

// The store lock is held on entry and return. Keep the reservation until a
// concurrent invalidation has finished closing the discarded engine.
func (s *DuckLakeStore) completeHostedQueryOpenLocked(key string, pending *projectOpening, p *ProjectLake, err error) error {
	if pending.queryInvalidated {
		err = errHostedQueryCacheUnavailable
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

func (s *DuckLakeStore) refreshHostedQueryEngine(ctx context.Context, p *ProjectLake, head hostedQueryHead, image *hostedQueryImage, owned bool) (*ProjectLake, error) {
	if p != nil && (p.query.owned != owned || owned && p.query.head.scope.StreamID != "" && p.query.head.scope != head.scope) {
		_ = p.close()
		p = nil
	}
	if owned {
		if p == nil {
			var err error
			p, err = s.prepareHostedQueryEngine(ctx, head.scope.Key.ProjectID, true)
			if err != nil {
				return nil, err
			}
		}
		if p.query.ownedDataPath == "" {
			if err := s.attachQueryOwnedEngine(ctx, p, head.scope); err != nil {
				_ = p.close()
				return nil, err
			}
		}
		p.query.head = head
		return p, nil
	}
	if p != nil && p.query.catalog != nil {
		previous := p.query.head
		// DuckLake caches table statistics by the next file ID. A whole-file
		// delete can change those statistics without advancing that ID.
		if previous.scope == head.scope && previous.settings == head.settings && previous.snapshot < head.snapshot &&
			previous.witness.schemaVersion == head.witness.schemaVersion && previous.witness.nextFileID < head.witness.nextFileID &&
			previous.witness.time.Before(head.witness.time) {
			HostedQueryPhase(ctx, "catalog_cache_refresh", p.engineID)
			if err := p.query.catalog.refresh(ctx, p.DB, head); err != nil {
				_ = p.close()
				if ctx.Err() != nil {
					return nil, ctx.Err()
				}
				return nil, errHostedQueryCacheUnavailable
			}
			p.query.head = head
			return p, nil
		}
		_ = p.close()
		p = nil
	}
	if image != nil && image.head != head {
		image.remove()
		image = nil
	}
	var err error
	if p == nil {
		p, err = s.prepareHostedQueryEngine(ctx, head.scope.Key.ProjectID, false)
		if err != nil {
			image.remove()
		}
	}
	if err == nil {
		err = s.attachHostedQueryEngine(ctx, p, head, image)
		if err != nil {
			_ = p.close()
		}
	}
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var newerSchema *buildinfo.NewerSchemaError
		if errors.As(err, &newerSchema) {
			return nil, fmt.Errorf("%w: %w", errHostedQueryCacheUnavailable, newerSchema)
		}
		return nil, errHostedQueryCacheUnavailable
	}
	return p, nil
}

func (s *DuckLakeStore) prepareHostedQueryEngine(ctx context.Context, project string, owned bool) (*ProjectLake, error) {
	p := &ProjectLake{
		directory: filepath.Join(s.ProjectDirectory(project), "query"), projectID: project,
		shared: true, sharedStore: s, engineID: hostedQueryEngineIDs.Add(1),
		leases: make(map[*projectLease]struct{}), lastUsed: time.Now(), query: &hostedQueryEngine{},
	}
	HostedQueryPhase(ctx, "engine_open", p.engineID)
	if owned {
		return s.prepareQueryOwnedEngine(ctx, p)
	}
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
	if s.queryParquet != nil {
		if _, err := db.ExecContext(ctx, "LOAD httpfs"); err != nil {
			_ = p.close()
			return nil, err
		}
	}
	return p, nil
}

func (s *DuckLakeStore) attachHostedQueryEngine(ctx context.Context, p *ProjectLake, head hostedQueryHead, image *hostedQueryImage) error {
	project, db := p.projectID, p.DB
	reuse := image != nil
	if image == nil {
		image = s.queryImages.allocate()
	}
	p.query.image = image
	HostedQueryPhase(ctx, "engine_attach", p.engineID)
	if err := os.MkdirAll(p.directory, 0700); err != nil {
		return err
	}
	dataPath := s.Remote.projectPath(project)
	allowedPaths := "[]"
	var publishSizes func(map[string]int64)
	if s.queryParquet == nil {
		caFile, err := s.Remote.Configure(ctx, db, project)
		if err != nil {
			return err
		}
		if caFile != "" {
			allowedPaths = "[" + LakeLiteral(caFile) + "]"
		}
	} else {
		var bearer string
		var err error
		dataPath, bearer, p.query.revoke, publishSizes, err = s.queryParquet.register(head.scope)
		if err != nil {
			return err
		}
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
	if reuse {
		HostedQueryPhase(ctx, "catalog_cache_hit", p.engineID)
	} else {
		HostedQueryPhase(ctx, "catalog_cache_fill", p.engineID)
	}
	catalog, err := newHostedQueryCatalog(ctx, db, s, head, dataPath, publishSizes, image)
	if err != nil {
		return err
	}
	HostedQueryPhase(ctx, "engine_attach", p.engineID)
	if _, err := lakeCatalogVersion(ctx, db, false); err != nil {
		return err
	}
	var identity string
	if err := db.QueryRowContext(ctx, "SELECT id FROM lake.catalog_identity").Scan(&identity); err != nil || identity != head.scope.CatalogID {
		return errors.New("DuckLake project catalog identity changed")
	}
	for _, sql := range []string{
		duckLakeEventsView,
		"SET allowed_directories=[" + LakeLiteral(p.directory+string(os.PathSeparator)) + "," + LakeLiteral(dataPath) + "]",
		"SET allowed_paths=" + allowedPaths,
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
	p.query.catalog, p.query.head = catalog, head
	return nil
}
