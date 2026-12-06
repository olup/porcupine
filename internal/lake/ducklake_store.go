package lake

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/olup/porcupine/internal/apierr"
	"github.com/olup/porcupine/internal/buildinfo"
	"github.com/olup/porcupine/internal/event"
	"github.com/olup/porcupine/internal/syncx"
	"github.com/olup/porcupine/internal/workermemory"
	"golang.org/x/sync/semaphore"
)

type DuckLakeStore struct {
	liveClock        func() time.Time
	Root             string
	Config           DuckLakeConfig
	Registry         *sql.DB
	registry         nativeRegistry
	registryInfo     os.FileInfo
	owner            *os.File
	Mu               syncx.ContextMutex
	cleanup          syncx.ContextMutex
	maintaining      string // Project protected by hosted maintenance without a resident engine lease.
	Projects         map[string]*ProjectLake
	closed           bool
	Remote           *DuckLakeObjectStore
	opening          map[string]*projectOpening
	deletion         syncx.ContextMutex
	deletionActive   bool
	checkpointActive int
	backupPins       map[string]int
	SharedCatalog    *sql.DB
	memoryBudget     workermemory.Budget
	privateEngines   int
	directBuffers    *semaphore.Weighted
	directPUTSlots   chan struct{}
	queryParquet     *hostedQueryParquetCache
	queryImages      *hostedQueryImages
	queryOwned       *queryOwnedMetadata
	engineMetrics    atomic.Pointer[hostedEngineMetrics]
	importReceipts   importReceiptCache

	privateCompactionBytes int64 // native closed-period preparation, guarded by Mu

	// cacheBudget bounds the external file cache bytes that resident engines
	// last reported together. Zero disables the check.
	cacheBudget int64

	cleanupWaitingLoggedAt atomic.Int64
}

type ProjectLake struct {
	maintenancePending atomic.Bool
	DB                 *sql.DB
	write              syncx.ContextMutex
	maintenance        syncx.ContextMutex
	directory          string
	catalogInfo        os.FileInfo
	leases             map[*projectLease]struct{}
	leasesStarted      uint64
	lastUsed           time.Time
	cachedBytes        int64
	idleMemoryBytes    int64
	shared             bool
	sharedStore        *DuckLakeStore
	projectID          string
	engineID           uint64
	query              *hostedQueryEngine
}

type projectLease struct{ started time.Time }
type projectOpening struct {
	done             chan struct{}
	err              error
	queryInvalidated bool
	warming          bool
}

func NewDuckLake(config DuckLakeConfig) (*DuckLakeStore, error) {
	if err := ValidateSharedNativeConfig(&config); err != nil {
		return nil, err
	}
	remoteConfig, err := NormalizeDuckLakeS3(config.S3)
	if err != nil {
		return nil, err
	}
	config.S3 = remoteConfig
	if err := NormalizeDuckLakeCleanup(&config); err != nil {
		return nil, err
	}
	if config.Directory == "" {
		return nil, errors.New("DuckLake directory is required")
	}
	if err := config.ApplyResourceDefaults(); err != nil {
		return nil, err
	}
	var budget workermemory.Budget
	if config.Hosted {
		budget = workermemory.Detect().Capped(int64(config.HostedJobMemoryMB) << 20)
		maxEngineMB := int((budget.EngineBytes() - hostedEngineOverhead) >> 20)
		if maxEngineMB < 64 {
			return nil, errors.New("hosted worker memory limit cannot accommodate a DuckDB engine")
		}
		config.MemoryLimitMB = min(config.MemoryLimitMB, maxEngineMB)
		if config.HostedJobMemoryMB > 0 && config.QueryParquetCacheMB != DisableDuckLakeQueryParquetCache {
			// File cache pages can be charged to the parent cgroup even though
			// the child has its own RSS watchdog. Leave headroom for Go and
			// native allocations instead of counting only DuckDB's memory.
			cacheLimitMB := min(config.MemoryLimitMB, int(budget.EngineBytes()/4>>20))
			if config.QueryParquetCacheMB == 0 {
				config.QueryParquetCacheMB = cacheLimitMB
			} else {
				config.QueryParquetCacheMB = min(config.QueryParquetCacheMB, cacheLimitMB)
			}
		}
	}
	root, err := filepath.Abs(config.Directory)
	if err != nil {
		return nil, err
	}
	if err = os.MkdirAll(root, 0700); err != nil {
		return nil, err
	}
	root, err = filepath.EvalSymlinks(root)
	if err != nil {
		return nil, err
	}
	if !syncx.FileLockSupported() {
		return nil, errors.New("DuckLake requires supported local file locking")
	}
	owner, err := os.OpenFile(filepath.Join(root, ".writer.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err = lockWriter(owner); err != nil {
		owner.Close()
		return nil, errors.New("DuckLake directory already has a writer")
	}
	if err := resetImportScratch(root); err != nil {
		owner.Close()
		return nil, err
	}
	s := &DuckLakeStore{Root: root, Config: config, owner: owner, Projects: make(map[string]*ProjectLake), opening: make(map[string]*projectOpening)}
	s.memoryBudget = budget
	s.directPUTSlots = make(chan struct{}, directGroupUploadWorkers)
	if config.Hosted {
		s.directBuffers = semaphore.NewWeighted(budget.FlushBytes())
	} else if config.S3 != nil && config.MaxOpenProjects > DuckLakeCacheBudgetEngines {
		s.cacheBudget = int64(DuckLakeCacheBudgetEngines*config.MemoryLimitMB) << 20
	}
	fail := func(err error) (*DuckLakeStore, error) {
		if s.queryParquet != nil {
			_ = s.queryParquet.Close()
		}
		if s.SharedCatalog != nil {
			s.SharedCatalog.Close()
		}
		if s.Remote != nil {
			s.Remote.transport.CloseIdleConnections()
		}
		if s.Registry != nil {
			s.Registry.Close()
		}
		owner.Close()
		return nil, err
	}
	if config.PostgresURL != "" {
		// An old owner-local registry can hide the only pending cleanup or
		// journal inventory. It requires an explicit offline cutover.
		if _, err := os.Lstat(filepath.Join(root, "registry.sqlite")); err == nil || !errors.Is(err, os.ErrNotExist) {
			return fail(errors.New("owner-local native registry requires explicit offline inventory and cutover"))
		}
		if err := s.initializeSharedNative(context.Background()); err != nil {
			return fail(err)
		}
	} else {
		registryPath := filepath.Join(root, "registry.sqlite")
		registry, err := sql.Open("sqlite", registryPath+"?_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)&_pragma=busy_timeout(5000)")
		if err != nil {
			return fail(err)
		}
		registry.SetMaxOpenConns(1)
		s.Registry = registry
		s.registry = &sqliteNativeRegistry{db: registry}
		if err = migrateSQLiteNativeRegistry(context.Background(), registry); err != nil {
			return fail(err)
		}
		var count int
		if err = registry.QueryRow("SELECT count(*) FROM source").Scan(&count); err != nil || count > 1 {
			return fail(errors.New("invalid DuckLake source registry"))
		}
		if count == 0 {
			source := config.SharedSourceID
			if source == "" {
				source = event.NewID()
			}
			if _, err = registry.Exec("INSERT INTO source(id) VALUES(?)", source); err != nil {
				return fail(err)
			}
		}
		if err := pinSQLiteNativeEncryption(context.Background(), registry, config.Encrypted); err != nil {
			return fail(err)
		}
		if err := pinDuckLakeStorage(context.Background(), registry, root, config.S3); err != nil {
			return fail(err)
		}
		if _, err = registry.Exec("UPDATE cleanup_progress SET state='interrupted',failed=1,next_attempt=0 WHERE state='running'"); err != nil {
			return fail(err)
		}
		if err = os.Chmod(registryPath, 0600); err != nil {
			return fail(err)
		}
		s.registryInfo, err = os.Stat(registryPath)
		if err != nil {
			return fail(err)
		}
		if err := removeAbandonedCheckpoints(root); err != nil {
			return fail(err)
		}
	}
	if config.S3 != nil {
		source, err := s.registry.sourceID(context.Background())
		if err != nil {
			return fail(err)
		}
		s.Remote, err = newDuckLakeObjectStore(context.Background(), *config.S3, source)
		if err != nil {
			return fail(err)
		}
	}
	if config.Hosted && s.Remote != nil && config.QueryParquetCacheMB != DisableDuckLakeQueryParquetCache {
		s.queryParquet, err = newHostedQueryParquetCacheBudget(root, s.Remote, int64(config.QueryParquetCacheMB)<<20, config.QueryParquetCachePercent)
		if err != nil {
			slog.Warn("hosted query disk cache unavailable")
		}
	}
	if config.Hosted && s.SharedCatalog != nil && s.Remote != nil {
		s.queryImages, err = newHostedQueryImages(root, config.Encrypted)
		if err != nil {
			slog.Warn("hosted query catalog disk cache unavailable")
		}
	}
	if config.QueryOwnedMetadataEnabled() && s.queryParquet != nil {
		s.startQueryOwnedMetadata()
	}
	processExtensions.prepare(s.duckDBExtensions())
	return s, nil
}

// lockWriter takes the exclusive writer lock. A process that is forking may
// briefly share the previous owner's lock description, so a busy lock is
// retried for a short time before another writer is assumed.
func lockWriter(owner *os.File) error {
	deadline := time.Now().Add(2 * time.Second)
	for {
		err := syncx.FileLock(owner, true)
		if err == nil || !syncx.FileLockBusy(err) || time.Now().After(deadline) {
			return err
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (s *DuckLakeStore) SourceID(ctx context.Context) (string, error) {
	if err := s.Mu.Lock(ctx); err != nil {
		return "", err
	}
	defer s.Mu.Unlock()
	id, err := s.sourceIDLocked(ctx)
	if err != nil {
		return "", err
	}
	return id, nil
}

func (s *DuckLakeStore) sourceIDLocked(ctx context.Context) (string, error) {
	if s.closed {
		return "", errors.New("DuckLake is closed")
	}
	if s.SharedCatalog == nil {
		info, err := os.Stat(filepath.Join(s.Root, "registry.sqlite"))
		if err != nil || !os.SameFile(info, s.registryInfo) {
			return "", errors.New("DuckLake source registry changed")
		}
	}
	id, err := s.registry.sourceID(ctx)
	if err != nil || id == "" {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		return "", errors.New("DuckLake source unavailable")
	}
	return id, nil
}

func (s *DuckLakeStore) ProjectDirectory(project string) string {
	return filepath.Join(s.Root, projectLakeDigest(project))
}

func (s *DuckLakeStore) LeaseProject(ctx context.Context, project string) (*ProjectLake, func(), error) {
	if project == "" || len(project) > 1000 {
		return nil, nil, errors.New("invalid DuckLake project")
	}
	if err := s.Mu.Lock(ctx); err != nil {
		return nil, nil, err
	}
	defer s.Mu.Unlock()
	return s.leaseProjectLocked(ctx, project)
}

// Caller holds s.mu on entry and return. Cold initialization reserves its
// engine slot, then releases the mutex during credential/file/network work.
func (s *DuckLakeStore) leaseProjectLocked(ctx context.Context, project string) (*ProjectLake, func(), error) {
	return s.leaseProjectModeLocked(ctx, project, leaseAnyProject)
}

type projectLeaseMode uint8

const (
	leaseAnyProject projectLeaseMode = iota
	leaseExistingProject
	leaseExistingQueryProject
)

func (s *DuckLakeStore) leaseProjectModeLocked(ctx context.Context, project string, mode projectLeaseMode) (*ProjectLake, func(), error) {
	existingOnly := mode != leaseAnyProject
	if _, err := s.sourceIDLocked(ctx); err != nil {
		return nil, nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if existingOnly {
		HostedQueryPhase(ctx, "engine_registry_lookup", 0)
		if _, err := s.existingHostedRecord(ctx, project); err != nil {
			return nil, nil, err
		}
	} else if s.SharedCatalog != nil {
		if _, _, err := s.sharedNativeProject(ctx, project); err != nil {
			return nil, nil, err
		}
	}
	deleting, err := s.registry.deleting(ctx, project)
	if err != nil {
		return nil, nil, err
	}
	if deleting {
		return nil, nil, errors.New("DuckLake project deletion is in progress")
	}
	if pending := s.opening[project]; pending != nil {
		HostedQueryPhase(ctx, "engine_open_wait", 0)
		s.Mu.Unlock()
		select {
		case <-ctx.Done():
		case <-pending.done:
		}
		_ = s.Mu.Lock(context.Background())
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		if pending.err != nil {
			return nil, nil, pending.err
		}
		return s.leaseProjectModeLocked(ctx, project, mode)
	}
	if p := s.Projects[project]; p != nil {
		HostedQueryPhase(ctx, "engine_reservation", p.engineID)
		if s.SharedCatalog == nil {
			info, err := os.Stat(filepath.Join(p.directory, "catalog.ducklake"))
			if err != nil || !os.SameFile(info, p.catalogInfo) {
				return nil, nil, errors.New("DuckLake project catalog changed")
			}
		}
		release, err := s.leaseResidentProjectLocked(p)
		if err != nil {
			return nil, nil, err
		}
		if mode == leaseExistingQueryProject {
			s.observeHostedEngine(hostedEngineWarm)
		}
		return p, release, nil
	}
	if err := s.reserveHostedEngineLocked(nil, s.Config.Hosted); err != nil {
		return nil, nil, err
	}
	if len(s.Projects)+len(s.opening) >= s.Config.MaxOpenProjects {
		oldest := s.oldestIdleProjectLocked(nil, s.Config.Hosted)
		if oldest == "" {
			if s.Config.Hosted {
				return nil, nil, ErrHostedEngineMemory
			}
			return nil, nil, apierr.Detailed(429, "active_project_limit", "DuckLake active project limit reached", "Retry after active project work finishes. The deployment operator can adjust the resident-project limit if memory allows.", "")
		}
		if err := s.closeIdleProjectLocked(oldest, true); err != nil {
			return nil, nil, err
		}
	}
	pending := &projectOpening{done: make(chan struct{})}
	s.opening[project] = pending
	s.Mu.Unlock()
	HostedQueryPhase(ctx, "engine_open", 0)
	p, err := s.openProjectMode(ctx, project, nil, existingOnly)
	if p != nil {
		HostedQueryPhase(ctx, "engine_publish", p.engineID)
	}
	_ = s.Mu.Lock(context.Background())
	delete(s.opening, project)
	pending.err = err
	defer close(pending.done)
	if err != nil {
		return nil, nil, err
	}
	if _, err := s.sourceIDLocked(ctx); err != nil {
		p.DB.Close()
		pending.err = err
		return nil, nil, err
	}
	s.Projects[project] = p
	if mode == leaseExistingQueryProject {
		s.observeHostedEngine(hostedEngineCold)
	}
	return p, s.addProjectLease(p), nil
}

// Caller holds s.mu. Each lease records its own start so continuous traffic
// does not keep the history horizon pinned after an older reader finishes.
func (s *DuckLakeStore) addProjectLease(p *ProjectLake) func() {
	lease := &projectLease{started: time.Now()}
	p.leases[lease] = struct{}{}
	if s.Config.Hosted {
		p.leasesStarted++
		return func() { s.releaseHostedEngineLease(p, lease) }
	}
	return func() {
		cached := int64(-1)
		if s.cacheBudget > 0 {
			cached = externalCacheBytes(p.DB)
		}
		_ = s.Mu.Lock(context.Background())
		delete(p.leases, lease)
		p.lastUsed = time.Now()
		p.notifyIdle()
		if cached >= 0 {
			p.cachedBytes = cached
			s.trimEngineCachesLocked()
		}
		s.Mu.Unlock()
	}
}

// externalCacheBytes reports the engine's cached remote Parquet blocks, or -1.
// The sealed configuration cannot shrink this cache, and DuckDB keeps it
// until the engine's own memory limit forces eviction.
func externalCacheBytes(db *sql.DB) int64 {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	var cached int64
	if db.QueryRowContext(ctx, "SELECT COALESCE(sum(memory_usage_bytes), 0)::BIGINT FROM duckdb_memory() WHERE tag='EXTERNAL_FILE_CACHE'").Scan(&cached) != nil {
		return -1
	}
	return cached
}

// Caller holds s.Mu. While the reported caches exceed the budget, close the
// idle engine with the largest cache. Its next lease reopens it.
func (s *DuckLakeStore) trimEngineCachesLocked() {
	var total int64
	for _, p := range s.Projects {
		total += p.cachedBytes
	}
	for total > s.cacheBudget {
		largest := ""
		for id, p := range s.Projects {
			if len(p.leases) == 0 && p.cachedBytes > 0 && (largest == "" || p.cachedBytes > s.Projects[largest].cachedBytes) {
				largest = id
			}
		}
		if largest == "" {
			return
		}
		total -= s.Projects[largest].cachedBytes
		_ = s.Projects[largest].DB.Close()
		delete(s.Projects, largest)
	}
}

func LakeLiteral(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

func (s *DuckLakeStore) openProject(ctx context.Context, project string) (*ProjectLake, error) {
	return s.openProjectInitialized(ctx, project, nil)
}

// The offline restore initializer runs only while creating a fresh catalog,
// before its configuration is sealed or published through opening reservations.
func (s *DuckLakeStore) openProjectInitialized(ctx context.Context, project string, initialize func(context.Context, *sql.DB) error, extensions ...string) (*ProjectLake, error) {
	return s.openProjectEngine(ctx, project, initialize, false, false, extensions...)
}

func (s *DuckLakeStore) openProjectMode(ctx context.Context, project string, initialize func(context.Context, *sql.DB) error, existingOnly bool) (*ProjectLake, error) {
	return s.openProjectEngine(ctx, project, initialize, existingOnly, false)
}

func (s *DuckLakeStore) openProjectEngine(ctx context.Context, project string, initialize func(context.Context, *sql.DB) error, existingOnly, maintenanceOnly bool, extraExtensions ...string) (*ProjectLake, error) {
	var engineID uint64
	if s.SharedCatalog != nil {
		engineID = hostedQueryEngineIDs.Add(1)
		HostedQueryPhase(ctx, "engine_open", engineID)
	}
	directory := s.ProjectDirectory(project)
	var catalogID string
	var ready bool
	var err error
	if existingOnly {
		var record nativeProjectRecord
		record, err = s.existingHostedRecord(ctx, project)
		catalogID, ready = record.CatalogID, record.Ready
	} else if s.SharedCatalog != nil {
		if initialize != nil {
			return nil, errors.New("offline native restore is unavailable for shared catalogs")
		}
		finish, lockErr := s.sharedNativeInitialization(ctx, project)
		if lockErr != nil {
			return nil, lockErr
		}
		defer finish()
		catalogID, ready, err = s.sharedNativeProject(ctx, project)
	} else {
		var record nativeProjectRecord
		record, err = s.registry.ensure(ctx, project)
		catalogID, ready = record.CatalogID, record.Ready
	}
	if err != nil {
		return nil, err
	}
	if ready && initialize != nil {
		return nil, errors.New("restore initializer requires a fresh project catalog")
	}
	catalog := filepath.Join(directory, "catalog.ducklake")
	if ready && s.SharedCatalog == nil {
		if _, err := os.Stat(catalog); err != nil {
			return nil, errors.New("DuckLake project catalog is missing")
		}
	}
	if err := os.MkdirAll(directory, 0700); err != nil {
		return nil, err
	}
	// DuckDB 2.0.0 can deadlock aborting async COPY writes (duckdb/duckdb@de37cee9).
	db, err := openDuckDB(ctx, "?async_threads=0", append(s.duckDBExtensions(), extraExtensions...)...)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(4)
	if maintenanceOnly {
		db.SetMaxOpenConns(1)
	}
	fail := func(err error) (*ProjectLake, error) {
		db.Close()
		if s.Remote != nil {
			var newerSchema *buildinfo.NewerSchemaError
			if errors.As(err, &newerSchema) {
				return nil, newerSchema
			}
			var configurationError *analyticalS3ConfigurationError
			if errors.As(err, &configurationError) {
				return nil, configurationError
			}
			return nil, analyticalS3Error(ctx)
		}
		return nil, err
	}
	if _, err = db.ExecContext(ctx, "LOAD ducklake"); err != nil {
		if _, err = db.ExecContext(ctx, "INSTALL ducklake; LOAD ducklake"); err != nil {
			return fail(errors.New("DuckLake extension is unavailable"))
		}
	}
	if maintenanceOnly {
		if _, err = db.ExecContext(ctx, "SET ducklake_max_retry_count=0"); err != nil {
			return fail(err)
		}
	}
	if s.SharedCatalog != nil {
		if _, err := db.ExecContext(ctx, "LOAD postgres"); err != nil {
			if _, err := db.ExecContext(ctx, "INSTALL postgres; LOAD postgres"); err != nil {
				return fail(errors.New("DuckLake PostgreSQL extension is unavailable"))
			}
		}
	}
	dataPath := filepath.Join(directory, "files")
	caFile := ""
	if s.Remote != nil {
		if _, err := db.ExecContext(ctx, "SET allow_persistent_secrets=false"); err != nil {
			return fail(err)
		}
		caFile, err = s.Remote.Configure(ctx, db, project)
		if err != nil {
			return fail(err)
		}
		dataPath = s.Remote.projectPath(project)
	}
	if s.SharedCatalog != nil {
		if err := s.ConfigureSharedPostgres(ctx, db); err != nil {
			return fail(err)
		}
	}
	if s.Config.Encrypted && s.Remote == nil {
		// httpfs supplies the cryptographic writer for local Parquet too.
		if _, err := db.ExecContext(ctx, "LOAD httpfs"); err != nil {
			if _, err := db.ExecContext(ctx, "INSTALL httpfs; LOAD httpfs"); err != nil {
				return fail(errors.New("DuckLake encryption requires the httpfs extension"))
			}
		}
	}
	attach := "ATTACH " + LakeLiteral("ducklake:"+catalog) + " AS lake (DATA_PATH " + LakeLiteral(dataPath) +
		", ENCRYPTED " + strconv.FormatBool(s.Config.Encrypted) + ", CREATE_IF_NOT_EXISTS " + strconv.FormatBool(!ready && !existingOnly)
	if s.Config.Encrypted {
		attach += ", DATA_INLINING_ROW_LIMIT 0"
	}
	attach += ")"
	if s.SharedCatalog != nil {
		attach = s.sharedNativeAttach(dataPath, catalogID, !ready && !existingOnly)
	}
	for _, statement := range []string{
		fmt.Sprintf("SET memory_limit='%dMiB'", s.Config.MemoryLimitMB),
		fmt.Sprintf("SET threads=%d", s.Config.Threads),
		"SET TimeZone='UTC'",
		"SET temp_directory=" + LakeLiteral(filepath.Join(directory, "temp")),
		"SET max_temp_directory_size='256MiB'",
	} {
		if _, err = db.ExecContext(ctx, statement); err != nil {
			return fail(err)
		}
	}
	if s.SharedCatalog != nil {
		HostedQueryPhase(ctx, "engine_attach_postgres", engineID)
	}
	if _, err = db.ExecContext(ctx, attach); err != nil {
		return fail(err)
	}
	if s.SharedCatalog != nil {
		HostedQueryPhase(ctx, "engine_validate_catalog", engineID)
	}
	if existingOnly {
		err = validateExistingHostedCatalog(ctx, db, catalogID)
	} else {
		_, err = lakeCatalogVersion(ctx, db, !ready)
	}
	if err != nil {
		return fail(err)
	}
	if (s.SharedCatalog != nil || s.Config.Encrypted) && !existingOnly {
		if _, err = db.ExecContext(ctx, "CALL ducklake_set_option('lake','data_inlining_row_limit','0')"); err != nil {
			return fail(err)
		}
	}
	createSharedBase := s.SharedCatalog != nil && !ready
	if ready && !existingOnly {
		var actual string
		if err = db.QueryRowContext(ctx, "SELECT id FROM lake.catalog_identity").Scan(&actual); err != nil || actual != catalogID {
			return fail(errors.New("DuckLake project catalog identity changed"))
		}
	} else if !ready {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return fail(err)
		}
		if _, err = tx.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS lake.catalog_identity(id VARCHAR)"); err != nil {
			tx.Rollback()
			return fail(err)
		}
		var actual string
		err = tx.QueryRowContext(ctx, "SELECT id FROM lake.catalog_identity").Scan(&actual)
		if errors.Is(err, sql.ErrNoRows) {
			_, err = tx.ExecContext(ctx, "INSERT INTO lake.catalog_identity VALUES(?)", catalogID)
		} else if err == nil && actual != catalogID {
			err = errors.New("DuckLake project catalog identity changed")
		}
		if err != nil {
			tx.Rollback()
			return fail(err)
		}
		if createSharedBase {
			// Commit the initial shared tables with the catalog identity in one snapshot.
			if _, err = tx.ExecContext(ctx, duckLakeSchema); err != nil {
				tx.Rollback()
				return fail(err)
			}
		}
		if err = tx.Commit(); err != nil {
			return fail(err)
		}
	}
	if !existingOnly {
		if !createSharedBase {
			if _, err = db.ExecContext(ctx, duckLakeSchema); err != nil {
				return fail(err)
			}
		}
		if err = migrateLakeCatalog(ctx, db); err != nil {
			return fail(err)
		}
		if s.SharedCatalog != nil {
			if _, err = db.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS lake.project_write_guard AS SELECT 1::INTEGER AS id, 0::UBIGINT AS generation, false AS deleted"); err != nil {
				return fail(err)
			}
		}
		if _, err = db.ExecContext(ctx, "CALL ducklake_set_option('lake','target_file_size','8MB')"); err != nil {
			return fail(err)
		}
	}
	// The views live in the in-memory DuckDB catalog. Recreate them for
	// cold, existing-only analytical reads without modifying DuckLake metadata.
	if !maintenanceOnly {
		if _, err = db.ExecContext(ctx, duckLakeEventsView); err != nil {
			return fail(err)
		}
	}
	if initialize != nil {
		if err = initialize(ctx, db); err != nil {
			return fail(err)
		}
	}
	allowedDirectories := LakeLiteral(directory + string(os.PathSeparator))
	if s.Remote != nil {
		allowedDirectories += "," + LakeLiteral(dataPath)
	}
	allowedPaths := "[]"
	if caFile != "" {
		allowedPaths = "[" + LakeLiteral(caFile) + "]"
	}

	seal := []string{
		"SET GLOBAL allow_unsigned_extensions=false",
		"SET autoinstall_known_extensions=false",
		"SET autoload_known_extensions=false",
		"SET lock_configuration=true",
	}
	if initialize == nil {
		seal = append([]string{"SET allowed_directories=[" + allowedDirectories + "]", "SET allowed_paths=" + allowedPaths, "SET enable_external_access=false"}, seal...)
	} else {
		// DuckDB cannot change an allowlist after external access is disabled.
		// Offline restore restricts both namespaces before reading the archive,
		// closes this engine, then reopens through the ordinary target-only path.
		var external bool
		if err = db.QueryRowContext(ctx, "SELECT current_setting('enable_external_access')").Scan(&external); err != nil || external {
			return fail(errors.New("offline initializer must disable external access before returning"))
		}
	}
	for _, statement := range seal {
		if _, err = db.ExecContext(ctx, statement); err != nil {
			return fail(err)
		}
	}

	if !existingOnly {
		if err = s.registry.markReady(ctx, project); err != nil {
			return fail(err)
		}
	}
	if s.SharedCatalog != nil {
		return &ProjectLake{DB: db, directory: directory, leases: make(map[*projectLease]struct{}), lastUsed: time.Now(), shared: true, sharedStore: s, projectID: project, engineID: engineID}, nil
	}
	info, err := os.Stat(catalog)
	if err != nil {
		return fail(err)
	}
	p := &ProjectLake{DB: db, directory: directory, catalogInfo: info, projectID: project, leases: make(map[*projectLease]struct{}), lastUsed: time.Now()}
	// An opened catalog can have work left by a previous process or engine.
	p.maintenancePending.Store(true)
	return p, nil
}

func validateExistingHostedCatalog(ctx context.Context, db *sql.DB, catalogID string) error {
	// Keep the schema and identity reads on one DuckLake snapshot and metadata session.
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := applicationCatalogVersion(ctx, tx, "lake", false); err != nil {
		return err
	}
	var actual string
	if err := tx.QueryRowContext(ctx, "SELECT id FROM lake.catalog_identity").Scan(&actual); err != nil || actual != catalogID {
		return errors.New("DuckLake project catalog identity changed")
	}
	return tx.Commit()
}

func (s *DuckLakeStore) DeleteProject(ctx context.Context, project string) error {
	s.importReceipts.purge(project)
	if s.SharedCatalog != nil {
		return s.deleteSharedNativeProject(ctx, project)
	}
	// A pinned project must return immediately even when another project has a
	// slow deletion in progress. Recheck after taking the deletion guard too.
	if err := s.Mu.Lock(ctx); err != nil {
		return err
	}
	pinned := s.backupPins[project] != 0
	s.Mu.Unlock()
	if pinned {
		return apierr.Detailed(503, "backup_in_progress", "DuckLake project is pinned by a native backup", "Retry after the native backup finishes.", "")
	}
	if err := s.deletion.Lock(ctx); err != nil {
		return err
	}
	defer s.deletion.Unlock()
	if err := s.Mu.Lock(ctx); err != nil {
		return err
	}
	if _, err := s.sourceIDLocked(ctx); err != nil {
		s.Mu.Unlock()
		return err
	}
	if s.backupPins[project] != 0 {
		s.Mu.Unlock()
		return apierr.Detailed(503, "backup_in_progress", "DuckLake project is pinned by a native backup", "Retry after the native backup finishes.", "")
	}
	if s.opening[project] != nil {
		s.Mu.Unlock()
		return errors.New("DuckLake project is opening")
	}
	if p := s.Projects[project]; p != nil {
		if len(p.leases) != 0 {
			s.Mu.Unlock()
			return errors.New("DuckLake project is in use")
		}
		err := p.DB.Close()
		delete(s.Projects, project)
		if err != nil {
			s.Mu.Unlock()
			return err
		}
	}
	if _, err := s.Registry.ExecContext(ctx, "INSERT OR IGNORE INTO deleting_projects(project_id) VALUES(?)", project); err != nil {
		s.Mu.Unlock()
		return err
	}
	s.deletionActive = true
	s.Mu.Unlock()
	defer func() { _ = s.Mu.Lock(context.Background()); s.deletionActive = false; s.Mu.Unlock() }()
	// The durable fence excludes this project while remote I/O proceeds. Other
	// projects remain available, and Close keeps the root writer lock pinned.
	if s.Remote != nil {
		if err := s.Remote.deleteProject(ctx, project); err != nil {
			return err
		}
	}
	if err := s.Mu.Lock(ctx); err != nil {
		return err
	}
	defer s.Mu.Unlock()
	if _, err := s.sourceIDLocked(ctx); err != nil {
		return err
	}
	if err := os.RemoveAll(s.ProjectDirectory(project)); err != nil {
		return err
	}
	tx, err := s.Registry.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, statement := range []string{
		"DELETE FROM catalogs WHERE project_id=?",
		`INSERT INTO cleanup_progress(project_id,next_attempt,last_attempt,state) VALUES(?,0,0,'deleted')
ON CONFLICT(project_id) DO UPDATE SET state='deleted',failed=0,next_attempt=0,last_attempt=0,last_success=0`,
	} {
		if _, err := tx.ExecContext(ctx, statement, project); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *DuckLakeStore) Maintain(ctx context.Context) error {
	_, err := s.maintainProjects(ctx, 1, false, 1<<20, s.SharedCatalog == nil)
	return errors.Join(err, s.CleanupDue(ctx, time.Now()))
}

type DuckLakeMaintenanceStats struct {
	Serialized     bool    `json:"serialized"`
	LockWaitMS     float64 `json:"lock_wait_ms"`
	LockHeldMS     float64 `json:"lock_held_ms"`
	FlushMS        float64 `json:"flush_ms"`
	CompactMS      float64 `json:"compact_ms"`
	PrepareMS      float64 `json:"prepare_ms,omitempty"`
	UploadMS       float64 `json:"upload_ms,omitempty"`
	CatalogMS      float64 `json:"catalog_ms,omitempty"`
	RowsFlushed    int64   `json:"rows_flushed"`
	RowsCompacted  int64   `json:"rows_compacted,omitempty"`
	FilesProcessed int64   `json:"files_processed"`
	FilesCreated   int64   `json:"files_created"`
	Completed      bool    `json:"completed"`
	// More reports that a hosted pass stopped early and work may remain.
	More bool `json:"more,omitempty"`

	// Queue and activity were settled atomically with the catalog.
	CompletedByJobCommit bool `json:"-"`

	// Bounded labels for the hosted job attempt log, not the public stats API.
	JobRoute          string                    `json:"-"`
	JobFallbackReason string                    `json:"-"`
	JobFallbackStage  string                    `json:"-"`
	JobTiming         HostedCompactionJobTiming `json:"-"`
}

func (s *DuckLakeStore) MaintainMeasured(ctx context.Context, maxCompactions int) ([]DuckLakeMaintenanceStats, error) {
	return s.MaintainSized(ctx, maxCompactions, true, 0)
}

func (s *DuckLakeStore) MaintainSized(ctx context.Context, maxCompactions int, serialized bool, maxFileSize int64) ([]DuckLakeMaintenanceStats, error) {
	return s.maintainProjects(ctx, maxCompactions, serialized, maxFileSize, false)
}

func (s *DuckLakeStore) maintainProjects(ctx context.Context, maxCompactions int, serialized bool, maxFileSize int64, pendingOnly bool) ([]DuckLakeMaintenanceStats, error) {
	if err := s.Mu.Lock(ctx); err != nil {
		return nil, err
	}
	if s.closed {
		s.Mu.Unlock()
		return nil, errors.New("DuckLake is closed")
	}
	if _, err := s.sourceIDLocked(ctx); err != nil {
		s.Mu.Unlock()
		return nil, err
	}
	projects := make(map[string]*ProjectLake)
	for id, p := range s.Projects {
		if p.query == nil && (!pendingOnly || p.maintenancePending.Load()) {
			projects[id] = p
		}
	}
	s.Mu.Unlock()
	var measurements []DuckLakeMaintenanceStats
	for id, p := range projects {
		release, err := s.leaseMaintenanceProject(ctx, id, p)
		if err != nil {
			return measurements, err
		}
		if release == nil {
			continue
		}
		// Consume pending work before the pass so a concurrent commit can
		// request another pass without having its request cleared.
		if pendingOnly && !p.maintenancePending.Swap(false) {
			release()
			continue
		}
		stats, err := p.maintainPolicy(ctx, maxCompactions, serialized, maxFileSize)
		if pendingOnly && (err != nil || stats.RowsFlushed > 0 || stats.FilesProcessed > 0) {
			p.maintenancePending.Store(true)
		}
		release()
		measurements = append(measurements, stats)
		if err != nil {
			return measurements, err
		}
	}
	return measurements, nil
}

func (s *DuckLakeStore) leaseMaintenanceProject(ctx context.Context, id string, expected *ProjectLake) (func(), error) {
	if err := s.Mu.Lock(ctx); err != nil {
		return nil, err
	}
	defer s.Mu.Unlock()
	if _, err := s.sourceIDLocked(ctx); err != nil {
		return nil, err
	}
	p := s.Projects[id]
	if p != expected {
		return nil, nil
	}
	if s.SharedCatalog != nil {
		if _, _, err := s.sharedNativeProject(ctx, id); err != nil {
			if errors.Is(err, errSharedNativeDeleted) {
				return nil, nil
			}
			return nil, err
		}
	}
	if s.SharedCatalog == nil {
		info, err := os.Stat(filepath.Join(p.directory, "catalog.ducklake"))
		if err != nil || !os.SameFile(info, p.catalogInfo) {
			return nil, errors.New("DuckLake project catalog changed")
		}
	}
	return s.leaseResidentProjectLocked(p)
}

func (p *ProjectLake) maintainPolicy(ctx context.Context, maxCompactions int, serialized bool, maxFileSize int64) (stats DuckLakeMaintenanceStats, err error) {
	stats.Serialized = serialized
	if err = p.maintenance.Lock(ctx); err != nil {
		return stats, err
	}
	defer p.maintenance.Unlock()
	start := time.Now()
	if serialized {
		if err = p.write.Lock(ctx); err != nil {
			stats.LockWaitMS = float64(time.Since(start)) / float64(time.Millisecond)
			return stats, err
		}
		stats.LockWaitMS = float64(time.Since(start)) / float64(time.Millisecond)
		held := time.Now()
		defer func() { stats.LockHeldMS = float64(time.Since(held)) / float64(time.Millisecond); p.write.Unlock() }()
	}
	start = time.Now()
	err = p.MaintenanceCommand(ctx, "CALL ducklake_flush_inlined_data('lake')", &stats)
	stats.FlushMS = float64(time.Since(start)) / float64(time.Millisecond)
	if err != nil {
		return stats, err
	}
	start = time.Now()
	sizeFilter := ""
	if maxFileSize > 0 {
		sizeFilter = fmt.Sprintf(", max_file_size => %d", maxFileSize)
	}
	err = p.MaintenanceCommand(ctx, fmt.Sprintf("CALL ducklake_merge_adjacent_files('lake', max_compacted_files => %d%s)", maxCompactions, sizeFilter), &stats)
	stats.CompactMS = float64(time.Since(start)) / float64(time.Millisecond)
	stats.Completed = err == nil
	return stats, err
}

func (p *ProjectLake) MaintenanceCommand(ctx context.Context, statement string, stats *DuckLakeMaintenanceStats) error {
	if p.shared {
		if err := rejectHostedLegacyOperation(ctx, p.DB); err != nil {
			return err
		}
	}
	if !p.shared {
		return retryNativeTransaction(ctx, func() error {
			next := *stats
			if err := runLakeMaintenanceCommand(ctx, p.DB, statement, &next); err != nil {
				return err
			}
			*stats = next
			return nil
		})
	}
	if strings.Contains(statement, "ducklake_merge_adjacent_files") || strings.Contains(statement, "ducklake_rewrite_data_files") {
		// DuckLake forbids row changes and file compaction in the same native
		// transaction. Compaction therefore shares the project lifecycle lock
		// with deletion; its logical conflicts still retry at the native layer.
		finish, err := p.sharedStore.sharedNativeInitialization(ctx, p.projectID)
		if err != nil {
			return err
		}
		defer finish()
		if _, _, err := p.sharedStore.sharedNativeProject(ctx, p.projectID); err != nil {
			return err
		}
		return retryNativeTransaction(ctx, func() error {
			next := *stats
			if err := runLakeMaintenanceCommand(ctx, p.DB, statement, &next); err != nil {
				return err
			}
			*stats = next
			return nil
		})
	}
	return retryNativeTransaction(ctx, func() error {
		tx, err := p.DB.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		if err := p.acquireNativeWrite(ctx, tx); err != nil {
			return err
		}
		next := *stats
		if err := runLakeMaintenanceCommand(ctx, tx, statement, &next); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		*stats = next
		return nil
	})
}

func runLakeMaintenanceCommand(ctx context.Context, query interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}, statement string, stats *DuckLakeMaintenanceStats) error {
	rows, err := query.QueryContext(ctx, statement)
	if err != nil {
		return err
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		return err
	}
	values, pointers := make([]any, len(columns)), make([]any, len(columns))
	for i := range values {
		pointers[i] = &values[i]
	}
	for rows.Next() {
		if err := rows.Scan(pointers...); err != nil {
			return err
		}
		for i, name := range columns {
			var counter *int64
			switch name {
			case "rows_flushed":
				counter = &stats.RowsFlushed
			case "files_processed":
				counter = &stats.FilesProcessed
			case "files_created":
				counter = &stats.FilesCreated
			}
			if counter == nil || values[i] == nil {
				continue
			}
			n, err := strconv.ParseInt(fmt.Sprint(values[i]), 10, 64)
			if err != nil {
				return errors.New("invalid DuckLake maintenance counters")
			}
			*counter += n
		}
	}
	return rows.Err()
}

func (s *DuckLakeStore) Close() error {
	_ = s.Mu.Lock(context.Background())
	defer s.Mu.Unlock()
	if s.closed {
		return nil
	}
	if len(s.opening) != 0 || s.deletionActive || s.checkpointActive != 0 || s.maintaining != "" || s.privateCompactionBytes != 0 {
		return errors.New("DuckLake is in use")
	}
	for _, p := range s.Projects {
		if len(p.leases) != 0 {
			return errors.New("DuckLake is in use")
		}
	}
	s.closed = true
	s.importReceipts.close()
	if s.queryOwned != nil {
		s.queryOwned.cancel()
		<-s.queryOwned.done
	}
	var err error
	for _, p := range s.Projects {
		err = errors.Join(err, p.close())
	}
	if s.queryImages != nil {
		err = errors.Join(err, os.RemoveAll(s.queryImages.dir))
	}
	if s.queryParquet != nil {
		err = errors.Join(err, s.queryParquet.Close())
	}
	if s.Remote != nil {
		s.Remote.transport.CloseIdleConnections()
	}
	if s.SharedCatalog != nil {
		err = errors.Join(err, s.SharedCatalog.Close())
	}
	if s.Registry != nil {
		err = errors.Join(err, s.Registry.Close())
	}
	err = errors.Join(err, s.owner.Close())
	return err
}
