package porcupine

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"runtime"
	"time"

	"github.com/olup/porcupine/internal/acceptance"
	eventapi "github.com/olup/porcupine/internal/event"
	lakeapi "github.com/olup/porcupine/internal/lake"
	"github.com/olup/porcupine/internal/output"
	"github.com/olup/porcupine/internal/query"
	"github.com/olup/porcupine/internal/usage"
	"github.com/olup/porcupine/internal/workermemory"
)

type hostedRuntime struct {
	jobScaling        JobScalingConfig
	jobSampling       hostedJobSampling
	maintenance       *hostedMaintenance
	jobScheduler      *hostedMaintenance
	jobWorker         *hostedMaintenance
	flushInterval     time.Duration
	maintenanceWake   chan struct{}
	incarnation       *hostedIncarnation
	native            *lakeapi.DuckLakeStore
	flusher           *hostedLiveFlusher
	buffer            *acceptance.Buffer
	capture           *hostedCaptureCache
	captureDone       chan struct{}
	stopBuffer        context.CancelFunc
	stopQueryPrefetch context.CancelFunc
	stopRecovery      context.CancelFunc
	recoveryDone      chan struct{}
	scratch           string
	recoveryFloor     HostedRecoveryFloor
	projectCleanup    hostedProjectCleanupProgress
	nativeGrace       time.Duration
}

func hostedInteractiveQueryConfig(raw *query.InteractiveQueryConfig, lakeConfig lakeapi.DuckLakeConfig, procs int, engineBytes int64) (query.InteractiveQueryConfig, error) {
	config, err := query.Normalize(raw)
	if err != nil || raw != nil && raw.MaxConcurrent != 0 {
		return config, err
	}
	memoryMB := cmp.Or(lakeConfig.MemoryLimitMB, lakeapi.DefaultHostedDuckLakeMemoryMB)
	threads := cmp.Or(lakeConfig.Threads, lakeapi.DefaultHostedDuckLakeThreads)
	// Match the small worker configuration where query slot wait dominated.
	if procs >= 2 && engineBytes >= 1<<30 && memoryMB <= 256 && threads == 1 {
		config.MaxConcurrent = 3
	}
	return config, nil
}

// openHostedProfile binds the shared providers before starting background work.
func openHostedProfile(c Config, buffer acceptance.BufferConfig) (_ *Service, err error) {
	ctx, stop := context.WithTimeout(context.Background(), 30*time.Second)
	defer stop()
	lakeConfig := *c.DuckLake
	config, err := hostedInteractiveQueryConfig(c.InteractiveQueries, lakeConfig, runtime.GOMAXPROCS(0), workermemory.Detect().EngineBytes())
	if err != nil {
		return nil, err
	}
	results, err := query.NormalizeHostedResults(c.HostedQueryResults, true)
	if err != nil {
		return nil, err
	}
	s, err := newServiceRuntime(c, config)
	if err != nil {
		return nil, err
	}
	s.queries.ConfigureHostedResults(results)
	h := &hostedRuntime{jobScaling: JobScalingConfig{SlotsPerRunner: c.JobConcurrency, ExportSlotsPerRunner: c.JobExportConcurrency, MaxRunners: c.JobMaxRecommendedRunners, PostgresStatementsPerSecond: c.JobPostgresStatementsPerSecond}, flushInterval: buffer.FlushInterval, recoveryFloor: c.HostedRecoveryFloor, nativeGrace: hostedNativeReturnGrace}
	s.hosted = h
	s.shared = &sharedRuntime{workerID: eventapi.NewID()}
	control, err := openSharedControl(ctx, *c.Shared)
	if err != nil {
		return nil, err
	}
	coordinatorConfig := lakeapi.DefaultProjectCoordinatorConfig()
	// Each coordinator session pins a control connection. Keep the existing
	// headroom for admission, leases, and publication at full concurrency.
	control.SetMaxOpenConns(sharedControlMaxOpenConns + max(0, buffer.MaxFlushes-coordinatorConfig.MaxConcurrent))
	coordinatorConfig.MaxConcurrent = buffer.MaxFlushes
	s.control = control
	defer func() {
		if err != nil {
			err = errors.Join(err, s.closeHosted())
		}
	}()
	if err := initializeSharedControl(ctx, control, c.BootstrapToken, config, s.externalAuthEnabled()); err != nil {
		return nil, err
	}
	lakeConfig.Hosted = true
	if c.Roles == RoleJobs && lakeConfig.QueryParquetCacheMB != lakeapi.DisableDuckLakeQueryParquetCache {
		// The runner's separate range cache must fit its own engine budget.
		// File cache pages count against the same cgroup as capture when colocated.
		cacheLimitMB := cmp.Or(lakeConfig.MemoryLimitMB, lakeapi.DefaultHostedDuckLakeMemoryMB)
		lakeConfig.QueryParquetCacheMB = min(cmp.Or(lakeConfig.QueryParquetCacheMB, cacheLimitMB), cacheLimitMB)
	}
	if !c.Roles.Has(RoleQuery) && !c.Roles.Has(RoleJobs) {
		owned := false
		lakeConfig.QueryOwnedMetadata = &owned
		lakeConfig.QueryParquetCacheMB = lakeapi.DisableDuckLakeQueryParquetCache
	}
	lakeConfig.QueryOwnedPollInterval = buffer.FlushInterval
	if err := control.QueryRowContext(ctx, "SELECT value FROM metadata WHERE key='shared_source_id'").Scan(&lakeConfig.SharedSourceID); err != nil {
		return nil, errors.New("hosted analytical source identity unavailable")
	}
	if lakeConfig.Directory == "" || c.Roles == RoleJobs {
		h.scratch, err = os.MkdirTemp("", "porcupine-ducklake-")
		if err != nil {
			return nil, err
		}
		lakeConfig.Directory = h.scratch
	}
	s.imports = &importManager{db: control, control: control, rules: s.eventRules, service: s, deliveryEnabled: true}
	if err := s.initializeImportSource(ctx, c); err != nil {
		return nil, err
	}
	if err := s.imports.validateImportSourceBindings(ctx); err != nil {
		return nil, err
	}
	// A native registry migration can rewrite the full live UUID window.
	// Give the control initialization after that migration a fresh deadline.
	stop()
	if err := s.initializeDuckLake(lakeConfig); err != nil {
		return nil, err
	}
	ctx, stop = context.WithTimeout(context.Background(), 30*time.Second)
	defer stop()
	h.native = s.lake
	s.queries.Bind(control, s.shared.workerID, time.Duration(max(0, s.lakeS3RequestTimeoutSeconds)+max(0, s.lakeMetadataTimeoutSeconds))*time.Second)
	if err := s.initializeOAuthClients(ctx); err != nil {
		return nil, err
	}
	if err := s.initializeOAuth(ctx); err != nil {
		return nil, err
	}
	if err := s.initializeUsage(ctx, c.Usage); err != nil {
		return nil, err
	}
	var slots hostedJobSlots
	if c.Roles.Has(RoleJobs) {
		slots, err = planHostedJobSlots(c.JobKinds, c.JobConcurrency, c.JobExportConcurrency)
		if err != nil {
			return nil, err
		}
	}
	h.incarnation, err = startHostedIncarnation(ctx, control, defaultHostedIncarnationTiming, c.Roles, slots)
	if err != nil {
		return nil, err
	}
	inc := h.incarnation
	if err := s.initializeHostedQueries(h.native, inc.registerTx, finishHostedProjectActivity); err != nil {
		return nil, err
	}
	coordinator, err := lakeapi.NewPostgresProjectCoordinator(control, coordinatorConfig)
	if err != nil {
		return nil, err
	}
	effects, err := output.NewPGPipelineEffects(hostedPipelineAuthority{service: s})
	if err != nil {
		return nil, err
	}
	// Scheduled work resolves the flusher at call time, as exportSnapshotCut does.
	endActivity := func(ctx context.Context, project, ticket string) error {
		return h.flusher.finishProjectActivity(ctx, project, ticket)
	}
	execution := hostedPipelineExecution{
		snapshotCut:    h.exportSnapshotCut,
		deleteGate:     hostedOutputBlocked,
		beginAttemptTx: inc.registerTx,
		endAttempt:     endActivity,
	}
	p, err := s.newHostedPipelines(c.Pipelines, effects, coordinator, h.native.Config.SharedSourceID, execution)
	if err != nil {
		return nil, err
	}
	h.flusher, err = newHostedLiveFlusher(control, h.native, coordinator, s.usage.store, effects, hostedPublisherHooks{
		ensureCapacity:        p.EnsureHostedPipelineCapacityTx,
		loadRule:              p.HostedPipelineRule,
		cancelMutationWebhook: effects.CancelHostedWebhookEventTx,
		checkpointImport:      s.imports.publishImportProgressTx,
		wakeWebhook:           p.WakeWebhook,
	})
	if err != nil {
		return nil, err
	}
	h.flusher.incarnation = inc
	h.flusher.metrics = s.metrics
	h.flusher.beginLiveFlush = s.queries.BeginLiveFlush
	flushLive := h.flusher.FlushLive
	if cmp.Or(c.HostedLiveWriter, DefaultHostedLiveWriter) == HostedLiveWriterDirect {
		h.maintenanceWake = make(chan struct{}, 1)
		h.native.SharedCatalog.SetMaxIdleConns(lakeapi.DirectLivePrepareWorkers)
		flushLive = h.flusher.FlushLiveGroupFallback
		h.flusher.directDedupWindow = c.HostedLiveDedupWindow
		if h.flusher.directDedupWindow == 0 {
			h.flusher.directDedupWindow = 48 * time.Hour
		}
		buffer.FlushGroup = &acceptance.FlushGroupConfig{
			Writer: h.flusher.FlushLiveGroup, MaxBytes: 64 << 20, MaxDuration: 25 * time.Second,
			BorrowProjectCapacity: true, OnDeparture: h.wakeMaintenance,
		}
		if c.HostedAdaptiveFlush {
			buffer.FlushGroup.AdaptiveCPUTime = func() (time.Duration, int) {
				return hostedDirectCPUTime(), runtime.GOMAXPROCS(0)
			}
		}
		buffer.TraceFlushes = os.Getenv("BENCH_TRACE_LIVE_FLUSHES") == "1"
	}
	s.imports.hosted = h.flusher
	h.flusher.imports = s.imports
	s.hostedMutations = h.flusher
	s.sealHostedProject = h.flusher.sealProject
	if err := s.attachHostedWebhookWorker(p, h.flusher, execution); err != nil {
		return nil, err
	}
	s.pipelines = p
	if err := s.pipelines.Initialize(ctx); err != nil {
		return nil, err
	}
	if err := s.configureHostedExports(c.Exports, inc.registerTx, endActivity, h.exportSnapshotCut); err != nil {
		return nil, err
	}
	// A jobs-only runner shares the project authority and native catalog, not
	// the worker's live acceptance journal, recovery loops, or HTTP workload.
	if c.Roles == RoleJobs {
		h.jobScheduler = s.startHostedJobScheduler()
		return s, nil
	}
	buffer.Clock, buffer.ClassifyFlushError = s.clock, hostedFlushError
	if s.metrics != nil {
		buffer.Metrics = s.metrics.Registry
		buffer.FlushRetryReason = hostedFlushRetryReason
	}
	if c.QueueMaxEvents > 0 {
		buffer.MaxEvents = c.QueueMaxEvents
		buffer.ProjectMaxEvents = min(buffer.ProjectMaxEvents, buffer.MaxEvents)
	}
	buffer.MaxBytes = min(cmp.Or(c.QueueMaxBytes, buffer.MaxBytes), workermemory.Detect().QueueBytes())
	buffer.ProjectMaxBytes = min(buffer.ProjectMaxBytes, buffer.MaxBytes)
	buffer.FlushBytes = min(buffer.FlushBytes, buffer.ProjectMaxBytes)
	lifetime, cancel := context.WithCancel(context.Background())
	h.stopBuffer = cancel
	h.capture = &hostedCaptureCache{
		db: control, metrics: s.metrics, clock: s.clock, dsn: c.Shared.DatabaseURL,
		prefillLegacyKeys: s.resources == nil,
	}
	if s.resources != nil {
		h.capture.queryAPIResource, h.capture.queryMCPResource = s.resources.apiResource, s.resources.mcpResource
	}
	if err := h.capture.refresh(ctx); err != nil {
		return nil, fmt.Errorf("load hosted capture authority: %w", err)
	}
	h.captureDone = make(chan struct{})
	go func() {
		defer close(h.captureDone)
		h.capture.run(lifetime)
	}()
	s.acceptance = disabledCapture{durability: acceptance.Durability(c.AcceptanceMode)}
	if c.Roles.Has(RoleCapture) {
		keys := (&hostedCookielessKeys{db: control, capture: h.capture}).CookielessKey
		if c.AcceptanceMode == AcceptanceModeDurable {
			db, unlock, openErr := openHostedJournal(ctx, c.DBPath, lakeConfig.SharedSourceID)
			if openErr != nil {
				return nil, openErr
			}
			h.flusher.liveDurability = acceptance.Durable
			h.buffer, err = acceptance.NewJournalBuffer(ctx, lifetime, buffer, flushLive, h.capture.lockAdmission, keys, db, unlock)
			if err != nil {
				err = errors.Join(err, db.Close(), unlock())
			}
		} else {
			h.buffer, err = acceptance.NewBuffer(lifetime, buffer, flushLive, h.capture.lockAdmission, keys)
		}
		if err != nil {
			return nil, err
		}
		s.acceptance = h.buffer
	}
	if c.Roles.Has(RoleQuery) {
		h.stopQueryPrefetch = h.native.StartQueryPrefetch(
			s.queryWorkerMembership, func() string {
				id, _ := inc.current()
				return id
			}, s.runQueryPrefetchIfIdle)
	}
	s.startDeletionRecovery()
	s.startHostedRecovery(lakeConfig.MaintenanceInterval)
	h.maintenance = s.startHostedMaintenance(max(lakeConfig.MaintenanceInterval, buffer.FlushInterval))
	s.startUsage()
	s.pipelines.StartWebhookOnly()
	if c.Roles.Has(RoleQuery) {
		s.startCatalogRefresh()
	}
	h.jobScheduler = s.startHostedJobScheduler()
	if c.Roles.Has(RoleJobs) {
		ctx, stop := context.WithCancel(context.Background())
		h.jobWorker = &hostedMaintenance{stop: stop, done: make(chan struct{})}
		go func() {
			defer close(h.jobWorker.done)
			if err := s.RunHostedJobs(ctx, c.JobKinds, c.JobConcurrency, c.JobExportConcurrency, false, s.JobsShouldPause); err != nil && ctx.Err() == nil {
				slog.Warn("hosted jobs runner stopped")
			}
		}()
	}
	s.startHostedJobSampling(lifetime)
	return s, nil
}

func hostedOutputBlocked(ctx context.Context, tx *sql.Tx, scope lakeapi.HostedProjectScope, tenant string) (bool, error) {
	owner, err := lockActiveHostedProject(ctx, tx, scope.Key.ProjectID)
	if errors.Is(err, errHostedProjectFenced) {
		return true, nil
	}
	if err != nil || owner != tenant {
		return true, err
	}
	return hostedReadyDelete(ctx, tx, scope, tenant)
}

func (h *hostedRuntime) exportSnapshotCut(ctx context.Context, project string, publish func(context.Context, output.ExportControlTx) error) error {
	return h.flusher.withHostedMutationCut(ctx, project, func(ctx context.Context, session *lakeapi.ProjectWriteSession, _ lakeapi.HostedProjectScope, _ string, _ int64) error {
		return publish(ctx, session.RunControlTx)
	})
}

func (s *Service) initializeHostedProject(ctx context.Context, project string) error {
	h := s.hosted
	key := lakeapi.ProjectWriteKey{SourceID: h.native.Config.SharedSourceID, ProjectID: project}
	session, err := h.flusher.coordinator.Acquire(ctx, key)
	if err != nil {
		return err
	}
	defer session.Release()
	return h.flusher.runActiveHostedProject(ctx, session, project, func(ctx context.Context) error {
		if err := s.requireProjectActive(ctx, project); err != nil {
			return err
		}
		_, err := h.native.InitializeHostedProject(ctx, key)
		return err
	})
}

// Shutdown bounds. The drain deadline covers the flush of accepted batches.
// The return grace then covers canceled analytical calls and maintenance.
const (
	hostedDrainTimeout      = 30 * time.Second
	hostedNativeReturnGrace = 5 * time.Second
	hostedNativeReturnPoll  = 20 * time.Millisecond
)

func (s *Service) closeHosted() error {
	h := s.hosted
	// Admission stops and analytical work is canceled without waiting for
	// native calls to return, so a stuck call cannot delay the buffer drain.
	s.BeginDrain()
	s.stopHostedJobSampling()
	var drainErr error
	if h.buffer != nil {
		ctx, stop := context.WithTimeout(context.Background(), hostedDrainTimeout)
		drainErr = h.buffer.Drain(ctx)
		stop()
	}
	if h.stopBuffer != nil {
		h.stopBuffer()
	}
	if h.captureDone != nil {
		<-h.captureDone
	}
	if err := errors.Join(drainErr, s.awaitHostedNativeReturn(h.nativeGrace)); err != nil {
		// In-flight flushes, analytics or maintenance still own native
		// connections, and the permit keeper still needs PostgreSQL. The server
		// process exits after reporting the incomplete close.
		return err
	}
	if h.stopRecovery != nil {
		h.stopRecovery()
		<-h.recoveryDone
	}
	if s.deletionCancel != nil {
		s.deletionCancel()
		<-s.deletionDone
	}
	if s.pipelines != nil {
		s.pipelines.Close()
	}
	if s.exports != nil {
		s.exports.Close()
	}
	if s.usage != nil && s.usage.done != nil {
		s.stopUsage()
	}
	var lakeErr error
	if s.lake != nil {
		lakeErr = s.lake.Close()
	}
	// Every executor has returned once the native store closes.
	if h.incarnation != nil {
		if h.flusher != nil && s.roles == RoleJobs {
			ctx, cancel := context.WithTimeout(context.Background(), hostedActivityControlTimeout)
			h.flusher.flushReturnedProjectActivities(ctx)
			cancel()
		}
		h.incarnation.close()
	}
	var cleanupErr error
	if h.scratch != "" {
		cleanupErr = os.RemoveAll(h.scratch)
	}
	return errors.Join(s.imports.close(), lakeErr, s.control.Close(), cleanupErr)
}

// awaitHostedNativeReturn waits, up to grace, for canceled analytical calls and
// maintenance to return. Calls that ignore cancellation are reported, not
// waited for: their permits keep renewing until the process exits.
func (s *Service) awaitHostedNativeReturn(grace time.Duration) error {
	var maintenance <-chan struct{}
	var jobScheduler, jobWorker <-chan struct{}
	if s.hosted.jobScheduler != nil {
		jobScheduler = s.hosted.jobScheduler.done
	}
	if s.hosted.jobWorker != nil {
		jobWorker = s.hosted.jobWorker.done
	}
	var catalog <-chan struct{}
	var recovery <-chan struct{}
	if s.hosted.stopRecovery != nil {
		recovery = s.hosted.recoveryDone
	}
	if s.hosted.maintenance != nil {
		maintenance = s.hosted.maintenance.done
	}
	if s.eventCatalogRefresh != nil {
		catalog = s.eventCatalogRefresh.Done()
	}
	deadline := time.NewTimer(grace)
	defer deadline.Stop()
	poll := time.NewTicker(hostedNativeReturnPoll)
	defer poll.Stop()
	for {
		running := false
		for _, done := range []<-chan struct{}{jobScheduler, jobWorker} {
			if done != nil {
				select {
				case <-done:
				default:
					running = true
				}
			}
		}
		if maintenance != nil {
			select {
			case <-maintenance:
			default:
				running = true
			}
		}
		if recovery != nil {
			select {
			case <-recovery:
			default:
				running = true
			}
		}
		active := s.queries.Status().Active
		retiring := s.queries.RetiringEngines()
		warming := s.queries.WarmingEngine()
		refreshing := false
		if catalog != nil {
			select {
			case <-catalog:
			default:
				refreshing = true
			}
		}
		if !running && !refreshing && active == 0 && retiring == 0 && !warming {
			return nil
		}
		select {
		case <-deadline.C:
			var err error
			if running {
				err = errors.New("hosted background native work is still running")
			}
			if refreshing {
				err = errors.Join(err, errors.New("hosted catalog refresh is still running"))
			}
			if active != 0 {
				err = errors.Join(err, fmt.Errorf("hosted analytics execution is still active (%d calls); permit renewal continues until they return", active))
			}
			if retiring != 0 {
				err = errors.Join(err, fmt.Errorf("hosted analytics engine retirement is still active (%d engines)", retiring))
			}
			if warming {
				err = errors.Join(err, errors.New("hosted analytics engine warmup is still running"))
			}
			return err
		case <-poll.C:
		}
	}
}

func (s *Service) initializeHostedUsage(ctx context.Context, c *usage.Config) error {
	config, err := usage.Normalize(c)
	if err != nil {
		return err
	}
	if _, err = usageMetadata(ctx, s.control, "usage_epoch", usage.NewID()); err != nil {
		return err
	}
	if _, err = usageMetadata(ctx, s.control, "usage_available_since", usage.Stamp(s.clock())); err != nil {
		return err
	}
	s.usage = &usageRuntime{store: usage.NewStore(s.control, true, config, s.clock), config: config, clock: s.clock}
	return nil
}

func (s *Service) BeginDrain() {
	if s.imports != nil && s.imports.stop != nil {
		s.imports.stop()
	}
	if s.hosted != nil && s.hosted.stopRecovery != nil {
		s.hosted.stopRecovery()
	}
	if s.hosted != nil && s.hosted.stopQueryPrefetch != nil {
		s.hosted.stopQueryPrefetch()
	}
	s.queries.Drain()
	if s.eventCatalogRefresh != nil {
		s.eventCatalogRefresh.Stop()
	}
	if s.hosted != nil {
		for _, worker := range []*hostedMaintenance{s.hosted.jobScheduler, s.hosted.jobWorker} {
			if worker != nil {
				worker.stop()
			}
		}
	}
	if s.hosted != nil && s.hosted.maintenance != nil {
		s.hosted.maintenance.stop()
	}
	if s.hosted != nil && s.hosted.buffer != nil {
		s.hosted.buffer.StopAdmission()
	}
}
