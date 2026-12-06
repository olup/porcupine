package lake

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
)

const (
	queryOwnedHydrators    = 2
	queryOwnedHeadAttempts = 3
)

var errQueryOwnedCapacity = errors.New("query-owned metadata capacity exceeded")

type queryOwnedMetadata struct {
	mu       sync.Mutex
	refresh  sync.Mutex
	projects map[string]*queryOwnedEntry
	pending  map[string]*queryOwnedHydration
	workers  sync.WaitGroup
	queued   int
	prefetch chan struct{}
	demand   chan struct{}
	interval time.Duration
	ctx      context.Context
	cancel   context.CancelFunc
	done     chan struct{}
}

type queryOwnedEntry struct {
	head             hostedQueryHead
	manifest         *queryOwnedManifest
	checked          time.Time
	err              error
	generation       uint64
	requiredSnapshot int64
}

var queryOwnedGenerations atomic.Uint64

type queryOwnedHydration struct {
	invalidated bool
	done        chan struct{}
	cancel      context.CancelFunc
	requested   chan struct{}
	scope       HostedProjectScope
	snapshot    int64
	err         error
}

func (s *DuckLakeStore) startQueryOwnedMetadata() {
	interval := s.Config.QueryOwnedPollInterval
	if interval == 0 {
		interval = queryOwnedDefaultPoll
	}
	ctx, cancel := context.WithCancel(context.Background())
	cache := &queryOwnedMetadata{
		projects: make(map[string]*queryOwnedEntry), pending: make(map[string]*queryOwnedHydration),
		prefetch: make(chan struct{}, queryOwnedHydrators), demand: make(chan struct{}, queryOwnedHydrators),
		interval: interval, ctx: ctx, cancel: cancel, done: make(chan struct{}),
	}
	s.queryOwned = cache
	wake := make(chan struct{}, 1)
	listenerDone := make(chan struct{})
	go func() {
		defer close(listenerDone)
		s.watchQueryOwnedHeads(ctx, wake)
	}()
	go func() {
		defer close(cache.done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			_ = s.refreshQueryOwnedMetadata(ctx)
			select {
			case <-ctx.Done():
				// Synchronize with hydration admission before waiting for jobs.
				cache.mu.Lock()
				cache.mu.Unlock()
				<-listenerDone
				cache.workers.Wait()
				return
			case <-ticker.C:
			case <-wake:
			}
		}
	}()
}

func (c *queryOwnedMetadata) get(project string) *queryOwnedManifest {
	c.mu.Lock()
	defer c.mu.Unlock()
	entry := c.projects[project]
	if !c.fresh(entry) {
		return nil
	}
	return entry.manifest
}

func (entry *queryOwnedEntry) personRefreshPending() bool {
	return entry != nil && entry.manifest != nil && entry.manifest.personRefresh
}

func (c *queryOwnedMetadata) fresh(entry *queryOwnedEntry) bool {
	return entry != nil && entry.head.snapshot >= entry.requiredSnapshot && time.Since(entry.checked) <= 2*c.interval
}

func (c *queryOwnedMetadata) invalidate(project string) {
	if c != nil {
		c.mu.Lock()
		c.invalidateLocked(project)
		c.mu.Unlock()
	}
}

func (c *queryOwnedMetadata) invalidateLocked(project string) {
	delete(c.projects, project)
	if job := c.pending[project]; job != nil {
		job.invalidated = true
		job.cancel()
		delete(c.pending, project)
	}
}

func (s *DuckLakeStore) awaitQueryOwnedManifest(ctx context.Context, project string) (*queryOwnedManifest, error) {
	cache := s.queryOwned
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		cache.mu.Lock()
		entry := cache.projects[project]
		if cache.fresh(entry) {
			cache.mu.Unlock()
			return entry.manifest, entry.err
		}
		job, err := s.queueQueryOwnedHydrationLocked(project, hostedQueryHead{}, entry, time.Time{})
		if err != nil {
			cache.mu.Unlock()
			return nil, err
		}
		select {
		case <-job.requested:
		default:
			close(job.requested)
		}
		cache.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-job.done:
		}
		cache.mu.Lock()
		entry = cache.projects[project]
		ready := cache.fresh(entry)
		replaced := job.invalidated || cache.pending[project] != nil
		cache.mu.Unlock()
		if ready {
			return entry.manifest, entry.err
		}
		if !replaced && job.err != nil {
			return nil, job.err
		}
		// A later commit can evict a successfully hydrated manifest before
		// this waiter runs. Join the replacement under the original deadline.
	}
}

func (s *DuckLakeStore) prefetchQueryOwnedManifest(scope HostedProjectScope) {
	cache := s.queryOwned
	if cache == nil || scope.StreamID == "" {
		return
	}
	project := scope.Key.ProjectID
	cache.mu.Lock()
	defer cache.mu.Unlock()
	entry := cache.projects[project]
	if entry == nil && cache.pending[project] == nil {
		return
	}
	if entry != nil && entry.head.scope != scope {
		cache.invalidateLocked(project)
		entry = nil
	}
	if cache.fresh(entry) && entry.head.scope == scope {
		return
	}
	if job, err := s.queueQueryOwnedHydrationLocked(project, hostedQueryHead{}, entry, time.Time{}); err == nil && job.scope != scope {
		job.scope, job.snapshot = scope, 0
	}
}

// Each project's job uses the store lifetime. A request can stop waiting
// without canceling PostgreSQL or object-store reads shared with other panels.
func (s *DuckLakeStore) queueQueryOwnedHydrationLocked(project string, head hostedQueryHead, previous *queryOwnedEntry, checked time.Time) (*queryOwnedHydration, error) {
	cache := s.queryOwned
	if err := cache.ctx.Err(); err != nil {
		return nil, err
	}
	if job := cache.pending[project]; job != nil {
		return job, nil
	}
	if cache.queued >= queryOwnedProjectLimit || (cache.projects[project] == nil && len(cache.projects) >= queryOwnedProjectLimit) {
		return nil, errQueryOwnedCapacity
	}
	ctx, cancel := context.WithCancel(cache.ctx)
	job := &queryOwnedHydration{done: make(chan struct{}), cancel: cancel, requested: make(chan struct{})}
	if previous != nil {
		job.scope, job.snapshot = previous.head.scope, previous.requiredSnapshot
	}
	cache.pending[project] = job
	cache.queued++
	cache.workers.Add(1)
	go s.hydrateQueryOwnedManifest(ctx, project, job, head, previous, checked)
	return job, nil
}

func (s *DuckLakeStore) hydrateQueryOwnedManifest(ctx context.Context, project string, job *queryOwnedHydration, head hostedQueryHead, previous *queryOwnedEntry, checked time.Time) {
	cache := s.queryOwned
	defer cache.workers.Done()
	defer job.cancel()
	defer func() {
		cache.mu.Lock()
		defer cache.mu.Unlock()
		if cache.pending[project] == job {
			delete(cache.pending, project)
		}
		cache.queued--
		close(job.done)
	}()

	// Reserve two additional slots for queries. A query joining queued
	// prefetch can claim one of them as soon as the query starts waiting.
	slots := cache.prefetch
	select {
	case slots <- struct{}{}:
	case <-job.requested:
		select {
		case slots <- struct{}{}:
		case cache.demand <- struct{}{}:
			slots = cache.demand
		case <-ctx.Done():
			job.err = ctx.Err()
			return
		}
	case <-ctx.Done():
		job.err = ctx.Err()
		return
	}
	defer func() { <-slots }()

	// A local delta may have won while this notice-triggered job waited for
	// capacity. A fresh publication at the required head needs no PG read.
	cache.mu.Lock()
	current := cache.projects[project]
	redundant := job.snapshot > 0 && cache.fresh(current) && !current.personRefreshPending() &&
		current.head.scope == job.scope && current.head.snapshot >= job.snapshot &&
		(head.scope.StreamID == "" || sameQueryOwnedHead(current.head, head))
	if redundant && cache.pending[project] == job {
		delete(cache.pending, project)
	}
	cache.mu.Unlock()
	if redundant {
		return
	}

	registry := s.registry.(*postgresNativeRegistry)
	ctx, cancel := registry.metadataContext(ctx)
	defer cancel()
	for range queryOwnedHeadAttempts {
		cache.mu.Lock()
		expectedScope := job.scope
		cache.mu.Unlock()
		if head.scope.StreamID == "" || time.Since(checked) > cache.interval ||
			(expectedScope.StreamID != "" && head.scope != expectedScope) {
			checked = time.Now()
			var err error
			head, err = s.lookupHostedQueryHead(ctx, project)
			if err != nil {
				job.err = err
				return
			}
		}
		if head.witness.validate() != nil {
			job.err = errQueryOwnedIntegrity
			return
		}
		entry := &queryOwnedEntry{head: head, checked: checked}
		if previous != nil && sameQueryOwnedHead(previous.head, head) && !previous.personRefreshPending() && !errors.Is(previous.err, errQueryOwnedCapacity) {
			entry.manifest, entry.err = previous.manifest, previous.err
		} else {
			var manifest *queryOwnedManifest
			if previous != nil && previous.head.scope == head.scope {
				manifest = previous.manifest
			}
			entry.manifest, entry.err = s.loadQueryOwnedManifest(ctx, head, manifest)
		}
		if errors.Is(entry.err, errQueryOwnedHeadChanged) {
			head = hostedQueryHead{}
			continue
		}
		cache.mu.Lock()
		// Invalidation cannot resurrect an entry. A local commit after the
		// read snapshot requires a new head unless it already updated the cache.
		if cache.pending[project] != job || ctx.Err() != nil {
			cache.mu.Unlock()
			job.err = errQueryOwnedMetadata
			return
		}
		wrongScope := job.scope != expectedScope && job.scope != head.scope
		behindCommit := job.scope == head.scope && job.snapshot > head.snapshot
		if wrongScope || behindCommit {
			current := cache.projects[project]
			if cache.fresh(current) && !current.personRefreshPending() && current.head.scope == job.scope && current.head.snapshot >= job.snapshot {
				delete(cache.pending, project)
				cache.mu.Unlock()
				return
			}
			cache.mu.Unlock()
			head = hostedQueryHead{}
			continue
		}
		// A local delta or another validated head may already have made this
		// job redundant. Do not replace its publication generation.
		if current := cache.projects[project]; cache.fresh(current) && current.head.scope == head.scope && sameQueryOwnedHead(current.head, head) && !errors.Is(current.err, errQueryOwnedCapacity) {
			// A same-head optional registry hydration may replace the exact
			// fallback manifest, but failure must never evict it.
			if !current.personRefreshPending() || entry.err != nil {
				delete(cache.pending, project)
				cache.mu.Unlock()
				return
			}
		}
		job.err = entry.err
		if entry.err == nil || errors.Is(entry.err, errQueryOwnedUnsupported) ||
			errors.Is(entry.err, errQueryOwnedIntegrity) || errors.Is(entry.err, errQueryOwnedCapacity) {
			job.err = cache.publishLocked(project, entry)
		}
		delete(cache.pending, project)
		cache.mu.Unlock()
		return
	}
	job.err = errQueryOwnedMetadata
}

func (c *queryOwnedMetadata) publishLocked(project string, entry *queryOwnedEntry) error {
	if c.projects[project] == nil && len(c.projects) >= queryOwnedProjectLimit {
		return errQueryOwnedCapacity
	}
	if entry.manifest != nil {
		size := entry.manifest.bytes
		personBytes := entry.manifest.personBytes
		for key, existing := range c.projects {
			if key != project && existing.manifest != nil {
				size += existing.manifest.bytes
				personBytes += existing.manifest.personBytes
			}
		}
		// The optional person registry has its own bounded cache budget.
		// Exhausting that budget must not disable query-owned file reads.
		if personBytes > 128<<20 {
			manifest := *entry.manifest
			manifest.personIndex, manifest.personBytes = nil, 0
			entry.manifest = &manifest
		}
		if size > queryOwnedMemoryLimit {
			entry.manifest, entry.err = nil, errQueryOwnedCapacity
		}
	}
	entry.generation = queryOwnedGenerations.Add(1)
	c.projects[project] = entry
	return entry.err
}

func (s *DuckLakeStore) refreshQueryOwnedMetadata(ctx context.Context) error {
	cache := s.queryOwned
	cache.refresh.Lock()
	defer cache.refresh.Unlock()
	cache.mu.Lock()
	before := maps.Clone(cache.projects)
	cache.mu.Unlock()

	checked := time.Now()
	heads, err := s.pollQueryOwnedHeads(ctx, slices.Sorted(maps.Keys(before)))
	if err != nil {
		return err
	}
	seen := make(map[string]bool, len(heads))
	var reload []hostedQueryHead
	cache.mu.Lock()
	for _, head := range heads {
		project := head.scope.Key.ProjectID
		seen[project] = true
		entry := cache.projects[project]
		if entry != before[project] {
			continue
		}
		if entry != nil && entry.head.scope != head.scope {
			cache.invalidateLocked(project)
			entry, before[project] = nil, nil
		}
		if entry != nil && head.snapshot >= entry.requiredSnapshot && sameQueryOwnedHead(entry.head, head) && !errors.Is(entry.err, errQueryOwnedCapacity) {
			current := *entry
			current.checked = checked
			cache.projects[project] = &current
			if !entry.personRefreshPending() {
				continue
			}
			// The exact file manifest is still current even if its optional
			// dictionary could not load. Retry the dictionary while leaving
			// the usable fallback fresh.
			before[project] = &current
		}
		reload = append(reload, head)
	}
	for project, observed := range before {
		if !seen[project] && cache.projects[project] == observed {
			cache.invalidateLocked(project)
		}
	}
	cache.mu.Unlock()

	// Load small batches so startup and refresh do not queue every project
	// ahead of train prefetch or demand. Jobs share the same admission path.
	for batch := range slices.Chunk(reload, queryOwnedHydrators) {
		var jobs []*queryOwnedHydration
		cache.mu.Lock()
		for _, head := range batch {
			project := head.scope.Key.ProjectID
			if cache.projects[project] != before[project] {
				continue
			}
			job, err := s.queueQueryOwnedHydrationLocked(project, head, before[project], checked)
			if err == nil {
				jobs = append(jobs, job)
			}
		}
		cache.mu.Unlock()
		for _, job := range jobs {
			select {
			case <-job.done:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
	return nil
}

func (s *DuckLakeStore) pollQueryOwnedHeads(ctx context.Context, tracked []string) ([]hostedQueryHead, error) {
	if len(tracked) == 0 {
		return nil, nil
	}
	registry := s.registry.(*postgresNativeRegistry)
	ctx, cancel := registry.metadataContext(ctx)
	defer cancel()
	rows, err := registry.db.QueryContext(ctx, `
SELECT p.project_id,p.catalog_id,h.stream_id
FROM pc_native_projects p
JOIN pc_native_sources n USING(source_id)
JOIN pc_native_hosted_streams h USING(source_id,project_id,catalog_id)
WHERE p.source_id=$1 AND n.fingerprint=$2 AND n.encrypted=$3
  AND p.ready=1 AND p.deleted=0 AND h.state='open' AND h.identity_ready
  AND to_regclass('pc_lake_' || replace(p.catalog_id,'-','') || '.ducklake_snapshot') IS NOT NULL
  AND to_regclass('pc_lake_' || replace(p.catalog_id,'-','') || '.ducklake_metadata') IS NOT NULL
  AND p.project_id=ANY($4::text[])
ORDER BY p.project_id`, pgx.QueryExecModeExec,
		registry.source, registry.fingerprint, s.Config.Encrypted, tracked)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var scopes []HostedProjectScope
	for rows.Next() {
		scope := HostedProjectScope{Key: ProjectWriteKey{SourceID: registry.source}}
		if err := rows.Scan(&scope.Key.ProjectID, &scope.CatalogID, &scope.StreamID); err != nil {
			return nil, err
		}
		if scope.Key.ProjectID != "" && scope.StreamID != "" &&
			scope.CatalogID == SharedNativeCatalogID(scope.Key.SourceID, scope.Key.ProjectID) {
			scopes = append(scopes, scope)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return s.checkQueryOwnedHeads(ctx, scopes)
}
