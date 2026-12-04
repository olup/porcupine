package lake

import (
	"cmp"
	"container/list"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

const (
	hostedQueryMirrorDefaultBytes = 128 << 20
	hostedQueryMirrorDefaultPoll  = 5 * time.Second
)

var errHostedQueryMirrorStale = errors.New("hosted query metadata could not be verified within the refresh interval")
var errHostedQueryMirrorCapacity = errors.New("hosted query metadata cache is full")

type hostedQueryMirrorOptions struct {
	dir      string
	maxBytes int64
	timeout  time.Duration
}

type hostedQueryMetadata struct {
	head            hostedQueryHead
	path            string
	key             string
	basePath        string
	shape           string
	relativePaths   bool
	sizes           map[string]int64
	bytes           int64
	engineValidated atomic.Bool
	nextFileID      int64

	// Attach, close and refresh share this lock. The resident engine owns the
	// sole writable DuckDB attachment when present.
	access sync.Mutex
	db     *sql.DB

	// Protected by the mirror mutex. A catalog update starts only after the
	// last native query releases its reader count.
	publishSizes func(map[string]int64)
	pins         int
	cached       bool
	readers      int
	idle         chan struct{}
}

type hostedQueryMirrorEntry struct {
	metadata   *hostedQueryMetadata
	verified   time.Time
	blocked    bool
	needsPG    bool
	deltas     []hostedQueryDelta
	deltaBytes int
	lru        *list.Element
}

type hostedQueryMirrorJob struct {
	project     string
	started     time.Time
	checksPG    bool
	explicit    bool
	previous    *hostedQueryMetadata
	done        chan struct{}
	err         error
	invalidated bool
	dirty       bool
	deltas      []hostedQueryDelta
	deltaBytes  int
}

type hostedQueryCommitFence struct {
	count int
	done  chan struct{}
}

// An obsolete attachment pins its mirror file through engine close and
// continues to count against the worker budget.
type hostedQueryMirror struct {
	db                  *sql.DB
	source, fingerprint string
	encrypted           bool
	basePath            func(string) string
	dir, key            string
	maxBytes            int64
	timeout             time.Duration
	ctx                 context.Context
	cancel              context.CancelFunc
	builders            chan struct{}
	mu                  sync.Mutex
	closed              bool
	period              time.Duration
	entries             map[string]*hostedQueryMirrorEntry
	jobs                map[string]*hostedQueryMirrorJob
	commits             map[string]*hostedQueryCommitFence
	lru                 list.List
	usedBytes           int64
	queuedBytes         int
	work                sync.WaitGroup
}

func newHostedQueryMirror(db *sql.DB, source, fingerprint string, encrypted bool, basePath func(string) string, options hostedQueryMirrorOptions) (*hostedQueryMirror, error) {
	if db == nil || source == "" || basePath == nil || options.dir == "" {
		return nil, errHostedQueryCatalog
	}
	dir := filepath.Join(options.dir, "hosted-query-mirror")
	if err := os.RemoveAll(dir); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	if options.maxBytes <= 0 {
		options.maxBytes = hostedQueryMirrorDefaultBytes
	}
	if options.timeout <= 0 {
		options.timeout = time.Duration(defaultDuckLakeMetadataTimeoutSeconds) * time.Second
	}
	var key string
	if encrypted {
		var raw [32]byte
		rand.Read(raw[:])
		key = hex.EncodeToString(raw[:])
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &hostedQueryMirror{
		db: db, source: source, fingerprint: fingerprint, encrypted: encrypted, basePath: basePath,
		dir: dir, key: key, maxBytes: options.maxBytes, timeout: options.timeout, ctx: ctx, cancel: cancel,
		builders: make(chan struct{}, 2), period: hostedQueryMirrorDefaultPoll,
		entries: make(map[string]*hostedQueryMirrorEntry), jobs: make(map[string]*hostedQueryMirrorJob),
		commits: make(map[string]*hostedQueryCommitFence),
	}, nil
}

func (m *hostedQueryMirror) get(ctx context.Context, project string, force bool) (*hostedQueryMetadata, func(), error) {
	if m == nil {
		return nil, nil, errHostedQueryCacheUnavailable
	}
	if project == "" || len(project) > 1000 {
		return nil, nil, ErrHostedProjectNotReady
	}
	requested := time.Now()
	for {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		m.mu.Lock()
		if m.closed {
			m.mu.Unlock()
			return nil, nil, errHostedQueryCacheUnavailable
		}
		if fence := m.commits[project]; fence != nil {
			m.mu.Unlock()
			if err := waitHostedQueryEngine(ctx, fence.done); err != nil {
				return nil, nil, err
			}
			continue
		}
		entry := m.entries[project]
		job := m.jobs[project]
		if !force && m.currentLocked(project, entry, nil) {
			metadata := entry.metadata
			m.lru.MoveToFront(entry.lru)
			metadata.pins++
			m.mu.Unlock()
			return metadata, func() { m.release(metadata) }, nil
		}
		phase := "catalog_cache_wait"
		if job == nil {
			if !force && entry != nil && (entry.needsPG || len(entry.deltas) == 0 || !m.freshLocked(entry)) {
				m.mu.Unlock()
				return nil, nil, errHostedQueryMirrorStale
			}
			job = m.startJobLocked(project, entry, force || entry == nil)
			job.explicit = force
			if entry == nil {
				phase = "catalog_cache_fill"
			} else {
				phase = "catalog_cache_refresh"
			}
			go m.load(job)
		}
		m.mu.Unlock()
		HostedQueryPhase(ctx, phase, 0)
		select {
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		case <-job.done:
		}
		if force && (!job.checksPG || job.started.Before(requested)) {
			continue
		}
		if job.err != nil {
			if !job.checksPG && errors.Is(job.err, errHostedQueryMirrorStale) {
				continue
			}
			return nil, nil, job.err
		}
		force = false
	}
}

func (m *hostedQueryMirror) freshLocked(entry *hostedQueryMirrorEntry) bool {
	return time.Since(entry.verified) <= m.period+m.timeout
}

func (m *hostedQueryMirror) currentLocked(project string, entry *hostedQueryMirrorEntry, metadata *hostedQueryMetadata) bool {
	return !m.closed && entry != nil && !entry.blocked && m.commits[project] == nil &&
		(metadata == nil || entry.metadata == metadata) && m.freshLocked(entry)
}

func (m *hostedQueryMirror) isCurrent(project string, metadata *hostedQueryMetadata) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.currentLocked(project, m.entries[project], metadata)
}

func (m *hostedQueryMirror) isResident(project string, metadata *hostedQueryMetadata) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	entry := m.entries[project]
	return entry != nil && entry.metadata == metadata
}

func (m *hostedQueryMirror) beginRead(project string, metadata *hostedQueryMetadata) (func(), bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.currentLocked(project, m.entries[project], metadata) {
		return nil, false
	}
	metadata.readers++
	return func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		metadata.readers--
		if metadata.readers == 0 && metadata.idle != nil {
			close(metadata.idle)
			metadata.idle = nil
		}
	}, true
}

func (m *hostedQueryMirror) waitForReaders(ctx context.Context, metadata *hostedQueryMetadata) error {
	m.mu.Lock()
	if metadata.readers == 0 {
		m.mu.Unlock()
		return ctx.Err()
	}
	if metadata.idle == nil {
		metadata.idle = make(chan struct{})
	}
	idle := metadata.idle
	m.mu.Unlock()
	return waitHostedQueryEngine(ctx, idle)
}

func (m *hostedQueryMirror) peek(project string) (*hostedQueryMetadata, func()) {
	if m == nil {
		return nil, nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	entry := m.entries[project]
	if !m.currentLocked(project, entry, nil) {
		return nil, nil
	}
	metadata := entry.metadata
	metadata.pins++
	return metadata, func() { m.release(metadata) }
}

func (m *hostedQueryMirror) invalidate(project string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if job := m.jobs[project]; job != nil {
		job.invalidated = true
		delete(m.jobs, project)
	}
	if entry := m.entries[project]; entry != nil {
		m.removeLocked(entry)
	}
}

func (m *hostedQueryMirror) close() {
	if m == nil {
		return
	}
	m.stop()
	m.mu.Lock()
	for _, entry := range m.entries {
		m.removeLocked(entry)
	}
	m.mu.Unlock()
	_ = os.Remove(m.dir)
}

func (m *hostedQueryMirror) stop() {
	m.mu.Lock()
	m.closed = true
	m.cancel()
	m.mu.Unlock()
	m.work.Wait()
}

func (m *hostedQueryMirror) sizes() map[string]int64 {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	sizes := make(map[string]int64, len(m.entries))
	for project, entry := range m.entries {
		sizes[project] = entry.metadata.bytes
	}
	return sizes
}

func (m *hostedQueryMirror) usage() (int, int64) {
	if m == nil {
		return 0, 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.entries), m.usedBytes
}

func (m *hostedQueryMirror) release(metadata *hostedQueryMetadata) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.unpinLocked(metadata)
}

func (m *hostedQueryMirror) unpinLocked(metadata *hostedQueryMetadata) {
	if metadata != nil {
		metadata.pins--
		m.discardLocked(metadata)
	}
}

func (m *hostedQueryMirror) discardLocked(metadata *hostedQueryMetadata) {
	if !metadata.cached && metadata.pins == 0 {
		m.usedBytes -= metadata.bytes
		metadata.remove()
		if m.closed && m.usedBytes == 0 {
			_ = os.Remove(m.dir)
		}
	}
}

func (m *hostedQueryMirror) removeLocked(entry *hostedQueryMirrorEntry) {
	metadata := entry.metadata
	delete(m.entries, metadata.head.scope.Key.ProjectID)
	m.clearDeltasLocked(&entry.deltas, &entry.deltaBytes)
	m.lru.Remove(entry.lru)
	metadata.cached = false
	m.discardLocked(metadata)
}

func (m *hostedQueryMirror) publishLocked(metadata *hostedQueryMetadata, verified time.Time) bool {
	project := metadata.head.scope.Key.ProjectID
	previous := m.entries[project]
	required := metadata.bytes
	if previous != nil && previous.metadata.pins == 0 {
		required -= previous.metadata.bytes
	}
	if !m.makeRoomLocked(required, previous) {
		return false
	}
	entry := &hostedQueryMirrorEntry{metadata: metadata, verified: verified}
	if previous == nil {
		entry.lru = m.lru.PushFront(entry)
	} else {
		// Publish the new generation at the project's existing access position.
		entry.lru = previous.lru
		entry.lru.Value = entry
		if previous.metadata.head.scope == metadata.head.scope {
			entry.deltas, entry.deltaBytes = previous.deltas, previous.deltaBytes
			previous.deltas, previous.deltaBytes = nil, 0
		} else {
			m.clearDeltasLocked(&previous.deltas, &previous.deltaBytes)
		}
		previous.metadata.cached = false
		m.discardLocked(previous.metadata)
	}
	m.entries[project] = entry
	metadata.cached = true
	m.usedBytes += metadata.bytes
	return true
}

func (m *hostedQueryMirror) makeRoomLocked(bytes int64, except *hostedQueryMirrorEntry) bool {
	required := m.usedBytes + bytes - m.maxBytes
	var victims []*hostedQueryMirrorEntry
	for e := m.lru.Back(); e != nil && required > 0; e = e.Prev() {
		entry := e.Value.(*hostedQueryMirrorEntry)
		if entry != except && entry.metadata.pins == 0 {
			victims = append(victims, entry)
			required -= entry.metadata.bytes
		}
	}
	if required > 0 {
		return false
	}
	for _, entry := range victims {
		m.removeLocked(entry)
	}
	return true
}

func (m *hostedQueryMirror) startJobLocked(project string, entry *hostedQueryMirrorEntry, checksPG bool) *hostedQueryMirrorJob {
	job := &hostedQueryMirrorJob{project: project, started: time.Now(), checksPG: checksPG, done: make(chan struct{})}
	if entry != nil {
		job.previous = entry.metadata
		job.previous.pins++
		if !checksPG {
			job.deltas = slices.Clone(entry.deltas)
		}
	}
	m.jobs[project] = job
	m.work.Add(1)
	return job
}

func (m *hostedQueryMirror) withBuilder(ctx context.Context, build func() (*hostedQueryMetadata, error)) (*hostedQueryMetadata, error) {
	select {
	case m.builders <- struct{}{}:
		defer func() { <-m.builders }()
		return build()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (m *hostedQueryMirror) load(job *hostedQueryMirrorJob) {
	ctx, cancel := context.WithTimeout(m.ctx, m.timeout)
	defer cancel()
	if job.checksPG && !job.explicit && job.previous != nil {
		m.pollBatch(ctx, []*hostedQueryMirrorJob{job})
		return
	}
	if job.checksPG {
		if job.previous != nil {
			m.mu.Lock()
			if entry := m.entries[job.project]; !job.invalidated && entry != nil {
				entry.blocked = true
			}
			m.mu.Unlock()
		}
		metadata, err := m.readProject(ctx, job.project, job.previous)
		m.finish(ctx, job, metadata, job.started, err)
		return
	}
	metadata, err := m.withBuilder(ctx, func() (*hostedQueryMetadata, error) {
		return m.applyDeltas(ctx, job.previous, job.deltas)
	})
	m.finish(ctx, job, metadata, time.Time{}, err)
}

func (m *hostedQueryMirror) finish(_ context.Context, job *hostedQueryMirrorJob, update *hostedQueryMetadata, verified time.Time, err error) {
	defer m.work.Done()
	m.mu.Lock()
	defer m.mu.Unlock()
	defer m.unpinLocked(job.previous)
	defer m.clearDeltasLocked(&job.deltas, &job.deltaBytes)
	current := m.entries[job.project]
	if job.invalidated || m.closed {
		err = errHostedQueryMirrorStale
	}
	if m.jobs[job.project] == job {
		delete(m.jobs, job.project)
	}
	if err == nil {
		switch {
		case update == nil:
			err = errHostedQueryCatalog
		case update == job.previous:
			// A head-only probe leaves the on-disk catalog unchanged.
		case current != nil && current.metadata == job.previous && update.path == job.previous.path:
			if !m.resizeLocked(current, update) {
				err = errHostedQueryMirrorCapacity
			}
		default:
			if !m.publishLocked(update, verified) {
				err = errHostedQueryMirrorCapacity
			} else {
				current = m.entries[job.project]
				if job.previous == nil {
					current.deltas, current.deltaBytes = job.deltas, job.deltaBytes
					job.deltas, job.deltaBytes = nil, 0
				}
			}
		}
	}
	if err == nil && current != nil {
		if !verified.IsZero() && !job.dirty {
			current.verified = verified
			current.needsPG = false
		}
		m.dropAppliedDeltasLocked(current)
		current.needsPG = current.needsPG || job.dirty
		current.blocked = current.needsPG || len(current.deltas) != 0
	}
	if err != nil {
		sameFile := job.previous != nil && update != nil && update.path == job.previous.path
		if update != nil && update != job.previous && !sameFile {
			update.remove()
		}
		if !job.invalidated && current != nil {
			switch {
			case sameFile && update != job.previous, errors.Is(err, errHostedQueryMirrorWrite),
				errors.Is(err, ErrHostedProjectNotReady), errors.Is(err, ErrProjectWriteSealed), errors.Is(err, errSharedNativeDeleted):
				m.removeLocked(current)
			case current.blocked || !job.checksPG:
				current.needsPG = true
				current.blocked = true
			}
		}
	}
	job.err = err
	close(job.done)
	if !job.invalidated && (job.dirty || !job.checksPG && err != nil) {
		m.schedulePGLocked(job.project)
	}
}

func (m *hostedQueryMirror) resizeLocked(entry *hostedQueryMirrorEntry, updated *hostedQueryMetadata) bool {
	metadata := entry.metadata
	if !m.makeRoomLocked(updated.bytes-metadata.bytes, entry) {
		return false
	}
	m.usedBytes += updated.bytes - metadata.bytes
	metadata.head.snapshot = updated.head.snapshot
	metadata.head.witness = updated.head.witness
	metadata.head.settings = updated.head.settings
	metadata.nextFileID = updated.nextFileID
	metadata.sizes = updated.sizes
	metadata.bytes = updated.bytes
	if metadata.publishSizes != nil {
		metadata.publishSizes(metadata.sizes)
	}
	return true
}

func hostedQueryDeltaBytes(delta hostedQueryDelta) int {
	return len(delta.files) + len(delta.columnStats) + len(delta.deleteFiles) + 8*(len(delta.retiredDataIDs)+len(delta.retiredDeleteIDs))
}

func (m *hostedQueryMirror) dropAppliedDeltasLocked(entry *hostedQueryMirrorEntry) {
	head := entry.metadata.head
	for len(entry.deltas) > 0 {
		delta := entry.deltas[0]
		if !hostedQueryHeadCoversDelta(head, delta) {
			return
		}
		bytes := hostedQueryDeltaBytes(delta)
		entry.deltaBytes -= bytes
		m.queuedBytes -= bytes
		entry.deltas[0] = hostedQueryDelta{}
		entry.deltas = entry.deltas[1:]
	}
}

func (m *hostedQueryMirror) applyLocked(delta hostedQueryDelta) {
	if m.closed {
		return
	}
	project := delta.scope.Key.ProjectID
	entry, job := m.entries[project], m.jobs[project]
	switch {
	case entry != nil:
		if entry.metadata.head.scope != delta.scope {
			m.requirePGLocked(project)
			return
		}
		if hostedQueryHeadCoversDelta(entry.metadata.head, delta) {
			return
		}
		entry.blocked = true
		if !m.appendDeltaLocked(&entry.deltas, &entry.deltaBytes, delta) {
			m.requirePGLocked(project)
		}
	case job != nil:
		if !m.appendDeltaLocked(&job.deltas, &job.deltaBytes, delta) {
			m.requirePGLocked(project)
		}
	}
}

func (m *hostedQueryMirror) appendDeltaLocked(pending *[]hostedQueryDelta, bytes *int, delta hostedQueryDelta) bool {
	size := hostedQueryDeltaBytes(delta)
	// Queues can remain idle for many train cycles. Bound their payloads
	// across the worker as well as within a project.
	limit := min(m.maxBytes, hostedQueryMaxMetadataBytes)
	if int64(size) > limit-int64(m.queuedBytes) || len(*pending) >= 16 {
		m.clearDeltasLocked(pending, bytes)
		return false
	}
	*bytes += size
	m.queuedBytes += size
	*pending = append(*pending, delta)
	slices.SortStableFunc(*pending, func(a, b hostedQueryDelta) int { return cmp.Compare(a.to.id, b.to.id) })
	return true
}

func (m *hostedQueryMirror) clearDeltasLocked(deltas *[]hostedQueryDelta, bytes *int) {
	m.queuedBytes -= *bytes
	*deltas, *bytes = nil, 0
}

func (m *hostedQueryMirror) requirePGLocked(project string) {
	if entry := m.entries[project]; entry != nil {
		entry.needsPG = true
		entry.blocked = true
	}
	if job := m.jobs[project]; job != nil {
		job.dirty = true
	}
}

func (m *hostedQueryMirror) schedulePGLocked(project string) {
	if m.closed || m.commits[project] != nil || m.jobs[project] != nil {
		return
	}
	if entry := m.entries[project]; entry != nil && entry.needsPG {
		go m.load(m.startJobLocked(project, entry, true))
	}
}

// A local commit fences new query admissions until we hear its outcome. An
// uncertain result requires a fresh authoritative head before another lease.
func (m *hostedQueryMirror) beginCommit(scope HostedProjectScope) func(*hostedQueryDelta, bool) {
	if m == nil || scope.Key.SourceID != m.source {
		return func(*hostedQueryDelta, bool) {}
	}
	project := scope.Key.ProjectID
	m.mu.Lock()
	fence := m.commits[project]
	if fence == nil {
		fence = &hostedQueryCommitFence{done: make(chan struct{})}
		m.commits[project] = fence
	}
	fence.count++
	m.mu.Unlock()
	return func(delta *hostedQueryDelta, knownNoChange bool) {
		m.mu.Lock()
		defer m.mu.Unlock()
		if delta != nil && delta.scope == scope {
			m.applyLocked(*delta)
		} else if !knownNoChange {
			m.requirePGLocked(project)
		}
		fence.count--
		if fence.count == 0 {
			delete(m.commits, project)
			close(fence.done)
			m.schedulePGLocked(project)
		}
	}
}

func (m *hostedQueryMirror) run(ctx context.Context, period time.Duration) {
	if m == nil || period <= 0 {
		return
	}
	defer m.stop()
	m.mu.Lock()
	m.period = period
	m.mu.Unlock()
	ticker := time.NewTicker(period)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-m.ctx.Done():
			return
		case <-ticker.C:
			m.poll(ctx)
		}
	}
}

func (m *hostedQueryMirror) poll(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, m.timeout)
	defer cancel()
	stop := context.AfterFunc(m.ctx, cancel)
	defer stop()
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	jobs := make([]*hostedQueryMirrorJob, 0, len(m.entries))
	for e := m.lru.Front(); e != nil; e = e.Next() {
		entry := e.Value.(*hostedQueryMirrorEntry)
		project := entry.metadata.head.scope.Key.ProjectID
		if m.jobs[project] == nil && m.commits[project] == nil {
			jobs = append(jobs, m.startJobLocked(project, entry, true))
		}
	}
	m.mu.Unlock()
	if len(jobs) != 0 {
		m.pollBatch(ctx, jobs)
	}
}
