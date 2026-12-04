package lake

import (
	"container/list"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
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

	// These fields are protected by the mirror mutex. Its readers only use
	// the immutable catalog contents above.
	pins   int
	cached bool
}

type hostedQueryMirrorEntry struct {
	metadata *hostedQueryMetadata
	verified time.Time
	blocked  bool
	lru      *list.Element
}

type hostedQueryMirrorJob struct {
	project     string
	started     time.Time
	checksPG    bool
	previous    *hostedQueryMetadata
	done        chan struct{}
	err         error
	invalidated bool
	deltas      []hostedQueryDelta
	deltaBytes  int
}

// Catalog generations can be pinned after eviction by readers that already
// attached them. Their bytes count against the worker limit until release.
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
	lru                 list.List
	usedBytes           int64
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
		entry := m.entries[project]
		job := m.jobs[project]
		if !force && entry != nil && !entry.blocked && time.Since(entry.verified) <= m.period+m.timeout {
			metadata := entry.metadata
			m.lru.MoveToFront(entry.lru)
			metadata.pins++
			m.mu.Unlock()
			return metadata, func() { m.release(metadata) }, nil
		}
		phase := "catalog_cache_wait"
		if job == nil {
			if !force && entry != nil {
				m.mu.Unlock()
				return nil, nil, errHostedQueryMirrorStale
			}
			job = m.startJobLocked(project, entry, true)
			go m.load(job)
			if entry == nil {
				phase = "catalog_cache_fill"
			} else {
				phase = "catalog_cache_refresh"
			}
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
			return nil, nil, job.err
		}
		force = false
	}
}

func (m *hostedQueryMirror) isCurrent(project string, metadata *hostedQueryMetadata) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	entry := m.entries[project]
	return !m.closed && entry != nil && !entry.blocked && entry.metadata == metadata && time.Since(entry.verified) <= m.period+m.timeout
}

func (m *hostedQueryMirror) peek(project string) (*hostedQueryMetadata, func()) {
	if m == nil {
		return nil, nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	entry := m.entries[project]
	if m.closed || entry == nil || entry.blocked || time.Since(entry.verified) > m.period+m.timeout {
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
	m.lru.Remove(entry.lru)
	metadata.cached = false
	m.discardLocked(metadata)
}

func (m *hostedQueryMirror) publishLocked(metadata *hostedQueryMetadata, verified time.Time) bool {
	project := metadata.head.scope.Key.ProjectID
	previous := m.entries[project]
	required := m.usedBytes + metadata.bytes - m.maxBytes
	if previous != nil && previous.metadata.pins == 0 {
		required -= previous.metadata.bytes
	}
	var victims []*hostedQueryMirrorEntry
	for e := m.lru.Back(); e != nil && required > 0; e = e.Prev() {
		entry := e.Value.(*hostedQueryMirrorEntry)
		if entry != previous && entry.metadata.pins == 0 {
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
	entry := &hostedQueryMirrorEntry{metadata: metadata, verified: verified}
	if previous == nil {
		entry.lru = m.lru.PushFront(entry)
	} else {
		// Publish the new generation at the project's existing access position.
		entry.lru = previous.lru
		entry.lru.Value = entry
		previous.metadata.cached = false
		m.discardLocked(previous.metadata)
	}
	m.entries[project] = entry
	metadata.cached = true
	m.usedBytes += metadata.bytes
	return true
}

func (m *hostedQueryMirror) startJobLocked(project string, entry *hostedQueryMirrorEntry, checksPG bool) *hostedQueryMirrorJob {
	job := &hostedQueryMirrorJob{project: project, started: time.Now(), checksPG: checksPG, done: make(chan struct{})}
	if entry != nil {
		job.previous = entry.metadata
		job.previous.pins++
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
	if job.previous != nil {
		m.pollBatch(ctx, []*hostedQueryMirrorJob{job})
		return
	}
	metadata, err := m.readProject(ctx, job.project, job.previous)
	m.finish(ctx, job, metadata, job.started, err)
}

func (m *hostedQueryMirror) finish(ctx context.Context, job *hostedQueryMirrorJob, metadata *hostedQueryMetadata, verified time.Time, err error) {
	defer m.work.Done()
	m.mu.Lock()
	for err == nil && !job.invalidated && !m.closed && len(job.deltas) != 0 {
		deltas := job.deltas
		job.deltas = nil
		job.deltaBytes = 0
		m.mu.Unlock()
		updated, updateErr := m.withBuilder(ctx, func() (*hostedQueryMetadata, error) {
			return m.applyDeltas(ctx, metadata, deltas)
		})
		if metadata != nil && metadata != job.previous && metadata != updated {
			metadata.remove()
		}
		metadata, err = updated, updateErr
		m.mu.Lock()
	}
	defer m.mu.Unlock()
	m.unpinLocked(job.previous)
	if job.invalidated || m.closed {
		err = errHostedQueryMirrorStale
	}
	if m.jobs[job.project] == job {
		delete(m.jobs, job.project)
	}
	current := m.entries[job.project]
	if err == nil && metadata == job.previous && current != nil && current.metadata == metadata {
		current.verified = verified
		current.blocked = false
	} else if err == nil && (metadata == nil || !m.publishLocked(metadata, verified)) {
		err = errHostedQueryMirrorCapacity
	}
	if err != nil {
		if metadata != nil && metadata != job.previous {
			metadata.remove()
		}
		if !job.invalidated && current != nil && m.entries[job.project] == current &&
			(errors.Is(err, ErrHostedProjectNotReady) || errors.Is(err, ErrProjectWriteSealed) || errors.Is(err, errSharedNativeDeleted)) {
			m.removeLocked(current)
		}
	}
	job.err = err
	close(job.done)
}

func (m *hostedQueryMirror) apply(delta hostedQueryDelta) {
	if m == nil || delta.scope.Key.SourceID != m.source {
		return
	}
	project := delta.scope.Key.ProjectID
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return
	}
	entry := m.entries[project]
	job := m.jobs[project]
	if entry == nil && job == nil {
		return
	}
	if entry != nil {
		head := entry.metadata.head
		if head.scope == delta.scope && sameHostedQueryMirrorSnapshot(head.witness, delta.to) {
			return
		}
		entry.blocked = true
	}
	size := len(delta.files) + len(delta.columnStats) + len(delta.deleteFiles) + 8*(len(delta.retiredDataIDs)+len(delta.retiredDeleteIDs))
	if job == nil {
		job = m.startJobLocked(project, entry, false)
		go func() {
			ctx, cancel := context.WithTimeout(m.ctx, m.timeout)
			defer cancel()
			m.finish(ctx, job, entry.metadata, entry.verified, nil)
		}()
	}
	if size > hostedQueryMaxMetadataBytes-job.deltaBytes || len(job.deltas) >= 16 {
		job.invalidated = true
		return
	}
	job.deltaBytes += size
	job.deltas = append(job.deltas, delta)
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
		if m.jobs[project] == nil {
			jobs = append(jobs, m.startJobLocked(project, entry, true))
		}
	}
	m.mu.Unlock()
	if len(jobs) != 0 {
		m.pollBatch(ctx, jobs)
	}
}
