package query

import (
	"container/list"
	"context"
	"errors"
	"sync"
	"time"

	"github.com/olup/porcupine/internal/apierr"
	"github.com/olup/porcupine/internal/lake"
	"github.com/olup/porcupine/internal/observability"
)

const (
	hostedQueryMaxWait      = 2 * time.Second
	hostedPressurePoll      = 200 * time.Millisecond
	hostedCPUSampleInterval = 400 * time.Millisecond
	hostedQueryMaxQueued    = 64
	hostedExecutionReserve  = 500 * time.Millisecond
)

const (
	refuseSlot     = "slot"
	refuseMemory   = "memory"
	refuseCPU      = "cpu_pressure"
	refuseCapture  = "capture_pressure"
	refuseDeadline = "deadline"
	refuseFairness = "fairness"
)

type hostedResources struct {
	cpus, tenantDefault        int
	cpu                        func() (pressured, available bool)
	cpuChecked                 time.Time
	cpuPressured, cpuAvailable bool
	capture                    func() time.Duration
	memory                     func(project string) bool
	metrics                    *observability.Registry
}

type hostedQueue struct {
	projects list.List
	size     int
}

type hostedProjectQueue struct {
	id      string
	waiters list.List
}

type hostedWaiter struct {
	displaced bool
}

// ConfigureHostedCapacity sets the hard ceiling before the worker starts
// admitting work. A few requests can share a project engine, so the count
// includes scheduler CPUs as well as independently charged engines.
func (r *Runtime) ConfigureHostedCapacity(store *lake.DuckLakeStore) {
	cpu := newCPUProbe()
	r.capacity.hosted = hostedResources{
		cpus: cpu.cores, tenantDefault: r.limits.MaxConcurrent, cpu: cpu.sample,
		memory: store.CanAdmitHostedQuery, metrics: r.metrics.Registry,
	}
	r.capacity.max = min(r.limits.MaxConcurrent, max(2, store.HostedQueryCapacity()+cpu.cores))
	r.limits.MaxConcurrent = r.capacity.max
}

func (r *Runtime) TenantDefaults() InteractiveQueryConfig {
	limits := r.limits
	if r.capacity.hosted.tenantDefault != 0 {
		limits.MaxConcurrent = r.capacity.hosted.tenantDefault
	}
	return limits
}

// SetHostedCapturePressure binds the live buffer after it is initialized and
// before the service starts background and request processing. A positive
// duration blocks admission and gives callers a retry interval.
func (r *Runtime) SetHostedCapturePressure(retryAfter func() time.Duration) {
	r.capacity.hosted.capture = retryAfter
}

// BeginLiveFlush leaves capacity for ingestion without waiting for active reads.
func (r *Runtime) BeginLiveFlush() func() {
	c := &r.capacity
	c.mu.Lock()
	c.liveFlushes++
	c.mu.Unlock()
	return sync.OnceFunc(func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.liveFlushes--
		if c.liveFlushes == 0 {
			c.notifyWaiters()
		}
	})
}

func hostedAdmissionDeadline(ctx context.Context, started time.Time, timeout time.Duration) time.Time {
	deadline := started.Add(timeout)
	if caller, ok := ctx.Deadline(); ok && caller.Before(deadline) {
		deadline = caller
	}
	return deadline.Add(-min(hostedExecutionReserve, timeout/4))
}

func (c *capacity) acquireHosted(ctx context.Context, project string, queueDeadline time.Time) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	started := time.Now()
	if maxWait := started.Add(hostedQueryMaxWait); maxWait.Before(queueDeadline) {
		queueDeadline = maxWait
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	if !time.Now().Before(queueDeadline) {
		return nil, c.refuseHosted(ctx, refuseDeadline, time.Second)
	}
	if reason, retryAfter := c.hostedPressure(); reason != "" {
		return nil, c.refuseHosted(ctx, reason, retryAfter)
	}
	if c.waiting.size == 0 && c.hostedSlotReason(project) == "" {
		return c.reserve(""), nil
	}
	group, entry := c.queueHosted(project)
	if entry == nil {
		return nil, c.refuseHosted(ctx, refuseFairness, time.Second)
	}
	phases := activeQueryPhases(ctx)
	phases.enter(phaseAdmissionQueueWait)
	if c.hosted.metrics != nil {
		queuedAt := time.Now()
		c.hosted.metrics.Add("porcupine_query_queued_total", 1)
		defer func() {
			c.hosted.metrics.ObserveDuration("porcupine_query_queue_wait_seconds", time.Since(queuedAt))
		}()
	}
	waiter := entry.Value.(*hostedWaiter)
	queue := group.Value.(*hostedProjectQueue)
	defer func() {
		if !waiter.displaced {
			queue.waiters.Remove(entry)
			c.waiting.size--
			if queue.waiters.Len() == 0 {
				c.waiting.projects.Remove(group)
			}
			c.notifyWaiters()
		}
	}()

	timeout := time.NewTimer(time.Until(queueDeadline))
	defer timeout.Stop()
	poll := time.NewTicker(hostedPressurePoll)
	defer poll.Stop()
	defer phases.enter(phaseAdmission)
	for {
		if err := ctx.Err(); errors.Is(err, context.Canceled) {
			return nil, err
		}
		if waiter.displaced {
			return nil, c.refuseHosted(ctx, refuseFairness, time.Second)
		}
		if reason, retryAfter := c.hostedPressure(); reason != "" {
			return nil, c.refuseHosted(ctx, reason, retryAfter)
		}
		expired := !time.Now().Before(queueDeadline) || ctx.Err() != nil
		next := c.waiting.projects.Front() == group && queue.waiters.Front() == entry
		if expired || next {
			reason := c.hostedSlotReason(project)
			if expired {
				if reason == "" {
					reason = refuseDeadline
				}
				return nil, c.refuseHosted(ctx, reason, time.Second)
			}
			if reason == "" {
				c.waiting.projects.MoveToBack(group)
				return c.reserve(""), nil
			}
		}
		if c.changed == nil {
			c.changed = make(chan struct{})
		}
		changed := c.changed
		c.mu.Unlock()
		select {
		case <-ctx.Done():
		case <-timeout.C:
		case <-poll.C:
		case <-changed:
		}
		c.mu.Lock()
	}
}

func (c *capacity) refuseIfHostedPressured(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if reason, retryAfter := c.hostedPressure(); reason != "" {
		return c.refuseHosted(ctx, reason, retryAfter)
	}
	return nil
}

// hostedPressure is checked with c.mu held, before taking or queuing for a slot.
func (c *capacity) hostedPressure() (string, time.Duration) {
	if c.hosted.capture != nil {
		if retry := c.hosted.capture(); retry > 0 {
			return refuseCapture, retry
		}
	}
	if c.hosted.cpu == nil {
		return "", 0
	}
	if time.Since(c.hosted.cpuChecked) >= hostedCPUSampleInterval {
		c.hosted.cpuPressured, c.hosted.cpuAvailable = c.hosted.cpu()
		c.hosted.cpuChecked = time.Now()
	}
	var limit int
	switch {
	case c.hosted.cpuPressured:
		// Leave scheduler capacity for capture even when the worker can
		// afford more resident query engines.
		limit = c.hosted.cpus - 1
	case !c.hosted.cpuAvailable:
		// Allow limited I/O overlap when PSI is unavailable.
		limit = 2 * c.hosted.cpus
		if c.liveFlushes > 0 {
			limit--
		}
	default:
		return "", 0
	}
	limit = max(1, limit)
	if limit < c.hostedSlots() && c.active >= limit {
		return refuseCPU, time.Until(c.hosted.cpuChecked.Add(hostedCPUSampleInterval))
	}
	return "", 0
}

func (c *capacity) hostedSlotReason(project string) string {
	if c.active >= c.hostedSlots() {
		return refuseSlot
	}
	if project != "" && c.hosted.memory != nil && !c.hosted.memory(project) {
		return refuseMemory
	}
	return ""
}

func (c *capacity) hostedSlots() int {
	if c.liveFlushes > 0 {
		return c.max - 1
	}
	return c.max
}

func (c *capacity) refuseHosted(ctx context.Context, reason string, retryAfter time.Duration) error {
	if phases := activeQueryPhases(ctx); phases != nil {
		phases.refusal = reason
	}
	if c.hosted.metrics != nil {
		c.hosted.metrics.Add("porcupine_query_refused_total", 1, observability.Label{Name: "reason", Value: reason})
	}
	retryAfter = min(3*time.Second, max(time.Second, retryAfter))
	seconds := int((retryAfter + time.Second - 1) / time.Second)
	return apierr.WorkerLimited(seconds)
}

func (c *capacity) queueHosted(project string) (group, entry *list.Element) {
	var longest *hostedProjectQueue
	ownQueued := 0
	for node := c.waiting.projects.Front(); node != nil; node = node.Next() {
		queue := node.Value.(*hostedProjectQueue)
		if queue.id == project {
			group = node
			ownQueued = queue.waiters.Len()
		}
		if longest == nil || queue.waiters.Len() > longest.waiters.Len() {
			longest = queue
		}
	}
	if c.waiting.size == hostedQueryMaxQueued {
		// A smaller project can take a place from the tail of the longest
		// queue. Keep FIFO order for all requests that remain queued.
		if longest == nil || ownQueued+1 >= longest.waiters.Len() {
			return nil, nil
		}
		dropped := longest.waiters.Back()
		dropped.Value.(*hostedWaiter).displaced = true
		longest.waiters.Remove(dropped)
		c.waiting.size--
		c.notifyWaiters()
	}
	if group == nil {
		group = c.waiting.projects.PushBack(&hostedProjectQueue{id: project})
	}
	c.waiting.size++
	return group, group.Value.(*hostedProjectQueue).waiters.PushBack(&hostedWaiter{})
}

func (c *capacity) notifyWaiters() {
	if c.changed != nil {
		close(c.changed)
		c.changed = nil
	}
}
